-- Standing relationships projected to current entities at $as_of: one row per relationship key
-- summarized from answers/relationship-episodes.
-- Per-episode intervals and evidence locators live in answers/relationship-episodes; this projection
-- carries observation_span_mismatch across multi-asserter keys and preserves audience-isolated
-- functional-predicate conflict detection.
WITH per_asserter AS (
  SELECT
    relationship_key,
    asserted_by,
    relationship_type,
    subject_kind,
    subject_system,
    subject_identifier,
    subject_entity_id,
    object_kind,
    object_system,
    object_identifier,
    object_entity_id,
    MIN(valid_from) AS span_from,
    MAX(COALESCE(valid_through, DATE '9999-12-31')) AS span_through,
    -- An undated listing has a placeholder day. Keep its evidence
    -- but never project unknown-date episodes as current at the snapshot.
    MAX(CASE WHEN COALESCE(date_precision, '') <> 'unknown'
              AND (relationship_type <> 'testified_representing' OR date_precision = 'exact_day')
              AND valid_from <= CAST($as_of AS DATE)
              AND (valid_through IS NULL OR valid_through >= CAST($as_of AS DATE)) THEN 1 ELSE 0 END) AS current_flag,
    -- Owner rule E5 (R12) is computed per episode in answers/relationship-episodes (end_kind = 'assumed_open_rule').
    MAX(CASE WHEN end_kind = 'assumed_open_rule' THEN 1 ELSE 0 END) AS assumed_flag,
    COUNT(*) AS episodes,
    CASE WHEN MAX(date_precision) IS NULL THEN CAST(NULL AS VARCHAR)
         WHEN MIN(date_precision) = MAX(date_precision) THEN MAX(date_precision) ELSE 'mixed' END AS date_precision,
    -- A listing marker must not describe a dated action for the same pair.
    COALESCE(
      MAX(CASE WHEN COALESCE(date_precision, '') <> 'unknown' THEN role_detail END),
      MAX(role_detail)
    ) AS role_detail,
    MIN(CASE WHEN audience = 'publishable' THEN 1 ELSE 0 END) AS is_pub
  FROM relationship_episodes
  GROUP BY
    relationship_key,
    asserted_by,
    relationship_type,
    subject_kind,
    subject_system,
    subject_identifier,
    subject_entity_id,
    object_kind,
    object_system,
    object_identifier,
    object_entity_id
),
per_key AS (
  SELECT
    relationship_key,
    relationship_type,
    subject_kind,
    subject_system,
    subject_identifier,
    subject_entity_id,
    object_kind,
    object_system,
    object_identifier,
    object_entity_id,
    COALESCE(
      MAX(CASE WHEN COALESCE(date_precision, '') <> 'unknown' THEN role_detail END),
      MAX(role_detail)
    ) AS role_detail,
    MIN(span_from) AS valid_from,
    CASE WHEN MAX(span_through) < DATE '9999-12-31' THEN MAX(span_through) END AS valid_through,
    MAX(current_flag) = 1 OR MAX(assumed_flag) = 1 AS is_current,
    MAX(current_flag) = 0 AND MAX(assumed_flag) = 1 AS assumed_open,
    array_to_string(array_sort(array_agg(asserted_by)), '; ') AS asserted_by,
    SUM(episodes) AS episode_count,
    CASE WHEN MAX(date_precision) IS NULL THEN CAST(NULL AS VARCHAR)
         WHEN MIN(date_precision) = MAX(date_precision) THEN MAX(date_precision) ELSE 'mixed' END AS date_precision,
    MIN(is_pub) AS is_pub,
    COUNT(*) > 1 AND (MIN(span_from) <> MAX(span_from) OR MIN(span_through) <> MAX(span_through)) AS observation_span_mismatch
  FROM per_asserter
  GROUP BY
    relationship_key,
    relationship_type,
    subject_kind,
    subject_system,
    subject_identifier,
    subject_entity_id,
    object_kind,
    object_system,
    object_identifier,
    object_entity_id
),
-- Functional predicates where a subject has at most one target at any date (MAJOR-5):
--   * ultimate_parent: one ultimate parent per child organization (grouped by subject_entity_id)
--   * principal_campaign_committee: one PCC per federal candidacy (52 U.S.C. 30102(e); scoped by
--     subject_identifier so a legislator running for both House and Senate does not false-conflict)
--   * appointed_by: one appointing president per judge on a given commission date (disjoint
--     elevations to higher courts by different presidents do not overlap and stay conflict = FALSE)
-- Derive key-level publishability (MIN(ep_pub) per relationship_key, matching per_key.is_pub) via a
-- single-pass window so mixed-audience keys withheld as internal_evidence_only never contaminate a
-- competing publishable key.
functional_episodes AS (
  SELECT DISTINCT
    relationship_key,
    relationship_type,
    subject_entity_id,
    CASE WHEN relationship_type = 'principal_campaign_committee' THEN subject_identifier ELSE '' END AS scope_key,
    object_entity_id,
    valid_from,
    COALESCE(valid_through, DATE '9999-12-31') AS valid_through,
    MIN(CASE WHEN audience = 'publishable' THEN 1 ELSE 0 END) OVER (PARTITION BY relationship_key) AS is_pub
  FROM relationship_episodes
  WHERE relationship_type IN ('ultimate_parent', 'principal_campaign_committee', 'appointed_by')
),
-- Audience-isolated competing-target detection: a publishable key carries conflict = TRUE only when
-- another publishable key for a distinct target overlaps its episode span (never leaking withheld
-- internal assertions into public exports or suppressing public links in entity_graph); an internal
-- key still flags conflict against any overlapping competitor (internal or publishable).
competing_targets AS (
  SELECT
    a.relationship_key,
    MAX(CASE WHEN a.is_pub = 1 AND b.is_pub = 1 THEN 1 ELSE 0 END) AS pub_conflict
  FROM functional_episodes AS a
  JOIN functional_episodes AS b
    ON a.relationship_type = b.relationship_type
   AND a.subject_entity_id = b.subject_entity_id
   AND a.scope_key = b.scope_key
   AND a.object_entity_id <> b.object_entity_id
   AND a.valid_from <= b.valid_through
   AND b.valid_from <= a.valid_through
  GROUP BY a.relationship_key
),
-- E3 section 3 (owner rulings 2026-12-05): one asserter is preferred for what is current, per type. USAspending's
-- recipient profile names a child's current ultimate parent whenever it names one; the candidate's own Form 2
-- (fec:candidate-master) names the current principal campaign committee. A key of that type and subject the preferred
-- asserter does not assert is then not current (nor assumed open); it stays as dated history.
preferred AS (
  SELECT DISTINCT relationship_type, subject_system, subject_identifier FROM entity_relationships
  WHERE (relationship_type = 'ultimate_parent' AND asserted_by = 'usaspending:recipient-profile')
     OR (relationship_type = 'principal_campaign_committee' AND asserted_by = 'fec:candidate-master'
         AND valid_from <= CAST($as_of AS DATE)
         AND (valid_through IS NULL OR valid_through >= CAST($as_of AS DATE)))
),
-- Strict $as_of endpoint currency check for is_current / assumed_open (ss-gd8l):
-- Historical relationships resolved through expired/closed anchors stay in projected_relationships as dated
-- history, but can NEVER assert is_current = TRUE or assumed_open = TRUE at $as_of.
-- Track only non-current endpoints (expired/future direct identifiers and mentions with zero current targets)
-- so the build-side hash table stays tiny (~10K rows on 23M+ entity_identifiers) while per_key streams past.
expired_direct_ep AS (
  SELECT source_system, source_identifier
  FROM entity_identifiers
  WHERE valid_through < CAST($as_of AS DATE)
     OR valid_from > CAST($as_of AS DATE)
),
mention_j AS (
  SELECT j.right_source_system AS source_system, j.right_source_identifier AS source_identifier,
    j.left_source_system AS other_system, j.left_source_identifier AS other_identifier,
    CAST($as_of AS DATE) AS cutoff
  FROM entity_judgements AS j
  WHERE j.retracted_at IS NULL AND j.judgement = 'positive'
    AND j.right_source_system IN ('org_mention', 'person_mention')
  UNION ALL
  SELECT j.left_source_system, j.left_source_identifier,
    j.right_source_system, j.right_source_identifier,
    CAST($as_of AS DATE) AS cutoff
  FROM entity_judgements AS j
  WHERE j.retracted_at IS NULL AND j.judgement = 'positive'
    AND j.left_source_system IN ('org_mention', 'person_mention')
),
expired_mention_ep AS (
  SELECT m.source_system, m.source_identifier
  FROM mention_j AS m
  JOIN entity_identifiers AS i
    ON i.source_system = m.other_system AND i.source_identifier = m.other_identifier
  GROUP BY m.source_system, m.source_identifier
  HAVING MAX(CASE WHEN (i.valid_from IS NULL OR i.valid_from <= m.cutoff)
                    AND (i.valid_through IS NULL OR i.valid_through >= m.cutoff)
                  THEN 1 ELSE 0 END) = 0
),
expired_ep AS (
  SELECT source_system, source_identifier FROM expired_direct_ep
  UNION
  SELECT source_system, source_identifier FROM expired_mention_ep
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
  k.is_current
    AND se.source_identifier IS NULL
    AND oe.source_identifier IS NULL
    AND (
      pf.subject_identifier IS NULL
      OR (k.relationship_type = 'ultimate_parent' AND k.asserted_by LIKE '%usaspending:recipient-profile%')
      OR (k.relationship_type = 'principal_campaign_committee' AND k.asserted_by LIKE '%fec:candidate-master%')
    ) AS is_current,
  k.assumed_open
    AND se.source_identifier IS NULL
    AND oe.source_identifier IS NULL
    AND (
      pf.subject_identifier IS NULL
      OR (k.relationship_type = 'ultimate_parent' AND k.asserted_by LIKE '%usaspending:recipient-profile%')
      OR (k.relationship_type = 'principal_campaign_committee' AND k.asserted_by LIKE '%fec:candidate-master%')
    ) AS assumed_open,
  k.asserted_by,
  k.episode_count,
  k.date_precision,
  CASE
    WHEN k.is_pub = 1 THEN COALESCE(ct.pub_conflict, 0) = 1
    ELSE ct.relationship_key IS NOT NULL
  END AS conflict,
  CASE WHEN k.is_pub = 1 THEN 'publishable' ELSE 'internal_evidence_only' END AS audience,
  k.observation_span_mismatch
-- Pure equi-joins with the small lookup sets on the build (left) side avoid
-- DataFusion 53's tiny-batch compaction storm from non-equi LIKE filters inside ON while streaming per_key.
FROM expired_ep AS se
RIGHT JOIN (
  expired_ep AS oe
  RIGHT JOIN (
    competing_targets AS ct
    RIGHT JOIN (
      preferred AS pf
      RIGHT JOIN per_key AS k ON pf.relationship_type = k.relationship_type
        AND pf.subject_system = k.subject_system AND pf.subject_identifier = k.subject_identifier
    ) ON ct.relationship_key = k.relationship_key
  ) ON oe.source_system = k.object_system AND oe.source_identifier = k.object_identifier
) ON se.source_system = k.subject_system AND se.source_identifier = k.subject_identifier
