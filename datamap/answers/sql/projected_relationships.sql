-- Standing relationships projected to current entities at $as_of: one row per relationship key
-- summarized from answers/relationship-episodes.
-- Retains legacy episode_evidence (ASCII 30 / ASCII 31) for one release so guard:relationship-dates
-- and downstream consumers transition cleanly, carries observation_span_mismatch across multi-asserter
-- keys, and preserves audience-isolated functional-predicate conflict detection.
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
    -- but require an exact day for an appearance to count at the snapshot.
    MAX(CASE WHEN (relationship_type <> 'testified_representing' OR date_precision = 'exact_day')
              AND valid_from <= CAST($as_of AS DATE)
              AND (valid_through IS NULL OR valid_through >= CAST($as_of AS DATE)) THEN 1 ELSE 0 END) AS current_flag,
    -- Owner rule E5 (R12) is computed per episode in answers/relationship-episodes (end_kind = 'assumed_open_rule').
    MAX(CASE WHEN end_kind = 'assumed_open_rule' THEN 1 ELSE 0 END) AS assumed_flag,
    COUNT(*) AS episodes,
    CASE WHEN MAX(date_precision) IS NULL THEN CAST(NULL AS VARCHAR)
         WHEN MIN(date_precision) = MAX(date_precision) THEN MAX(date_precision) ELSE 'mixed' END AS date_precision,
    -- Source locators use JSON or native keys. Record and unit separators
    -- cannot occur unescaped in a locator (guard:relationship-evidence).
    array_to_string(array_sort(array_agg(CASE WHEN audience = 'publishable' THEN
      CAST(valid_from AS VARCHAR) || chr(31) || COALESCE(CAST(valid_through AS VARCHAR), '') || chr(31)
      || date_precision || chr(31) || date_basis || chr(31) || asserted_by || chr(31) || evidence_locator
    END)), chr(30)) AS episode_evidence,
    MAX(role_detail) AS role_detail,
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
    MAX(role_detail) AS role_detail,
    MIN(span_from) AS valid_from,
    CASE WHEN MAX(span_through) < DATE '9999-12-31' THEN MAX(span_through) END AS valid_through,
    MAX(current_flag) = 1 OR MAX(assumed_flag) = 1 AS is_current,
    MAX(current_flag) = 0 AND MAX(assumed_flag) = 1 AS assumed_open,
    array_to_string(array_sort(array_agg(asserted_by)), '; ') AS asserted_by,
    SUM(episodes) AS episode_count,
    CASE WHEN MAX(date_precision) IS NULL THEN CAST(NULL AS VARCHAR)
         WHEN MIN(date_precision) = MAX(date_precision) THEN MAX(date_precision) ELSE 'mixed' END AS date_precision,
    CASE WHEN MIN(is_pub) = 1 THEN array_to_string(array_sort(array_agg(episode_evidence)), chr(30)) END AS episode_evidence,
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
  k.is_current AND (
    pf.subject_identifier IS NULL
    OR (k.relationship_type = 'ultimate_parent' AND k.asserted_by LIKE '%usaspending:recipient-profile%')
    OR (k.relationship_type = 'principal_campaign_committee' AND k.asserted_by LIKE '%fec:candidate-master%')
  ) AS is_current,
  k.assumed_open AND (
    pf.subject_identifier IS NULL
    OR (k.relationship_type = 'ultimate_parent' AND k.asserted_by LIKE '%usaspending:recipient-profile%')
    OR (k.relationship_type = 'principal_campaign_committee' AND k.asserted_by LIKE '%fec:candidate-master%')
  ) AS assumed_open,
  k.asserted_by,
  k.episode_count,
  k.date_precision,
  k.episode_evidence,
  CASE
    WHEN k.is_pub = 1 THEN COALESCE(ct.pub_conflict, 0) = 1
    ELSE ct.relationship_key IS NOT NULL
  END AS conflict,
  CASE WHEN k.is_pub = 1 THEN 'publishable' ELSE 'internal_evidence_only' END AS audience,
  k.observation_span_mismatch
-- Pure equi-joins with the small competing_targets and preferred sets on the build (left) side avoid
-- DataFusion 53's tiny-batch compaction storm from non-equi LIKE filters inside ON while streaming per_key.
FROM competing_targets AS ct
RIGHT JOIN (
  preferred AS pf
  RIGHT JOIN per_key AS k ON pf.relationship_type = k.relationship_type
    AND pf.subject_system = k.subject_system AND pf.subject_identifier = k.subject_identifier
) ON ct.relationship_key = k.relationship_key
