-- Standing relationships projected to current entities at $as_of: one row per relationship key whose two
-- endpoints resolve. An identifier resolves when current at $as_of (one redirect hop); a mention key resolves
-- only through a current positive judgement whose other side is such an identifier, in any system.
-- Object and subject endpoints resolve independently, attach spine publishability once per unique endpoint,
-- and build small hash tables on the resolved endpoints while streaming entity_relationships.
WITH obj_keys AS (
  SELECT DISTINCT object_system AS source_system, object_identifier AS source_identifier
  FROM entity_relationships
),
obj_idx AS (
  SELECT i.source_system, i.source_identifier,
    COALESCE(r.current_id, COALESCE(i.person_id, i.org_id)) AS entity_id
  FROM obj_keys AS k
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
mention AS (
  SELECT DISTINCT m.source_system, m.source_identifier,
    COALESCE(r.current_id, COALESCE(i.person_id, i.org_id)) AS entity_id
  FROM mention_judgement AS m
  JOIN entity_identifiers AS i ON i.source_system = m.other_system AND i.source_identifier = m.other_identifier
  LEFT JOIN entity_redirects AS r ON r.superseded_id = COALESCE(i.person_id, i.org_id)
  WHERE (i.valid_from IS NULL OR i.valid_from <= CAST($as_of AS DATE))
    AND (i.valid_through IS NULL OR i.valid_through >= CAST($as_of AS DATE))
),
pub_spine AS (
  SELECT person_id AS entity_id FROM people WHERE audience = 'publishable'
  UNION ALL
  SELECT org_id AS entity_id FROM organizations WHERE audience = 'publishable'
),
obj_endpoint_raw AS (
  SELECT source_system, source_identifier, MIN(entity_id) AS entity_id
  FROM (
    SELECT source_system, source_identifier, entity_id FROM obj_idx
    UNION ALL
    SELECT source_system, source_identifier, entity_id FROM mention
  ) AS u
  GROUP BY source_system, source_identifier
),
obj_endpoint AS (
  SELECT o.source_system, o.source_identifier, o.entity_id,
    CASE WHEN a.entity_id IS NOT NULL THEN 1 ELSE 0 END AS is_pub
  FROM obj_endpoint_raw AS o
  LEFT JOIN pub_spine AS a ON a.entity_id = o.entity_id
),
obj_resolved AS (
  SELECT
    e.relationship_key,
    e.relationship_type,
    e.subject_kind,
    e.subject_system,
    e.subject_identifier,
    e.object_kind,
    e.object_system,
    e.object_identifier,
    e.valid_from,
    e.valid_through,
    e.first_observed_on,
    e.last_observed_on,
    e.role_detail,
    e.validity_basis,
    e.evidence_locator,
    e.asserted_by,
    e.audience,
    o.entity_id AS object_entity_id,
    o.is_pub AS object_pub
  FROM obj_endpoint AS o
  JOIN entity_relationships AS e ON e.object_system = o.source_system AND e.object_identifier = o.source_identifier
),
subj_keys AS (
  SELECT DISTINCT subject_system AS source_system, subject_identifier AS source_identifier
  FROM entity_relationships
),
subj_idx AS (
  SELECT i.source_system, i.source_identifier,
    COALESCE(r.current_id, COALESCE(i.person_id, i.org_id)) AS entity_id
  FROM subj_keys AS k
  JOIN entity_identifiers AS i ON i.source_system = k.source_system AND i.source_identifier = k.source_identifier
  LEFT JOIN entity_redirects AS r ON r.superseded_id = COALESCE(i.person_id, i.org_id)
  WHERE (i.valid_from IS NULL OR i.valid_from <= CAST($as_of AS DATE))
    AND (i.valid_through IS NULL OR i.valid_through >= CAST($as_of AS DATE))
),
subj_endpoint_raw AS (
  SELECT source_system, source_identifier, MIN(entity_id) AS entity_id
  FROM (
    SELECT source_system, source_identifier, entity_id FROM subj_idx
    UNION ALL
    SELECT source_system, source_identifier, entity_id FROM mention
  ) AS u
  GROUP BY source_system, source_identifier
),
subj_endpoint AS (
  SELECT s.source_system, s.source_identifier, s.entity_id,
    CASE WHEN a.entity_id IS NOT NULL THEN 1 ELSE 0 END AS is_pub
  FROM subj_endpoint_raw AS s
  LEFT JOIN pub_spine AS a ON a.entity_id = s.entity_id
),
-- E3 section 2, rule B: a committee naming itself as its connected organization carries no information, so once its
-- mention resolves (another committee named the same organization) that self-reference projects no edge.
resolved AS (
  SELECT
    e.relationship_key,
    e.relationship_type,
    e.subject_kind,
    e.subject_system,
    e.subject_identifier,
    s.entity_id AS subject_entity_id,
    e.object_kind,
    e.object_system,
    e.object_identifier,
    e.object_entity_id,
    e.valid_from,
    e.valid_through,
    e.first_observed_on,
    e.last_observed_on,
    e.role_detail,
    e.validity_basis,
    e.evidence_locator,
    e.asserted_by,
    -- Precision describes the recorded interval, not an inferred duration of employment.
    CASE
      WHEN e.valid_from IS NULL THEN CAST(NULL AS VARCHAR)
      WHEN e.validity_basis = 'congress' THEN 'congress'
      WHEN e.validity_basis IN ('cycle', 'tax_year') THEN 'year'
      WHEN e.validity_basis = 'filing_period' THEN 'month'
      -- Both witness-org-link bundles use the cutoff for later meetings and
      -- January 1 for missing dates, page URL years or the first year of a
      -- two-year Congress. The stored day cannot establish even a hearing year.
      WHEN e.relationship_type = 'testified_representing'
       AND (e.valid_from = DATE '2026-11-22'
            OR (EXTRACT(MONTH FROM e.valid_from) = 1 AND EXTRACT(DAY FROM e.valid_from) = 1))
       THEN 'unknown'
      -- The covered-position parser can use a year when the disclosure omits the day.
      WHEN e.relationship_type = 'former_official_of' THEN 'year'
      ELSE 'exact_day'
    END AS date_precision,
    CASE WHEN e.audience = 'publishable' AND s.is_pub = 1 AND e.object_pub = 1 THEN 1 ELSE 0 END AS is_pub
  FROM subj_endpoint AS s
  JOIN obj_resolved AS e ON e.subject_system = s.source_system AND e.subject_identifier = s.source_identifier
  WHERE NOT (e.relationship_type = 'connected_organization' AND s.entity_id = e.object_entity_id)
),
-- One row per (key, asserter): its span, whether as_of falls in an episode, and its episodes.
-- Endpoint columns are functionally determined by relationship_key; keeping them in GROUP BY avoids
-- heap-allocated Utf8 MIN accumulators across per_asserter + per_key in DataFusion's fair memory pool.
per_asserter AS (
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
    CASE WHEN MAX(date_precision) IS NULL THEN CAST(NULL AS VARCHAR)
         WHEN MIN(date_precision) = MAX(date_precision) THEN MAX(date_precision) ELSE 'mixed' END AS date_precision,
    -- Source locators use JSON or native keys. Record and unit separators
    -- cannot occur unescaped in a locator (guard:relationship-evidence).
    array_to_string(array_sort(array_agg(CASE WHEN is_pub = 1 THEN
      CAST(valid_from AS VARCHAR) || chr(31) || COALESCE(CAST(valid_through AS VARCHAR), '') || chr(31)
      || date_precision || chr(31) || validity_basis || chr(31) || asserted_by || chr(31) || evidence_locator
    END)), chr(30)) AS episode_evidence,
    MAX(role_detail) AS role_detail,
    MIN(is_pub) AS is_pub
  FROM resolved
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
    MIN(is_pub) AS is_pub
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
-- Same-origin snapshot-window deltas on the same relationship_key (where split_part(asserted_by, ':', 1)
-- is identical across asserters, e.g. usaspending:recipient-profile vs usaspending:prime-transaction-parent,
-- or fec:candidate-master vs fec:committee-master vs fec:ccl-linkage) are observation-window differences,
-- NOT epistemic conflicts; conflict marks competing resolved targets (distinct object_entity_id) whose
-- episode validity intervals overlap. Read only functional edges (never a second pass over per_key).
functional_edges AS (
  SELECT
    relationship_key,
    relationship_type,
    subject_system,
    subject_identifier,
    object_system,
    object_identifier,
    valid_from,
    COALESCE(valid_through, DATE '9999-12-31') AS valid_through,
    audience
  FROM entity_relationships
  WHERE relationship_type IN ('ultimate_parent', 'principal_campaign_committee', 'appointed_by')
),
functional_keys AS (
  SELECT subject_system AS source_system, subject_identifier AS source_identifier FROM functional_edges
  UNION
  SELECT object_system, object_identifier FROM functional_edges
),
-- Resolves direct entity_identifiers only because guards.RELATIONSHIP_TYPES forbids mention systems on
-- ultimate_parent, principal_campaign_committee, and appointed_by; any future mention-bearing functional
-- predicate must union `mention` here.
functional_idx_raw AS (
  SELECT i.source_system, i.source_identifier,
    MIN(COALESCE(r.current_id, COALESCE(i.person_id, i.org_id))) AS entity_id
  FROM functional_keys AS k
  JOIN entity_identifiers AS i ON i.source_system = k.source_system AND i.source_identifier = k.source_identifier
  LEFT JOIN entity_redirects AS r ON r.superseded_id = COALESCE(i.person_id, i.org_id)
  WHERE (i.valid_from IS NULL OR i.valid_from <= CAST($as_of AS DATE))
    AND (i.valid_through IS NULL OR i.valid_through >= CAST($as_of AS DATE))
  GROUP BY i.source_system, i.source_identifier
),
-- Keep the small functional_idx_raw set on the LEFT (build) side so pub_spine streams past (matching
-- obj_endpoint and subj_endpoint above).
functional_idx AS (
  SELECT f.source_system, f.source_identifier, f.entity_id,
    CASE WHEN a.entity_id IS NOT NULL THEN 1 ELSE 0 END AS is_pub
  FROM functional_idx_raw AS f
  LEFT JOIN pub_spine AS a ON a.entity_id = f.entity_id
),
functional_episodes_raw AS (
  SELECT
    e.relationship_key,
    e.relationship_type,
    s.entity_id AS subject_entity_id,
    CASE WHEN e.relationship_type = 'principal_campaign_committee' THEN e.subject_identifier ELSE '' END AS scope_key,
    o.entity_id AS object_entity_id,
    e.valid_from,
    e.valid_through,
    CASE WHEN e.audience = 'publishable' AND s.is_pub = 1 AND o.is_pub = 1 THEN 1 ELSE 0 END AS ep_pub
  FROM functional_idx AS s
  JOIN functional_edges AS e ON e.subject_system = s.source_system AND e.subject_identifier = s.source_identifier
  JOIN functional_idx AS o ON o.source_system = e.object_system AND o.source_identifier = e.object_identifier
),
-- Derive key-level publishability (MIN(ep_pub) per relationship_key, matching per_key.is_pub) via a
-- single-pass window so mixed-audience keys withheld as internal_evidence_only never contaminate a
-- competing publishable key.
functional_episodes AS (
  SELECT DISTINCT
    relationship_key,
    relationship_type,
    subject_entity_id,
    scope_key,
    object_entity_id,
    valid_from,
    valid_through,
    MIN(ep_pub) OVER (PARTITION BY relationship_key) AS is_pub
  FROM functional_episodes_raw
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
-- Read from the edges themselves (a few thousand rows), never a second pass over the aggregated keys.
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
  CASE WHEN k.is_pub = 1 THEN 'publishable' ELSE 'internal_evidence_only' END AS audience
-- Pure equi-joins with the small competing_targets and preferred sets on the build (left) side avoid
-- DataFusion 53's tiny-batch compaction storm from non-equi LIKE filters inside ON while streaming per_key.
FROM competing_targets AS ct
RIGHT JOIN (
  preferred AS pf
  RIGHT JOIN per_key AS k ON pf.relationship_type = k.relationship_type
    AND pf.subject_system = k.subject_system AND pf.subject_identifier = k.subject_identifier
) ON ct.relationship_key = k.relationship_key
