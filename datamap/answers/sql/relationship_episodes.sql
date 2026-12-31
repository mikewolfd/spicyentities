-- Coalesced relationship assertion episodes projected to entities at $as_of.
-- One row per (relationship_key, asserted_by, episode_ordinal): current endpoints resolve through an
-- identifier current at $as_of (one redirect hop) or, for a mention, through a current positive judgement;
-- historical dated edges (valid_from IS NOT NULL and date_precision <> 'unknown') also resolve against
-- expired identifiers whose [valid_from, valid_through] overlaps the edge interval (or via 1-hop merged
-- entity_redirects when the identifier started on or before the edge ended), while strict $as_of checks
-- remain enforced on is_current and assumed_open in answers/projected-relationships.
-- Projection-only committee_member deduplication collapses org_mention and house_committee assertions for
-- the same (subject_entity_id, object_entity_id) onto a single canonical key (preferring house_committee),
-- leaving linked/entity-relationships and all mention judgements untouched.
-- Coalescing merges only contiguous or overlapping intervals within the same (relationship_key, asserted_by);
-- it never bridges gaps and never merges distinct point events, separate appointments of one person to one
-- agency, or unknown-date placeholder hearings.
WITH obj_keys AS (
  SELECT DISTINCT object_system AS source_system, object_identifier AS source_identifier,
    CAST($as_of AS DATE) AS cutoff
  FROM entity_relationships
  WHERE object_system NOT IN ('org_mention', 'person_mention')
),
-- Keep entity_identifiers (11M+ rows) on the streaming probe side by comparing valid_from
-- against k.cutoff instead of a pre-join FilterExec whose default selectivity estimate makes DataFusion 53
-- swap the entire entity_identifiers table onto the CollectLeft hash-join build side.
obj_idx AS (
  SELECT k.source_system, k.source_identifier,
    COALESCE(r.current_id, COALESCE(i.person_id, i.org_id)) AS entity_id,
    CASE WHEN i.audience = 'publishable' THEN 1 ELSE 0 END AS id_pub,
    i.valid_from AS id_valid_from,
    i.valid_through AS id_valid_through,
    CASE WHEN (i.valid_from IS NULL OR i.valid_from <= k.cutoff)
          AND (i.valid_through IS NULL OR i.valid_through >= k.cutoff)
         THEN 1 ELSE 0 END AS is_current_id,
    CASE WHEN r.current_id IS NOT NULL THEN 1 ELSE 0 END AS is_redirected
  FROM obj_keys AS k
  JOIN entity_identifiers AS i ON i.source_system = k.source_system AND i.source_identifier = k.source_identifier
  LEFT JOIN entity_redirects AS r ON r.superseded_id = COALESCE(i.person_id, i.org_id)
  WHERE i.valid_from IS NULL OR i.valid_from <= k.cutoff
),
mention_judgement AS (
  SELECT j.right_source_system AS source_system, j.right_source_identifier AS source_identifier,
    j.left_source_system AS other_system, j.left_source_identifier AS other_identifier,
    CAST($as_of AS DATE) AS cutoff
  FROM entity_judgements AS j
  WHERE j.retracted_at IS NULL AND j.judgement = 'positive' AND j.right_source_system IN ('org_mention', 'person_mention')
  UNION ALL
  SELECT j.left_source_system, j.left_source_identifier, j.right_source_system, j.right_source_identifier,
    CAST($as_of AS DATE) AS cutoff
  FROM entity_judgements AS j
  WHERE j.retracted_at IS NULL AND j.judgement = 'positive' AND j.left_source_system IN ('org_mention', 'person_mention')
),
-- One row per (mention, entity): two judgements naming two identifiers of one entity must not double its episodes (R4).
-- Scope id_pub to current identifiers whenever any current identifier exists so an expired internal ID
-- on an entity that also holds a current publishable ID never demotes an active edge.
mention AS (
  SELECT m.source_system, m.source_identifier,
    COALESCE(r.current_id, COALESCE(i.person_id, i.org_id)) AS entity_id,
    CASE
      WHEN MAX(CASE WHEN (i.valid_from IS NULL OR i.valid_from <= m.cutoff)
                     AND (i.valid_through IS NULL OR i.valid_through >= m.cutoff)
                    THEN 1 ELSE 0 END) = 1
      THEN MIN(CASE WHEN (i.valid_from IS NULL OR i.valid_from <= m.cutoff)
                     AND (i.valid_through IS NULL OR i.valid_through >= m.cutoff)
                    THEN CASE WHEN i.audience = 'publishable' THEN 1 ELSE 0 END END)
      ELSE MIN(CASE WHEN i.audience = 'publishable' THEN 1 ELSE 0 END)
    END AS id_pub,
    CASE WHEN MIN(CASE WHEN i.valid_from IS NULL THEN 0 ELSE 1 END) = 0
         THEN CAST(NULL AS DATE) ELSE MIN(i.valid_from) END AS id_valid_from,
    CASE WHEN MAX(CASE WHEN i.valid_through IS NULL THEN 1 ELSE 0 END) = 1
         THEN CAST(NULL AS DATE) ELSE MAX(i.valid_through) END AS id_valid_through,
    MAX(CASE WHEN (i.valid_from IS NULL OR i.valid_from <= m.cutoff)
              AND (i.valid_through IS NULL OR i.valid_through >= m.cutoff)
             THEN 1 ELSE 0 END) AS is_current_id,
    MAX(CASE WHEN r.current_id IS NOT NULL THEN 1 ELSE 0 END) AS is_redirected
  FROM mention_judgement AS m
  JOIN entity_identifiers AS i ON i.source_system = m.other_system AND i.source_identifier = m.other_identifier
  LEFT JOIN entity_redirects AS r ON r.superseded_id = COALESCE(i.person_id, i.org_id)
  WHERE i.valid_from IS NULL OR i.valid_from <= m.cutoff
  GROUP BY m.source_system, m.source_identifier, COALESCE(r.current_id, COALESCE(i.person_id, i.org_id))
),
-- Keep spine_audience unfiltered so DataFusion 53 preserves exact Parquet row counts (10.9M+ rows)
-- and streams it on the probe side while the smaller endpoint_raw table builds on CollectLeft.
spine_audience AS (
  SELECT person_id AS entity_id, audience FROM people
  UNION ALL
  SELECT org_id AS entity_id, audience FROM organizations
),
obj_endpoint_raw AS (
  SELECT source_system, source_identifier,
    MIN(entity_id) AS entity_id,
    MIN(id_pub) AS id_pub,
    CASE WHEN MIN(CASE WHEN id_valid_from IS NULL THEN 0 ELSE 1 END) = 0
         THEN CAST(NULL AS DATE) ELSE MIN(id_valid_from) END AS id_valid_from,
    CASE WHEN MAX(CASE WHEN id_valid_through IS NULL THEN 1 ELSE 0 END) = 1
         THEN CAST(NULL AS DATE) ELSE MAX(id_valid_through) END AS id_valid_through,
    MAX(is_current_id) AS is_current_id,
    MAX(is_redirected) AS is_redirected
  FROM (
    SELECT source_system, source_identifier, entity_id, id_pub, id_valid_from, id_valid_through, is_current_id, is_redirected FROM obj_idx
    UNION ALL
    SELECT source_system, source_identifier, entity_id, id_pub, id_valid_from, id_valid_through, is_current_id, is_redirected FROM mention
  ) AS u
  GROUP BY source_system, source_identifier
),
obj_endpoint AS (
  SELECT o.source_system, o.source_identifier,
    MIN(o.entity_id) AS entity_id,
    MIN(CASE WHEN a.audience = 'publishable' AND o.id_pub = 1 THEN 1 ELSE 0 END) AS is_pub,
    CASE WHEN MIN(CASE WHEN o.id_valid_from IS NULL THEN 0 ELSE 1 END) = 0
         THEN CAST(NULL AS DATE) ELSE MIN(o.id_valid_from) END AS id_valid_from,
    CASE WHEN MAX(CASE WHEN o.id_valid_through IS NULL THEN 1 ELSE 0 END) = 1
         THEN CAST(NULL AS DATE) ELSE MAX(o.id_valid_through) END AS id_valid_through,
    MAX(o.is_current_id) AS is_current_id,
    MAX(o.is_redirected) AS is_redirected
  FROM obj_endpoint_raw AS o
  LEFT JOIN spine_audience AS a ON a.entity_id = o.entity_id
  GROUP BY o.source_system, o.source_identifier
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
    -- Precision describes the recorded interval, not an inferred duration of employment.
    CASE
      WHEN e.valid_from IS NULL THEN CAST(NULL AS VARCHAR)
      -- Snapshots date the listing only. Older connectors used observed_span
      -- for missing days, reporting years and first-seen dates in frozen bases.
      WHEN e.relationship_type = 'enforcement_action_against'
       AND e.validity_basis IN ('snapshot', 'observed_span') THEN 'unknown'
      WHEN e.validity_basis = 'congress' THEN 'congress'
      WHEN e.validity_basis IN ('cycle', 'tax_year') THEN 'year'
      WHEN e.validity_basis = 'filing_period' THEN 'month'
      -- Both witness-org-link bundles use the event cutoff for later meetings and
      -- January 1 for missing dates, page URL years or the first year of a
      -- two-year Congress. The stored day cannot establish even a hearing year.
      WHEN e.relationship_type = 'testified_representing'
       AND (e.valid_from = CAST($event_cutoff_date AS DATE)
            OR (EXTRACT(MONTH FROM e.valid_from) = 1 AND EXTRACT(DAY FROM e.valid_from) = 1))
       THEN 'unknown'
      -- Undated historical judicial education and panel co-sitting fallbacks carry unknown dates
      -- and must never project as current (P1-2).
      WHEN e.relationship_type IN ('educated_at', 'panel_colleague_of') AND e.validity_basis = 'snapshot'
       THEN 'unknown'
      -- The covered-position parser can use a year when the disclosure omits the day.
      WHEN e.relationship_type = 'former_official_of' THEN 'year'
      ELSE 'exact_day'
    END AS date_precision,
    o.entity_id AS object_entity_id,
    o.is_pub AS object_pub,
    o.id_valid_from AS object_id_valid_from,
    o.id_valid_through AS object_id_valid_through,
    o.is_current_id AS object_current_id,
    o.is_redirected AS object_is_redirected
  FROM obj_endpoint AS o
  JOIN entity_relationships AS e ON e.object_system = o.source_system AND e.object_identifier = o.source_identifier
),
subj_keys AS (
  SELECT DISTINCT subject_system AS source_system, subject_identifier AS source_identifier,
    CAST($as_of AS DATE) AS cutoff
  FROM entity_relationships
  WHERE subject_system NOT IN ('org_mention', 'person_mention')
),
subj_idx AS (
  SELECT k.source_system, k.source_identifier,
    COALESCE(r.current_id, COALESCE(i.person_id, i.org_id)) AS entity_id,
    CASE WHEN i.audience = 'publishable' THEN 1 ELSE 0 END AS id_pub,
    i.valid_from AS id_valid_from,
    i.valid_through AS id_valid_through,
    CASE WHEN (i.valid_from IS NULL OR i.valid_from <= k.cutoff)
          AND (i.valid_through IS NULL OR i.valid_through >= k.cutoff)
         THEN 1 ELSE 0 END AS is_current_id,
    CASE WHEN r.current_id IS NOT NULL THEN 1 ELSE 0 END AS is_redirected
  FROM subj_keys AS k
  JOIN entity_identifiers AS i ON i.source_system = k.source_system AND i.source_identifier = k.source_identifier
  LEFT JOIN entity_redirects AS r ON r.superseded_id = COALESCE(i.person_id, i.org_id)
  WHERE i.valid_from IS NULL OR i.valid_from <= k.cutoff
),
subj_endpoint_raw AS (
  SELECT source_system, source_identifier,
    MIN(entity_id) AS entity_id,
    MIN(id_pub) AS id_pub,
    CASE WHEN MIN(CASE WHEN id_valid_from IS NULL THEN 0 ELSE 1 END) = 0
         THEN CAST(NULL AS DATE) ELSE MIN(id_valid_from) END AS id_valid_from,
    CASE WHEN MAX(CASE WHEN id_valid_through IS NULL THEN 1 ELSE 0 END) = 1
         THEN CAST(NULL AS DATE) ELSE MAX(id_valid_through) END AS id_valid_through,
    MAX(is_current_id) AS is_current_id,
    MAX(is_redirected) AS is_redirected
  FROM (
    SELECT source_system, source_identifier, entity_id, id_pub, id_valid_from, id_valid_through, is_current_id, is_redirected FROM subj_idx
    UNION ALL
    SELECT source_system, source_identifier, entity_id, id_pub, id_valid_from, id_valid_through, is_current_id, is_redirected FROM mention
  ) AS u
  GROUP BY source_system, source_identifier
),
subj_endpoint AS (
  SELECT s.source_system, s.source_identifier,
    MIN(s.entity_id) AS entity_id,
    MIN(CASE WHEN a.audience = 'publishable' AND s.id_pub = 1 THEN 1 ELSE 0 END) AS is_pub,
    CASE WHEN MIN(CASE WHEN s.id_valid_from IS NULL THEN 0 ELSE 1 END) = 0
         THEN CAST(NULL AS DATE) ELSE MIN(s.id_valid_from) END AS id_valid_from,
    CASE WHEN MAX(CASE WHEN s.id_valid_through IS NULL THEN 1 ELSE 0 END) = 1
         THEN CAST(NULL AS DATE) ELSE MAX(s.id_valid_through) END AS id_valid_through,
    MAX(s.is_current_id) AS is_current_id,
    MAX(s.is_redirected) AS is_redirected
  FROM subj_endpoint_raw AS s
  LEFT JOIN spine_audience AS a ON a.entity_id = s.entity_id
  GROUP BY s.source_system, s.source_identifier
),
-- E3 section 2, rule B: a committee naming itself as its connected organization carries no information, so once its
-- mention resolves (another committee named the same organization) that self-reference projects no edge.
-- Likewise, any historical edge whose endpoints collapse onto a single surviving entity through a 1-hop
-- entity_redirects target (except valid lobbies_for in_house self-filers) is omitted by redirect provenance,
-- while non-redirected active self-loops remain visible to guard:relationship-self-loop.
resolved AS (
  SELECT
    e.relationship_key,
    e.relationship_type,
    e.subject_kind,
    e.subject_system,
    e.subject_identifier,
    s.entity_id AS subject_entity_id,
    s.is_current_id AS subject_current_id,
    e.object_kind,
    e.object_system,
    e.object_identifier,
    e.object_entity_id,
    e.object_current_id,
    e.valid_from,
    e.valid_through,
    e.first_observed_on,
    e.last_observed_on,
    e.role_detail,
    e.validity_basis,
    e.evidence_locator,
    e.asserted_by,
    e.date_precision,
    -- Owner rule E5 (R12): a standing role whose source states no end (SEC Forms 3/4/5) stays current for ten
    -- years past its most recent filing on or before $as_of; closed role types (guards.CLOSED_ROLE_TYPES) are
    -- never assumed open, and expired endpoints (is_current_id = 0) never trigger assumed_open_rule.
    CASE WHEN e.asserted_by IN ('sec:forms345') AND e.relationship_type NOT IN ('former_insider_role_of')
              AND s.is_current_id = 1 AND e.object_current_id = 1
              AND e.valid_from <= CAST($as_of AS DATE)
              AND COALESCE(e.first_observed_on, e.valid_from) <= CAST($as_of AS DATE)
              AND COALESCE(e.last_observed_on, e.valid_through) >= CAST($as_of AS DATE) - INTERVAL '10 years'
         THEN 1 ELSE 0 END AS assumed_flag,
    CASE WHEN e.audience = 'publishable' AND s.is_pub = 1 AND e.object_pub = 1 THEN 1 ELSE 0 END AS ep_pub
  FROM subj_endpoint AS s
  JOIN obj_resolved AS e ON e.subject_system = s.source_system AND e.subject_identifier = s.source_identifier
  WHERE NOT (
    s.entity_id = e.object_entity_id
    AND NOT (
      e.relationship_type = 'lobbies_for'
      AND COALESCE(CAST(e.role_detail AS VARCHAR), '') = 'in_house'
    )
    AND (
      e.relationship_type = 'connected_organization'
      OR s.is_redirected = 1
      OR e.object_is_redirected = 1
    )
  )
    -- Fail closed on expired anchors when edge dates are missing/unknown or when the identifier started
    -- strictly after the historical edge ended; allow interval overlap or 1-hop merged redirect.
    AND (
      e.object_current_id = 1
      OR (
        e.valid_from IS NOT NULL
        AND COALESCE(e.date_precision, 'unknown') <> 'unknown'
        AND (e.object_id_valid_from IS NULL OR COALESCE(e.valid_through, CAST($as_of AS DATE)) >= e.object_id_valid_from)
        AND (e.object_id_valid_through IS NULL OR e.valid_from <= e.object_id_valid_through OR e.object_is_redirected = 1)
      )
    )
    AND (
      s.is_current_id = 1
      OR (
        e.valid_from IS NOT NULL
        AND COALESCE(e.date_precision, 'unknown') <> 'unknown'
        AND (s.id_valid_from IS NULL OR COALESCE(e.valid_through, CAST($as_of AS DATE)) >= s.id_valid_from)
        AND (s.id_valid_through IS NULL OR e.valid_from <= s.id_valid_through OR s.is_redirected = 1)
      )
    )
),
-- Projection-only committee_member deduplication: collapse current-endpoint org_mention and house_committee
-- assertions for the same (subject_entity_id, object_entity_id) onto one canonical current key preferring
-- house_committee; expired-endpoint assertions keep their expired object identifier so projected_relationships
-- never flips is_current in either direction across current vs. expired endpoints.
cm_canonical AS (
  SELECT
    subject_entity_id,
    object_entity_id,
    relationship_key,
    subject_system,
    subject_identifier,
    object_system,
    object_identifier
  FROM (
    SELECT
      subject_entity_id,
      object_entity_id,
      relationship_key,
      subject_system,
      subject_identifier,
      object_system,
      object_identifier,
      ROW_NUMBER() OVER (
        PARTITION BY subject_entity_id, object_entity_id
        ORDER BY CASE object_system WHEN 'house_committee' THEN 0 ELSE 1 END, relationship_key
      ) AS rn
    FROM (
      SELECT DISTINCT
        subject_entity_id,
        object_entity_id,
        relationship_key,
        subject_system,
        subject_identifier,
        object_system,
        object_identifier
      FROM resolved
      WHERE relationship_type = 'committee_member'
        AND subject_current_id = 1
        AND object_current_id = 1
    ) AS cm_keys
  ) AS ranked
  WHERE rn = 1
),
normalized AS (
  SELECT
    COALESCE(c.relationship_key, r.relationship_key) AS relationship_key,
    r.relationship_type,
    r.subject_kind,
    COALESCE(c.subject_system, r.subject_system) AS subject_system,
    COALESCE(c.subject_identifier, r.subject_identifier) AS subject_identifier,
    r.subject_entity_id,
    r.object_kind,
    COALESCE(c.object_system, r.object_system) AS object_system,
    COALESCE(c.object_identifier, r.object_identifier) AS object_identifier,
    r.object_entity_id,
    r.valid_from,
    r.valid_through,
    COALESCE(r.valid_through, DATE '9999-12-31') AS end_sort,
    r.first_observed_on,
    r.last_observed_on,
    r.role_detail,
    r.validity_basis,
    r.evidence_locator,
    r.asserted_by,
    r.date_precision,
    r.assumed_flag,
    r.ep_pub
  FROM resolved AS r
  LEFT JOIN cm_canonical AS c
    ON r.relationship_type = 'committee_member'
   AND r.subject_current_id = 1
   AND r.object_current_id = 1
   AND c.subject_entity_id = r.subject_entity_id
   AND c.object_entity_id = r.object_entity_id
),
ordered AS (
  SELECT
    *,
    MAX(end_sort) OVER (
      PARTITION BY relationship_key, asserted_by
      ORDER BY valid_from, end_sort, evidence_locator
      ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING
    ) AS prev_max_end
  FROM normalized
),
islands AS (
  SELECT
    *,
    SUM(
      CASE
        WHEN prev_max_end IS NULL
          OR date_precision = 'unknown'
          OR relationship_type IN ('testified_representing', 'appointed_to', 'enforcement_action_against')
          OR (prev_max_end < DATE '9999-12-31' AND valid_from > prev_max_end + INTERVAL '1 day')
        THEN 1
        ELSE 0
      END
    ) OVER (
      PARTITION BY relationship_key, asserted_by
      ORDER BY valid_from, end_sort, evidence_locator
      ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
    ) AS island_id
  FROM ordered
)
SELECT
  relationship_key,
  asserted_by,
  CAST(island_id AS BIGINT) AS episode_ordinal,
  CAST($as_of AS DATE) AS as_of,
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
  MIN(valid_from) AS valid_from,
  CASE WHEN MAX(end_sort) < DATE '9999-12-31' THEN MAX(valid_through) END AS valid_through,
  CASE
    WHEN (CASE WHEN MAX(date_precision) IS NULL THEN CAST(NULL AS VARCHAR)
               WHEN MIN(date_precision) = MAX(date_precision) THEN MAX(date_precision) ELSE 'mixed' END) = 'unknown'
      THEN 'unknown'
    -- An appointment lasts: it is open or ended like any other role. Only a hearing is a single day.
    WHEN relationship_type = 'testified_representing'
      THEN 'point_event'
    WHEN MAX(end_sort) = DATE '9999-12-31'
      THEN 'open_as_of'
    WHEN MAX(assumed_flag) = 1 AND MAX(valid_through) < CAST($as_of AS DATE)
      THEN 'assumed_open_rule'
    ELSE 'exact'
  END AS end_kind,
  CASE WHEN MAX(date_precision) IS NULL THEN CAST(NULL AS VARCHAR)
       WHEN MIN(date_precision) = MAX(date_precision) THEN MAX(date_precision) ELSE 'mixed' END AS date_precision,
  MIN(validity_basis) AS date_basis,
  COALESCE(
    MAX(CASE WHEN last_observed_on NOT IN (DATE '1753-01-01', DATE '1899-12-30', DATE '2099-12-31', DATE '9999-12-31')
              AND last_observed_on <= CAST($as_of AS DATE)
             THEN last_observed_on END),
    MAX(CASE WHEN first_observed_on NOT IN (DATE '1753-01-01', DATE '1899-12-30', DATE '2099-12-31', DATE '9999-12-31')
              AND first_observed_on <= CAST($as_of AS DATE)
             THEN first_observed_on END)
  ) AS observed_at,
  MIN(evidence_locator) AS evidence_locator,
  CASE WHEN MIN(ep_pub) = 1 THEN 'publishable' ELSE 'internal_evidence_only' END AS audience
FROM islands
GROUP BY
  relationship_key,
  asserted_by,
  island_id,
  relationship_type,
  subject_kind,
  subject_system,
  subject_identifier,
  subject_entity_id,
  object_kind,
  object_system,
  object_identifier,
  object_entity_id
