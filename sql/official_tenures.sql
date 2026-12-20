-- Load people, organizations and projected_relationships from one public release.
-- Endpoints and interval bounds are inclusive. Pass the same day twice for as-of.
CREATE OR REPLACE TEMP MACRO official_tenures(range_from, range_through) AS TABLE
WITH eligible AS (
  SELECT r.subject_entity_id AS person_id, r.object_entity_id, r.relationship_type,
         r.relationship_key, r.as_of AS release_date, r.conflict,
         unnest(string_split(r.episode_evidence, chr(30))) AS episode
  FROM projected_relationships r
  JOIN people p ON p.person_id = r.subject_entity_id AND p.audience = 'publishable'
  JOIN (
    SELECT 'person' AS kind, person_id AS id FROM people WHERE audience = 'publishable'
    UNION ALL
    SELECT 'organization', org_id FROM organizations WHERE audience = 'publishable'
  ) target ON target.kind = r.object_kind AND target.id = r.object_entity_id
  WHERE r.audience = 'publishable' AND r.subject_kind = 'person'
    AND p.primary_role IN ('legislator', 'executive_official', 'judge', 'non_article_iii_judge')
    AND r.subject_system <> 'sec_person'
    AND r.relationship_type IN ('committee_member', 'appointed_to', 'judge_of', 'appointed_by',
                                'testified_representing', 'former_official_of', 'director_of', 'officer_of')
), unpacked AS (
  SELECT * EXCLUDE (episode), string_split(episode, chr(31)) AS parts FROM eligible
), episodes AS (
  SELECT * EXCLUDE (parts), CAST(parts[1] AS DATE) AS valid_from,
         CAST(nullif(parts[2], '') AS DATE) AS valid_through, parts[3] AS date_precision,
         parts[4] AS validity_basis, parts[5] AS asserted_by, parts[6] AS evidence_locator
  FROM unpacked
)
SELECT * FROM episodes
-- For dates known only to a year or month, require the query to cover
-- the complete possible start or end period before asserting an overlap.
WHERE date_precision IN ('year', 'month', 'exact_day', 'congress')
  -- Older releases called some hearing dates 'year' even when the only
  -- evidence was a Congress number. Never match those proxies to a range.
  AND (relationship_type <> 'testified_representing' OR date_precision = 'exact_day')
  AND range_from <= range_through
  -- A prior position is reported on filings. Only the first and last
  -- observations are retained. Neither supports service between filings.
  AND (relationship_type <> 'former_official_of'
       OR (range_from <= date_trunc('year', valid_from)
           AND range_through >= make_date(year(valid_from), 12, 31))
       OR (range_from <= date_trunc('year', valid_through)
           AND range_through >= make_date(year(valid_through), 12, 31)))
  -- Membership reported only at Congress level supports the full term
  -- query. It supplies no evidence for a particular day inside the term.
  AND (date_precision <> 'congress'
       OR (range_from <= valid_from AND range_through >= valid_through))
  AND (CASE date_precision
         WHEN 'year' THEN make_date(year(valid_from), 12, 31)
         WHEN 'month' THEN last_day(valid_from)
         ELSE valid_from END) <= range_through
  -- A confirmation date records an event. It alone cannot extend a tenure through today.
  AND (CASE WHEN relationship_type = 'appointed_to' THEN valid_from
            WHEN date_precision = 'year' THEN date_trunc('year', coalesce(valid_through, release_date))
            WHEN date_precision = 'month' THEN date_trunc('month', coalesce(valid_through, release_date))
            ELSE coalesce(valid_through, release_date) END) >= range_from;
