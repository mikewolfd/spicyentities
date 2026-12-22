-- Load people, organizations, relationship_episodes and projected_relationships from one public release.
-- Endpoints and interval bounds are inclusive. Pass the same day twice for as-of.
CREATE OR REPLACE TEMP MACRO official_tenures(range_from, range_through) AS TABLE
WITH episodes AS (
  SELECT e.subject_entity_id AS person_id, e.object_entity_id, e.relationship_type,
         e.relationship_key, e.as_of AS release_date, r.conflict,
         e.valid_from, e.valid_through, e.date_precision,
         e.date_basis AS validity_basis, e.asserted_by, e.evidence_locator
  FROM relationship_episodes e
  JOIN projected_relationships r ON r.relationship_key = e.relationship_key
  JOIN people p ON p.person_id = e.subject_entity_id AND p.audience = 'publishable'
  JOIN (
    SELECT 'person' AS kind, person_id AS id FROM people WHERE audience = 'publishable'
    UNION ALL
    SELECT 'organization', org_id FROM organizations WHERE audience = 'publishable'
  ) target ON target.kind = e.object_kind AND target.id = e.object_entity_id
  WHERE e.audience = 'publishable' AND r.audience = 'publishable' AND e.subject_kind = 'person'
    AND p.primary_role IN ('legislator', 'executive_official', 'judge', 'non_article_iii_judge')
    AND e.subject_system <> 'sec_person'
    AND e.relationship_type IN ('committee_member', 'appointed_to', 'judge_of', 'appointed_by',
                                'testified_representing', 'former_official_of', 'director_of', 'officer_of')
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
  -- Membership reported only at Congress level supports queries covering the
  -- whole episode or at least one complete odd-year two-year Congress term
  -- [Jan 3 of odd Y, Jan 2 of Y+2] contained inside the episode. It supplies
  -- no evidence for a single day or partial Congress inside the term.
  AND (date_precision <> 'congress'
       OR (range_from <= valid_from AND range_through >= valid_through)
       OR (
         valid_through IS NOT NULL
         AND make_date(
           CASE
             WHEN year(greatest(range_from, valid_from)) % 2 = 1
              AND greatest(range_from, valid_from) <= make_date(year(greatest(range_from, valid_from)), 1, 3)
               THEN year(greatest(range_from, valid_from))
             WHEN year(greatest(range_from, valid_from)) % 2 = 1
               THEN year(greatest(range_from, valid_from)) + 2
             ELSE year(greatest(range_from, valid_from)) + 1
           END + 2, 1, 2
         ) <= least(range_through, valid_through)
       ))
  AND (CASE date_precision
         WHEN 'year' THEN make_date(year(valid_from), 12, 31)
         WHEN 'month' THEN last_day(valid_from)
         ELSE valid_from END) <= range_through
  -- A confirmation date records an event. It alone cannot extend a tenure through today.
  AND (CASE WHEN relationship_type = 'appointed_to' THEN valid_from
            WHEN date_precision = 'year' THEN date_trunc('year', coalesce(valid_through, release_date))
            WHEN date_precision = 'month' THEN date_trunc('month', coalesce(valid_through, release_date))
            ELSE coalesce(valid_through, release_date) END) >= range_from;
