-- Public comment totals per Regulations.gov docket, including mass-campaign duplicate_comments sums.
WITH totals AS (
  SELECT
    c.docket_id,
    MIN(c.agency_code) AS agency_code,
    COUNT(*) AS comments_posted,
    COUNT(*) + SUM(GREATEST(COALESCE(c.duplicate_comments, 1) - 1, 0)) AS comments_received,
    SUM(GREATEST(COALESCE(c.duplicate_comments, 1) - 1, 0)) AS campaign_comments,
    MIN(CAST(c.posted_date AS DATE)) AS first_posted,
    MAX(CAST(c.posted_date AS DATE)) AS last_posted
  FROM regulations_comments AS c
  WHERE c.docket_id IS NOT NULL
  GROUP BY c.docket_id
),
docket_rulemakings AS (
  SELECT
    named.docket_id,
    MIN(named.proceeding_id) AS rulemaking_id,
    MIN(named.agency_organization_id) AS agency_organization_id
  FROM (
    SELECT UNNEST(r.docket_ids) AS docket_id, r.proceeding_id, r.agency_organization_id
    FROM rulemakings AS r
  ) AS named
  WHERE named.docket_id IS NOT NULL
  GROUP BY named.docket_id
),
docket_org_keys AS (
  SELECT
    c.docket_id,
    m.entity_id
  FROM entity_matches AS m
  JOIN regulations_comments AS c
    ON m.source_key = c.comment_id
  WHERE m.source_system = 'regulations_gov_comment'
    AND m.entity_kind = 'organization'
    AND c.docket_id IS NOT NULL
    AND m.entity_id IS NOT NULL
  GROUP BY c.docket_id, m.entity_id
),
org_counts AS (
  SELECT
    docket_id,
    COUNT(entity_id) AS organizations_commenting
  FROM docket_org_keys
  GROUP BY docket_id
)
SELECT
  t.docket_id,
  r.rulemaking_id,
  t.agency_code,
  r.agency_organization_id,
  t.comments_posted,
  t.comments_received,
  t.campaign_comments,
  COALESCE(o.organizations_commenting, 0) AS organizations_commenting,
  t.first_posted,
  t.last_posted
FROM totals AS t
LEFT JOIN docket_rulemakings AS r ON r.docket_id = t.docket_id
LEFT JOIN org_counts AS o ON o.docket_id = t.docket_id
ORDER BY t.docket_id
