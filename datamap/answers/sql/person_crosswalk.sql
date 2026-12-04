-- Cross-stack person identifier crosswalk mapping person_id across Bioguide, FJC, FEC candidate, and CMS NPI.
WITH id_counts AS (
  SELECT
    person_id,
    COUNT(source_identifier) AS identifier_count
  FROM entity_identifiers
  WHERE entity_kind = 'person' AND person_id IS NOT NULL
  GROUP BY person_id
),
affil_counts AS (
  SELECT
    person_id,
    COUNT(org_id) AS affiliation_count
  FROM person_organization_affiliations
  GROUP BY person_id
)
SELECT
  p.person_id,
  p.canonical_name,
  p.primary_role,
  p.birth_year,
  p.bioguide_id,
  p.fjc_nid,
  p.fec_candidate_id,
  p.npi,
  COALESCE(ic.identifier_count, CAST(0 AS BIGINT)) AS identifier_count,
  COALESCE(ac.affiliation_count, CAST(0 AS BIGINT)) AS affiliation_count
FROM people AS p
LEFT JOIN id_counts AS ic ON ic.person_id = p.person_id
LEFT JOIN affil_counts AS ac ON ac.person_id = p.person_id
