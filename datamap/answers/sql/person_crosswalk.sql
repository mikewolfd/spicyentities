-- Person crosswalk: each person with the identifiers current at $as_of (both validity bounds) projected from the identifier index.
WITH current_ids AS (
  SELECT person_id, source_system, source_identifier
  FROM entity_identifiers
  WHERE entity_kind = 'person'
    AND (valid_from IS NULL OR valid_from <= CAST($as_of AS DATE))
    AND (valid_through IS NULL OR valid_through >= CAST($as_of AS DATE))
),
projected AS (
  SELECT
    person_id,
    MIN(CASE WHEN source_system = 'bioguide' THEN source_identifier END) AS bioguide_id,
    MIN(CASE WHEN source_system = 'fjc' THEN source_identifier END) AS fjc_nid,
    MIN(CASE WHEN source_system = 'fec_candidate' THEN source_identifier END) AS fec_candidate_id,
    MIN(CASE WHEN source_system = 'nppes' THEN source_identifier END) AS npi,
    COUNT(source_identifier) AS identifier_count
  FROM current_ids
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
  CAST($as_of AS DATE) AS as_of,
  p.canonical_name,
  p.primary_role,
  p.birth_year,
  p.status,
  p.audience,
  x.bioguide_id,
  x.fjc_nid,
  x.fec_candidate_id,
  x.npi,
  COALESCE(x.identifier_count, CAST(0 AS BIGINT)) AS identifier_count,
  COALESCE(ac.affiliation_count, CAST(0 AS BIGINT)) AS affiliation_count
FROM people AS p
LEFT JOIN projected AS x ON x.person_id = p.person_id
LEFT JOIN affil_counts AS ac ON ac.person_id = p.person_id
