-- Organization crosswalk: each organization with the identifiers current at $as_of (both validity bounds) projected from the identifier index.
WITH current_ids AS (
  SELECT org_id, source_system, source_identifier
  FROM entity_identifiers
  WHERE entity_kind = 'organization'
    AND (valid_from IS NULL OR valid_from <= CAST($as_of AS DATE))
    AND (valid_through IS NULL OR valid_through >= CAST($as_of AS DATE))
),
projected AS (
  SELECT
    org_id,
    MIN(CASE WHEN source_system = 'federal_agencies' THEN source_identifier END) AS agency_id,
    MIN(CASE WHEN source_system = 'regulations_gov_agency' THEN source_identifier END) AS agency_code,
    MIN(CASE WHEN source_system = 'sam' THEN source_identifier END) AS uei,
    MIN(CASE WHEN source_system = 'ein' THEN source_identifier END) AS ein,
    MIN(CASE WHEN source_system = 'sec' THEN source_identifier END) AS sec_cik,
    MIN(CASE WHEN source_system = 'fec_committee' THEN source_identifier END) AS fec_committee_id,
    MIN(CASE WHEN source_system = 'lda_registrant' THEN source_identifier END) AS lda_registrant_id,
    MIN(CASE WHEN source_system = 'lda_client' THEN source_identifier END) AS lda_client_id,
    COUNT(source_identifier) AS identifier_count
  FROM current_ids
  GROUP BY org_id
),
distinct_org_people AS (
  SELECT
    org_id,
    person_id
  FROM person_organization_affiliations
  GROUP BY org_id, person_id
),
people_counts AS (
  SELECT
    org_id,
    COUNT(person_id) AS affiliated_person_count
  FROM distinct_org_people
  GROUP BY org_id
)
SELECT
  o.org_id,
  CAST($as_of AS DATE) AS as_of,
  o.canonical_name,
  o.org_kind,
  o.parent_org_id,
  o.status,
  o.audience,
  x.agency_id,
  x.agency_code,
  x.uei,
  x.ein,
  x.sec_cik,
  x.fec_committee_id,
  x.lda_registrant_id,
  x.lda_client_id,
  o.state,
  o.country,
  COALESCE(x.identifier_count, CAST(0 AS BIGINT)) AS identifier_count,
  COALESCE(pc.affiliated_person_count, CAST(0 AS BIGINT)) AS affiliated_person_count
FROM organizations AS o
LEFT JOIN projected AS x ON x.org_id = o.org_id
LEFT JOIN people_counts AS pc ON pc.org_id = o.org_id
