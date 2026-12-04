-- Cross-stack organization crosswalk mapping org_id across UEI, EIN, SEC CIK, FEC Committee, LDA, and Agency Code.
WITH id_counts AS (
  SELECT
    org_id,
    COUNT(source_identifier) AS identifier_count
  FROM entity_identifiers
  WHERE entity_kind = 'organization' AND org_id IS NOT NULL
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
  o.canonical_name,
  o.org_kind,
  o.parent_org_id,
  o.agency_code,
  o.uei,
  o.ein,
  o.sec_cik,
  o.fec_committee_id,
  o.lda_registrant_id,
  o.lda_client_id,
  o.state,
  o.country,
  COALESCE(ic.identifier_count, CAST(0 AS BIGINT)) AS identifier_count,
  COALESCE(pc.affiliated_person_count, CAST(0 AS BIGINT)) AS affiliated_person_count
FROM organizations AS o
LEFT JOIN id_counts AS ic ON ic.org_id = o.org_id
LEFT JOIN people_counts AS pc ON pc.org_id = o.org_id
