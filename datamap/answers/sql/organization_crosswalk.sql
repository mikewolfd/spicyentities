-- Organization crosswalk: each organization with the identifiers current at $as_of (both validity bounds) projected from the identifier index.
-- Split into narrow per-org aggregates so the 914K-row base projection carries only (org_id, uei, identifier_count)
-- instead of 8 mostly-NULL Utf8View accumulators across every organization; fec_committee (~90K rows) and the 6
-- rarer projected systems (~16K rows) aggregate and hash-join separately while organizations streams past.
WITH current_ids AS (
  SELECT org_id, source_system, source_identifier
  FROM entity_identifiers
  WHERE entity_kind = 'organization'
    AND (valid_from IS NULL OR valid_from <= CAST($as_of AS DATE))
    AND (valid_through IS NULL OR valid_through >= CAST($as_of AS DATE))
),
base_projected AS (
  SELECT
    org_id,
    MIN(CASE WHEN source_system = 'sam' THEN source_identifier END) AS uei,
    COUNT(source_identifier) AS identifier_count
  FROM current_ids
  GROUP BY org_id
),
fec_projected AS (
  SELECT
    org_id,
    MIN(source_identifier) AS fec_committee_id
  FROM current_ids
  WHERE source_system = 'fec_committee'
  GROUP BY org_id
),
rare_projected AS (
  SELECT
    org_id,
    MIN(CASE WHEN source_system = 'federal_agencies' THEN source_identifier END) AS agency_id,
    MIN(CASE WHEN source_system = 'regulations_gov_agency' THEN source_identifier END) AS agency_code,
    MIN(CASE WHEN source_system = 'ein' THEN source_identifier END) AS ein,
    MIN(CASE WHEN source_system = 'sec' THEN source_identifier END) AS sec_cik,
    MIN(CASE WHEN source_system = 'lda_registrant' THEN source_identifier END) AS lda_registrant_id,
    MIN(CASE WHEN source_system = 'lda_client' THEN source_identifier END) AS lda_client_id
  FROM current_ids
  WHERE source_system = 'federal_agencies'
     OR source_system = 'regulations_gov_agency'
     OR source_system = 'ein'
     OR source_system = 'sec'
     OR source_system = 'lda_registrant'
     OR source_system = 'lda_client'
  GROUP BY org_id
),
reg_gov_multi AS (
  SELECT
    org_id,
    array_sort(array_distinct(array_agg(source_identifier))) AS regulations_gov_agency_codes
  FROM current_ids
  WHERE source_system = 'regulations_gov_agency'
  GROUP BY org_id
),
-- Use only release-matched public relationships, including resolved mentions.
-- A different identifier date cannot stand in for a historical relationship snapshot.
snapshot AS (
  SELECT MIN(as_of) AS first_day, MAX(as_of) AS last_day FROM projected_relationships
),
links AS (
  SELECT CASE WHEN subject_kind = 'person' THEN subject_entity_id ELSE object_entity_id END AS person_id,
         CASE WHEN subject_kind = 'organization' THEN subject_entity_id ELSE object_entity_id END AS org_id,
         relationship_key
  FROM projected_relationships
  WHERE audience = 'publishable' AND as_of = CAST($as_of AS DATE)
    AND ((subject_kind = 'person' AND object_kind = 'organization')
      OR (subject_kind = 'organization' AND object_kind = 'person'))
),
people_counts AS (
  SELECT org_id, COUNT(person_id) AS affiliated_person_count
  FROM (SELECT DISTINCT org_id, person_id FROM links) AS unique_links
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
  r.agency_id,
  r.agency_code,
  x.uei,
  r.ein,
  r.sec_cik,
  f.fec_committee_id,
  r.lda_registrant_id,
  r.lda_client_id,
  o.state,
  o.country,
  COALESCE(x.identifier_count, CAST(0 AS BIGINT)) AS identifier_count,
  CASE WHEN snapshot.first_day IS NULL OR
            (snapshot.first_day = CAST($as_of AS DATE) AND snapshot.last_day = CAST($as_of AS DATE))
       THEN COALESCE(pc.affiliated_person_count, CAST(0 AS BIGINT)) END AS affiliated_person_count,
  rg.regulations_gov_agency_codes
FROM organizations AS o
CROSS JOIN snapshot
LEFT JOIN base_projected AS x ON x.org_id = o.org_id
LEFT JOIN fec_projected AS f ON f.org_id = o.org_id
LEFT JOIN rare_projected AS r ON r.org_id = o.org_id
LEFT JOIN reg_gov_multi AS rg ON rg.org_id = o.org_id
LEFT JOIN people_counts AS pc ON pc.org_id = o.org_id
