-- Organization crosswalk: each organization with its current identifiers at $as_of projected from the identifier index.
-- Split into narrow per-org aggregates over sparse system groups so 10M-22M organization builds (including
-- Tier-2 state charters) never allocate 29 mostly-NULL Utf8View accumulators per organization in DataFusion.
-- Publishable organizations project only publishable identifiers so internal-only IDs never leak to public exports.
WITH current_ids AS (
  SELECT i.org_id, i.source_system, i.source_identifier
  FROM entity_identifiers AS i
  JOIN organizations AS o ON o.org_id = i.org_id
  WHERE i.entity_kind = 'organization'
    AND (i.valid_from IS NULL OR i.valid_from <= CAST($as_of AS DATE))
    AND (i.valid_through IS NULL OR i.valid_through >= CAST($as_of AS DATE))
    AND (o.audience <> 'publishable' OR i.audience = 'publishable')
),
base_projected AS (
  SELECT
    org_id,
    MIN(CASE WHEN source_system = 'sam' THEN source_identifier END) AS uei,
    COUNT(source_identifier) AS identifier_count
  FROM current_ids
  GROUP BY org_id
),
charter_projected AS (
  SELECT
    org_id,
    MIN(source_identifier) AS state_charter_id
  FROM current_ids
  WHERE source_system = 'state_charter'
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
federal_projected AS (
  SELECT
    org_id,
    MIN(CASE WHEN source_system = 'federal_agencies' THEN source_identifier END) AS agency_id,
    MIN(CASE WHEN source_system = 'regulations_gov_agency' THEN source_identifier END) AS agency_code,
    MIN(CASE WHEN source_system = 'ein' THEN source_identifier END) AS ein,
    MIN(CASE WHEN source_system = 'sec' THEN source_identifier END) AS sec_cik,
    MIN(CASE WHEN source_system = 'lda_registrant' THEN source_identifier END) AS lda_registrant_id,
    MIN(CASE WHEN source_system = 'lda_client' THEN source_identifier END) AS lda_client_id
  FROM current_ids
  WHERE source_system IN (
    'federal_agencies',
    'regulations_gov_agency',
    'ein',
    'sec',
    'lda_registrant',
    'lda_client'
  )
  GROUP BY org_id
),
markets_projected AS (
  SELECT
    org_id,
    MIN(CASE WHEN source_system = 'lei' THEN source_identifier END) AS lei,
    MIN(CASE WHEN source_system = 'gleif_ra_entity' THEN source_identifier END) AS gleif_ra_entity,
    MIN(CASE WHEN source_system = 'sec_crd' THEN source_identifier END) AS sec_crd,
    MIN(CASE WHEN source_system = 'sec_adv_file' THEN source_identifier END) AS sec_adv_file,
    MIN(CASE WHEN source_system = 'bic' THEN source_identifier END) AS bic,
    MIN(CASE WHEN source_system = 'mic' THEN source_identifier END) AS mic,
    MIN(CASE WHEN source_system = 'fdic_cert' THEN source_identifier END) AS fdic_cert
  FROM current_ids
  WHERE source_system IN (
    'lei',
    'gleif_ra_entity',
    'sec_crd',
    'sec_adv_file',
    'bic',
    'mic',
    'fdic_cert'
  )
  GROUP BY org_id
),
health_edu_projected AS (
  SELECT
    org_id,
    MIN(CASE WHEN source_system = 'cms_pac_id' THEN source_identifier END) AS cms_pac_id,
    MIN(CASE WHEN source_system = 'cms_ccn' THEN source_identifier END) AS cms_ccn,
    MIN(CASE WHEN source_system = 'npi' THEN source_identifier END) AS org_npi,
    MIN(CASE WHEN source_system = 'ipeds_unitid' THEN source_identifier END) AS ipeds_unitid,
    MIN(CASE WHEN source_system = 'opeid' THEN source_identifier END) AS opeid,
    MIN(CASE WHEN source_system = 'ror' THEN source_identifier END) AS ror_id
  FROM current_ids
  WHERE source_system IN (
    'cms_pac_id',
    'cms_ccn',
    'npi',
    'ipeds_unitid',
    'opeid',
    'ror'
  )
  GROUP BY org_id
),
civic_env_projected AS (
  SELECT
    org_id,
    MIN(CASE WHEN source_system = 'fcc_frn' THEN source_identifier END) AS fcc_frn,
    MIN(CASE WHEN source_system = 'dotgov_domain' THEN source_identifier END) AS dotgov_domain,
    MIN(CASE WHEN source_system = 'ofac_uid' THEN source_identifier END) AS ofac_uid,
    MIN(CASE WHEN source_system = 'fara_reg' THEN source_identifier END) AS fara_reg,
    MIN(CASE WHEN source_system = 'ocd_organization' THEN source_identifier END) AS ocd_organization_id,
    MIN(CASE WHEN source_system = 'epa_tri_facility' THEN source_identifier END) AS epa_tri_facility_id,
    MIN(CASE WHEN source_system = 'epa_frs' THEN source_identifier END) AS epa_frs_id
  FROM current_ids
  WHERE source_system IN (
    'fcc_frn',
    'dotgov_domain',
    'ofac_uid',
    'fara_reg',
    'ocd_organization',
    'epa_tri_facility',
    'epa_frs'
  )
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
  rg.regulations_gov_agency_codes,
  ch.state_charter_id,
  ce.fcc_frn,
  mk.lei,
  he.cms_pac_id,
  mk.gleif_ra_entity,
  he.cms_ccn,
  mk.sec_crd,
  mk.sec_adv_file,
  he.org_npi,
  mk.bic,
  ce.dotgov_domain,
  ce.ofac_uid,
  he.ipeds_unitid,
  he.opeid,
  ce.fara_reg,
  he.ror_id,
  mk.fdic_cert,
  ce.ocd_organization_id,
  ce.epa_tri_facility_id,
  ce.epa_frs_id,
  mk.mic
FROM organizations AS o
CROSS JOIN snapshot
LEFT JOIN base_projected AS x ON x.org_id = o.org_id
LEFT JOIN charter_projected AS ch ON ch.org_id = o.org_id
LEFT JOIN fec_projected AS f ON f.org_id = o.org_id
LEFT JOIN federal_projected AS r ON r.org_id = o.org_id
LEFT JOIN markets_projected AS mk ON mk.org_id = o.org_id
LEFT JOIN health_edu_projected AS he ON he.org_id = o.org_id
LEFT JOIN civic_env_projected AS ce ON ce.org_id = o.org_id
LEFT JOIN reg_gov_multi AS rg ON rg.org_id = o.org_id
LEFT JOIN people_counts AS pc ON pc.org_id = o.org_id
