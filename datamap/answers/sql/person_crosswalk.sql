-- Person crosswalk: each person with the identifiers current at $as_of (both validity bounds) projected from the identifier index.
-- Publishable people project only publishable identifiers so internal-only witness revision holds or
-- internal SEC reporting IDs never leak into public person_crosswalk exports.
WITH current_ids AS (
  SELECT i.person_id, i.source_system, i.source_identifier
  FROM entity_identifiers AS i
  JOIN people AS p ON p.person_id = i.person_id
  WHERE i.entity_kind = 'person'
    AND (i.valid_from IS NULL OR i.valid_from <= CAST($as_of AS DATE))
    AND (i.valid_through IS NULL OR i.valid_through >= CAST($as_of AS DATE))
    AND (p.audience <> 'publishable' OR i.audience = 'publishable')
),
projected AS (
  SELECT
    person_id,
    MIN(CASE WHEN source_system = 'bioguide' THEN source_identifier END) AS bioguide_id,
    MIN(CASE WHEN source_system = 'fjc' THEN source_identifier END) AS fjc_nid,
    MIN(CASE WHEN source_system = 'courtlistener_person' THEN source_identifier END) AS courtlistener_person_id,
    MIN(CASE WHEN source_system = 'scdb_justice' THEN source_identifier END) AS scdb_justice_id,
    MIN(CASE WHEN source_system = 'fec_candidate' THEN source_identifier END) AS fec_candidate_id,
    MIN(CASE WHEN source_system = 'nppes' THEN source_identifier END) AS npi,
    MIN(CASE WHEN source_system = 'icpsr' THEN source_identifier END) AS icpsr_id,
    COUNT(source_identifier) AS identifier_count
  FROM current_ids
  GROUP BY person_id
),
extended_projected AS (
  SELECT
    person_id,
    MIN(CASE WHEN source_system = 'ct_witness_appearance' THEN source_identifier END) AS ct_witness_appearance_key,
    MIN(CASE WHEN source_system = 'lda_lobbyist' THEN source_identifier END) AS lda_lobbyist_id,
    MIN(CASE WHEN source_system = 'sec_person' THEN source_identifier END) AS sec_person_cik,
    MIN(CASE WHEN source_system = 'ocd_person' THEN source_identifier END) AS ocd_person_id,
    MIN(CASE WHEN source_system = 'wikidata' THEN source_identifier END) AS wikidata_id,
    MIN(CASE WHEN source_system = 'senate_nomination' THEN source_identifier END) AS senate_nomination_id,
    MIN(CASE WHEN source_system = 'opm_plum_appointee' THEN source_identifier END) AS opm_plum_appointee_id
  FROM current_ids
  WHERE source_system IN (
    'ct_witness_appearance',
    'lda_lobbyist',
    'sec_person',
    'ocd_person',
    'wikidata',
    'senate_nomination',
    'opm_plum_appointee'
  )
  GROUP BY person_id
),
fec_multi AS (
  SELECT
    person_id,
    array_sort(array_distinct(array_agg(source_identifier))) AS fec_candidate_ids
  FROM current_ids
  WHERE source_system = 'fec_candidate'
  GROUP BY person_id
),
icpsr_multi AS (
  SELECT
    person_id,
    array_sort(array_distinct(array_agg(source_identifier))) AS icpsr_ids
  FROM current_ids
  WHERE source_system = 'icpsr'
  GROUP BY person_id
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
affil_counts AS (
  SELECT person_id, COUNT(relationship_key) AS affiliation_count
  FROM (SELECT DISTINCT person_id, relationship_key FROM links) AS unique_links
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
  x.courtlistener_person_id,
  x.scdb_justice_id,
  x.fec_candidate_id,
  x.npi,
  COALESCE(x.identifier_count, CAST(0 AS BIGINT)) AS identifier_count,
  CASE WHEN snapshot.first_day IS NULL OR
            (snapshot.first_day = CAST($as_of AS DATE) AND snapshot.last_day = CAST($as_of AS DATE))
       THEN COALESCE(ac.affiliation_count, CAST(0 AS BIGINT)) END AS affiliation_count,
  x.icpsr_id,
  fm.fec_candidate_ids,
  COALESCE(array_length(fm.fec_candidate_ids) > 1, FALSE) AS has_multiple_fec_candidates,
  im.icpsr_ids,
  ex.ct_witness_appearance_key,
  ex.lda_lobbyist_id,
  ex.sec_person_cik,
  ex.ocd_person_id,
  ex.wikidata_id,
  ex.senate_nomination_id,
  ex.opm_plum_appointee_id
FROM people AS p
CROSS JOIN snapshot
LEFT JOIN projected AS x ON x.person_id = p.person_id
LEFT JOIN extended_projected AS ex ON ex.person_id = p.person_id
LEFT JOIN fec_multi AS fm ON fm.person_id = p.person_id
LEFT JOIN icpsr_multi AS im ON im.person_id = p.person_id
LEFT JOIN affil_counts AS ac ON ac.person_id = p.person_id
