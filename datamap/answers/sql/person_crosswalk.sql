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
    MIN(CASE WHEN source_system = 'courtlistener_person' THEN source_identifier END) AS courtlistener_person_id,
    MIN(CASE WHEN source_system = 'scdb_justice' THEN source_identifier END) AS scdb_justice_id,
    MIN(CASE WHEN source_system = 'fec_candidate' THEN source_identifier END) AS fec_candidate_id,
    MIN(CASE WHEN source_system = 'nppes' THEN source_identifier END) AS npi,
    MIN(CASE WHEN source_system = 'icpsr' THEN source_identifier END) AS icpsr_id,
    COUNT(source_identifier) AS identifier_count
  FROM current_ids
  GROUP BY person_id
),
-- Standing relationships to organizations, the person resolved through a current identifier (distinct keys).
-- The person-endpoint systems of the relationship vocabulary are listed literally (a filter, not a hash
-- table over the edges; tests pin the list to guards.RELATIONSHIP_TYPES), so the only hash join builds on
-- the identifiers while the edges stream past.
person_edges AS (
  SELECT relationship_key, subject_system AS source_system, subject_identifier AS source_identifier
  FROM entity_relationships
  WHERE object_kind = 'organization' AND subject_system IN ('bioguide', 'courtlistener_person', 'ct_witness_appearance', 'fec_candidate', 'fjc', 'lda_lobbyist', 'sec_person', 'senate_nomination')
  UNION ALL
  SELECT relationship_key, object_system, object_identifier
  FROM entity_relationships
  WHERE subject_kind = 'organization' AND object_system IN ('bioguide', 'courtlistener_person', 'ct_witness_appearance', 'fec_candidate', 'fjc', 'lda_lobbyist', 'sec_person', 'senate_nomination')
),
affil AS (
  SELECT DISTINCT c.person_id, e.relationship_key
  FROM current_ids AS c
  JOIN person_edges AS e ON e.source_system = c.source_system AND e.source_identifier = c.source_identifier
),
affil_counts AS (
  SELECT person_id, COUNT(relationship_key) AS affiliation_count
  FROM affil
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
  COALESCE(ac.affiliation_count, CAST(0 AS BIGINT)) AS affiliation_count,
  x.icpsr_id
FROM people AS p
LEFT JOIN projected AS x ON x.person_id = p.person_id
LEFT JOIN affil_counts AS ac ON ac.person_id = p.person_id
