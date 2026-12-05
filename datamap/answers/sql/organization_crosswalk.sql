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
-- People joined to the organization by a standing relationship, both ends through current identifiers.
person_ids AS (
  SELECT person_id, source_system, source_identifier
  FROM entity_identifiers
  WHERE entity_kind = 'person'
    AND (valid_from IS NULL OR valid_from <= CAST($as_of AS DATE))
    AND (valid_through IS NULL OR valid_through >= CAST($as_of AS DATE))
),
-- Person/organization edges as (person side, organization side). Endpoint systems are listed literally
-- (filters, not hash tables over the edges; tests pin the lists to guards.RELATIONSHIP_TYPES). An edge
-- first meets the person identifiers, which few edges match, then the organization identifiers.
pair_edges AS (
  SELECT subject_system AS p_system, subject_identifier AS p_identifier,
    object_system AS o_system, object_identifier AS o_identifier
  FROM entity_relationships
  WHERE subject_system IN ('bioguide', 'fec_candidate', 'lda_lobbyist', 'sec_person')
    AND object_system IN ('fec_committee', 'lda_client', 'lda_registrant', 'sam', 'sec')
  UNION ALL
  SELECT object_system, object_identifier, subject_system, subject_identifier
  FROM entity_relationships
  WHERE object_system IN ('bioguide', 'fec_candidate', 'lda_lobbyist', 'sec_person')
    AND subject_system IN ('fec_committee', 'lda_client', 'lda_registrant', 'sam', 'sec')
),
person_pairs AS (
  SELECT p.person_id, e.o_system, e.o_identifier
  FROM person_ids AS p
  JOIN pair_edges AS e ON e.p_system = p.source_system AND e.p_identifier = p.source_identifier
),
distinct_org_people AS (
  SELECT DISTINCT c.org_id, pp.person_id
  FROM person_pairs AS pp
  JOIN current_ids AS c ON c.source_system = pp.o_system AND c.source_identifier = pp.o_identifier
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
