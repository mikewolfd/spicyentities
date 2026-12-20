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
-- People joined to the organization by a standing relationship, both ends through current identifiers.
person_ids AS (
  SELECT person_id, source_system, source_identifier
  FROM entity_identifiers
  WHERE entity_kind = 'person'
    AND source_system IN ('bioguide', 'courtlistener_person', 'ct_witness_appearance', 'fec_candidate', 'fjc', 'lda_lobbyist', 'sec_person', 'senate_nomination')
    AND (valid_from IS NULL OR valid_from <= CAST($as_of AS DATE))
    AND (valid_through IS NULL OR valid_through >= CAST($as_of AS DATE))
),
-- Person/organization edges as (person side, organization side). Endpoint systems are listed literally
-- (filters, not hash tables over the edges; tests pin the lists to guards.RELATIONSHIP_TYPES).
-- Semi-join the organization side against landed org identifiers BEFORE joining person_ids so unlanded
-- latent LDA registrant/client edges (~743K rows) are pruned immediately and never enter a large hash aggregate.
pair_edges AS (
  SELECT subject_system AS p_system, subject_identifier AS p_identifier,
    object_system AS o_system, object_identifier AS o_identifier
  FROM entity_relationships
  WHERE subject_system IN ('bioguide', 'courtlistener_person', 'ct_witness_appearance', 'fec_candidate', 'fjc', 'lda_lobbyist', 'sec_person', 'senate_nomination')
    AND object_system IN ('courtlistener_court', 'fdic_cert', 'fec_committee', 'federal_agencies', 'fjc_court_label', 'house_committee', 'ipeds_system', 'ipeds_unitid', 'lda_client', 'lda_registrant', 'ror', 'sam', 'sec')
  UNION ALL
  SELECT object_system, object_identifier, subject_system, subject_identifier
  FROM entity_relationships
  WHERE object_system IN ('bioguide', 'courtlistener_person', 'ct_witness_appearance', 'fec_candidate', 'fjc', 'lda_lobbyist', 'sec_person', 'senate_nomination')
    AND subject_system IN ('courtlistener_court', 'fdic_cert', 'fec_committee', 'federal_agencies', 'fjc_court_label', 'house_committee', 'ipeds_system', 'ipeds_unitid', 'lda_client', 'lda_registrant', 'ror', 'sam', 'sec')
),
pair_org_keys AS (
  SELECT DISTINCT o_system, o_identifier
  FROM pair_edges
),
landed_pair_orgs AS (
  SELECT c.org_id, c.source_system, c.source_identifier
  FROM pair_org_keys AS k
  JOIN current_ids AS c ON c.source_system = k.o_system AND c.source_identifier = k.o_identifier
  WHERE c.source_system IN ('courtlistener_court', 'fdic_cert', 'fec_committee', 'federal_agencies', 'fjc_court_label', 'house_committee', 'ipeds_system', 'ipeds_unitid', 'lda_client', 'lda_registrant', 'ror', 'sam', 'sec')
),
org_pairs AS (
  SELECT DISTINCT o.org_id, e.p_system, e.p_identifier
  FROM landed_pair_orgs AS o
  JOIN pair_edges AS e ON e.o_system = o.source_system AND e.o_identifier = o.source_identifier
),
distinct_org_people AS (
  SELECT DISTINCT op.org_id, p.person_id
  FROM org_pairs AS op
  JOIN person_ids AS p ON p.source_system = op.p_system AND p.source_identifier = op.p_identifier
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
  COALESCE(pc.affiliated_person_count, CAST(0 AS BIGINT)) AS affiliated_person_count
FROM organizations AS o
LEFT JOIN base_projected AS x ON x.org_id = o.org_id
LEFT JOIN fec_projected AS f ON f.org_id = o.org_id
LEFT JOIN rare_projected AS r ON r.org_id = o.org_id
LEFT JOIN people_counts AS pc ON pc.org_id = o.org_id
