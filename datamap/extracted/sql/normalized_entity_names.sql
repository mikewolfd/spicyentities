-- Deterministic entity name, honorific, and corporate suffix normalization across all 11 L1 publisher registries.
WITH raw_entities AS (
  SELECT
    'bioguide' AS source_system,
    bioguide_id AS source_key,
    'person' AS entity_kind,
    full_name AS raw_name,
    LOWER(NULLIF(TRIM(REGEXP_REPLACE(COALESCE(honorific_prefix, ''), '[^A-Za-z]', '', 'g')), '')) AS stated_honorific,
    source_sha256
  FROM bioguide_members_ref
  UNION ALL
  SELECT
    'fjc' AS source_system,
    fjc_nid AS source_key,
    'person' AS entity_kind,
    full_name AS raw_name,
    CAST('hon' AS VARCHAR) AS stated_honorific,
    source_sha256
  FROM fjc_judges_ref
  UNION ALL
  SELECT
    'fec_candidate' AS source_system,
    candidate_id AS source_key,
    'person' AS entity_kind,
    candidate_name AS raw_name,
    CAST(NULL AS VARCHAR) AS stated_honorific,
    source_sha256
  FROM fec_candidates_ref
  UNION ALL
  SELECT
    'nppes' AS source_system,
    npi AS source_key,
    CASE WHEN entity_type_code = '1' THEN 'person' ELSE 'organization' END AS entity_kind,
    provider_name AS raw_name,
    CASE
      WHEN entity_type_code = '1' AND credential_text IS NOT NULL AND REGEXP_LIKE(UPPER(credential_text), 'MD|DO|PHD')
      THEN 'dr'
      ELSE NULL
    END AS stated_honorific,
    source_sha256
  FROM nppes_providers_ref
  UNION ALL
  SELECT
    'federal_agencies' AS source_system,
    agency_id AS source_key,
    'organization' AS entity_kind,
    canonical_name AS raw_name,
    CAST(NULL AS VARCHAR) AS stated_honorific,
    source_sha256
  FROM federal_agencies
  UNION ALL
  SELECT
    'sam' AS source_system,
    uei AS source_key,
    'organization' AS entity_kind,
    legal_business_name AS raw_name,
    CAST(NULL AS VARCHAR) AS stated_honorific,
    source_sha256
  FROM sam_entities_ref
  UNION ALL
  SELECT
    'sec' AS source_system,
    cik AS source_key,
    'organization' AS entity_kind,
    company_name AS raw_name,
    CAST(NULL AS VARCHAR) AS stated_honorific,
    source_sha256
  FROM sec_issuers_ref
  UNION ALL
  SELECT
    'irs_eo' AS source_system,
    ein AS source_key,
    'organization' AS entity_kind,
    organization_name AS raw_name,
    CAST(NULL AS VARCHAR) AS stated_honorific,
    source_sha256
  FROM irs_exempt_organizations_ref
  UNION ALL
  SELECT
    'fec_committee' AS source_system,
    committee_id AS source_key,
    'organization' AS entity_kind,
    committee_name AS raw_name,
    CAST(NULL AS VARCHAR) AS stated_honorific,
    source_sha256
  FROM fec_committees_ref
  UNION ALL
  SELECT
    'lda_registrant' AS source_system,
    registrant_id AS source_key,
    'organization' AS entity_kind,
    registrant_name AS raw_name,
    CAST(NULL AS VARCHAR) AS stated_honorific,
    source_sha256
  FROM lda_registrants_ref
  UNION ALL
  SELECT
    'lda_client' AS source_system,
    client_id AS source_key,
    'organization' AS entity_kind,
    client_name AS raw_name,
    CAST(NULL AS VARCHAR) AS stated_honorific,
    source_sha256
  FROM lda_clients_ref
),
cleaned AS (
  SELECT
    source_system,
    source_key,
    entity_kind,
    raw_name,
    stated_honorific,
    source_sha256,
    TRIM(REGEXP_REPLACE(LOWER(REPLACE(raw_name, '&', ' and ')), '[^a-z0-9]+', ' ', 'g')) AS folded_tokens
  FROM raw_entities
)
SELECT
  source_system,
  source_key,
  entity_kind,
  raw_name,
  TRIM(
    REGEXP_REPLACE(
      CASE
        WHEN entity_kind = 'organization' THEN REGEXP_REPLACE(
          folded_tokens,
          '(^the )|( (incorporated|inc|corporation|corp|company|co|llc|llp|ltd|pac)$)',
          '',
          'g'
        )
        ELSE REGEXP_REPLACE(
          folded_tokens,
          '^(the )?(honorable|hon|dr|rep|sen|mr|ms|mrs) ',
          '',
          'g'
        )
      END,
      '\s+',
      ' ',
      'g'
    )
  ) AS normalized_name,
  CASE
    WHEN entity_kind = 'organization' AND REGEXP_LIKE(folded_tokens, ' (incorporated|inc)$') THEN 'inc'
    WHEN entity_kind = 'organization' AND REGEXP_LIKE(folded_tokens, ' (corporation|corp)$') THEN 'corp'
    WHEN entity_kind = 'organization' AND REGEXP_LIKE(folded_tokens, ' (company|co)$') THEN 'co'
    WHEN entity_kind = 'organization' AND REGEXP_LIKE(folded_tokens, ' llc$') THEN 'llc'
    WHEN entity_kind = 'organization' AND REGEXP_LIKE(folded_tokens, ' llp$') THEN 'llp'
    WHEN entity_kind = 'organization' AND REGEXP_LIKE(folded_tokens, ' pac$') THEN 'pac'
    ELSE NULL
  END AS legal_suffix,
  COALESCE(
    stated_honorific,
    CASE
      WHEN entity_kind = 'person' AND REGEXP_LIKE(folded_tokens, '^(the )?(honorable|hon) ') THEN 'hon'
      WHEN entity_kind = 'person' AND REGEXP_LIKE(folded_tokens, '^dr ') THEN 'dr'
      WHEN entity_kind = 'person' AND REGEXP_LIKE(folded_tokens, '^rep ') THEN 'rep'
      WHEN entity_kind = 'person' AND REGEXP_LIKE(folded_tokens, '^sen ') THEN 'sen'
      ELSE NULL
    END
  ) AS honorific,
  'entity-name-norm-v1' AS rule_version,
  source_sha256
FROM cleaned
