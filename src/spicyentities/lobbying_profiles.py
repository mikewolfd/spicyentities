"""Reconcile retained LDA client and registrant profiles to organizations (ss-eych).

What goes in: a scoped list of lobbying profiles (here, the profiles whose names regulatory comments
use), every pinned version of the Senate LDA client and registrant tables, the pinned filings, and one
lock-verified SpicyEntities release. What happens: every profile gets exactly one decision, built from
its own source records. What comes out: decisions, candidate groups, links (proposed, held, rejected),
proposed judgements (without writer-assigned `judgement_id` or `created_at`), and pre-landing review
candidates (pairing real source identifiers under `landing._Lander.queue`'s sort order and `queue_id`
recipe, without writer-assigned `source_sha256`, `disposition`, or `ruling`). Nothing here issues an
ID, writes the ledger or lands a row; one later integration writer does that (AGENTS.md, Identity
contract).

The rules, each with the decision it comes from:

- Profile IDs are scoped to their source: `lda_client` and `lda_registrant` are separate `multiple`
  schemes (ADJUDICATION A, D8). A client ID names one registrant-client pair, so a firm and its
  clients never share an identity; "registrant lobbies for client" stays a relationship.
- A profile cannot issue an organization: an entity needs a once_per_entity anchor (UEI, FEC
  committee, CIK, FDIC cert). Client or registrant profiles alone, however many agree, stay unassigned.
- Grouping evidence (D8) is the publisher's own statement: a client the registrant marked as itself
  (`client_self_select`) under the same normalized name is proposed as one organization (E2, a
  publisher pairing its own IDs). A differing name is held: the filer may be a parent or affiliate.
  The flag is missing on about half of all client records (older ones): a missing flag is unstated,
  not "no", and a same-named pair without it is held. A registrant can also be an individual lobbyist:
  one named as one of its own lobbyists is held as a possible person, never proposed as an organization.
- A name, even with a state, is never accepted on its own (D9: single-source name and location
  matching is not approved). Profiles sharing a normalized name form a candidate group; an existing
  organization with the same name is a review lead, strongest when it is the only one and the state
  agrees. EIN never merges (it corroborates a name lead, or is a lead of its own).
- A prior current negative judgement rejects the link it names. Open prior review-queue holds
  (`disposition = 'held'`) stay attached to the profile with their rulings, separated from already-closed
  queue rulings. A profile missing from the retained source version is held until the bundle is
  refreshed, because the release holds no claim for it — and any self-filed pair with an unretained
  side is also held (`held_source_version`), never proposed.
- A rename keeps its decision: the decision ID is derived from the source system and ID, never the name.
  Amendments add filing evidence and never a second profile.

`python -m spicyentities.lobbying_profiles reconcile --inputs <inputs.json> --out <dir>` (run with the
project's uv). The run is deterministic: the same inputs give byte-identical CSV exports.
"""

from __future__ import annotations

import argparse
import fnmatch
import json
import re
from collections.abc import Mapping, Sequence
from datetime import date
from pathlib import Path
from typing import Any
from urllib.parse import unquote, urlsplit

from spicyentities.acquisitions.manifest import sha256_file
from spicyentities.guards import (
    CONTRIBUTION_TABLE_PATTERNS,
    CURRENT_STATUSES,
    DISCLOSURE_TABLE_PATTERNS,
    EXCLUDED_HOUSE_COLLISION_IDS,
    EXCLUDED_LDA_REGISTRANT_IDS,
    FEC_FILER_KINDS,
    SELF_FILER_EVIDENCE_GRADE,
    once_per_entity_systems,
    system_multiplicity,
    system_pattern,
    validate_lobbying_link_grade,
)
from spicyentities.names import NAME_RULE, normalize_name, normalized_sql

RULE = "lda-profile-reconcile@1"
SELF_FILER_METHOD = "lda-self-filer@1"
ACTOR = "reconciler:ss-eych"
SYSTEMS = ("lda_client", "lda_registrant")
CLIENT_PROPOSAL_OUTCOMES = ("assigned", "proposed", "ambiguous", "held", "missing")
DISCREPANCY_KINDS = ("wrong_affiliate_geography", "duplicate_split_id", "legal_form_state_mismatch")
PROPOSAL_OUTPUTS = ("proposal_outcomes", "client_outcomes", "discrepancies")
_LEGAL_SUFFIX_MAP = (
    ("incorporated", "inc"), ("inc", "inc"),
    ("corporation", "corp"), ("corp", "corp"),
    ("company", "co"), ("co", "co"),
    ("limited", "ltd"), ("ltd", "ltd"),
    ("llc", "llc"), ("llp", "llp"), ("lp", "lp"), ("plc", "plc"),
)
_FOREIGN_COUNTRY_TOKENS: tuple[tuple[str, tuple[str, ...]], ...] = (
    ("BR", ("brasil", "brazil")),
    ("ES", ("espana", "spain", "madrid")),
    ("MX", ("mexico",)),
    ("CA", ("canada",)),
    ("GB", ("uk", "united kingdom", "britain")),
    ("DE", ("deutschland", "germany")),
    ("FR", ("france",)),
    ("JP", ("japan",)),
)
# A shared name cannot identify a filer, a PAC's sponsor, or the institution
# behind a reporting trust or a provisional school unit. Hold the lead.
SEPARATE_KINDS = (*FEC_FILER_KINDS, "pac", "sec_reporting_trust", "school_unit_provisional")
EXACT_LABEL_KINDS = ("canonical", "dba", "alias", "short")
LOOSE_SUFFIX = "(incorporated|inc|corporation|corp|company|co|llc|llp|ltd|lp|plc)"
ISSUANCE_BLOCK = ("lda_client and lda_registrant are multiple schemes: no once_per_entity anchor "
                  "(UEI, FEC committee, CIK, FDIC cert) is in evidence, so no organization ID can be issued")
CATALOG_TABLES: Mapping[str, str] = {
    "in_claims": "source/bundle-identifier-claims",
    "in_identifiers": "linked/entity-identifiers",
    "in_organizations": "linked/organizations",
    "in_labels": "linked/entity-labels",
    "in_judgements": "linked/entity-judgements",
    "in_review_queue": "linked/review-queue",
    "in_relationships": "linked/entity-relationships",
}
OUTPUTS = ("decisions", "groups", "links", "profile_names", "proposed_judgements", "review_candidates")
# Columns of linked/review-queue (_seed_data.py) that only the integration writer can supply at landing time:
# source_sha256 is the pinned bundle file digest in /original/originals; disposition and ruling come from
# rulings.rule_queue() once the owner registers class rulings for lda-profile-* categories in rulings.py.
REVIEW_CANDIDATE_WRITER_COLUMNS = ("source_sha256", "disposition", "ruling")
# Extra candidate-provenance columns carried on lp_review_candidates beyond linked/review-queue.
REVIEW_CANDIDATE_EXTRA_COLUMNS = ("link_id", "link_kind", "target_org_id", "prior_judgement_id")
ALLOWED_LDA_TABLES: Mapping[str, str] = {
    "clients": "lobbying_clients",
    "registrants": "lobbying_registrants",
    "filings": "lobbying_filings",
}


def can_anchor(system: str, *, scoped_corporate_anchor: bool = False) -> bool:
    """Only a once_per_entity scheme can key an organization unconditionally.

    Under the Ratified ADJUDICATION D8 Amendment (2026-12-23):
    - ``lda_client`` stays ``multiplicity='multiple'`` and ALWAYS returns ``False`` under normal config.
    - ``lda_registrant`` stays ``multiplicity='multiple'`` and returns ``False`` for raw unscoped calls;
      pass ``scoped_corporate_anchor=True`` (and enforce ``can_anchor_lda_registrant(...)``) for
      admitted non-colliding Senate-era corporate registrants only.
    """
    if not isinstance(scoped_corporate_anchor, bool):
        raise TypeError(
            f"scoped_corporate_anchor must be a bool, got {type(scoped_corporate_anchor).__name__}"
        )
    if system == "lda_registrant" and scoped_corporate_anchor:
        return True
    return system_multiplicity(system) == "once_per_entity"


def can_anchor_lda_registrant(
    registrant_id: str | None,
    *,
    name: str | None,
    house_registrant_id: str | None = None,
    house_collision_count: int = 1,
    is_named_as_own_lobbyist: bool = False,
    distinct_lobbyist_count: int = 0,
    corroborated_external_match: bool = False,
) -> bool:
    """Ratified ADJUDICATION D8 Amendment (2026-12-23) 5-condition fail-closed gate for Senate-era
    corporate ``lda_registrant`` anchoring.

    Returns ``True`` iff all admission conditions pass:
      (a) non-colliding static + dynamic House-era ID check (excludes all 8 ``EXCLUDED_LDA_REGISTRANT_IDS``
          and all 4 ``EXCLUDED_HOUSE_COLLISION_IDS`` from ``ss-cx8b``);
      (b) non-blank legal name and valid ``lda-registrant-id`` RefSpec grammar;
      (c) not a solo-lobbyist individual (neither named as own lobbyist nor natural-person heuristic);
      (d) positive corporate/institutional evidence (corporate suffix OR ``>= 2`` distinct lobbyists OR
          non-LDA external corroboration).
    """
    from spicyentities.connectors.lda import (
        CORPORATE_SUFFIX_REGEX,
        LDA_REGISTRANT_ID_PATTERN,
        NATURAL_PERSON_COMMA_EXCLUSION_REGEX,
        NATURAL_PERSON_HONORIFIC_EXCLUSION_REGEX,
        NATURAL_PERSON_HONORIFIC_REGEX,
        NATURAL_PERSON_LAST_FIRST_REGEX,
        NATURAL_PERSON_STRICT_PREFIX_REGEX,
        NATURAL_PERSON_TRAILING_ESQ_REGEX,
        NATURAL_PERSON_US_STATE_TAIL_REGEX,
        STRICT_LEGAL_ENTITY_REGEX,
    )

    if not isinstance(is_named_as_own_lobbyist, bool):
        raise TypeError(
            f"is_named_as_own_lobbyist must be a bool, got {type(is_named_as_own_lobbyist).__name__}"
        )
    if not isinstance(corroborated_external_match, bool):
        raise TypeError(
            f"corroborated_external_match must be a bool, got {type(corroborated_external_match).__name__}"
        )
    if isinstance(house_collision_count, bool) or not isinstance(house_collision_count, int):
        raise TypeError(
            f"house_collision_count must be an int, got {type(house_collision_count).__name__}"
        )
    if isinstance(distinct_lobbyist_count, bool) or not isinstance(distinct_lobbyist_count, int):
        raise TypeError(
            f"distinct_lobbyist_count must be an int, got {type(distinct_lobbyist_count).__name__}"
        )
    if not isinstance(registrant_id, str):
        return False
    rid = registrant_id.strip()
    if not rid or rid != registrant_id:
        return False
    pattern = system_pattern("lda_registrant") or LDA_REGISTRANT_ID_PATTERN
    if not re.fullmatch(pattern, rid):
        return False
    if rid in EXCLUDED_LDA_REGISTRANT_IDS:
        return False
    if house_collision_count < 1 or house_collision_count > 1:
        return False
    if distinct_lobbyist_count < 0:
        return False
    if house_registrant_id is not None:
        if not isinstance(house_registrant_id, str):
            return False
        hid = house_registrant_id.strip()
        if hid and hid in EXCLUDED_HOUSE_COLLISION_IDS:
            return False
    if not isinstance(name, str) or not name.strip():
        return False
    clean_name = name.strip()
    norm_name = normalize_name(clean_name)
    if not norm_name:
        return False
    if is_named_as_own_lobbyist:
        return False

    bare_norm = normalize_name(re.sub(r"\([^)]*\)", " ", clean_name))
    has_corp_suffix = bool(re.search(CORPORATE_SUFFIX_REGEX, norm_name))
    has_bare_corp_suffix = bool(re.search(CORPORATE_SUFFIX_REGEX, bare_norm))
    has_strict_legal = bool(re.search(STRICT_LEGAL_ENTITY_REGEX, bare_norm))

    is_natural_person = (
        (
            (
                bool(re.search(NATURAL_PERSON_STRICT_PREFIX_REGEX, clean_name))
                or bool(re.search(NATURAL_PERSON_TRAILING_ESQ_REGEX, clean_name))
            )
            and not has_strict_legal
        )
        or (
            bool(re.search(NATURAL_PERSON_HONORIFIC_REGEX, clean_name))
            and not has_bare_corp_suffix
            and not bool(re.search(NATURAL_PERSON_HONORIFIC_EXCLUSION_REGEX, clean_name))
        )
        or (
            not has_corp_suffix
            and bool(re.search(NATURAL_PERSON_LAST_FIRST_REGEX, clean_name))
            and not bool(re.search(NATURAL_PERSON_COMMA_EXCLUSION_REGEX, clean_name))
            and not bool(re.search(NATURAL_PERSON_US_STATE_TAIL_REGEX.replace("(?i)", ""), clean_name, re.IGNORECASE))
        )
    )
    if is_natural_person:
        return False

    return bool(has_corp_suffix or distinct_lobbyist_count >= 2 or corroborated_external_match)


def loose_sql(expr: str) -> str:
    """The shared name rule after `&` -> and, a leading `the` and one trailing legal suffix dropped.

    Lead retrieval only: a loose match is always held. `pac` is deliberately not a suffix here (the
    datamap's `entity-name-norm-v1` drops it), because a PAC and its sponsor are different entities.
    """
    key = normalized_sql(f"replace({expr}, '&', ' and ')")
    return f"trim(regexp_replace(regexp_replace({key}, '^the ', ''), ' {LOOSE_SUFFIX}$', ''))"


def _id(prefix: str, *parts: str) -> str:
    return f"'{prefix}-' || substr(sha256(concat_ws('|', '{RULE}', {', '.join(parts)})), 1, 16)"


def _tokens(expr: str) -> str:
    return f"list_sort(string_split({expr}, ' '))"


def _quoted(values: Sequence[str]) -> str:
    return ", ".join(f"'{v}'" for v in values)


def _sql_str(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def _steps(as_of: str) -> list[str]:
    key, loose = normalized_sql, loose_sql
    current = f"(valid_from IS NULL OR valid_from <= DATE '{as_of}') AND (valid_through IS NULL OR valid_through >= DATE '{as_of}')"
    posted = "CAST(dt_posted AS DATE)"
    stamp = "strftime(dt_posted, '%Y%m%d%H%M%S')"
    return [
        # Every profile of every pinned source version, one row per (profile, version).
        f"""CREATE OR REPLACE TEMP TABLE lp_versions AS
SELECT 'lda_client' AS source_system, client_id AS source_identifier, version, version_rank, retained,
  NULLIF(TRIM(name), '') AS name, NULLIF(TRIM(state), '') AS state, registrant_id, registrant_client_number,
  client_self_select AS self_select, client_government_entity AS government_entity,
  effective_date, captured_at, 'spicy-regs:lobbying_clients@sha256:' || file_sha256 || '#'
    || json_object('client_id', client_id)::VARCHAR AS locator
FROM in_clients
UNION ALL
SELECT 'lda_registrant', registrant_id, version, version_rank, retained, NULLIF(TRIM(name), ''),
  NULLIF(TRIM(state), ''), NULL, NULL, NULL, NULL, NULL, captured_at,
  'spicy-regs:lobbying_registrants@sha256:' || file_sha256 || '#' || json_object('registrant_id', registrant_id)::VARCHAR
FROM in_registrants""",
        # One row per profile across versions; the latest version names it.
        f"""CREATE OR REPLACE TEMP TABLE lp_all AS
SELECT *, {key('current_name')} AS name_key, {loose('current_name')} AS loose_key FROM (
  SELECT source_system, source_identifier, bool_or(retained) AS in_retained, bool_or(NOT retained) AS in_later,
    arg_max(name, version_rank) AS current_name, arg_max(name, version_rank) FILTER (WHERE retained) AS retained_name,
    arg_max(state, version_rank) FILTER (WHERE state IS NOT NULL) AS state,
    arg_max(registrant_id, version_rank) AS registrant_id,
    arg_max(registrant_client_number, version_rank) AS registrant_client_number,
    bool_or(self_select) AS self_select, bool_or(government_entity) AS government_entity,
    min(effective_date) AS effective_date, min(captured_at) AS first_captured_at,
    list(DISTINCT version ORDER BY version) AS versions,
    list(DISTINCT locator ORDER BY locator) AS source_locators
  FROM lp_versions GROUP BY source_system, source_identifier)""",
        f"""CREATE OR REPLACE TEMP TABLE lp_scope AS
SELECT DISTINCT 'lda_' || channel AS source_system, ref AS source_identifier FROM in_scope
WHERE channel IN ('client', 'registrant')""",
        f"""CREATE OR REPLACE TEMP TABLE lp_profiles AS
SELECT s.source_system, s.source_identifier, {_id('lpd', 's.source_system', 's.source_identifier')} AS decision_id,
  a.* EXCLUDE (source_system, source_identifier), a.source_identifier IS NOT NULL AS in_any_version,
  {_id('lpg', 'a.name_key')} AS candidate_key
FROM lp_scope AS s LEFT JOIN lp_all AS a USING (source_system, source_identifier)""",
        # Name history: the profile tables at each version, and the name each filing carried.
        f"""CREATE OR REPLACE TEMP TABLE lp_profile_names AS
WITH seen AS (
  SELECT source_system, source_identifier, name, 'profile@' || version AS seen_in, NULL::DATE AS first_posted,
    NULL::DATE AS last_posted, 0 AS filings FROM lp_versions
  UNION ALL
  SELECT 'lda_client', client_id, NULLIF(TRIM(client_name), ''), 'filings', min({posted}), max({posted}), count(*)
  FROM in_filings GROUP BY 1, 2, 3
  UNION ALL
  SELECT 'lda_registrant', registrant_id, NULLIF(TRIM(registrant_name), ''), 'filings', min({posted}), max({posted}), count(*)
  FROM in_filings GROUP BY 1, 2, 3)
SELECT p.decision_id, p.source_system, p.source_identifier, {key('s.name')} AS name_key, min(s.name) AS name,
  {key('s.name')} = p.name_key AS is_current, min(s.first_posted) AS first_posted, max(s.last_posted) AS last_posted,
  CAST(sum(s.filings) AS BIGINT) AS filings, list(DISTINCT s.seen_in ORDER BY s.seen_in) AS seen_in
FROM lp_profiles AS p JOIN seen AS s USING (source_system, source_identifier)
WHERE {key('s.name')} <> ''
GROUP BY p.decision_id, p.source_system, p.source_identifier, {key('s.name')}, p.name_key""",
        # Filing evidence per profile: registrant, client, filing and dates kept together. No amounts are read.
        f"""CREATE OR REPLACE TEMP TABLE lp_filing_evidence AS
WITH f AS (SELECT filing_uuid, registrant_id, client_id, filing_year, {posted} AS posted, termination_date,
    {stamp} || filing_uuid AS seq, COALESCE(filing_type_display ILIKE '%amendment%', FALSE) AS amendment,
    COALESCE(filing_type_display ILIKE 'registration%', FALSE) AS registration FROM in_filings),
side AS (SELECT 'lda_client' AS source_system, client_id AS source_identifier, registrant_id AS counterparty, * FROM f
         UNION ALL SELECT 'lda_registrant', registrant_id, client_id, * FROM f)
SELECT source_system, source_identifier, count(*) AS filings, count(*) FILTER (WHERE amendment) AS amendments,
  count(*) FILTER (WHERE registration AND NOT amendment) AS registrations,
  count(DISTINCT counterparty) AS counterparties, min(filing_year) AS first_filing_year,
  max(filing_year) AS last_filing_year, min(posted) AS first_posted, max(posted) AS last_posted,
  max(termination_date) AS last_termination_date, arg_min(filing_uuid, seq) AS first_filing_uuid,
  arg_max(filing_uuid, seq) AS last_filing_uuid
FROM side GROUP BY source_system, source_identifier""",
        # The release's own dated registrant -> client edges (rl-extract): reused, not re-derived.
        """CREATE OR REPLACE TEMP TABLE lp_edges AS
WITH e AS (SELECT * FROM in_relationships WHERE relationship_type = 'lobbies_for'
           AND subject_system = 'lda_registrant' AND object_system = 'lda_client'),
side AS (SELECT object_system AS source_system, object_identifier AS source_identifier, * FROM e
         UNION ALL SELECT subject_system, subject_identifier, * FROM e)
SELECT source_system, source_identifier, count(*) AS edges, min(valid_from) AS edge_valid_from,
  max(valid_through) AS edge_valid_through, bool_or(COALESCE(role_detail = 'in_house', FALSE)) AS edge_in_house,
  min(relationship_id) AS first_relationship_id
FROM side GROUP BY source_system, source_identifier""",
        f"""CREATE OR REPLACE TEMP TABLE lp_catalog AS
WITH claims AS (SELECT source_system, source_identifier, min(claim_id) AS claim_id, count(*) AS claims,
    min(claim_source) AS claim_source, min(upstream_status) AS claim_status, min(source_sha256) AS claim_source_sha256
  FROM in_claims WHERE entity_kind = 'organization' AND source_system IN ({_quoted(SYSTEMS)}) GROUP BY 1, 2),
owners AS (SELECT source_system, source_identifier, min(org_id) AS owner_org_id, count(DISTINCT org_id) AS owners
  FROM in_identifiers WHERE entity_kind = 'organization' AND source_system IN ({_quoted(SYSTEMS)}) AND {current}
  GROUP BY 1, 2),
holds AS (SELECT source_system, source_identifier,
    list(DISTINCT category ORDER BY category) FILTER (WHERE disposition = 'held') AS prior_hold_categories,
    list(DISTINCT queue_id ORDER BY queue_id) FILTER (WHERE disposition = 'held') AS prior_hold_queue_ids,
    list(DISTINCT ruling ORDER BY ruling) FILTER (WHERE disposition = 'held' AND ruling IS NOT NULL) AS prior_hold_rulings,
    list(DISTINCT ruling ORDER BY ruling) FILTER (WHERE disposition = 'closed' AND ruling IS NOT NULL) AS prior_closed_rulings
  FROM (SELECT left_source_system AS source_system, left_source_identifier AS source_identifier,
          category, queue_id, disposition, ruling FROM in_review_queue
        UNION ALL SELECT right_source_system, right_source_identifier,
          category, queue_id, disposition, ruling FROM in_review_queue)
  WHERE source_system IN ({_quoted(SYSTEMS)}) GROUP BY 1, 2)
SELECT p.source_system, p.source_identifier, c.claim_id, COALESCE(c.claims, 0) AS claims, c.claim_source,
  c.claim_status, c.claim_source_sha256, o.owner_org_id, COALESCE(o.owners, 0) AS owners,
  COALESCE(h.prior_hold_categories, []) AS prior_hold_categories,
  COALESCE(h.prior_hold_queue_ids, []) AS prior_hold_queue_ids,
  COALESCE(h.prior_hold_rulings, []) AS prior_hold_rulings,
  COALESCE(h.prior_closed_rulings, []) AS prior_closed_rulings
FROM lp_profiles AS p LEFT JOIN claims AS c USING (source_system, source_identifier)
LEFT JOIN owners AS o USING (source_system, source_identifier)
LEFT JOIN holds AS h USING (source_system, source_identifier)""",
        # Current negatives, both directions, between any two source identifiers of organizations.
        """CREATE OR REPLACE TEMP TABLE lp_negatives AS
WITH n AS (SELECT * FROM in_judgements WHERE entity_kind = 'organization' AND judgement = 'negative' AND retracted_at IS NULL)
SELECT left_source_system AS a_system, left_source_identifier AS a_id, right_source_system AS b_system,
  right_source_identifier AS b_id, judgement_id FROM n
UNION ALL SELECT right_source_system, right_source_identifier, left_source_system, left_source_identifier, judgement_id FROM n""",
        # Existing organizations reachable by a label, exactly or loosely.
        f"""CREATE OR REPLACE TEMP TABLE lp_org_labels AS
SELECT l.entity_id AS org_id, l.label, l.label_kind, {key('l.label')} AS name_key, {loose('l.label')} AS loose_key,
  {current.replace('valid_', 'l.valid_')} AS label_current
FROM in_labels AS l WHERE l.entity_kind = 'organization'""",
        f"""CREATE OR REPLACE TEMP TABLE lp_org_hits AS
WITH hit AS (
  SELECT p.decision_id, x.org_id, x.label, CASE
      WHEN x.name_key = p.name_key AND x.label_current AND x.label_kind IN ({_quoted(EXACT_LABEL_KINDS)}) THEN 1
      WHEN x.name_key = p.name_key THEN 2 ELSE 3 END AS basis_rank
  FROM lp_profiles AS p JOIN lp_org_labels AS x ON x.loose_key = p.loose_key
  WHERE p.loose_key <> '')
SELECT decision_id, org_id, min(basis_rank) AS basis_rank, arg_min(label, basis_rank || label) AS matched_label
FROM hit GROUP BY decision_id, org_id""",
        # EINs the comment comparison tied to the profile's name group (Form 990), and who holds them.
        f"""CREATE OR REPLACE TEMP TABLE lp_profile_eins AS
SELECT DISTINCT p.decision_id, t.ein FROM lp_profiles AS p
JOIN in_scope AS s ON 'lda_' || s.channel = p.source_system AND s.ref = p.source_identifier
JOIN in_tax_refs AS t USING (key_hash)""",
        f"""CREATE OR REPLACE TEMP TABLE lp_ein_owners AS
SELECT DISTINCT e.decision_id, e.ein, i.org_id FROM lp_profile_eins AS e
JOIN in_identifiers AS i ON i.source_system = 'ein' AND i.source_identifier = e.ein
  AND i.entity_kind = 'organization' AND {current.replace('valid_', 'i.valid_')}""",
        f"""CREATE OR REPLACE TEMP TABLE lp_org_primary AS
SELECT org_id,
  arg_min(source_system,
    CASE WHEN COALESCE(is_primary, FALSE) THEN '0' ELSE '1' END
    || CASE WHEN {current} THEN '0' ELSE '1' END
    || CASE WHEN source_system = 'ein' THEN '1' ELSE '0' END
    || source_system || '|' || source_identifier) AS anchor_system,
  arg_min(source_identifier,
    CASE WHEN COALESCE(is_primary, FALSE) THEN '0' ELSE '1' END
    || CASE WHEN {current} THEN '0' ELSE '1' END
    || CASE WHEN source_system = 'ein' THEN '1' ELSE '0' END
    || source_system || '|' || source_identifier) AS anchor_identifier
FROM in_identifiers WHERE entity_kind = 'organization' AND org_id IS NOT NULL GROUP BY org_id""",
        f"""CREATE OR REPLACE TEMP TABLE lp_person_registrants AS
SELECT DISTINCT a.source_identifier AS registrant_id FROM lp_all AS a
JOIN in_relationships AS r ON r.relationship_type = 'lobbyist_at' AND r.subject_system = 'lda_lobbyist'
  AND r.object_system = 'lda_registrant' AND r.object_identifier = a.source_identifier
JOIN in_identifiers AS i ON i.source_system = r.subject_system AND i.source_identifier = r.subject_identifier
JOIN in_labels AS l ON l.entity_id = i.person_id AND l.entity_kind = 'person'
WHERE a.source_system = 'lda_registrant' AND a.name_key <> ''
  AND {_tokens('a.name_key')} = {_tokens(key('l.label'))}""",
        _links_sql(),
        _decisions_sql(),
        _groups_sql(),
        _proposals_sql(),
        _review_sql(),
    ]


def _links_sql() -> str:
    key_equal = "c.name_key = r.name_key AND c.name_key <> ''"
    return f"""CREATE OR REPLACE TEMP TABLE lp_links AS
WITH org_leads AS (
  SELECT decision_id, org_id, basis_rank, matched_label, FALSE AS bridge_only FROM lp_org_hits
  UNION ALL
  SELECT p.decision_id, b.org_id, 4, NULL, TRUE FROM in_bridge_leads AS b
  JOIN lp_profiles AS p ON p.source_system = 'lda_' || b.channel AND p.source_identifier = b.ref
  UNION ALL
  SELECT decision_id, org_id, 5, NULL, TRUE FROM lp_ein_owners),
org_one AS (SELECT decision_id, org_id, min(basis_rank) AS basis_rank, max(matched_label) AS matched_label
            FROM org_leads GROUP BY decision_id, org_id),
org AS (
  SELECT p.decision_id, p.source_system, p.source_identifier, p.state AS profile_state, l.org_id, l.basis_rank,
    l.matched_label, o.canonical_name, o.org_kind, o.state AS org_state, o.status, o.audience,
    a.anchor_system, a.anchor_identifier,
    o.org_id IS NOT NULL AND o.status IN ({_quoted(CURRENT_STATUSES)}) AS org_current,
    COALESCE(o.org_kind IN ({_quoted(SEPARATE_KINDS)}), FALSE) AS separate_kind,
    EXISTS (SELECT 1 FROM lp_ein_owners AS e WHERE e.decision_id = p.decision_id AND e.org_id = l.org_id) AS ein_agrees,
    (SELECT min(n.judgement_id) FROM lp_negatives AS n JOIN in_identifiers AS i
       ON i.source_system = n.b_system AND i.source_identifier = n.b_id AND i.org_id = l.org_id
     WHERE n.a_system = p.source_system AND n.a_id = p.source_identifier) AS negative_id
  FROM org_one AS l JOIN lp_profiles AS p USING (decision_id)
  LEFT JOIN in_organizations AS o USING (org_id) LEFT JOIN lp_org_primary AS a USING (org_id)),
org_ranked AS (
  SELECT *, count(*) FILTER (WHERE basis_rank = 1 AND org_current AND NOT separate_kind AND negative_id IS NULL)
    OVER (PARTITION BY decision_id) AS exact_eligible FROM org),
self AS (
  SELECT DISTINCT c.source_identifier AS client_id, r.source_identifier AS registrant_id, c.self_select,
    COALESCE(c.in_retained, FALSE) AS client_retained, COALESCE(r.in_retained, FALSE) AS registrant_retained,
    COALESCE(c.in_retained, FALSE) AND COALESCE(r.in_retained, FALSE) AS both_retained,
    {key_equal} AS same_name, c.loose_key = r.loose_key AND c.loose_key <> '' AS loose_name,
    c.current_name AS client_name, r.current_name AS registrant_name, c.source_locators AS client_locators,
    r.source_identifier IN (SELECT registrant_id FROM lp_person_registrants) AS registrant_person,
    (SELECT min(n.judgement_id) FROM lp_negatives AS n WHERE n.a_system = 'lda_client' AND n.a_id = c.source_identifier
       AND n.b_system = 'lda_registrant' AND n.b_id = r.source_identifier) AS negative_id
  FROM lp_all AS c JOIN lp_all AS r ON r.source_system = 'lda_registrant' AND r.source_identifier = c.registrant_id
  WHERE c.source_system = 'lda_client' AND (COALESCE(c.self_select, FALSE) OR {key_equal})
    AND (EXISTS (SELECT 1 FROM lp_scope AS s WHERE s.source_system = 'lda_client' AND s.source_identifier = c.source_identifier)
      OR EXISTS (SELECT 1 FROM lp_scope AS s WHERE s.source_system = 'lda_registrant' AND s.source_identifier = r.source_identifier)))
SELECT {_id('lpl', "'existing_org'", 'source_system', 'source_identifier', 'org_id')} AS link_id, 'existing_org' AS link_kind,
  source_system AS left_system, source_identifier AS left_identifier, anchor_system AS right_system,
  anchor_identifier AS right_identifier, org_id AS target_org_id, CASE
    WHEN negative_id IS NOT NULL THEN 'rejected_prior_negative'
    WHEN NOT org_current THEN 'rejected_not_current'
    WHEN separate_kind THEN 'held_separate_kind'
    WHEN basis_rank = 1 AND exact_eligible = 1 AND profile_state = org_state THEN 'review_name_state'
    WHEN basis_rank = 1 AND exact_eligible = 1 THEN 'held_state_unconfirmed'
    WHEN basis_rank = 1 THEN 'held_ambiguous_name'
    WHEN basis_rank = 2 THEN 'held_noncurrent_label'
    WHEN basis_rank = 3 THEN 'held_loose_name'
    WHEN basis_rank = 4 THEN 'held_bridge_other_label'
    ELSE 'held_ein_never_merge_key' END AS decision,
  CAST(NULL AS VARCHAR) AS evidence_grade, '{RULE}' AS method_version, negative_id AS prior_judgement_id,
  json_object('org_id', org_id, 'canonical_name', canonical_name, 'org_kind', org_kind, 'org_status', status,
    'org_audience', audience, 'org_state', org_state, 'profile_state', profile_state, 'matched_label', matched_label,
    'anchor_system', anchor_system, 'anchor_identifier', anchor_identifier, 'ein_agrees', ein_agrees,
    'same_name_eligible_organizations', exact_eligible)::VARCHAR AS evidence
FROM org_ranked
UNION ALL
SELECT {_id('lpl', "'self_filer'", 'client_id', 'registrant_id')}, 'self_filer', 'lda_client', client_id,
  'lda_registrant', registrant_id, CAST(NULL AS VARCHAR), CASE
    WHEN negative_id IS NOT NULL THEN 'rejected_prior_negative'
    WHEN registrant_person THEN 'held_registrant_named_as_person'
    WHEN NOT both_retained THEN 'held_source_version'
    WHEN self_select AND same_name THEN 'proposed'
    WHEN self_select AND loose_name THEN 'held_self_select_name_variant'
    WHEN self_select THEN 'held_self_select_name_differs'
    WHEN self_select IS NULL THEN 'held_same_name_self_select_unstated'
    ELSE 'held_same_name_not_self_select' END,
  CASE WHEN negative_id IS NULL AND NOT registrant_person AND both_retained AND self_select AND same_name THEN '{SELF_FILER_EVIDENCE_GRADE}' END,
  '{SELF_FILER_METHOD}', negative_id,
  json_object('client_self_select', self_select, 'client_in_retained', client_retained,
    'registrant_in_retained', registrant_retained, 'registrant_named_as_own_lobbyist', registrant_person,
    'client_name', client_name, 'registrant_name', registrant_name, 'name_rule', '{NAME_RULE}',
    'client_locators', client_locators)::VARCHAR
FROM self"""


def _decisions_sql() -> str:
    def has(kind: str, test: str) -> str:
        side = ("(k.left_system = p.source_system AND k.left_identifier = p.source_identifier)" if kind == "existing_org"
                else "((k.left_system = p.source_system AND k.left_identifier = p.source_identifier) OR "
                     "(k.right_system = p.source_system AND k.right_identifier = p.source_identifier))")
        return f"EXISTS (SELECT 1 FROM lp_links AS k WHERE k.link_kind = '{kind}' AND {side} AND {test})"

    mine = ("(k.left_system = p.source_system AND k.left_identifier = p.source_identifier) OR "
            "(k.link_kind = 'self_filer' AND k.right_system = p.source_system AND k.right_identifier = p.source_identifier)")
    return f"""CREATE OR REPLACE TEMP TABLE lp_decisions AS
WITH linked AS (
  SELECT p.decision_id,
    count(*) FILTER (WHERE k.decision = 'proposed') AS proposed_links,
    count(*) FILTER (WHERE k.decision LIKE 'review_%') AS review_links,
    count(*) FILTER (WHERE k.decision LIKE 'held_%') AS held_links,
    count(*) FILTER (WHERE k.decision LIKE 'rejected_%') AS rejected_links,
    COALESCE(list(k.link_id || ':' || k.decision ORDER BY k.link_id) FILTER (WHERE k.link_id IS NOT NULL), []) AS link_decisions
  FROM lp_profiles AS p LEFT JOIN lp_links AS k ON {mine} GROUP BY p.decision_id),
names AS (SELECT decision_id, list(name ORDER BY name_key) FILTER (WHERE NOT is_current) AS other_names
          FROM lp_profile_names GROUP BY decision_id),
eins AS (SELECT decision_id, list(ein ORDER BY ein) AS eins FROM lp_profile_eins GROUP BY decision_id),
rekeyed AS (SELECT p.decision_id, list(a.source_identifier ORDER BY a.source_identifier) AS retained_same_pair_ids
  FROM lp_profiles AS p JOIN lp_all AS a ON a.source_system = p.source_system AND a.in_retained
    AND a.name_key = p.name_key AND p.name_key <> '' AND a.registrant_id IS NOT DISTINCT FROM p.registrant_id
  WHERE NOT p.in_retained GROUP BY p.decision_id),
reach AS (SELECT p.decision_id, count(DISTINCT s.key_hash) AS comment_name_groups, max(g.posts) AS max_posts,
    max(g.dockets) AS max_dockets, COALESCE(bool_or(g.tax_form AND g.lobbying), FALSE) AS nonprofit_supported
  FROM lp_profiles AS p JOIN in_scope AS s ON 'lda_' || s.channel = p.source_system AND s.ref = p.source_identifier
  LEFT JOIN in_name_groups AS g USING (key_hash) GROUP BY p.decision_id),
base AS (
  SELECT p.*, c.* EXCLUDE (source_system, source_identifier), l.* EXCLUDE (decision_id),
    COALESCE(n.other_names, []) AS other_names, COALESCE(e.eins, []) AS eins,
    COALESCE(k.retained_same_pair_ids, []) AS retained_same_pair_ids,
    r.comment_name_groups, r.max_posts, r.max_dockets, COALESCE(r.nonprofit_supported, FALSE) AS nonprofit_supported,
    f.* EXCLUDE (source_system, source_identifier), g.* EXCLUDE (source_system, source_identifier),
    CASE WHEN NOT p.in_any_version THEN 'held_no_source_record'
         WHEN c.owners > 0 THEN 'already_owned'
         WHEN NOT p.in_retained THEN 'held_source_version'
         WHEN {has('existing_org', "k.decision = 'review_name_state'")} THEN 'existing_org_candidate'
         WHEN {has('existing_org', "k.decision LIKE 'held_%'")} THEN 'existing_org_ambiguous'
         ELSE 'unassigned_no_anchor' END AS outcome,
    CASE WHEN {has('self_filer', "k.decision = 'proposed'")} THEN 'self_filer_pair'
         WHEN p.source_system = 'lda_client' THEN 'client_profile_only' ELSE 'registrant_profile_only' END AS profile_basis
  FROM lp_profiles AS p JOIN lp_catalog AS c USING (source_system, source_identifier)
  JOIN linked AS l USING (decision_id) LEFT JOIN names AS n USING (decision_id) LEFT JOIN eins AS e USING (decision_id)
  LEFT JOIN reach AS r USING (decision_id) LEFT JOIN rekeyed AS k USING (decision_id)
  LEFT JOIN lp_filing_evidence AS f USING (source_system, source_identifier)
  LEFT JOIN lp_edges AS g USING (source_system, source_identifier))
SELECT decision_id, source_system, source_identifier, outcome, profile_basis, CASE outcome
    WHEN 'held_no_source_record' THEN 'The scoped ID is in no pinned source version.'
    WHEN 'already_owned' THEN 'The identifier table already assigns this profile to ' || owner_org_id || '.'
    WHEN 'held_source_version' THEN 'Absent from the retained source version, so the release holds no claim; first captured '
      || strftime(first_captured_at, '%Y-%m-%dT%H:%M:%SZ') || ' in ' || array_to_string(versions, ', ') || '. Refresh the bundle before any decision lands.'
    WHEN 'existing_org_candidate' THEN 'One existing organization has this exact name and state; review before linking (name and location alone are not approved evidence).'
    WHEN 'existing_org_ambiguous' THEN 'Existing organizations are name leads only (several, a different or missing state, a looser name, a separate kind, or a tax number); held for review.'
    ELSE '{ISSUANCE_BLOCK}.' END AS reason,
  FALSE AS issues_org_id, candidate_key, current_name, name_key, state, retained_name, other_names,
  len(other_names) > 0 AS renamed, in_retained, in_later, versions, retained_same_pair_ids, registrant_id, registrant_client_number,
  self_select, government_entity, source_system = 'lda_registrant' AND source_identifier IN
    (SELECT registrant_id FROM lp_person_registrants) AS named_as_own_lobbyist,
  effective_date, strftime(first_captured_at, '%Y-%m-%dT%H:%M:%SZ') AS first_captured_at,
  claim_id, claims, claim_source, claim_status, owner_org_id, prior_hold_categories, prior_hold_queue_ids,
  prior_hold_rulings, prior_closed_rulings,
  proposed_links, review_links, held_links, rejected_links, eins, comment_name_groups, max_posts, max_dockets,
  nonprofit_supported, COALESCE(filings, 0) AS filings, COALESCE(amendments, 0) AS amendments,
  COALESCE(registrations, 0) AS registrations, COALESCE(counterparties, 0) AS counterparties, first_filing_year,
  last_filing_year, first_posted, last_posted, last_termination_date, first_filing_uuid, last_filing_uuid,
  COALESCE(edges, 0) AS edges, edge_valid_from, edge_valid_through, COALESCE(edge_in_house, FALSE) AS edge_in_house,
  first_relationship_id, source_locators, '{RULE}' AS rule_version,
  sha256(concat_ws('|', decision_id, outcome, profile_basis, candidate_key, array_to_string(link_decisions, ','))) AS decision_digest
FROM base"""


def _groups_sql() -> str:
    return f"""CREATE OR REPLACE TEMP TABLE lp_groups AS
WITH members AS (SELECT * FROM lp_decisions WHERE name_key IS NOT NULL AND name_key <> ''),
eins AS (SELECT d.candidate_key, list(DISTINCT e.ein ORDER BY e.ein) AS eins FROM members AS d
         JOIN lp_profile_eins AS e USING (decision_id) GROUP BY d.candidate_key),
orgs AS (SELECT d.candidate_key, list(DISTINCT k.target_org_id ORDER BY k.target_org_id) AS existing_org_leads
         FROM members AS d JOIN lp_links AS k ON k.link_kind = 'existing_org' AND k.left_system = d.source_system
           AND k.left_identifier = d.source_identifier AND k.decision NOT LIKE 'rejected_%' GROUP BY d.candidate_key)
SELECT m.candidate_key, m.name_key, mode(m.current_name ORDER BY m.current_name) AS display_name,
  count(*) FILTER (WHERE m.source_system = 'lda_client') AS client_profiles,
  count(*) FILTER (WHERE m.source_system = 'lda_registrant') AS registrant_profiles,
  count(DISTINCT m.registrant_id) FILTER (WHERE m.source_system = 'lda_client') AS client_registrants,
  count(*) FILTER (WHERE m.profile_basis = 'self_filer_pair' AND m.source_system = 'lda_client') AS self_filed_clients,
  list(DISTINCT m.state ORDER BY m.state) FILTER (WHERE m.state IS NOT NULL) AS states,
  CASE WHEN count(*) = 1 THEN 'single_profile'
       WHEN count(DISTINCT m.state) <= 1 AND count(*) FILTER (WHERE m.state IS NULL) = 0 THEN 'same_name_same_state'
       ELSE 'same_name_state_varies' END AS grouping_basis,
  COALESCE(any_value(e.eins), []) AS eins, COALESCE(any_value(o.existing_org_leads), []) AS existing_org_leads,
  bool_or(m.nonprofit_supported) AS nonprofit_supported, max(m.max_posts) AS max_posts, max(m.max_dockets) AS max_dockets,
  min(m.first_posted) AS first_posted, max(m.last_posted) AS last_posted,
  list(DISTINCT m.outcome ORDER BY m.outcome) AS outcomes, FALSE AS issues_org_id,
  list(m.source_system || ':' || m.source_identifier ORDER BY m.source_system, m.source_identifier) AS members
FROM members AS m LEFT JOIN eins AS e USING (candidate_key) LEFT JOIN orgs AS o USING (candidate_key)
GROUP BY m.candidate_key, m.name_key"""


def _proposals_sql() -> str:
    """Judgement-ledger-shaped candidates. `judgement_id` and `created_at` belong to the writer that lands them."""
    return f"""CREATE OR REPLACE TEMP TABLE lp_proposed_judgements AS
SELECT {_id('lpj', 'link_id')} AS proposal_id, link_id, 'organization' AS entity_kind, left_system AS left_source_system,
  left_identifier AS left_source_identifier, right_system AS right_source_system,
  right_identifier AS right_source_identifier, 'positive' AS judgement, evidence_grade, method_version,
  '{ACTOR}' AS actor, 'The registrant marked this client as itself (client_self_select) and both profiles carry one '
    || 'normalized name. Neither side is indexed: the judgement lands only once an anchored organization holds both.' AS rationale,
  'internal_evidence_only' AS audience, evidence
FROM lp_links WHERE decision = 'proposed'"""


def _review_sql() -> str:
    """Pre-landing review candidates for every held or rejected link (not drop-in linked/review-queue rows).

    Existing-org leads pair real source identifiers (the organization's anchor_system/anchor_identifier, never
    a fabricated org-ID scheme), sorted identically to landing._Lander.queue with the same queue_id hash recipe
    and a required `reason` column. The integration writer supplies REVIEW_CANDIDATE_WRITER_COLUMNS
    (`source_sha256` from the pinned bundle digest, plus `disposition` and `ruling` via rulings.rule_queue once
    the owner rules the lda-profile-* categories) and drops REVIEW_CANDIDATE_EXTRA_COLUMNS.
    """
    return f"""CREATE OR REPLACE TEMP TABLE lp_review_candidates AS
WITH ordered AS (
  SELECT link_id, link_kind, decision, evidence_grade, method_version, prior_judgement_id, target_org_id, evidence,
    'lda-profile-' || replace(decision, '_', '-') AS category,
    '{RULE}#' || link_id AS locator,
    CASE WHEN right_system IS NOT NULL AND right_identifier IS NOT NULL
          AND (right_system < left_system OR (right_system = left_system AND right_identifier < left_identifier))
         THEN right_system ELSE left_system END AS left_source_system,
    CASE WHEN right_system IS NOT NULL AND right_identifier IS NOT NULL
          AND (right_system < left_system OR (right_system = left_system AND right_identifier < left_identifier))
         THEN right_identifier ELSE left_identifier END AS left_source_identifier,
    CASE WHEN right_system IS NOT NULL AND right_identifier IS NOT NULL
          AND (right_system < left_system OR (right_system = left_system AND right_identifier < left_identifier))
         THEN left_system ELSE right_system END AS right_source_system,
    CASE WHEN right_system IS NOT NULL AND right_identifier IS NOT NULL
          AND (right_system < left_system OR (right_system = left_system AND right_identifier < left_identifier))
         THEN left_identifier ELSE right_identifier END AS right_source_identifier
  FROM lp_links WHERE decision <> 'proposed'
)
SELECT 'rq-' || substr(sha256(concat_ws('|', category, 'organization', left_source_system, left_source_identifier,
    COALESCE(right_source_system, ''), COALESCE(right_source_identifier, ''), method_version, locator)), 1, 16) AS queue_id,
  category,
  CASE decision
    WHEN 'rejected_prior_negative' THEN 'A current negative judgement already rejects this pair.'
    WHEN 'rejected_not_current' THEN 'The target organization is missing or no longer current (merged, split, or withdrawn).'
    WHEN 'held_separate_kind' THEN 'The target organization is a separate legal kind (political committee, PAC, reporting trust, or provisional school unit).'
    WHEN 'review_name_state' THEN 'One current organization shares the exact normalized name and state; name and location alone require review (ADJUDICATION D9).'
    WHEN 'held_state_unconfirmed' THEN 'One current organization shares the exact normalized name, but the state differs or is missing.'
    WHEN 'held_ambiguous_name' THEN 'More than one current organization shares this exact normalized name.'
    WHEN 'held_noncurrent_label' THEN 'The exact name matches only a former or non-current organization label.'
    WHEN 'held_loose_name' THEN 'The name matches only after loosening legal suffixes or punctuation.'
    WHEN 'held_bridge_other_label' THEN 'A comment-bridge lead names this organization under a different label.'
    WHEN 'held_ein_never_merge_key' THEN 'Only a shared EIN connects the profile and organization; EIN is never a merge key.'
    WHEN 'held_registrant_named_as_person' THEN 'The registrant name matches one of its own lobbyists and may be an individual rather than an organization.'
    WHEN 'held_source_version' THEN 'At least one side of the self-filed pair is absent from the retained source version; refresh the bundle before any judgement lands.'
    WHEN 'held_self_select_name_variant' THEN 'The registrant marked the client as itself, but the names match only loosely.'
    WHEN 'held_self_select_name_differs' THEN 'The registrant marked the client as itself, but the normalized names differ or are blank.'
    WHEN 'held_same_name_self_select_unstated' THEN 'Client and registrant share one normalized name, but the source omits client_self_select.'
    WHEN 'held_same_name_not_self_select' THEN 'Client and registrant share one normalized name, but the source marks client_self_select false.'
    ELSE 'Held for owner review (' || decision || ').' END AS reason,
  'organization' AS entity_kind,
  left_source_system, left_source_identifier, right_source_system, right_source_identifier,
  CASE WHEN decision LIKE 'rejected_%' THEN 'negative' ELSE 'unsure' END AS proposed,
  evidence_grade, method_version, locator, evidence AS detail,
  link_id, link_kind, target_org_id, prior_judgement_id
FROM ordered"""


def reconcile(con: Any, *, as_of: str) -> None:
    """Build the `lp_*` tables from the `in_*` views already registered on `con`. Reads only; lands nothing."""
    as_of = date.fromisoformat(as_of).isoformat()
    for system in SYSTEMS:
        if can_anchor(system):
            raise ValueError(f"{system} became once_per_entity: the grouping rule (ADJUDICATION D8) no longer applies")
    con.execute("SET TimeZone = 'UTC'")
    for step in _steps(as_of):
        con.execute(step)
    dupes = con.execute(
        "SELECT source_system, source_identifier, version_rank, count(*) FROM lp_versions "
        "GROUP BY source_system, source_identifier, version_rank HAVING count(*) > 1 ORDER BY 1, 2, 3 LIMIT 5"
    ).fetchall()
    if dupes:
        raise ValueError(f"Duplicate profile IDs within one source version (nondeterministic arg_max): {dupes}")
    missing = con.execute("SELECT count(*) FROM lp_scope").fetchone()[0] - con.execute(
        "SELECT count(*) FROM lp_decisions").fetchone()[0]
    if missing:
        raise ValueError(f"{missing} scoped profiles have no decision: every profile must be accounted for")
    for link_kind, decision, evidence_grade in con.execute(
        "SELECT DISTINCT link_kind, decision, evidence_grade FROM lp_links"
    ).fetchall():
        basis = _lobbying_basis_for_link(link_kind, decision)
        validate_lobbying_link_grade(link_kind, decision, evidence_grade, basis=basis)


def _lobbying_basis_for_link(link_kind: str, decision: str) -> str | None:
    if link_kind == "existing_org":
        if decision == "review_name_state":
            return "name"
        if decision == "held_state_unconfirmed":
            return "state"
        if decision == "held_ein_never_merge_key":
            return "ein"
        if decision in ("held_ambiguous_name", "held_loose_name", "held_noncurrent_label"):
            return "name"
    return None


def _legal_suffix_sql(expr: str) -> str:
    """Canonical trailing legal suffix token from a normalized name, or NULL if absent."""
    norm = normalized_sql(f"replace({expr}, '&', ' and ')")
    whens = " ".join(
        f"WHEN regexp_matches({norm}, ' {raw}$') THEN '{canonical}'"
        for raw, canonical in _LEGAL_SUFFIX_MAP
    )
    return f"CASE {whens} END"


def _core_without_suffix_sql(expr: str) -> str:
    """Normalized name with one trailing legal suffix dropped (discrepancy check only; never merges)."""
    norm = normalized_sql(f"replace({expr}, '&', ' and ')")
    return f"trim(regexp_replace(regexp_replace({norm}, '^the ', ''), ' {LOOSE_SUFFIX}$', ''))"


def _paren_stripped_sql(expr: str) -> str:
    """Normalized name with parenthetical qualifier text removed (discrepancy check only; never merges)."""
    return normalized_sql(f"regexp_replace(COALESCE({expr}, ''), '\\([^)]*\\)', ' ', 'g')")


def _table_exists(con: Any, name: str) -> bool:
    return con.execute(
        "SELECT 1 FROM duckdb_tables() WHERE table_name = ? "
        "UNION ALL SELECT 1 FROM duckdb_views() WHERE view_name = ? LIMIT 1",
        [name, name],
    ).fetchone() is not None


def _table_columns(con: Any, name: str) -> set[str]:
    return {row[0] for row in con.execute(f"DESCRIBE {name}").fetchall()}


def reconcile_proposals(con: Any, *, as_of: str) -> None:
    """Account for mapped lobbying proposals and unique `lda_client` IDs against `lp_*` tables.

    Reuses `lp_decisions.decision_id`, `lp_links`, `lp_catalog`, and `lp_negatives` produced by
    `reconcile(con, as_of=as_of)`. Preserves native client/registrant IDs, source versions, filing
    locators, reporting periods, and knowledge dates. Keeps proposed identities strictly distinct
    from approved `entity_identifiers` assignments, honors prior negatives/holds/retractions, and
    flags identity discrepancies without silently rewriting any filing.
    """
    as_of = date.fromisoformat(as_of).isoformat()
    if not _table_exists(con, "lp_decisions") or not _table_exists(con, "lp_links"):
        raise ValueError("Call reconcile(con, as_of=...) before reconcile_proposals(con, as_of=...)")
    if not _table_exists(con, "in_proposals"):
        raise ValueError("in_proposals view is required for reconcile_proposals")
    con.execute("SET TimeZone = 'UTC'")

    p_cols = _table_columns(con, "in_proposals")

    def opt(col: str, typ: str = "VARCHAR", default: str = "NULL") -> str:
        return f"CAST({col} AS {typ}) AS {col}" if col in p_cols else f"CAST({default} AS {typ}) AS {col}"

    def opt_date(col: str) -> str:
        return f"TRY_CAST({col} AS DATE) AS {col}" if col in p_cols else f"CAST(NULL AS DATE) AS {col}"

    def opt_ts(col: str) -> str:
        return f"CAST({col} AS VARCHAR) AS {col}" if col in p_cols else f"CAST(NULL AS VARCHAR) AS {col}"

    con.execute(f"""CREATE OR REPLACE TEMP TABLE lp_proposal_input AS
SELECT
  CAST(pid AS BIGINT) AS pid,
  NULLIF(TRIM(CAST(client_id AS VARCHAR)), '') AS client_id,
  NULLIF(TRIM(CAST(registrant_id AS VARCHAR)), '') AS registrant_id,
  NULLIF(TRIM(CAST(filing_uuid AS VARCHAR)), '') AS filing_uuid,
  CAST(entry_index AS BIGINT) AS entry_index,
  NULLIF(TRIM(CAST(source_table AS VARCHAR)), '') AS source_table,
  NULLIF(TRIM(CAST(relationship_type AS VARCHAR)), '') AS relationship_type,
  CAST(name AS VARCHAR) AS party_name,
  {opt('client_name')},
  {opt('registrant_name')},
  CAST(source_sha256 AS VARCHAR) AS source_sha256,
  CAST(evidence_locator AS VARCHAR) AS evidence_locator,
  {opt('filing_release')},
  {opt('filing_year', 'BIGINT')},
  {opt('filing_period')},
  {opt_date('valid_from')},
  {opt_date('valid_through')},
  {opt_date('client_valid_from')},
  {opt_date('client_valid_through')},
  {opt_ts('dt_posted')},
  {opt_date('known_on')},
  {opt('approved_id')},
  {opt('mapping_judgement_id')},
  {opt('mapping_grade')},
  {opt('mapping_method_version')},
  {opt('country')},
  {opt('state')},
  {opt('city')},
  {opt('address')},
  {opt('url')},
  {opt('amendment_status')},
  {opt('period_status')}
FROM in_proposals""")

    bad_keys = con.execute(
        "SELECT count(*) FROM lp_proposal_input WHERE client_id IS NULL OR registrant_id IS NULL "
        "OR filing_uuid IS NULL OR entry_index IS NULL OR source_table IS NULL OR evidence_locator IS NULL"
    ).fetchone()[0]
    if bad_keys:
        raise ValueError(f"in_proposals has {bad_keys} row(s) missing required native key or locator fields")

    if _table_exists(con, "lp_all"):
        unscoped_clients = con.execute(
            "SELECT count(DISTINCT p.client_id) FROM lp_proposal_input AS p "
            "JOIN lp_all AS a ON a.source_system = 'lda_client' AND a.source_identifier = p.client_id "
            "LEFT JOIN lp_decisions AS d ON d.source_system = 'lda_client' AND d.source_identifier = p.client_id "
            "WHERE d.decision_id IS NULL"
        ).fetchone()[0]
        if unscoped_clients:
            raise ValueError(
                f"{unscoped_clients} proposal client_id(s) exist in pinned LDA data (lp_all) "
                "but were omitted from in_scope / lp_decisions; include proposal clients in scope before reconcile_proposals"
            )

    if not _table_exists(con, "in_discrepancy_holds"):
        con.execute("""CREATE OR REPLACE TEMP VIEW in_discrepancy_holds AS
SELECT CAST(NULL AS BIGINT) AS pid, CAST(NULL AS VARCHAR) AS filing_uuid,
  CAST(NULL AS BIGINT) AS entry_index, CAST(NULL AS VARCHAR) AS mapping_judgement_id,
  CAST(NULL AS VARCHAR) AS discrepancy_kind, CAST(NULL AS VARCHAR) AS recommended_action,
  CAST(NULL AS VARCHAR) AS recommended_target_org_id, CAST(NULL AS VARCHAR) AS rationale,
  CAST(NULL AS VARCHAR) AS evidence_locator WHERE FALSE""")

    bad_hold_ints = con.execute(
        "SELECT count(*) FROM in_discrepancy_holds "
        "WHERE (NULLIF(TRIM(CAST(pid AS VARCHAR)), '') IS NOT NULL "
        "       AND TRY_CAST(NULLIF(TRIM(CAST(pid AS VARCHAR)), '') AS BIGINT) IS NULL) "
        "   OR (NULLIF(TRIM(CAST(entry_index AS VARCHAR)), '') IS NOT NULL "
        "       AND TRY_CAST(NULLIF(TRIM(CAST(entry_index AS VARCHAR)), '') AS BIGINT) IS NULL)"
    ).fetchone()[0]
    if bad_hold_ints:
        raise ValueError(f"in_discrepancy_holds has {bad_hold_ints} row(s) with non-integer pid or entry_index")

    judg_cols = _table_columns(con, "in_judgements")
    has_judg_grade = "evidence_grade" in judg_cols
    has_judg_method = "method_version" in judg_cols
    has_judg_audience = "audience" in judg_cols
    has_judg_rationale = "rationale" in judg_cols

    current_org = f"status IN ({_quoted(CURRENT_STATUSES)})"
    current_id = (
        f"(i.valid_from IS NULL OR i.valid_from <= DATE '{as_of}') "
        f"AND (i.valid_through IS NULL OR i.valid_through >= DATE '{as_of}')"
    )
    once_systems = once_per_entity_systems()
    key = normalized_sql
    paren_target = _paren_stripped_sql("o.canonical_name")
    paren_party = _paren_stripped_sql("p.party_name")
    party_suffix = _legal_suffix_sql("p.party_name")
    party_core = _core_without_suffix_sql("p.party_name")

    country_conflicts = " OR ".join(
        "(upper(TRIM(COALESCE(p.country, ''))) <> '' "
        f"AND upper(TRIM(COALESCE(p.country, ''))) <> '{code}' "
        "AND EXISTS (SELECT 1 FROM unnest(regexp_extract_all(o.canonical_name, '\\(([^)]*)\\)', 1)) AS _pq(q) "
        f"WHERE regexp_full_match(trim(lower(regexp_replace(_pq.q, '[^a-zA-Z]+', ' ', 'g'))), '({'|'.join(toks)})')))"
        for code, toks in _FOREIGN_COUNTRY_TOKENS
    )

    con.execute(f"""CREATE OR REPLACE TEMP TABLE lp_org_norm AS
SELECT o.org_id, o.canonical_name, o.org_kind, o.state AS org_state, o.status, o.audience,
  {key('o.canonical_name')} AS name_key,
  {paren_target} AS paren_stripped_key,
  {_core_without_suffix_sql('o.canonical_name')} AS core_key,
  {_legal_suffix_sql('o.canonical_name')} AS legal_suffix,
  a.anchor_system, a.anchor_identifier
FROM in_organizations AS o
LEFT JOIN lp_org_primary AS a USING (org_id)
WHERE o.{current_org}""")

    con.execute(f"""CREATE OR REPLACE TEMP TABLE lp_discrepancies AS
WITH dup_names AS (
  SELECT n.name_key,
    list(DISTINCT n.org_id ORDER BY n.org_id) AS competing_org_ids,
    list(DISTINCT n.org_id || ':' || COALESCE(n.anchor_system, '') || ':' || COALESCE(n.anchor_identifier, '')
         ORDER BY n.org_id || ':' || COALESCE(n.anchor_system, '') || ':' || COALESCE(n.anchor_identifier, '')) AS competing_anchors,
    count(DISTINCT n.org_id) AS org_count,
    count(DISTINCT n.anchor_system || ':' || n.anchor_identifier) FILTER (WHERE n.anchor_system IN ({_quoted(once_systems)})) AS once_anchor_count
  FROM lp_org_norm AS n
  WHERE n.name_key <> ''
  GROUP BY n.name_key
  HAVING count(DISTINCT n.org_id) > 1
),
unqualified_matches AS (
  SELECT n.name_key,
    list(DISTINCT n.org_id ORDER BY n.org_id) AS unqualified_org_ids,
    count(DISTINCT n.org_id) AS unqualified_count
  FROM lp_org_norm AS n
  WHERE n.name_key <> '' AND NOT contains(n.canonical_name, '(')
  GROUP BY n.name_key
),
clean_holds AS (
  SELECT
    TRY_CAST(NULLIF(TRIM(CAST(pid AS VARCHAR)), '') AS BIGINT) AS pid,
    NULLIF(TRIM(CAST(filing_uuid AS VARCHAR)), '') AS filing_uuid,
    TRY_CAST(NULLIF(TRIM(CAST(entry_index AS VARCHAR)), '') AS BIGINT) AS entry_index,
    NULLIF(TRIM(CAST(mapping_judgement_id AS VARCHAR)), '') AS mapping_judgement_id,
    NULLIF(TRIM(CAST(discrepancy_kind AS VARCHAR)), '') AS discrepancy_kind,
    NULLIF(TRIM(CAST(recommended_action AS VARCHAR)), '') AS recommended_action,
    NULLIF(TRIM(CAST(recommended_target_org_id AS VARCHAR)), '') AS recommended_target_org_id,
    NULLIF(TRIM(CAST(rationale AS VARCHAR)), '') AS rationale,
    NULLIF(TRIM(CAST(evidence_locator AS VARCHAR)), '') AS hold_locator
  FROM in_discrepancy_holds
),
explicit_matches AS (
  SELECT p.pid, h.discrepancy_kind, h.recommended_action, h.recommended_target_org_id,
    h.rationale, h.hold_locator
  FROM lp_proposal_input AS p
  JOIN clean_holds AS h ON h.pid = p.pid
  WHERE h.pid IS NOT NULL
  UNION ALL
  SELECT p.pid, h.discrepancy_kind, h.recommended_action, h.recommended_target_org_id,
    h.rationale, h.hold_locator
  FROM lp_proposal_input AS p
  JOIN clean_holds AS h
    ON h.filing_uuid = p.filing_uuid
   AND (h.entry_index IS NULL OR h.entry_index = p.entry_index)
  WHERE h.filing_uuid IS NOT NULL
  UNION ALL
  SELECT p.pid, h.discrepancy_kind, h.recommended_action, h.recommended_target_org_id,
    h.rationale, h.hold_locator
  FROM lp_proposal_input AS p
  JOIN clean_holds AS h
    ON h.mapping_judgement_id = p.mapping_judgement_id
  WHERE h.mapping_judgement_id IS NOT NULL
),
explicit_rows AS (
  SELECT
    p.pid, p.client_id, p.registrant_id, p.filing_uuid, p.entry_index, p.source_table,
    p.evidence_locator, p.url, p.party_name, p.approved_id AS mapped_org_id,
    o.canonical_name AS mapped_org_name, p.mapping_judgement_id,
    'explicit_hold' AS detection_source,
    h.discrepancy_kind,
    COALESCE(h.recommended_action, 'hold_for_identity_review') AS recommended_action,
    h.recommended_target_org_id,
    CAST([] AS VARCHAR[]) AS competing_org_ids,
    COALESCE(h.rationale, 'Explicit identity discrepancy hold recorded for review.') AS rationale,
    COALESCE(h.hold_locator, p.evidence_locator) AS discrepancy_locator,
    TRUE AS blocks_proposal
  FROM explicit_matches AS h
  JOIN lp_proposal_input AS p ON p.pid = h.pid
  LEFT JOIN lp_org_norm AS o ON o.org_id = p.approved_id
),
wrong_affiliate AS (
  SELECT
    p.pid, p.client_id, p.registrant_id, p.filing_uuid, p.entry_index, p.source_table,
    p.evidence_locator, p.url, p.party_name, p.approved_id AS mapped_org_id,
    o.canonical_name AS mapped_org_name, p.mapping_judgement_id,
    'structural_check' AS detection_source,
    'wrong_affiliate_geography' AS discrepancy_kind,
    'hold_wrong_affiliate_and_reopen_filing' AS recommended_action,
    CASE WHEN u.unqualified_count = 1 THEN u.unqualified_org_ids[1] ELSE NULL END AS recommended_target_org_id,
    COALESCE(u.unqualified_org_ids, CAST([] AS VARCHAR[])) AS competing_org_ids,
    'Reported party ' || COALESCE(p.party_name, '') ||
      CASE WHEN COALESCE(p.country, '') <> '' THEN ' (' || COALESCE(p.city || ', ', '') || p.country || ')' ELSE '' END ||
      ' mapped to qualified affiliate ' || COALESCE(o.canonical_name, '') ||
      ' (' || COALESCE(o.anchor_system || ':' || o.anchor_identifier, p.approved_id) || ')' ||
      CASE WHEN COALESCE(u.unqualified_count, 0) > 0
           THEN '; unqualified active org candidate(s): ' || array_to_string(u.unqualified_org_ids, ', ')
           ELSE '' END AS rationale,
    p.evidence_locator AS discrepancy_locator,
    TRUE AS blocks_proposal
  FROM lp_proposal_input AS p
  JOIN lp_org_norm AS o ON o.org_id = p.approved_id
  LEFT JOIN unqualified_matches AS u ON u.name_key = {paren_party}
  WHERE contains(o.canonical_name, '(')
    AND NOT contains(COALESCE(p.party_name, ''), '(')
    AND {paren_party} <> ''
    AND {paren_party} = o.paren_stripped_key
    AND (({country_conflicts})
         OR (upper(TRIM(COALESCE(p.country, ''))) = '' AND COALESCE(u.unqualified_count, 0) > 0))
),
split_id AS (
  SELECT
    p.pid, p.client_id, p.registrant_id, p.filing_uuid, p.entry_index, p.source_table,
    p.evidence_locator, p.url, p.party_name, p.approved_id AS mapped_org_id,
    o.canonical_name AS mapped_org_name, p.mapping_judgement_id,
    'structural_check' AS detection_source,
    'duplicate_split_id' AS discrepancy_kind,
    'hold_duplicate_split_id_review' AS recommended_action,
    CAST(NULL AS VARCHAR) AS recommended_target_org_id,
    d.competing_org_ids,
    'Active target org ' || o.org_id || ' (' || o.canonical_name || ') shares exact normalized name with '
      || CAST(d.org_count - 1 AS VARCHAR) || ' other active org record(s): '
      || array_to_string(d.competing_anchors, ', ') || '; do not auto-merge.' AS rationale,
    p.evidence_locator AS discrepancy_locator,
    FALSE AS blocks_proposal
  FROM lp_proposal_input AS p
  JOIN lp_org_norm AS o ON o.org_id = p.approved_id
  JOIN dup_names AS d ON d.name_key = o.name_key
  WHERE d.once_anchor_count >= 2
),
legal_form_mismatch AS (
  SELECT
    p.pid, p.client_id, p.registrant_id, p.filing_uuid, p.entry_index, p.source_table,
    p.evidence_locator, p.url, p.party_name, p.approved_id AS mapped_org_id,
    o.canonical_name AS mapped_org_name, p.mapping_judgement_id,
    'structural_check' AS detection_source,
    'legal_form_state_mismatch' AS discrepancy_kind,
    'hold_legal_form_state_verification' AS recommended_action,
    CAST(NULL AS VARCHAR) AS recommended_target_org_id,
    CAST([] AS VARCHAR[]) AS competing_org_ids,
    'Reported party ' || COALESCE(p.party_name, '') ||
      CASE WHEN COALESCE(p.state, '') <> '' THEN ' (' || p.state || ')' ELSE '' END ||
      ' has legal suffix ' || {party_suffix} || ' while mapped org ' || o.org_id || ' (' || o.canonical_name || ')' ||
      CASE WHEN COALESCE(o.org_state, '') <> '' THEN ' (' || o.org_state || ')' ELSE '' END ||
      ' has legal suffix ' || o.legal_suffix ||
      CASE WHEN COALESCE(p.state, '') <> '' AND COALESCE(o.org_state, '') <> '' AND upper(p.state) <> upper(o.org_state)
           THEN ' and conflicting US state (' || upper(p.state) || ' vs ' || upper(o.org_state) || ')'
           ELSE '' END || '; never merge distinct legal forms.' AS rationale,
    p.evidence_locator AS discrepancy_locator,
    TRUE AS blocks_proposal
  FROM lp_proposal_input AS p
  JOIN lp_org_norm AS o ON o.org_id = p.approved_id
  WHERE {party_suffix} IS NOT NULL
    AND o.legal_suffix IS NOT NULL
    AND {party_suffix} <> o.legal_suffix
    AND {party_core} <> ''
    AND {party_core} = o.core_key
),
all_disc AS (
  SELECT * FROM explicit_rows
  UNION ALL SELECT * FROM wrong_affiliate
  UNION ALL SELECT * FROM split_id
  UNION ALL SELECT * FROM legal_form_mismatch
)
SELECT
  {_id('lpdisc', 'CAST(pid AS VARCHAR)', 'detection_source', 'discrepancy_kind', 'COALESCE(mapped_org_id, \'\')')} AS discrepancy_id,
  pid, client_id, registrant_id, filing_uuid, entry_index, source_table, evidence_locator, url,
  party_name, mapped_org_id, mapped_org_name, mapping_judgement_id, detection_source, discrepancy_kind,
  recommended_action, recommended_target_org_id, competing_org_ids, rationale, discrepancy_locator,
  blocks_proposal
FROM all_disc
QUALIFY row_number() OVER (
  PARTITION BY {_id('lpdisc', 'CAST(pid AS VARCHAR)', 'detection_source', 'discrepancy_kind', 'COALESCE(mapped_org_id, \'\')')}
  ORDER BY recommended_action, recommended_target_org_id NULLS LAST, discrepancy_locator, rationale
) = 1""")

    # Select one coherent winning self_filer link per client (fail-closed: negative > held > proposed).
    con.execute("""CREATE OR REPLACE TEMP TABLE lp_proposal_self_links AS
SELECT
  left_identifier AS client_id,
  decision AS self_filer_decision,
  evidence_grade AS self_filer_evidence_grade,
  prior_judgement_id AS self_filer_negative_id,
  right_identifier AS self_filer_registrant_id
FROM lp_links
WHERE link_kind = 'self_filer' AND left_system = 'lda_client'
QUALIFY row_number() OVER (
  PARTITION BY left_identifier
  ORDER BY
    CASE
      WHEN prior_judgement_id IS NOT NULL OR decision = 'rejected_prior_negative' THEN 0
      WHEN decision LIKE 'held_%' THEN 1
      WHEN decision = 'proposed' THEN 2
      ELSE 3
    END,
    decision,
    right_identifier,
    link_id
) = 1""")

    con.execute(f"""CREATE OR REPLACE TEMP TABLE lp_proposal_owners AS
WITH oc AS (
  SELECT i.source_identifier AS client_id,
    min(i.org_id) AS owner_org_id,
    count(DISTINCT i.org_id) AS owner_count
  FROM in_identifiers AS i
  JOIN in_organizations AS o ON o.org_id = i.org_id
  WHERE i.entity_kind = 'organization'
    AND i.source_system = 'lda_client'
    AND {current_id}
    AND o.{current_org}
  GROUP BY i.source_identifier
),
owner_neg AS (
  SELECT oc.client_id,
    min(n.judgement_id) AS owner_negative_id
  FROM oc
  JOIN lp_negatives AS n ON n.a_system = 'lda_client' AND n.a_id = oc.client_id
  JOIN in_identifiers AS i ON i.source_system = n.b_system AND i.source_identifier = n.b_id
    AND i.org_id = oc.owner_org_id
  WHERE oc.owner_count = 1
  GROUP BY oc.client_id
)
SELECT oc.client_id, oc.owner_org_id, oc.owner_count, onn.owner_negative_id
FROM oc
LEFT JOIN owner_neg AS onn USING (client_id)""")

    con.execute(f"""CREATE OR REPLACE TEMP TABLE lp_proposal_outcomes AS
WITH client_neg AS (
  SELECT n.a_id AS client_id, p.pid,
    min(n.judgement_id) AS target_negative_id
  FROM lp_proposal_input AS p
  JOIN lp_negatives AS n ON n.a_system = 'lda_client' AND n.a_id = p.client_id
  JOIN in_identifiers AS i ON i.source_system = n.b_system AND i.source_identifier = n.b_id
    AND i.org_id = p.approved_id
  WHERE p.approved_id IS NOT NULL
  GROUP BY n.a_id, p.pid
),
disc_agg AS (
  SELECT pid,
    bool_or(blocks_proposal) AS has_blocking_discrepancy,
    bool_or(detection_source = 'explicit_hold') AS has_explicit_hold,
    bool_or(discrepancy_kind = 'duplicate_split_id') AS has_duplicate_split_id,
    list(DISTINCT discrepancy_kind ORDER BY discrepancy_kind) AS discrepancy_kinds,
    list(DISTINCT recommended_action ORDER BY recommended_action) AS recommended_actions,
    list(DISTINCT recommended_target_org_id ORDER BY recommended_target_org_id)
      FILTER (WHERE recommended_target_org_id IS NOT NULL) AS recommended_target_org_ids
  FROM lp_discrepancies
  GROUP BY pid
),
judg_state AS (
  SELECT
    p.pid,
    j.judgement_id,
    j.judgement AS j_verdict,
    j.retracted_at,
    {'j.evidence_grade' if has_judg_grade else 'CAST(NULL AS VARCHAR)'} AS j_grade,
    {'j.method_version' if has_judg_method else 'CAST(NULL AS VARCHAR)'} AS j_method,
    {'j.audience' if has_judg_audience else 'CAST(NULL AS VARCHAR)'} AS j_audience,
    {'j.rationale' if has_judg_rationale else 'CAST(NULL AS VARCHAR)'} AS j_rationale,
    CASE
      WHEN p.mapping_judgement_id IS NULL THEN 'none'
      WHEN j.judgement_id IS NULL THEN 'missing_from_catalog'
      WHEN j.retracted_at IS NOT NULL THEN 'retracted'
      WHEN j.judgement = 'negative' THEN 'negative'
      WHEN j.judgement = 'unsure' THEN 'unsure'
      ELSE 'current_positive'
    END AS mapping_judgement_status
  FROM lp_proposal_input AS p
  LEFT JOIN in_judgements AS j ON j.judgement_id = p.mapping_judgement_id
),
base AS (
  SELECT
    {_id('lpp', 'p.client_id', 'p.filing_uuid', 'CAST(p.entry_index AS VARCHAR)', 'p.source_table', 'p.source_sha256')} AS proposal_outcome_id,
    p.*,
    d.decision_id,
    d.outcome AS lp_outcome,
    d.profile_basis,
    d.versions AS client_versions,
    d.source_locators AS client_source_locators,
    d.prior_hold_queue_ids,
    d.prior_closed_rulings,
    (d.outcome IS NOT NULL AND d.outcome <> 'held_no_source_record' AND len(COALESCE(d.versions, [])) > 0) AS in_any_version,
    d.in_retained,
    oc.owner_org_id AS approved_owner_org_id,
    COALESCE(oc.owner_count, 0) AS approved_owner_count,
    oc.owner_negative_id,
    sl.self_filer_decision,
    sl.self_filer_evidence_grade,
    sl.self_filer_negative_id,
    sl.self_filer_registrant_id,
    cn.target_negative_id,
    js.mapping_judgement_status,
    strftime(js.retracted_at, '%Y-%m-%dT%H:%M:%SZ') AS mapping_retracted_at,
    COALESCE(js.j_grade, p.mapping_grade) AS resolved_mapping_grade,
    COALESCE(js.j_method, p.mapping_method_version) AS resolved_mapping_method,
    js.j_audience AS mapping_audience,
    js.mapping_judgement_status = 'retracted' AS mapping_withdrawn,
    COALESCE(da.has_blocking_discrepancy, FALSE) AS has_blocking_discrepancy,
    COALESCE(da.has_explicit_hold, FALSE) AS has_explicit_hold,
    COALESCE(da.has_duplicate_split_id, FALSE) AS has_duplicate_split_id,
    COALESCE(da.discrepancy_kinds, []) AS discrepancy_kinds,
    COALESCE(da.recommended_actions, []) AS recommended_actions,
    COALESCE(da.recommended_target_org_ids, []) AS recommended_target_org_ids,
    COALESCE(p.known_on, TRY_CAST(p.dt_posted AS TIMESTAMPTZ)::DATE) AS knowledge_date,
    COALESCE(sl.self_filer_negative_id, oc.owner_negative_id, cn.target_negative_id) AS prior_negative_judgement_id
  FROM lp_proposal_input AS p
  LEFT JOIN lp_decisions AS d ON d.source_system = 'lda_client' AND d.source_identifier = p.client_id
  LEFT JOIN lp_proposal_owners AS oc ON oc.client_id = p.client_id
  LEFT JOIN lp_proposal_self_links AS sl ON sl.client_id = p.client_id
  LEFT JOIN client_neg AS cn ON cn.client_id = p.client_id AND cn.pid = p.pid
  LEFT JOIN disc_agg AS da ON da.pid = p.pid
  LEFT JOIN judg_state AS js ON js.pid = p.pid
),
classified AS (
  SELECT *,
    CASE
      WHEN decision_id IS NULL OR lp_outcome = 'held_no_source_record' OR NOT COALESCE(in_any_version, FALSE)
        THEN 'missing'
      WHEN lp_outcome = 'held_source_version'
        OR len(COALESCE(prior_hold_queue_ids, [])) > 0
        OR self_filer_negative_id IS NOT NULL
        OR owner_negative_id IS NOT NULL
        OR self_filer_decision LIKE 'held_%'
        THEN 'held'
      WHEN approved_owner_org_id IS NOT NULL AND approved_owner_count = 1
        THEN 'assigned'
      WHEN self_filer_decision = 'proposed' AND self_filer_evidence_grade = '{SELF_FILER_EVIDENCE_GRADE}'
        THEN 'proposed'
      WHEN lp_outcome = 'existing_org_candidate'
        THEN 'proposed'
      WHEN lp_outcome = 'existing_org_ambiguous'
        THEN 'ambiguous'
      ELSE 'held'
    END AS client_outcome,
    CASE
      WHEN decision_id IS NULL OR lp_outcome = 'held_no_source_record' OR NOT COALESCE(in_any_version, FALSE)
        THEN 'missing'
      WHEN mapping_withdrawn
        THEN 'held'
      WHEN mapping_judgement_status IN ('negative', 'unsure', 'missing_from_catalog')
        OR target_negative_id IS NOT NULL
        OR owner_negative_id IS NOT NULL
        OR self_filer_negative_id IS NOT NULL
        THEN 'held'
      WHEN lp_outcome = 'held_source_version'
        OR len(COALESCE(prior_hold_queue_ids, [])) > 0
        OR self_filer_decision LIKE 'held_%'
        THEN 'held'
      WHEN has_explicit_hold OR has_blocking_discrepancy
        THEN 'held'
      WHEN approved_owner_org_id IS NOT NULL AND approved_owner_count = 1
        THEN 'assigned'
      WHEN has_duplicate_split_id
        THEN 'ambiguous'
      WHEN self_filer_decision = 'proposed' AND self_filer_evidence_grade = '{SELF_FILER_EVIDENCE_GRADE}'
        THEN 'proposed'
      WHEN lp_outcome = 'existing_org_candidate'
        THEN 'proposed'
      WHEN lp_outcome = 'existing_org_ambiguous'
        THEN 'ambiguous'
      ELSE 'held'
    END AS outcome,
    CASE
      WHEN decision_id IS NULL OR lp_outcome = 'held_no_source_record' OR NOT COALESCE(in_any_version, FALSE)
        THEN 'held_no_source_record'
      WHEN mapping_withdrawn
        THEN 'mapping_judgement_retracted'
      WHEN mapping_judgement_status = 'unsure'
        THEN 'mapping_judgement_unsure'
      WHEN mapping_judgement_status = 'missing_from_catalog'
        THEN 'mapping_judgement_missing_from_catalog'
      WHEN mapping_judgement_status = 'negative'
        OR target_negative_id IS NOT NULL
        OR owner_negative_id IS NOT NULL
        OR self_filer_negative_id IS NOT NULL
        THEN 'rejected_prior_negative'
      WHEN lp_outcome = 'held_source_version'
        THEN 'held_source_version'
      WHEN len(COALESCE(prior_hold_queue_ids, [])) > 0
        THEN 'held_prior_review_queue'
      WHEN self_filer_decision LIKE 'held_%'
        THEN self_filer_decision
      WHEN has_explicit_hold OR has_blocking_discrepancy
        THEN 'held_identity_discrepancy'
      WHEN approved_owner_org_id IS NOT NULL AND approved_owner_count = 1
        THEN 'approved_entity_identifier'
      WHEN has_duplicate_split_id
        THEN 'duplicate_split_id_ambiguous'
      WHEN self_filer_decision = 'proposed' AND self_filer_evidence_grade = '{SELF_FILER_EVIDENCE_GRADE}'
        THEN 'self_filer_pair_e2'
      WHEN lp_outcome = 'existing_org_candidate'
        THEN 'existing_org_name_state_candidate'
      WHEN lp_outcome = 'existing_org_ambiguous'
        THEN 'existing_org_ambiguous'
      ELSE 'held_no_anchor_or_grouping_evidence'
    END AS outcome_reason
  FROM base
)
SELECT
  proposal_outcome_id,
  pid,
  decision_id,
  client_id,
  registrant_id,
  client_name,
  registrant_name,
  party_name,
  source_table,
  relationship_type,
  filing_uuid,
  entry_index,
  source_sha256,
  evidence_locator,
  url,
  filing_release,
  COALESCE(client_versions, []) AS client_versions,
  filing_year,
  filing_period,
  valid_from,
  valid_through,
  client_valid_from,
  client_valid_through,
  dt_posted,
  knowledge_date,
  amendment_status,
  period_status,
  outcome,
  outcome_reason,
  client_outcome,
  CASE
    WHEN outcome = 'assigned' THEN 'approved_entity_identifier'
    WHEN self_filer_decision = 'proposed' AND self_filer_evidence_grade = '{SELF_FILER_EVIDENCE_GRADE}'
      THEN 'self_filer_pair'
    WHEN outcome = 'proposed' THEN 'existing_org_name_state_candidate'
    ELSE COALESCE(profile_basis, 'missing_source_record')
  END AS proposal_basis,
  FALSE AS issues_org_id,
  CASE WHEN outcome = 'assigned' THEN approved_owner_org_id ELSE NULL END AS approved_org_id,
  CASE
    WHEN outcome = 'proposed'
         AND NOT mapping_withdrawn
         AND mapping_judgement_status = 'current_positive'
         AND NOT (self_filer_decision = 'proposed' AND self_filer_evidence_grade = '{SELF_FILER_EVIDENCE_GRADE}')
      THEN approved_id
    ELSE NULL
  END AS proposed_target_org_id,
  approved_id AS snapshot_target_org_id,
  mapping_judgement_id,
  mapping_judgement_status,
  mapping_retracted_at,
  resolved_mapping_grade AS mapping_grade,
  resolved_mapping_method AS mapping_method_version,
  mapping_audience,
  mapping_withdrawn AS withdrawn,
  self_filer_decision,
  self_filer_evidence_grade,
  self_filer_registrant_id,
  prior_negative_judgement_id,
  COALESCE(prior_hold_queue_ids, []) AS prior_hold_queue_ids,
  COALESCE(prior_closed_rulings, []) AS prior_closed_rulings,
  discrepancy_kinds,
  recommended_actions,
  recommended_target_org_ids,
  '{RULE}' AS rule_version
FROM classified""")

    con.execute(f"""CREATE OR REPLACE TEMP TABLE lp_client_outcomes AS
WITH agg AS (
  SELECT
    client_id,
    min(decision_id) AS decision_id,
    min(registrant_id) AS registrant_id,
    min(client_name) AS client_name,
    min(registrant_name) AS registrant_name,
    min(client_outcome) AS outcome,
    count(*) AS proposals,
    count(*) FILTER (WHERE outcome = 'assigned') AS assigned_proposals,
    count(*) FILTER (WHERE outcome = 'proposed') AS proposed_proposals,
    count(*) FILTER (WHERE outcome = 'ambiguous') AS ambiguous_proposals,
    count(*) FILTER (WHERE outcome = 'held') AS held_proposals,
    count(*) FILTER (WHERE outcome = 'missing') AS missing_proposals,
    count(*) FILTER (WHERE withdrawn) AS withdrawn_proposals,
    count(*) FILTER (WHERE len(discrepancy_kinds) > 0) AS discrepancy_proposals,
    min(filing_year) AS first_filing_year,
    max(filing_year) AS last_filing_year,
    min(valid_from) AS first_valid_from,
    max(valid_through) AS last_valid_through,
    min(knowledge_date) AS first_knowledge_date,
    max(knowledge_date) AS last_knowledge_date,
    min(prior_negative_judgement_id) AS prior_negative_judgement_id,
    list(DISTINCT outcome ORDER BY outcome) AS proposal_outcomes_seen,
    list(DISTINCT outcome_reason ORDER BY outcome_reason) AS proposal_reasons_seen
  FROM lp_proposal_outcomes
  GROUP BY client_id
)
SELECT
  a.decision_id,
  a.client_id,
  a.registrant_id,
  a.client_name,
  a.registrant_name,
  a.outcome,
  CASE
    WHEN a.outcome = 'missing' THEN 'held_no_source_record'
    WHEN a.outcome = 'assigned' THEN 'approved_entity_identifier'
    WHEN sl.self_filer_decision = 'proposed' AND sl.self_filer_evidence_grade = '{SELF_FILER_EVIDENCE_GRADE}'
      AND a.outcome = 'proposed' THEN 'self_filer_pair_e2'
    WHEN a.outcome = 'proposed' THEN 'existing_org_name_state_candidate'
    WHEN a.outcome = 'ambiguous' THEN 'existing_org_ambiguous'
    WHEN d.outcome = 'held_source_version' THEN 'held_source_version'
    WHEN len(COALESCE(d.prior_hold_queue_ids, [])) > 0 THEN 'held_prior_review_queue'
    WHEN sl.self_filer_negative_id IS NOT NULL OR oc.owner_negative_id IS NOT NULL THEN 'rejected_prior_negative'
    WHEN sl.self_filer_decision LIKE 'held_%' THEN sl.self_filer_decision
    ELSE 'held_no_anchor_or_grouping_evidence'
  END AS outcome_reason,
  COALESCE(d.profile_basis, 'missing_source_record') AS profile_basis,
  FALSE AS issues_org_id,
  a.proposals,
  a.assigned_proposals,
  a.proposed_proposals,
  a.ambiguous_proposals,
  a.held_proposals,
  a.missing_proposals,
  a.withdrawn_proposals,
  a.discrepancy_proposals,
  a.first_filing_year,
  a.last_filing_year,
  a.first_valid_from,
  a.last_valid_through,
  a.first_knowledge_date,
  a.last_knowledge_date,
  COALESCE(d.versions, []) AS client_versions,
  COALESCE(d.source_locators, []) AS source_locators,
  CASE WHEN a.outcome = 'assigned' THEN oc.owner_org_id ELSE NULL END AS approved_org_id,
  sl.self_filer_decision,
  sl.self_filer_evidence_grade,
  sl.self_filer_registrant_id,
  COALESCE(sl.self_filer_negative_id, oc.owner_negative_id, a.prior_negative_judgement_id) AS prior_negative_judgement_id,
  COALESCE(d.prior_hold_queue_ids, []) AS prior_hold_queue_ids,
  COALESCE(d.prior_closed_rulings, []) AS prior_closed_rulings,
  a.proposal_outcomes_seen,
  a.proposal_reasons_seen,
  '{RULE}' AS rule_version
FROM agg AS a
LEFT JOIN lp_proposal_owners AS oc ON oc.client_id = a.client_id
LEFT JOIN lp_proposal_self_links AS sl ON sl.client_id = a.client_id
LEFT JOIN lp_decisions AS d ON d.source_system = 'lda_client' AND d.source_identifier = a.client_id""")

    # Fail-closed invariant verification in Python.
    n_in = con.execute("SELECT count(*) FROM lp_proposal_input").fetchone()[0]
    n_out = con.execute("SELECT count(*) FROM lp_proposal_outcomes").fetchone()[0]
    n_clients_in = con.execute("SELECT count(DISTINCT client_id) FROM lp_proposal_input").fetchone()[0]
    n_clients_out = con.execute("SELECT count(*) FROM lp_client_outcomes").fetchone()[0]
    n_sum = con.execute("SELECT COALESCE(sum(proposals), 0) FROM lp_client_outcomes").fetchone()[0]
    if n_in != n_out or n_in != n_sum or n_clients_in != n_clients_out:
        raise ValueError(
            f"Proposal accounting mismatch: input=({n_in},{n_clients_in}) "
            f"proposal_outcomes={n_out} client_outcomes=({n_sum},{n_clients_out})"
        )
    bad_outcomes = con.execute(
        f"SELECT count(*) FROM lp_proposal_outcomes WHERE outcome NOT IN ({_quoted(CLIENT_PROPOSAL_OUTCOMES)}) "
        f"OR client_outcome NOT IN ({_quoted(CLIENT_PROPOSAL_OUTCOMES)})"
    ).fetchone()[0] + con.execute(
        f"SELECT count(*) FROM lp_client_outcomes WHERE outcome NOT IN ({_quoted(CLIENT_PROPOSAL_OUTCOMES)})"
    ).fetchone()[0]
    if bad_outcomes:
        raise ValueError(f"Unexpected proposal/client outcome outside {CLIENT_PROPOSAL_OUTCOMES}")
    bad_withdrawn = con.execute(
        "SELECT count(*) FROM lp_proposal_outcomes WHERE withdrawn AND proposed_target_org_id IS NOT NULL"
    ).fetchone()[0]
    if bad_withdrawn:
        raise ValueError(f"{bad_withdrawn} withdrawn proposal(s) still exposed a proposed_target_org_id")
    bad_unvalidated_target = con.execute(
        "SELECT count(*) FROM lp_proposal_outcomes "
        "WHERE (mapping_judgement_status IN ('unsure', 'missing_from_catalog', 'negative', 'retracted') "
        "       AND (outcome = 'proposed' OR proposed_target_org_id IS NOT NULL)) "
        "OR (proposal_basis = 'self_filer_pair' AND proposed_target_org_id IS NOT NULL)"
    ).fetchone()[0]
    if bad_unvalidated_target:
        raise ValueError(
            f"{bad_unvalidated_target} proposal(s) surfaced an unvalidated or unrelated proposed_target_org_id"
        )
    bad_assigned = con.execute(
        "SELECT count(*) FROM lp_proposal_outcomes AS po "
        "LEFT JOIN in_identifiers AS i ON i.entity_kind = 'organization' "
        "AND i.source_system = 'lda_client' AND i.source_identifier = po.client_id "
        "AND i.org_id = po.approved_org_id "
        "WHERE (po.outcome = 'assigned' AND (po.approved_org_id IS NULL OR i.org_id IS NULL)) "
        "OR (po.outcome <> 'assigned' AND po.approved_org_id IS NOT NULL)"
    ).fetchone()[0]
    if bad_assigned:
        raise ValueError(f"{bad_assigned} proposal(s) violated assigned vs proposed separation")
    bad_client_assigned = con.execute(
        "SELECT count(*) FROM lp_client_outcomes AS co "
        "LEFT JOIN in_identifiers AS i ON i.entity_kind = 'organization' "
        "AND i.source_system = 'lda_client' AND i.source_identifier = co.client_id "
        "AND i.org_id = co.approved_org_id "
        "WHERE (co.outcome = 'assigned' AND (co.approved_org_id IS NULL OR i.org_id IS NULL)) "
        "OR (co.outcome <> 'assigned' AND co.approved_org_id IS NOT NULL)"
    ).fetchone()[0]
    if bad_client_assigned:
        raise ValueError(f"{bad_client_assigned} client outcome(s) violated assigned vs approved_org_id invariant")
    for table, key_col in (
        ("lp_proposal_input", "pid"),
        ("lp_proposal_outcomes", "proposal_outcome_id"),
        ("lp_discrepancies", "discrepancy_id"),
        ("lp_client_outcomes", "client_id"),
    ):
        total_rows, distinct_keys = con.execute(
            f"SELECT count(*), count(DISTINCT {key_col}) FROM {table}"
        ).fetchone()
        if total_rows != distinct_keys:
            raise ValueError(f"Duplicate primary key {key_col} in {table}: rows={total_rows}, distinct={distinct_keys}")
    bad_client_split = con.execute(
        "SELECT count(*) FROM (SELECT client_id FROM lp_proposal_outcomes "
        "GROUP BY client_id HAVING count(DISTINCT client_outcome) > 1)"
    ).fetchone()[0]
    if bad_client_split:
        raise ValueError(f"{bad_client_split} client(s) produced inconsistent client_outcome values")
    bad_decision = con.execute(
        "SELECT count(*) FROM lp_client_outcomes AS co "
        "JOIN lp_decisions AS d ON d.source_system = 'lda_client' AND d.source_identifier = co.client_id "
        "WHERE co.decision_id IS DISTINCT FROM d.decision_id"
    ).fetchone()[0]
    if bad_decision:
        raise ValueError(f"{bad_decision} client outcome(s) failed to reuse lp_decisions.decision_id")
    for decision, grade in con.execute(
        "SELECT DISTINCT self_filer_decision, self_filer_evidence_grade FROM lp_proposal_outcomes "
        "WHERE self_filer_decision IS NOT NULL"
    ).fetchall():
        validate_lobbying_link_grade(
            "self_filer", decision, grade, basis=_lobbying_basis_for_link("self_filer", decision)
        )
    bad_name_lead = con.execute(
        "SELECT count(*) FROM lp_proposal_outcomes "
        "WHERE proposal_basis = 'existing_org_name_state_candidate' "
        "AND (outcome = 'assigned' OR approved_org_id IS NOT NULL OR self_filer_evidence_grade IS NOT NULL)"
    ).fetchone()[0]
    if bad_name_lead:
        raise ValueError(
            f"{bad_name_lead} name+state candidate proposal(s) illegally escalated to assigned or carried a grade"
        )
    for outcome, grade in con.execute(
        "SELECT DISTINCT outcome, self_filer_evidence_grade FROM lp_proposal_outcomes "
        "WHERE proposal_basis = 'existing_org_name_state_candidate'"
    ).fetchall():
        decision = "review_name_state" if outcome == "proposed" else outcome
        validate_lobbying_link_grade("existing_org", decision, grade, basis="name")


def proposal_summary(con: Any) -> dict[str, Any]:
    """Summarize unique `lda_client` IDs and proposals by closed outcome, reason, and discrepancies."""
    def rows(sql: str) -> list[dict[str, Any]]:
        cur = con.execute(sql)
        cols = [c[0] for c in cur.description]
        return [dict(zip(cols, row, strict=True)) for row in cur.fetchall()]

    return {
        "rule_version": RULE,
        "totals": {
            "proposals": con.execute("SELECT count(*) FROM lp_proposal_outcomes").fetchone()[0],
            "unique_clients": con.execute("SELECT count(*) FROM lp_client_outcomes").fetchone()[0],
            "unique_registrants": con.execute("SELECT count(DISTINCT registrant_id) FROM lp_proposal_outcomes").fetchone()[0],
            "unique_snapshot_targets": con.execute(
                "SELECT count(DISTINCT snapshot_target_org_id) FROM lp_proposal_outcomes "
                "WHERE snapshot_target_org_id IS NOT NULL"
            ).fetchone()[0],
            "assigned_from_proposal_count": con.execute(
                "SELECT count(*) FROM lp_proposal_outcomes WHERE outcome = 'assigned' AND approved_org_id IS NULL"
            ).fetchone()[0],
            "withdrawn_proposals": con.execute(
                "SELECT count(*) FROM lp_proposal_outcomes WHERE withdrawn"
            ).fetchone()[0],
            "discrepancy_rows": con.execute("SELECT count(*) FROM lp_discrepancies").fetchone()[0],
            "proposals_with_discrepancies": con.execute(
                "SELECT count(*) FROM lp_proposal_outcomes WHERE len(discrepancy_kinds) > 0"
            ).fetchone()[0],
            "reused_decision_ids": con.execute(
                "SELECT count(*) FROM lp_client_outcomes WHERE decision_id IS NOT NULL"
            ).fetchone()[0],
        },
        "by_proposal_outcome": rows(
            "SELECT outcome, outcome_reason, count(*) AS proposals, count(DISTINCT client_id) AS unique_clients "
            "FROM lp_proposal_outcomes GROUP BY 1, 2 ORDER BY 1, 2"
        ),
        "by_client_outcome": rows(
            "SELECT outcome, outcome_reason, count(*) AS unique_clients, "
            "CAST(sum(proposals) AS BIGINT) AS proposals "
            "FROM lp_client_outcomes GROUP BY 1, 2 ORDER BY 1, 2"
        ),
        "by_relationship_type_and_grade": rows(
            "SELECT relationship_type, mapping_grade, outcome, count(*) AS proposals, "
            "count(DISTINCT client_id) AS unique_clients "
            "FROM lp_proposal_outcomes GROUP BY 1, 2, 3 ORDER BY 1, 2, 3"
        ),
        "discrepancies_by_kind": rows(
            "SELECT detection_source, discrepancy_kind, recommended_action, blocks_proposal, "
            "count(*) AS rows, count(DISTINCT pid) AS proposals "
            "FROM lp_discrepancies GROUP BY 1, 2, 3, 4 ORDER BY 1, 2, 3, 4"
        ),
    }


def export_proposals(con: Any, out: Path) -> dict[str, str]:
    """Write `lp_proposal_outcomes`, `lp_client_outcomes`, and `lp_discrepancies` deterministically."""
    out.mkdir(parents=True, exist_ok=True)
    digests: dict[str, str] = {}
    for name in PROPOSAL_OUTPUTS:
        ordered = f"(SELECT * FROM lp_{name} ORDER BY ALL)"
        csv_sql = _sql_str(str(out / f"{name}.csv"))
        parquet_sql = _sql_str(str(out / f"{name}.parquet"))
        con.execute(f"COPY {ordered} TO {csv_sql} (FORMAT csv, HEADER)")
        con.execute(f"COPY {ordered} TO {parquet_sql} (FORMAT parquet)")
        digests[name] = sha256_file(out / f"{name}.csv")
    return digests


def summary(con: Any) -> dict[str, Any]:
    def rows(sql: str) -> list[dict[str, Any]]:
        cur = con.execute(sql)
        cols = [c[0] for c in cur.description]
        return [dict(zip(cols, row, strict=True)) for row in cur.fetchall()]

    return {
        "rule_version": RULE,
        "profiles": rows("SELECT source_system, count(*) AS profiles, count(*) FILTER (WHERE in_retained) AS retained, "
                         "count(*) FILTER (WHERE claims > 0) AS with_release_claim, "
                         "count(*) FILTER (WHERE in_retained AND retained_name IS NOT NULL) AS retained_named, "
                         "count(*) FILTER (WHERE owner_org_id IS NOT NULL) AS owned "
                         "FROM lp_decisions GROUP BY 1 ORDER BY 1"),
        "source_versions": rows("SELECT source_system, version, retained, count(*) AS profiles, "
                                "strftime(max(captured_at), '%Y-%m-%dT%H:%M:%SZ') AS last_captured_at "
                                "FROM lp_versions GROUP BY 1, 2, 3 ORDER BY 1, 2"),
        "version_differences": rows(
            "SELECT source_system, count(*) FILTER (WHERE NOT in_retained) AS only_in_later, "
            "count(*) FILTER (WHERE NOT in_later) AS only_in_retained, "
            f"count(*) FILTER (WHERE in_retained AND in_later AND {normalized_sql('retained_name')} <> name_key) AS renamed, "
            "strftime(min(first_captured_at) FILTER (WHERE NOT in_retained), '%Y-%m-%dT%H:%M:%SZ') AS later_first_capture, "
            "min(CAST(source_identifier AS BIGINT)) FILTER (WHERE NOT in_retained) AS later_min_id, "
            "max(CAST(source_identifier AS BIGINT)) FILTER (WHERE NOT in_retained) AS later_max_id "
            "FROM lp_all GROUP BY 1 ORDER BY 1"),
        "outcomes": rows("SELECT outcome, profile_basis, source_system, count(*) AS profiles FROM lp_decisions "
                         "GROUP BY 1, 2, 3 ORDER BY 1, 2, 3"),
        "links": rows("SELECT link_kind, decision, count(*) AS links FROM lp_links GROUP BY 1, 2 ORDER BY 1, 2"),
        "groups": rows("SELECT grouping_basis, nonprofit_supported, count(*) AS groups, "
                       "CAST(sum(client_profiles) AS BIGINT) AS client_profiles, "
                       "CAST(sum(registrant_profiles) AS BIGINT) AS registrant_profiles FROM lp_groups GROUP BY 1, 2 ORDER BY 1, 2"),
        "flags": rows("SELECT count(*) FILTER (WHERE renamed) AS renamed, count(*) FILTER (WHERE amendments > 0) AS with_amendments, "
                      "count(*) FILTER (WHERE len(prior_hold_categories) > 0) AS with_prior_holds, "
                      "count(*) FILTER (WHERE len(prior_closed_rulings) > 0) AS with_prior_closed_queue_rows, "
                      "count(*) FILTER (WHERE rejected_links > 0) AS with_rejected_links, "
                      "count(*) FILTER (WHERE self_select IS NULL AND source_system = 'lda_client') AS clients_self_select_unstated, "
                      "count(*) FILTER (WHERE named_as_own_lobbyist) AS registrants_named_as_own_lobbyist, "
                      "count(*) FILTER (WHERE issues_org_id) AS issuing_an_org_id FROM lp_decisions"),
    }


def trace(con: Any, system: str, identifier: str) -> dict[str, Any]:
    """Everything recorded for one profile: its decision, names, links and the identifier-table check."""
    def rows(sql: str, *params: str) -> list[dict[str, Any]]:
        cur = con.execute(sql, params)
        cols = [c[0] for c in cur.description]
        return [dict(zip(cols, row, strict=True)) for row in cur.fetchall()]

    decision = rows("SELECT * FROM lp_decisions WHERE source_system = ? AND source_identifier = ?", system, identifier)
    return {
        "decision": decision[0] if decision else None,
        "identifier_table_rows": rows("SELECT * FROM in_identifiers WHERE source_system = ? AND source_identifier = ?",
                                      system, identifier),
        "names": rows("SELECT name, name_key, is_current, first_posted, last_posted, filings, seen_in FROM lp_profile_names "
                      "WHERE source_system = ? AND source_identifier = ? ORDER BY name_key", system, identifier),
        "links": rows("SELECT * FROM lp_links WHERE (left_system = ? AND left_identifier = ?) OR "
                      "(link_kind = 'self_filer' AND right_system = ? AND right_identifier = ?) ORDER BY link_id",
                      system, identifier, system, identifier),
        "group": rows("SELECT g.* FROM lp_groups AS g JOIN lp_decisions AS d USING (candidate_key) "
                      "WHERE d.source_system = ? AND d.source_identifier = ?", system, identifier),
    }


# --- Pinned inputs -----------------------------------------------------------------------------


def _verified(entry: Mapping[str, str]) -> str:
    """The path of a pinned file, refused when its bytes differ from the pin."""
    path = Path(entry["path"])
    actual = sha256_file(path)
    if actual != entry["sha256"]:
        raise ValueError(f"{path} differs from its pin: expected {entry['sha256']}, found {actual}")
    return str(path).replace("'", "''")


def _require_lda_table(kind: str, entry: Mapping[str, str]) -> str:
    """Enforce the statutory wall and expected LDA table stem on an actual input file path."""
    from spicyentities.relationships import require_allowed

    table = Path(entry["path"]).stem
    lowered = table.lower()
    for pattern in (*CONTRIBUTION_TABLE_PATTERNS, *DISCLOSURE_TABLE_PATTERNS):
        if fnmatch.fnmatchcase(lowered, pattern.replace("%", "*")):
            raise ValueError(f"Statutory wall: {table} is a contribution or disclosure table; lobbying_profiles refuses it")
    # `lobbying_clients` and `lobbying_filings` sit on relationships.SOURCE_TABLES; validate through its allowlist.
    # `lobbying_registrants` is a registrant directory table (not an edge source), so we check it against the
    # statutory-wall patterns and expected stem directly rather than widening relationships.SOURCE_TABLES (AGENTS.md).
    if kind in ("clients", "filings"):
        require_allowed(table)
    expected = ALLOWED_LDA_TABLES[kind]
    if table != expected:
        raise ValueError(f"Expected LDA {kind} table {expected!r}, found {table!r} ({entry['path']})")
    return table


def _release_as_of(catalog: Mapping[str, Any], release: str) -> str:
    """The effective `as_of` date the lock-verified catalog's selection records for `release`."""
    dates = set()
    for sel in catalog.get("selections", ()):
        if sel.get("release") == release and sel.get("observedAt"):
            dates.add(date.fromisoformat(str(sel["observedAt"])[:10]).isoformat())
    if len(dates) != 1:
        raise ValueError(
            f"Verified catalog must record exactly one selection observedAt date for release {release!r}, found {sorted(dates)}"
        )
    return next(iter(dates))


def release_bundle(catalog_dir: Path, lock_sha256: str, release: str) -> tuple[dict[str, dict[str, str]], str]:
    """Each needed table of a lock-verified release and the catalog's own `as_of` date."""
    from ddk.catalog_delivery import load_catalog_artifacts

    catalog = load_catalog_artifacts(Path(catalog_dir), expected_lock_sha256=lock_sha256, audience="local").catalog
    members = next(r["members"] for r in catalog["releases"] if r["id"] == release)
    out = {}
    for view, dataset in CATALOG_TABLES.items():
        version, = (v for v in catalog["versions"] if v["dataset"] == dataset and v["id"] in members)
        reference = version["reference"]["value"]
        parts = urlsplit(reference["location"])
        if parts.scheme != "file" or parts.netloc:
            raise ValueError(f"{dataset} is not an exact local file: {reference['location']}")
        out[view] = {"path": unquote(parts.path), "sha256": reference["sha256"], "dataset": dataset}
    return out, _release_as_of(catalog, release)


def release_tables(catalog_dir: Path, lock_sha256: str, release: str) -> dict[str, dict[str, str]]:
    """Each needed table of a lock-verified release: its file and the digest the release pins for it."""
    tables, _ = release_bundle(catalog_dir, lock_sha256, release)
    return tables


def _pinned_table_sql(entry: Mapping[str, str]) -> str:
    """Return a DuckDB SELECT over a digest-verified Parquet or CSV file."""
    verified = _verified(entry)
    if Path(entry["path"]).suffix.lower() == ".csv":
        return f"SELECT * FROM read_csv('{verified}', header = true, all_varchar = true)"
    return f"SELECT * FROM '{verified}'"


def _check_statutory_wall(path: Path) -> None:
    lowered = path.stem.lower().replace("-", "_")
    for pattern in (*CONTRIBUTION_TABLE_PATTERNS, *DISCLOSURE_TABLE_PATTERNS):
        if fnmatch.fnmatchcase(lowered, pattern.replace("%", "*")):
            raise ValueError(
                f"Statutory wall: {path.stem} is a contribution or disclosure table; lobbying_profiles refuses it"
            )


def load_inputs(con: Any, inputs: Mapping[str, Any]) -> dict[str, Any]:
    """Register the `in_*` views over digest-verified files. Returns the manifest of what was read."""
    con.execute("SET TimeZone = 'UTC'")
    scope, read = inputs["scope"], {}

    def view(name: str, entry: Mapping[str, str], select: str) -> None:
        con.execute(f"CREATE OR REPLACE TEMP VIEW {name} AS {select.replace('{file}', _verified(entry))}")
        read[name] = {"path": entry["path"], "sha256": entry["sha256"]}

    posts = _verified(scope["posts"])
    read["scope_posts"] = dict(scope["posts"])
    refs = "SELECT r.* FROM '{file}' AS r SEMI JOIN (SELECT key_hash FROM '" + posts + "' WHERE candidate_ids = 0) USING (key_hash)"
    view("_in_scope_base", scope["references"], refs + " WHERE r.channel IN ('client', 'registrant')")
    con.execute("CREATE OR REPLACE TEMP VIEW in_scope AS SELECT * FROM _in_scope_base")
    read["in_scope"] = read.pop("_in_scope_base")
    view("in_tax_refs", scope["references"], "SELECT DISTINCT key_hash, ref AS ein FROM (" + refs + ") WHERE channel = '990'")
    view("in_name_groups", scope["name_groups"],
         "SELECT key_hash, posts, dockets, agencies, tax_form, lobbying, tax_ids FROM read_csv('{file}', header = true)")
    view("in_bridge_leads", scope["bridge_leads"],
         "SELECT DISTINCT channel, ref, org_id, route FROM '{file}' WHERE channel IN ('client', 'registrant')")
    clients, registrants, filings = [], [], []
    for rank, version in enumerate(inputs["lda_versions"]):
        ver_sql = _sql_str(str(version["version"]))
        tag = f"{ver_sql} AS version, {rank} AS version_rank, {str(bool(version['retained'])).upper()} AS retained"
        for kind, into in (("clients", clients), ("registrants", registrants)):
            _require_lda_table(kind, version[kind])
            file = _verified(version[kind])
            read[f"lda_{kind}@{version['version']}"] = dict(version[kind])
            into.append(f"SELECT {tag}, {_sql_str(version[kind]['sha256'])} AS file_sha256, * REPLACE "
                        f"(CAST(captured_at AS TIMESTAMP) AS captured_at) FROM '{file}'")
        if "filings" in version:
            _require_lda_table("filings", version["filings"])
            file = _verified(version["filings"])
            read[f"lda_filings@{version['version']}"] = dict(version["filings"])
            filings.append(
                f"SELECT {rank} AS _version_rank, filing_uuid, filing_type_display, filing_year, dt_posted, "
                f"registrant_id, registrant_name, client_id, client_name, termination_date FROM '{file}'"
            )
    if not clients or not registrants:
        raise ValueError("lda_versions must include at least one version with clients and registrants")
    if not filings:
        raise ValueError("At least one lda_versions entry must provide a pinned filings file")
    con.execute("CREATE OR REPLACE TEMP VIEW in_clients AS " + " UNION ALL BY NAME ".join(clients))
    con.execute("CREATE OR REPLACE TEMP VIEW in_registrants AS " + " UNION ALL BY NAME ".join(registrants))
    if len(filings) == 1:
        con.execute(f"CREATE OR REPLACE TEMP VIEW in_filings AS SELECT * EXCLUDE (_version_rank) FROM ({filings[0]})")
    else:
        union = " UNION ALL ".join(filings)
        con.execute(
            f"CREATE OR REPLACE TEMP VIEW in_filings AS SELECT * EXCLUDE (_version_rank) FROM ({union}) "
            "QUALIFY row_number() OVER (PARTITION BY filing_uuid ORDER BY _version_rank DESC) = 1"
        )
    release = inputs["release"]
    tables, catalog_as_of = release_bundle(Path(release["catalog"]), release["lock_sha256"], release["id"])
    requested_as_of = release.get("as_of")
    if requested_as_of is not None:
        if date.fromisoformat(str(requested_as_of)).isoformat() != catalog_as_of:
            raise ValueError(
                f"inputs release.as_of ({requested_as_of!r}) differs from the verified catalog's observedAt date "
                f"({catalog_as_of!r}) for release {release['id']!r}"
            )
    for name, entry in tables.items():
        view(name, entry, "SELECT * FROM '{file}'")
        read[name]["dataset"] = entry["dataset"]
    if "proposals" in inputs:
        p_entry = inputs["proposals"]
        _check_statutory_wall(Path(p_entry["path"]))
        con.execute(f"CREATE OR REPLACE TEMP VIEW in_proposals AS {_pinned_table_sql(p_entry)}")
        read["proposals"] = {"path": p_entry["path"], "sha256": p_entry["sha256"]}
        # Ensure every client/registrant named in pinned proposals enters `in_scope` so `reconcile()`
        # evaluates them cleanly instead of misclassifying unscoped retained/owned profiles as missing.
        con.execute("""CREATE OR REPLACE TEMP VIEW in_scope AS
SELECT CAST(key_hash AS VARCHAR) AS key_hash, CAST(channel AS VARCHAR) AS channel,
  CAST(ref AS VARCHAR) AS ref, CAST(variant AS BIGINT) AS variant
FROM _in_scope_base
UNION ALL
SELECT 'proposal:client:' || cid, 'client', cid, CAST(0 AS BIGINT)
FROM (
  SELECT DISTINCT NULLIF(TRIM(CAST(client_id AS VARCHAR)), '') AS cid
  FROM in_proposals
  WHERE NULLIF(TRIM(CAST(client_id AS VARCHAR)), '') IS NOT NULL
) AS pc
WHERE NOT EXISTS (
  SELECT 1 FROM _in_scope_base AS b WHERE b.channel = 'client' AND CAST(b.ref AS VARCHAR) = pc.cid
)
UNION ALL
SELECT 'proposal:registrant:' || rid, 'registrant', rid, CAST(0 AS BIGINT)
FROM (
  SELECT DISTINCT NULLIF(TRIM(CAST(registrant_id AS VARCHAR)), '') AS rid
  FROM in_proposals
  WHERE NULLIF(TRIM(CAST(registrant_id AS VARCHAR)), '') IS NOT NULL
) AS pr
WHERE NOT EXISTS (
  SELECT 1 FROM _in_scope_base AS b WHERE b.channel = 'registrant' AND CAST(b.ref AS VARCHAR) = pr.rid
)""")
    if "discrepancy_holds" in inputs:
        h_entry = inputs["discrepancy_holds"]
        _check_statutory_wall(Path(h_entry["path"]))
        con.execute(f"CREATE OR REPLACE TEMP VIEW in_discrepancy_holds AS {_pinned_table_sql(h_entry)}")
        read["discrepancy_holds"] = {"path": h_entry["path"], "sha256": h_entry["sha256"]}
    return {
        "release": {
            "id": release["id"],
            "lock_sha256": release["lock_sha256"],
            "catalog": release["catalog"],
            "as_of": catalog_as_of,
        },
        "files": read,
    }


def export(con: Any, out: Path) -> dict[str, str]:
    """Write each `lp_*` table as ordered CSV (the replay digest) and Parquet. Returns the CSV digests."""
    out.mkdir(parents=True, exist_ok=True)
    digests = {}
    for name in OUTPUTS:
        ordered = f"(SELECT * FROM lp_{name} ORDER BY ALL)"  # the first column is the row's ID
        csv_sql = _sql_str(str(out / f"{name}.csv"))
        parquet_sql = _sql_str(str(out / f"{name}.parquet"))
        con.execute(f"COPY {ordered} TO {csv_sql} (FORMAT csv, HEADER)")
        con.execute(f"COPY {ordered} TO {parquet_sql} (FORMAT parquet)")
        digests[name] = sha256_file(out / f"{name}.csv")
    return digests


def run(inputs: Mapping[str, Any], out: Path, *, traces: Sequence[tuple[str, str]] = ()) -> dict[str, Any]:
    import duckdb

    con = duckdb.connect(config={"threads": 4, "memory_limit": "4GB"})
    manifest = load_inputs(con, inputs)
    reconcile(con, as_of=manifest["release"]["as_of"])
    result: dict[str, Any] = {
        "inputs": manifest,
        "summary": summary(con),
        "outputs_csv_sha256": export(con, out),
        "traces": {f"{s}:{i}": trace(con, s, i) for s, i in traces},
    }
    if _table_exists(con, "in_proposals"):
        reconcile_proposals(con, as_of=manifest["release"]["as_of"])
        result["proposal_summary"] = proposal_summary(con)
        result["proposal_outputs_csv_sha256"] = export_proposals(con, out)
    (out / "summary.json").write_text(json.dumps(result, indent=2, sort_keys=True, default=str) + "\n", encoding="utf-8")
    return result


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    sub = parser.add_subparsers(dest="command", required=True)
    rec = sub.add_parser("reconcile", help="decide every scoped profile and write the evidence tables")
    rec.add_argument("--inputs", type=Path, required=True, help="pinned inputs (paths and SHA-256) as JSON")
    rec.add_argument("--out", type=Path, required=True, help="output directory, outside the repository")
    rec.add_argument("--trace", action="append", default=[], metavar="SYSTEM:ID", help="profile to trace in summary.json")
    args = parser.parse_args(argv)
    traces = [tuple(t.split(":", 1)) for t in args.trace]
    result = run(json.loads(args.inputs.read_text(encoding="utf-8")), args.out, traces=traces)
    printed: dict[str, Any] = {
        "summary": result["summary"],
        "outputs_csv_sha256": result["outputs_csv_sha256"],
    }
    if "proposal_summary" in result:
        printed["proposal_summary"] = result["proposal_summary"]
        printed["proposal_outputs_csv_sha256"] = result["proposal_outputs_csv_sha256"]
    print(json.dumps(printed, indent=2, default=str))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
