"""Standing relationships: the source allowlist, the bundle extraction and the edge landing (RL0-RL3).

The edge contract (plans/relationships.md; PHASE2-DECISIONS s2): `linked/entity-relationships` holds one
row per assertion episode, keyed on source identifiers (guards.relationship_key), never entity IDs;
name-only endpoints are mention keys recorded in `source/relationship-mentions`, resolving only through
the judgement ledger. Money flows never land here: they stay in spicy-regs.

Statutory wall (52 U.S.C. 30111(a)(4); 5 U.S.C. 13107), three layers:
1. `require_allowed`: the extraction reads only the spicy-regs tables in SOURCE_TABLES; contribution
   and disclosure tables are refused by name, and the pinned receipts are re-checked at landing.
2. `individual_free`: every FEC read drops rows whose party is an individual or has no committee or
   candidate ID; the extraction refuses its own output if one survives.
3. `guard:no-contributor-edges` / `guard:no-financial-disclosure-edges` refuse the release.

`python -m spicyentities.relationships extract --raw <dir> --out <dir>` builds the bundle files from the
digest-verified spicy-regs parquet (the P4 pattern: `receipts.jsonl` names each file's publication
index entry); the landing reads only the pinned bundle files.

RefSpec's `EntityRelationshipKey` (RL0c) is deferred to the next RefSpec window; its shape is
guards.relationship_key: `system:identifier|type|system:identifier`, `%` and `|` percent-encoded inside
identifiers, asserted_by and evidence_locator required but outside the identity.
"""

from __future__ import annotations

import argparse
from collections import defaultdict
import fnmatch
import json
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from hashlib import sha256
from pathlib import Path
from typing import Any

from spicyentities.bundles import Pins, load_pins, pinned_once
from spicyentities.names import NAME_RULE, normalize_name, normalized_sql
from spicyentities.rulings import S8_REKINDED
from spicyentities.guards import (
    CONTRIBUTION_TABLE_PATTERNS,
    DISCLOSURE_TABLE_PATTERNS,
    MENTION_SYSTEMS,
    OPEN_ENDED_ROLES,
    RELATIONSHIP_AUDIENCE_RULES,
    disputed_hearing_target,
    SYSTEM_KINDS,
    system_pattern,
)

# Statutory wall, layer 1: the only spicy-regs tables a relationship extraction may read, by family.
SOURCE_TABLES: Mapping[str, str] = {
    "fec_candidate_history": "fec-candidate-history",
    "fec_committee_history": "fec-committee-history",
    "fec_relationships": "fec-observations",
    "lobbying_filings": "lobbying-filings",
    "lobbying_activity_lobbyists": "lobbying-filings",
    "lobbying_clients": "lobbying-filings",
    "lobbying_affiliated_organizations": "lobbying-filings",
    "lobbying_foreign_entities": "lobbying-filings",
    "committee_assignments": "committee-rosters",
    "nominations": "nominations",
}
# rl-extract@2 (fix round): reads bound to the verified receipt path, LDA terminations kept as stated,
# committee title and rank kept apart, the shared name rule (names.NAME_RULE) and the review file.
METHOD_VERSION = "rl-extract@2"
# FEC "no value" spellings of a connected organization (fec_relationships value_status reported_none).
NO_VALUE_NAMES = ("", "none", "blank", "n a", "na", "null", "not applicable", "unknown", "no", "same")
# FEC fec_relationships party types that may stand on an edge; anything else (an individual, an
# unresolved name) is dropped by layer 2.
FEC_PARTY_TYPES = ("candidate", "committee")


def require_allowed(table: str) -> str:
    """Statutory wall layer 1: refuse a contribution or disclosure table by name, and anything unlisted."""
    for pattern in (*CONTRIBUTION_TABLE_PATTERNS, *DISCLOSURE_TABLE_PATTERNS):
        if fnmatch.fnmatchcase(table, pattern.replace("%", "*")):
            raise ValueError(f"Statutory wall: {table} is a contribution or disclosure table; no edge may read it")
    if table not in SOURCE_TABLES:
        raise ValueError(f"{table} is not an allowlisted relationship source table")
    return table


def check_receipts(rows: Sequence[Mapping[str, Any]]) -> None:
    """Every received file is an allowlisted table of its own family (re-run at landing on the pinned receipts)."""
    for row in rows:
        table = Path(row["file"]).stem
        if table == "publication.v2":
            continue
        if SOURCE_TABLES.get(require_allowed(table)) != row["family"]:
            raise ValueError(f"{table} arrived from family {row['family']}, not {SOURCE_TABLES[table]}")


def individual_free(con: Any, view: str, party_columns: Sequence[str], id_columns: Sequence[str]) -> str:
    """Statutory wall layer 2: a view of `view` without individual-party rows or rows lacking an ID.

    Party columns must name a candidate or committee (FEC_PARTY_TYPES); an 'IND'/'individual' party,
    or a party with no FEC ID, never reaches an edge.
    """
    clean = f"{view}_individual_free"
    conditions = [f"lower(COALESCE({col}, '')) IN ({', '.join(repr(t) for t in FEC_PARTY_TYPES)})"
                  for col in party_columns]
    conditions += [f"NULLIF(TRIM({col}), '') IS NOT NULL" for col in id_columns]
    con.execute(f"CREATE OR REPLACE TEMP VIEW {clean} AS SELECT * FROM {view} WHERE {' AND '.join(conditions) or 'TRUE'}")
    return clean


def _pattern(system: str) -> str:
    pattern = system_pattern(system)
    if pattern is None:
        raise KeyError(f"{system} has no grammar")
    return pattern


def _sql_str(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def mention_identifier(family: str, normalized_text: str) -> str:
    return f"{family}:{sha256(normalized_text.encode('utf-8')).hexdigest()[:16]}"


# The FEC committee designation (CMTE_DSGN) behind each candidate -> committee type. U (unauthorized),
# B (lobbyist/registrant PAC) and blank are stated without authorization: they must not read as authorized.
DESIGNATION_TYPES: Mapping[str, str] = {
    "P": "principal_campaign_committee", "A": "authorized_committee", "J": "joint_fundraising_participant",
    "D": "leadership_pac_sponsor",
}
_PERIODS = {  # LDA filing_period -> (first quarter, last quarter) within the filing year
    "first_quarter": (1, 1), "second_quarter": (2, 2), "third_quarter": (3, 3), "fourth_quarter": (4, 4),
    "mid_year": (1, 2), "year_end": (3, 4),
}

# Each extraction is one SELECT yielding the edge columns below (plus mention text where an endpoint
# is a mention). `{T}` placeholders are the digest-verified, allowlisted (and for FEC, individual-free)
# source views; `{sha:table}` the table's spicy-regs file digest for evidence locators.
EDGE_COLUMNS = (
    "relationship_type", "subject_system", "subject_identifier", "object_system", "object_identifier",
    "valid_from", "valid_through", "validity_basis", "first_observed_on", "last_observed_on",
    "observation_count", "role_detail", "asserted_by", "assertion_basis", "native_key", "mention_text",
)


def _carry(carry: Mapping[str, str], inner: bool) -> str:
    """Columns carried through an island: 'min' keeps one value, 'list' joins the distinct values."""
    return "".join(f", MIN({c}) AS {c}" if how == "min" else
                   f", string_agg(DISTINCT {c}, ',' ORDER BY {c}) AS {c}" for c, how in carry.items())


def _cycle_islands(source: str, keys: Sequence[str], carry: Mapping[str, str] = {}) -> str:  # noqa: B006
    """Coalesce contiguous two-year cycles per key into episodes (gaps and islands)."""
    cols = ", ".join(keys)
    return f"""
SELECT {cols}, MIN(cycle) AS cycle_from, MAX(cycle) AS cycle_through, SUM(n) AS observation_count{_carry(carry, False)}
FROM (
  SELECT {cols}, cycle, n{''.join(f', {c}' for c in carry)},
    cycle - 2 * ROW_NUMBER() OVER (PARTITION BY {cols} ORDER BY cycle) AS island
  FROM (SELECT {cols}, cycle, COUNT(*) AS n{_carry(carry, True)} FROM {source} GROUP BY {cols}, cycle)
)
GROUP BY {cols}, island
"""


def _quarter_islands(source: str, keys: Sequence[str], carry: Mapping[str, str] = {}) -> str:  # noqa: B006
    """Coalesce filing periods per key into contiguous quarter spans (a gap of one quarter or more splits)."""
    cols = ", ".join(keys)
    return f"""
WITH q AS (
  SELECT {cols}, q_from, MAX(q_to) AS q_to, COUNT(*) AS n,
    MIN(posted) AS first_posted, MAX(posted) AS last_posted{_carry(carry, True)}
  FROM {source} GROUP BY {cols}, q_from
),
r AS (
  SELECT *, MAX(q_to) OVER (PARTITION BY {cols} ORDER BY q_from ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING) AS prev_to
  FROM q
),
s AS (
  SELECT *, SUM(CASE WHEN prev_to IS NULL OR q_from > prev_to + 1 THEN 1 ELSE 0 END)
    OVER (PARTITION BY {cols} ORDER BY q_from ROWS UNBOUNDED PRECEDING) AS island
  FROM r
)
SELECT {cols}, MIN(q_from) AS q_from, MAX(q_to) AS q_to, SUM(n) AS observation_count,
  MIN(first_posted) AS first_posted, MAX(last_posted) AS last_posted{_carry(carry, False)}
FROM s GROUP BY {cols}, island
"""


def _mention(family: str, normalized: str = "normalized_text") -> str:
    return f"'{family}:' || sha256({normalized})[:16]"


# Quarter index q = year * 4 + quarter - 1: a span starts on its first quarter's first day and ends the
# day before the quarter after its last.
_Q_START = "make_date(q_from // 4, q_from % 4 * 3 + 1, 1)"
_Q_END = "(make_date((q_to + 1) // 4, (q_to + 1) % 4 * 3 + 1, 1) - INTERVAL 1 DAY)::DATE"


_CYCLE_DATES = ("make_date(cycle_from - 1, 1, 1), make_date(cycle_through, 12, 31), 'cycle', NULL::DATE, NULL::DATE, "
                "observation_count")


def _fec_sql(sha: Mapping[str, str]) -> dict[str, str]:
    cand, cmte = _sql_str(_pattern("fec_candidate")), _sql_str(_pattern("fec_committee"))
    designations = " ".join(f"WHEN '{code}' THEN '{rtype}'" for code, rtype in DESIGNATION_TYPES.items())
    no_value = ", ".join(_sql_str(v) for v in NO_VALUE_NAMES)
    loc = lambda table: f"'spicy-regs:{table}@sha256:{sha[table]}#'"  # noqa: E731
    return {
        # cn CAND_PCC: the candidate names its principal campaign committee, per cycle.
        "fec:candidate-master": f"""
SELECT 'principal_campaign_committee', 'fec_candidate', candidate_id, 'fec_committee', principal_committee_id,
  {_CYCLE_DATES}, NULL, 'fec:candidate-master', 'publisher_stated',
  {loc('fec_candidate_history')} || json_object('candidate_id', candidate_id, 'principal_committee_id',
    principal_committee_id, 'cycles', [cycle_from, cycle_through])::VARCHAR, NULL
FROM ({_cycle_islands("(SELECT candidate_id, principal_committee_id, cycle FROM {fec_candidate_history} "
                      f"WHERE regexp_full_match(candidate_id, {cand}) AND regexp_full_match(principal_committee_id, {cmte}))",
                      ("candidate_id", "principal_committee_id"))})
""",
        # cm CAND_ID by CMTE_DSGN: the committee names its candidate and how it stands to them; the codes
        # that map to linked_candidate_committee (U, B, blank) ride in role_detail.
        "fec:committee-master": f"""
SELECT relationship_type, 'fec_candidate', candidate_id, 'fec_committee', committee_id, {_CYCLE_DATES},
  CASE WHEN relationship_type = 'linked_candidate_committee' THEN 'designation ' || designation END,
  'fec:committee-master', 'publisher_stated',
  {loc('fec_committee_history')} || json_object('committee_id', committee_id, 'candidate_id', candidate_id,
    'designation', designation, 'cycles', [cycle_from, cycle_through])::VARCHAR, NULL
FROM ({_cycle_islands("(SELECT committee_id, candidate_id, COALESCE(designation, 'blank') AS designation, "
                      f"COALESCE(CASE designation {designations} END, 'linked_candidate_committee') AS relationship_type, "
                      "cycle FROM {fec_committee_history} "
                      f"WHERE regexp_full_match(candidate_id, {cand}) AND regexp_full_match(committee_id, {cmte}))",
                      ("committee_id", "candidate_id", "relationship_type"), {"designation": "list"})})
UNION ALL
-- CONNECTED_ORG_NM: a name only, so the object is a mention key (never matched by name here).
SELECT 'connected_organization', 'fec_committee', committee_id, 'org_mention', {_mention('fec-connected-org')},
  {_CYCLE_DATES}, NULL, 'fec:committee-master', 'publisher_stated_name_endpoint',
  {loc('fec_committee_history')} || json_object('committee_id', committee_id, 'connected_organization_name',
    mention_text, 'cycles', [cycle_from, cycle_through])::VARCHAR, mention_text
FROM ({_cycle_islands("(SELECT committee_id, connected_organization_name AS mention_text, "
                      f"{normalized_sql('connected_organization_name')} AS normalized_text, cycle "
                      "FROM {fec_committee_history} "
                      f"WHERE regexp_full_match(committee_id, {cmte}) AND {normalized_sql('connected_organization_name')} "
                      f"NOT IN ({no_value}))", ("committee_id", "normalized_text"), {"mention_text": "min"})})
""",
        # ccl: FEC's candidate/committee linkage file (sampled cycles; spicy-regs ticket to hold every cycle).
        "fec:ccl-linkage": f"""
SELECT relationship_type, 'fec_candidate', subject_id, 'fec_committee', object_id, {_CYCLE_DATES},
  CASE relationship_type WHEN 'linked_candidate_committee' THEN 'ccl candidate_committee_link' END,
  'fec:ccl-linkage', 'publisher_stated',
  {loc('fec_relationships')} || json_object('source_family', 'linkage', 'candidate_id', subject_id,
    'committee_id', object_id, 'cycles', [cycle_from, cycle_through])::VARCHAR, NULL
FROM ({_cycle_islands("(SELECT subject_id, object_id, CASE relationship_type WHEN 'candidate_committee_link' THEN "
                      "'linked_candidate_committee' ELSE relationship_type END AS relationship_type, cycle "
                      "FROM {fec_relationships} WHERE source_family = 'linkage' AND value_status = 'reported' AND "
                      "relationship_type IN ('principal_campaign_committee', 'authorized_committee', "
                      f"'candidate_committee_link') AND regexp_full_match(subject_id, {cand}) "
                      f"AND regexp_full_match(object_id, {cmte}))", ("subject_id", "object_id", "relationship_type"))})
""",
        # Leadership-PAC sponsors from the committee API's sponsor list (a dated snapshot). FEC's bulk
        # leadership file names its sponsors by name only (a person's name): those rows never land.
        "fec:leadership-pac": f"""
SELECT 'leadership_pac_sponsor', 'fec_candidate', object_id, 'fec_committee', subject_id,
  MIN(observed_on), MAX(observed_on), 'snapshot', MIN(observed_on), MAX(observed_on), COUNT(*),
  NULL, 'fec:leadership-pac', 'publisher_stated',
  {loc('fec_relationships')} || json_object('source_family', 'committee_api_current', 'committee_id', subject_id,
    'candidate_id', object_id)::VARCHAR, NULL
FROM (SELECT subject_id, object_id, CAST(TRY_CAST(observed_at AS TIMESTAMPTZ) AS DATE) AS observed_on
      FROM {{fec_relationships}} WHERE source_family = 'committee_api_current'
        AND relationship_type = 'leadership_pac_sponsor' AND value_status = 'reported'
        AND regexp_full_match(object_id, {cand}) AND regexp_full_match(subject_id, {cmte}))
GROUP BY subject_id, object_id
""",
    }


def _lda_pairs(filings: str, *, episodes: bool = False) -> str:
    """One row per (registrant, client): first and last period, the latest stated termination, posting dates.

    With `episodes` (E3 section 4, owner ruling 2026-12-05), one row per episode: when the pair's last filing is not
    its termination report and its period starts more than one quarter (92 days) after the stated termination, the
    filings so placed (never the termination report) open a new episode at their first period, with no stated end;
    the first episode keeps the stated date. A pair whose termination precedes its first period forms no episode and
    is never split (it stays held). Every other pair is one episode, exactly as without `episodes`."""
    episode = "1"
    if episodes:
        late = lambda q: f"date_diff('day', p.terminated, {_Q_START.replace('q_from', q)}) > {LDA_REENGAGEMENT_DAYS}"  # noqa: E731
        filings = f"""(SELECT f.*, CASE WHEN p.last_filing <> p.termination_filing AND {late('p.last_q')}
                  AND p.terminated >= {_Q_START.replace('q_from', 'p.first_q')}
                  AND f.filing_uuid <> p.termination_filing AND {late('f.q_from')} THEN 2 ELSE 1 END AS episode
              FROM {filings} AS f JOIN (
                SELECT registrant_id, client_id, MAX(termination_date) AS terminated, MAX(q_from) AS last_q,
                  MIN(q_from) AS first_q,
                  arg_max(filing_uuid, CAST(termination_date AS VARCHAR) || filing_uuid) AS termination_filing,
                  arg_max(filing_uuid, lpad(CAST(q_from AS VARCHAR), 8, '0') || filing_uuid) AS last_filing
                FROM {filings} GROUP BY registrant_id, client_id) AS p USING (registrant_id, client_id))"""
        episode = "episode"
    return f"""
SELECT registrant_id, client_id, {episode} AS episode, {_Q_START.replace('q_from', 'MIN(q_from)')} AS first_start,
  {_Q_START.replace('q_from', 'MAX(q_from)')} AS last_start, {_Q_END.replace('q_to', 'MAX(q_to)')} AS last_end,
  CASE WHEN {episode} = 1 THEN MAX(termination_date) END AS terminated, MIN(posted) AS first_posted,
  MAX(posted) AS last_posted,
  COUNT(*) AS observation_count, CASE WHEN bool_or(COALESCE(self_select, FALSE)) THEN 'in_house' END AS role_detail,
  -- ties broken by filing_uuid, so the cited filings are deterministic
  arg_max(filing_uuid, CAST(termination_date AS VARCHAR) || filing_uuid) AS termination_filing,
  arg_max(filing_uuid, lpad(CAST(q_from AS VARCHAR), 8, '0') || filing_uuid) AS last_filing
FROM (SELECT f.*, c.client_self_select AS self_select FROM {filings} AS f
      LEFT JOIN {{lobbying_clients}} AS c USING (client_id))
GROUP BY registrant_id, client_id, {episode}
"""


# E3 section 4: a filing period starting more than one quarter after the stated termination is a re-engagement.
LDA_REENGAGEMENT_DAYS = 92


def _lda_filings(reg: str, client: str) -> str:
    periods = " ".join(f"WHEN '{name}' THEN {first}" for name, (first, _) in _PERIODS.items())
    period_ends = " ".join(f"WHEN '{name}' THEN {last}" for name, (_, last) in _PERIODS.items())
    # One row per filing with its quarter span (quarter index = year * 4 + quarter - 1).
    return f"""(SELECT filing_uuid, registrant_id, client_id, termination_date, CAST(dt_posted AS DATE) AS posted,
        filing_year * 4 + (CASE filing_period {periods} END) - 1 AS q_from,
        filing_year * 4 + (CASE filing_period {period_ends} END) - 1 AS q_to
      FROM {{lobbying_filings}}
      WHERE filing_period IN ({', '.join(repr(p) for p in _PERIODS)}) AND filing_year IS NOT NULL
        AND regexp_full_match(registrant_id, {reg}) AND regexp_full_match(client_id, {client}))"""


def _lda_sql(sha: Mapping[str, str]) -> dict[str, str]:
    reg, client, lobbyist = (_sql_str(_pattern(s)) for s in ("lda_registrant", "lda_client", "lda_lobbyist"))
    loc = lambda table: f"'spicy-regs:{table}@sha256:{sha[table]}#'"  # noqa: E731
    span = f"{_Q_START}, {_Q_END}, 'filing_period', first_posted, last_posted, observation_count"
    filings = _lda_filings(reg, client)
    lobbyists = f"""(SELECT l.lobbyist_id, f.registrant_id, f.client_id, f.posted, f.q_from, f.q_to
      FROM {{lobbying_activity_lobbyists}} AS l JOIN {filings} AS f USING (filing_uuid)
      WHERE regexp_full_match(l.lobbyist_id, {lobbyist}))"""

    def named(table: str) -> str:
        return f"""(SELECT f.client_id, t.name AS mention_text, {normalized_sql('t.name')} AS normalized_text,
        f.posted, f.q_from, f.q_to
      FROM {{{table}}} AS t JOIN {filings} AS f USING (filing_uuid) WHERE {normalized_sql('t.name')} <> '')"""

    def mentions(rtype: str, asserter: str, table: str, family: str) -> str:
        return f"""
SELECT '{rtype}', 'lda_client', client_id, 'org_mention', {_mention(family)}, {span},
  NULL, '{asserter}', 'publisher_stated_name_endpoint',
  {loc(table)} || json_object('client_id', client_id, 'name', mention_text, 'quarters', [q_from, q_to])::VARCHAR,
  mention_text
FROM ({_quarter_islands(named(table), ("client_id", "normalized_text"), {"mention_text": "min"})})
"""
    return {
        # Registrant -> client: first period start to the stated termination (kept as stated even when a later
        # filing exists; that pair goes to review, `lda_termination_review`), else the last period end. A pair
        # whose stated termination precedes its first filing period cannot form an episode: held, reviewed.
        # E3 section 4: a re-engagement after the stated termination is a second episode (its locator says so).
        "lda:filing": f"""
SELECT 'lobbies_for', 'lda_registrant', registrant_id, 'lda_client', client_id, first_start,
  COALESCE(terminated, last_end), 'filing_period', first_posted, last_posted, observation_count,
  role_detail, 'lda:filing', 'publisher_stated',
  {loc('lobbying_filings')} || CASE WHEN episode = 1
    THEN json_object('registrant_id', registrant_id, 'client_id', client_id)
    ELSE json_object('registrant_id', registrant_id, 'client_id', client_id, 'episode', episode) END::VARCHAR, NULL
FROM ({_lda_pairs(filings, episodes=True)})
WHERE terminated IS NULL OR terminated >= first_start
""",
        "lda:filing-lobbyists": f"""
SELECT 'lobbyist_at', 'lda_lobbyist', lobbyist_id, 'lda_registrant', registrant_id, {span},
  NULL, 'lda:filing-lobbyists', 'publisher_stated',
  {loc('lobbying_activity_lobbyists')} || json_object('lobbyist_id', lobbyist_id, 'registrant_id', registrant_id,
    'quarters', [q_from, q_to])::VARCHAR, NULL
FROM ({_quarter_islands(lobbyists, ("lobbyist_id", "registrant_id"))})
UNION ALL
SELECT 'lobbied_for', 'lda_lobbyist', lobbyist_id, 'lda_client', client_id, {span},
  NULL, 'lda:filing-lobbyists', 'publisher_stated',
  {loc('lobbying_activity_lobbyists')} || json_object('lobbyist_id', lobbyist_id, 'client_id', client_id,
    'quarters', [q_from, q_to])::VARCHAR, NULL
FROM ({_quarter_islands(lobbyists, ("lobbyist_id", "client_id"))})
""",
        "lda:affiliated-organizations": mentions("affiliated_organization", "lda:affiliated-organizations",
                                                 "lobbying_affiliated_organizations", "lda-affiliated-org"),
        "lda:foreign-entities": mentions("foreign_entity_interest", "lda:foreign-entities",
                                         "lobbying_foreign_entities", "lda-foreign-entity"),
    }


def _committee_sql(sha: Mapping[str, str]) -> dict[str, str]:
    bioguide = _sql_str(_pattern("bioguide"))
    # Congress n sits from January 3 of 1789 + 2(n - 1) until the next Congress convenes.
    start = "make_date(1789 + 2 * (congress - 1), 1, 3)"
    # Title and rank stay distinct and labelled ("title Chair; rank 1"); a title spicy-regs inferred rather
    # than read from the printed entry says so ("title (inferred) Ranking Member").
    role = ("NULLIF(concat_ws('; ', CASE WHEN NULLIF(TRIM(position), '') IS NOT NULL THEN 'title '"
            " || CASE WHEN position_basis = 'inferred' THEN '(inferred) ' ELSE '' END || TRIM(position) END,"
            " CASE WHEN NULLIF(TRIM(rank), '') IS NOT NULL THEN 'rank ' || TRIM(rank) END), '')")
    return {
        # The committee side is a mention of the congress.gov systemCode until committee entities land.
        "congress:committee-assignments": f"""
SELECT 'committee_member', 'bioguide', bioguide_id, 'org_mention', {_mention('house-committee-code')},
  {start}, ({start.replace('congress - 1', 'congress')} - INTERVAL 1 DAY)::DATE, 'congress',
  MIN(observed_on), MAX(observed_on), COUNT(*), string_agg(DISTINCT role, ' | ' ORDER BY role),
  'congress:committee-assignments', 'publisher_stated',
  'spicy-regs:committee_assignments@sha256:{sha['committee_assignments']}#'
    || json_object('bioguide_id', bioguide_id, 'system_code', MIN(mention_text), 'congress', congress)::VARCHAR,
  MIN(mention_text)
FROM (SELECT bioguide_id, system_code AS mention_text, {normalized_sql('system_code')} AS normalized_text,
        CAST(congress AS INTEGER) AS congress, {role} AS role, TRY_CAST(edition_date AS DATE) AS observed_on
      FROM {{committee_assignments}} WHERE regexp_full_match(bioguide_id, {bioguide}) AND NULLIF(system_code, '') IS NOT NULL)
GROUP BY bioguide_id, normalized_text, congress
""",
    }


REVIEW_COLUMNS = (
    "category", "reason", "entity_kind", "left_source_system", "left_source_identifier", "right_source_system",
    "right_source_identifier", "proposed", "locator", "detail",
)


def _review_sql(sha: Mapping[str, str], chosen: Sequence[str]) -> list[str]:
    """Pre-resolution review rows (land in linked/review-queue), each SELECT yielding REVIEW_COLUMNS."""
    cand, cmte = _sql_str(_pattern("fec_candidate")), _sql_str(_pattern("fec_committee"))
    reg, client = (_sql_str(_pattern(s)) for s in ("lda_registrant", "lda_client"))
    loc = lambda table: f"'spicy-regs:{table}@sha256:{sha[table]}#'"  # noqa: E731
    out = []
    principal = {"fec:candidate-master", "fec:committee-master", "fec:ccl-linkage"} & set(chosen)
    if principal:
        # I5: two sources naming different principal committees for one candidate and cycle are different keys,
        # so the projection's within-key conflict flag never sees them. Compared here, before endpoint resolution.
        claims = {
            "fec:candidate-master": f"""SELECT 'fec:candidate-master' AS asserted_by, candidate_id AS cand, cycle,
                principal_committee_id AS cmte, {loc('fec_candidate_history')} || json_object('candidate_id', candidate_id,
                'cycle', cycle, 'principal_committee_id', principal_committee_id)::VARCHAR AS locator
              FROM {{fec_candidate_history}} WHERE regexp_full_match(candidate_id, {cand})
                AND regexp_full_match(principal_committee_id, {cmte})""",
            "fec:committee-master": f"""SELECT 'fec:committee-master', candidate_id, cycle, committee_id,
                {loc('fec_committee_history')} || json_object('committee_id', committee_id, 'cycle', cycle,
                'candidate_id', candidate_id, 'designation', designation)::VARCHAR
              FROM {{fec_committee_history}} WHERE designation = 'P' AND regexp_full_match(candidate_id, {cand})
                AND regexp_full_match(committee_id, {cmte})""",
            "fec:ccl-linkage": f"""SELECT 'fec:ccl-linkage', subject_id, cycle, object_id,
                {loc('fec_relationships')} || json_object('source_family', 'linkage', 'candidate_id', subject_id,
                'cycle', cycle, 'committee_id', object_id)::VARCHAR
              FROM {{fec_relationships}} WHERE source_family = 'linkage' AND value_status = 'reported'
                AND relationship_type = 'principal_campaign_committee' AND regexp_full_match(subject_id, {cand})
                AND regexp_full_match(object_id, {cmte})""",
        }
        union = " UNION ALL ".join(claims[a] for a in sorted(principal))
        out.append(f"""
WITH c AS (SELECT DISTINCT * FROM ({union}) AS u(asserted_by, cand, cycle, cmte, locator)),
d AS (SELECT cand, cycle FROM c GROUP BY cand, cycle HAVING COUNT(DISTINCT cmte) > 1)
SELECT 'relationship-source-conflict',
  'Sources name different principal campaign committees for one candidate and cycle; every claim is listed with its locator.',
  'person', 'fec_candidate', d.cand, 'fec_committee',
  COALESCE(MIN(c.cmte) FILTER (c.asserted_by = 'fec:candidate-master'), MIN(c.cmte)), 'unsure',
  string_agg(c.locator, ' | ' ORDER BY c.asserted_by, c.cmte, c.locator),
  'cycle ' || d.cycle || ': ' || string_agg(DISTINCT c.asserted_by || ' -> ' || c.cmte, '; ' ORDER BY c.asserted_by || ' -> ' || c.cmte)
FROM d JOIN c USING (cand, cycle) GROUP BY d.cand, d.cycle""")
    if "lda:filing" in chosen:
        # I6: a stated termination is kept; a filing period starting after it (or a termination before the first
        # period, which holds the pair) is a date anomaly for review, both filings cited.
        out.append(f"""
SELECT CASE WHEN terminated < first_start THEN 'lda-termination-before-first-period' ELSE 'lda-filing-after-termination' END,
  CASE WHEN terminated < first_start
       THEN 'The stated termination precedes the first filing period: no episode lands for the pair.'
       ELSE 'A filing period starts after the stated termination; the episode keeps the stated date.' END,
  'organization', 'lda_client', client_id, 'lda_registrant', registrant_id, 'unsure',
  {loc('lobbying_filings')} || json_object('termination_filing', termination_filing, 'last_filing', last_filing)::VARCHAR,
  'terminated ' || terminated || '; first period ' || first_start || '; last period from ' || last_start
FROM ({_lda_pairs(_lda_filings(reg, client))})
WHERE terminated IS NOT NULL AND (terminated < first_start OR last_start > terminated)""")
    # I9: a nonblank publisher name the shared rule normalizes to nothing never becomes a mention; it is kept here.
    names = []
    if "fec:committee-master" in chosen:
        names.append(f"""SELECT 'fec-connected-org' AS family, 'fec_committee' AS sys, committee_id AS id,
            connected_organization_name AS name, {loc('fec_committee_history')} || json_object('committee_id',
            committee_id, 'cycle', cycle)::VARCHAR AS locator FROM {{fec_committee_history}}""")
    for asserter, table, family in (("lda:affiliated-organizations", "lobbying_affiliated_organizations", "lda-affiliated-org"),
                                    ("lda:foreign-entities", "lobbying_foreign_entities", "lda-foreign-entity")):
        if asserter in chosen:
            names.append(f"""SELECT '{family}', 'lda_client', f.client_id, t.name,
                {loc(table)} || json_object('filing_uuid', t.filing_uuid)::VARCHAR
              FROM {{{table}}} AS t JOIN {{lobbying_filings}} AS f USING (filing_uuid)""")
    if names:
        out.append(f"""
SELECT 'mention-unnormalizable', 'A nonblank publisher name normalizes to nothing under ' || {_sql_str(NAME_RULE)} || '; no mention was minted.',
  'organization', MIN(held).sys, MIN(held).id, NULL, NULL, 'unsure', MIN(held).locator,
  family || ': ' || name || ' (' || COUNT(*) || ' rows)'
FROM (SELECT *, struct_pack(locator := locator, sys := sys, id := id) AS held
      FROM ({' UNION ALL '.join(names)}) AS n(family, sys, id, name, locator))
WHERE NULLIF(TRIM(name), '') IS NOT NULL AND {normalized_sql('name')} = ''
GROUP BY family, name""")
    return out


# The mention family each name-endpoint asserter mints.
MENTION_FAMILIES: Mapping[str, str] = {
    "fec:committee-master": "fec-connected-org",
    "lda:affiliated-organizations": "lda-affiliated-org",
    "lda:foreign-entities": "lda-foreign-entity",
    "congress:committee-assignments": "house-committee-code",
}
_FEC_READS = {  # FEC table -> (party columns, id columns) layer 2 filters on
    "fec_candidate_history": ((), ("candidate_id", "principal_committee_id")),
    "fec_committee_history": ((), ("committee_id",)),
    "fec_relationships": (("subject_type", "object_type"), ("subject_id", "object_id")),
}


def verify_receipts(raw: Path, receipts: Sequence[Mapping[str, Any]], *, expected_index_sha256: str
                    ) -> tuple[dict[str, Path], dict[str, str]]:
    """Each table's exact verified file and digest: the receipt's own path (inside `raw`), its bytes equal to the
    receipt digest AND to the publication index's entry for that family, generation and file.

    The index is the one the repository pins (`expected_index_sha256`, from bundles/phase2.pin.json's
    rl-publication-index), supplied independently of the receipts, so a stale receipt/index pair that agrees
    with itself still refuses (R3). One receipt per table; a table or index path outside `raw`, a second
    receipt for a table, an index other than the pinned one, or a digest the index does not publish refuses."""
    root = raw.resolve()
    index_names = {row.get("index") for row in receipts}
    index_digests = {row.get("index_sha256") for row in receipts}
    if len(index_names) != 1 or len(index_digests) != 1 or None in index_names | index_digests:
        raise ValueError("The receipts must name one pinned publication index and its digest")
    if index_digests != {expected_index_sha256}:
        raise ValueError(f"The receipts name publication index {index_digests.pop()}, not the repository's pinned "
                         f"{expected_index_sha256}")
    index_path = (root / index_names.pop()).resolve()
    if not index_path.is_relative_to(root):
        raise ValueError("The publication index path leaves the raw folder")
    index_bytes = index_path.read_bytes()
    if sha256(index_bytes).hexdigest() != expected_index_sha256:
        raise ValueError("The publication index differs from the repository's pinned digest")
    families = json.loads(index_bytes)["families"]
    paths: dict[str, Path] = {}
    sha: dict[str, str] = {}
    for row in receipts:
        path = (root / row["file"]).resolve()
        if not path.is_relative_to(root):
            raise ValueError(f"Receipt path {row['file']} leaves the raw folder")
        table = path.stem
        if table in paths:
            raise ValueError(f"Two receipts name table {table}: {paths[table].relative_to(root)} and {row['file']}")
        body_sha = sha256(path.read_bytes()).hexdigest()
        if body_sha != row["sha256"]:
            raise ValueError(f"{row['file']} differs from its receipt")
        family = families.get(row["family"]) or {}
        entry = (family.get("tables") or {}).get(path.name) or {}
        if family.get("prefix") != row.get("generation_prefix") or entry.get("sha256") != f"sha256:{body_sha}":
            raise ValueError(f"{row['file']} is not the file the pinned publication index publishes for "
                             f"{row['family']} ({row.get('generation_prefix')})")
        paths[table], sha[table] = path, body_sha
    return paths, sha


def _extraction_sql(sha: Mapping[str, str]) -> dict[str, str]:
    """Each extraction asserter's SELECT, keyed by asserter."""
    return {**_fec_sql(sha), **_lda_sql(sha), **_committee_sql(sha)}


def _bind(sql: str, views: Mapping[str, str]) -> str:
    """Point each `{table}` placeholder at its verified (and for FEC, individual-free) view."""
    for table, view in views.items():
        sql = sql.replace("{" + table + "}", view)
    if "{lobbying_" in sql or "{fec_" in sql or "{committee_" in sql:
        raise ValueError("An extraction reads a table the receipts do not carry")
    return sql


def pinned_publication_index_sha256(pins: Pins) -> str:
    """The publication index digest `pins` names (rl-publication-index; I1: caller threads its snapshot)."""
    return pins["rl-publication-index"].sha256


def extract(raw: Path, out: Path, *, asserters: Sequence[str] | None = None,
            expected_index_sha256: str | None = None) -> dict[str, Any]:
    """Build the relationship bundle files from the digest-verified spicy-regs parquet in `raw`, bound to the
    repository's pinned publication index unless `expected_index_sha256` names another (tests plant one)."""
    import duckdb

    receipts = [json.loads(line) for line in (raw / "receipts.jsonl").read_text().splitlines() if line.strip()]
    check_receipts(receipts)
    paths, sha = verify_receipts(raw, receipts,
                                 expected_index_sha256=expected_index_sha256 or pinned_publication_index_sha256(load_pins()))
    con = duckdb.connect()
    con.execute("SET preserve_insertion_order = false")
    views: dict[str, str] = {}
    for table, path in paths.items():
        require_allowed(table)
        # The read is bound to the exact file whose bytes were verified, never re-derived from the table name.
        con.execute(f"CREATE VIEW {table} AS SELECT * FROM read_parquet({_sql_str(str(path))})")
        views[table] = individual_free(con, table, *_FEC_READS[table]) if table in _FEC_READS else table
    # Every asserter's SQL is written; only the chosen ones run, and _bind refuses one whose table is absent.
    texts = defaultdict(str, sha)
    sql = _extraction_sql(texts)
    unknown = sorted(set(asserters or ()) - set(sql))
    if unknown:
        raise ValueError(f"No extraction SQL for asserters {unknown}")
    chosen = asserters or tuple(sql)
    union = " UNION ALL ".join(f"SELECT * FROM ({_bind(sql[a], views)})" for a in chosen)
    con.execute(f"CREATE TEMP TABLE e AS SELECT * FROM ({union}) AS u({', '.join(EDGE_COLUMNS)})")
    method = _sql_str(METHOD_VERSION)
    con.execute(f"""
CREATE TEMP TABLE edges AS
SELECT *, 'rel-' || sha256(relationship_key || chr(31) || asserted_by || chr(31) || strftime(valid_from, '%Y-%m-%d'))[:16]
  AS relationship_id
FROM (
  SELECT relationship_type,
    CASE WHEN subject_system IN ({', '.join(_sql_str(s) for s, k in SYSTEM_KINDS.items() if k == 'person')}) THEN 'person' ELSE 'organization' END AS subject_kind,
    subject_system, subject_identifier,
    CASE WHEN object_system IN ({', '.join(_sql_str(s) for s, k in SYSTEM_KINDS.items() if k == 'person')}) THEN 'person' ELSE 'organization' END AS object_kind,
    object_system, object_identifier,
    subject_system || ':' || replace(replace(subject_identifier, '%', '%25'), '|', '%7C') || '|' || relationship_type
      || '|' || object_system || ':' || replace(replace(object_identifier, '%', '%25'), '|', '%7C') AS relationship_key,
    CAST(valid_from AS DATE) AS valid_from, CAST(valid_through AS DATE) AS valid_through, validity_basis,
    CAST(first_observed_on AS DATE) AS first_observed_on, CAST(last_observed_on AS DATE) AS last_observed_on,
    CAST(observation_count AS BIGINT) AS observation_count, role_detail, asserted_by, {method} AS method_version,
    native_key AS evidence_locator, assertion_basis, 'internal_evidence_only' AS audience, mention_text
  FROM e
)""")
    # Layer 2's own check: no FEC edge may name a person by name or come from outside FEC's committee records.
    leaked = con.execute("""SELECT COUNT(*) FROM edges WHERE asserted_by LIKE 'fec:%'
        AND (subject_system NOT IN ('fec_candidate', 'fec_committee') OR object_system NOT IN ('fec_committee', 'org_mention'))""").fetchone()[0]
    if leaked:
        raise ValueError(f"Statutory wall: {leaked} FEC edges name an endpoint outside candidates and committees")
    dupes = con.execute("SELECT COUNT(*) - COUNT(DISTINCT relationship_id) FROM edges").fetchone()[0]
    if dupes:
        raise ValueError(f"{dupes} duplicate relationship episodes")
    # Every query runs before any output is replaced: a failing review query leaves the previous outputs (R9).
    reviews = _review_sql(texts, chosen)
    review_union = " UNION ALL ".join(f"SELECT * FROM ({_bind(q, views)})" for q in reviews) or (
        "SELECT " + ", ".join(f"NULL::VARCHAR AS {c}" for c in REVIEW_COLUMNS) + " WHERE FALSE")
    con.execute(f"""CREATE TEMP TABLE review AS SELECT *, {_sql_str(METHOD_VERSION)} AS method_version
        FROM ({review_union}) AS r({', '.join(REVIEW_COLUMNS)})""")
    counts = dict(con.execute("SELECT relationship_type, COUNT(*) FROM edges GROUP BY 1 ORDER BY 1").fetchall())
    summary = {
        "method_version": METHOD_VERSION, "mention_rule": NAME_RULE,
        "inputs": {table: {"sha256": sha[table], "family": SOURCE_TABLES[table]} for table in sorted(sha)},
        "edges_by_type": counts,
        "edges_by_asserter": dict(con.execute("SELECT asserted_by, COUNT(*) FROM edges GROUP BY 1 ORDER BY 1").fetchall()),
        "distinct_keys": con.execute("SELECT COUNT(DISTINCT relationship_key) FROM edges").fetchone()[0],
        "mentions": dict(con.execute("SELECT split_part(object_identifier, ':', 1), COUNT(DISTINCT object_identifier) "
                                     "FROM edges WHERE object_system = 'org_mention' GROUP BY 1 ORDER BY 1").fetchall()),
        "review_by_category": dict(con.execute("SELECT category, COUNT(*) FROM review GROUP BY 1 ORDER BY 1").fetchall()),
    }
    summary["held_lobbies_for_pairs"] = summary["review_by_category"].get("lda-termination-before-first-period", 0)
    out.mkdir(parents=True, exist_ok=True)
    # Every output is staged first, then each replaces its final name in turn and SUMMARY.json is written last:
    # three sequential renames and a write, not one atomic move. An interruption between them can leave new and old
    # files interleaved in `out`. The landing reads these files only through their bundles/phase2.pin.json digests,
    # so a mixed set refuses there; re-run the extraction rather than re-pinning it.
    names = ["relationship_edges.parquet", "relationship_mentions.parquet", "relationship_review.parquet"]
    if "fec_committee_history" in views:
        # E3 section 2's landing gate: the cycles each FEC committee files in (first and last), so a name match to a
        # committee lands only where the target existed during the cycles the naming committee named it.
        con.execute(f"""CREATE TEMP TABLE committee_cycles AS
            SELECT committee_id, MIN(cycle) AS first_cycle, MAX(cycle) AS last_cycle,
              string_agg(DISTINCT COALESCE(designation, '-'), '' ORDER BY COALESCE(designation, '-')) AS designations
            FROM {views['fec_committee_history']} WHERE regexp_full_match(committee_id, {_sql_str(_pattern('fec_committee'))})
            GROUP BY committee_id""")
        names.append("committee_cycles.parquet")
    staged = {name: out / f".{name}.partial" for name in names}
    con.execute(f"""COPY (SELECT * EXCLUDE (mention_text) FROM edges ORDER BY relationship_id)
        TO {_sql_str(str(staged['relationship_edges.parquet']))} (FORMAT parquet, COMPRESSION zstd)""")
    con.execute(f"""COPY (
  SELECT 'org_mention' AS mention_system, object_identifier AS mention_identifier,
    split_part(object_identifier, ':', 1) AS mention_family, MIN(mention_text) AS mention_text,
    {normalized_sql('MIN(mention_text)')} AS normalized_text, {_sql_str(NAME_RULE)} AS rule_version,
    COUNT(*) AS edge_count, MIN(evidence_locator) AS locator
  FROM edges WHERE object_system = 'org_mention' GROUP BY object_identifier ORDER BY mention_identifier
) TO {_sql_str(str(staged['relationship_mentions.parquet']))} (FORMAT parquet, COMPRESSION zstd)""")
    con.execute(f"""COPY (SELECT * FROM review ORDER BY ALL)
        TO {_sql_str(str(staged['relationship_review.parquet']))} (FORMAT parquet, COMPRESSION zstd)""")
    if "committee_cycles.parquet" in staged:
        con.execute(f"""COPY (SELECT * FROM committee_cycles ORDER BY committee_id)
            TO {_sql_str(str(staged['committee_cycles.parquet']))} (FORMAT parquet, COMPRESSION zstd)""")
    for name, path in staged.items():
        path.replace(out / name)
    (out / "SUMMARY.json").write_text(json.dumps(summary, indent=2, sort_keys=True) + "\n")
    return summary


# --- Landing ---------------------------------------------------------------------------------------

EDGE_BUNDLE, MENTION_BUNDLE, RECEIPT_BUNDLE, REVIEW_BUNDLE = "rl-edges", "rl-mentions", "rl-receipts", "rl-review"


@dataclass(frozen=True, slots=True)
class RelationshipLanding:
    edges: Any  # pyarrow.Table in the linked/entity-relationships column order (source_sha256 set)
    mentions: Any  # pyarrow.Table in the source/relationship-mentions shape
    sources: frozenset[str]
    review: tuple[dict[str, Any], ...] = ()  # linked/review-queue rows the extraction routed to review


def review_rows(pins: Pins, name: str) -> tuple[dict[str, Any], ...]:
    """linked/review-queue rows from a pinned review file in RL0's review shape (REVIEW_COLUMNS + method_version)."""
    review_sha = pins[name].sha256
    return tuple({
        **{k: row[k] for k in ("category", "reason", "entity_kind", "left_source_system", "left_source_identifier",
                               "right_source_system", "right_source_identifier", "proposed", "method_version",
                               "locator", "detail")},
        "queue_id": "rq-" + sha256("|".join(str(row[k]) for k in (
            "category", "entity_kind", "left_source_system", "left_source_identifier", "right_source_system",
            "right_source_identifier", "method_version", "locator", "detail")).encode()).hexdigest()[:16],
        "evidence_grade": None, "source_sha256": review_sha,
    } for row in pins.table(name).to_pylist())


@pinned_once  # H3/I1: keyed by, and read through, one pin snapshot
def landed_relationships(pins: Pins) -> RelationshipLanding:
    """The pinned relationship bundle, column-wise: every edge and mention, never per-row dicts."""
    import pyarrow as pa

    if EDGE_BUNDLE not in pins:
        return RelationshipLanding(None, None, frozenset())
    check_receipts([json.loads(line) for line in pins.bytes(RECEIPT_BUNDLE).decode().splitlines() if line.strip()])
    edges = pins.table(EDGE_BUNDLE)
    edges = edges.append_column("source_sha256", pa.array([pins[EDGE_BUNDLE].sha256] * edges.num_rows, pa.string()))
    mentions = pins.table(MENTION_BUNDLE)
    mentions = mentions.append_column("source_sha256",
                                      pa.array([pins[MENTION_BUNDLE].sha256] * mentions.num_rows, pa.string()))
    review = review_rows(pins, REVIEW_BUNDLE) if REVIEW_BUNDLE in pins else ()
    return RelationshipLanding(edges, mentions, frozenset({pins[EDGE_BUNDLE].sha256, pins[MENTION_BUNDLE].sha256}),
                               review)


PROPOSAL_METHOD = "mention-name-exact@1"
# D7: FEC connected-organization names are proposed (never applied) when their normalized text equals the
# normalized label of exactly one organization; the owner approves the category after a precision read.
PROPOSAL_FAMILIES = {"fec-connected-org": "connected-org-name-match"}
# Already-settled E3 section 2 connected-org matches (seed-v23..seed-v31) whose target was unique before
# RL4 reporting-owner orgs (ss-q1o3) and Wave 2 sec-owner-kind orgs (seed-v32) minted a second entity
# carrying the same normalized legal name across registries (SAM UEI vs SEC CIK). Preserving the settled
# target keeps guard:judgement-history-preserved and guard:settled-queue-rows-preserved intact until
# SAM<->SEC reconciliation merges the two registry records.
SETTLED_MENTION_TARGETS: Mapping[str, tuple[str, str]] = {
    "fec-connected-org:4c83dc5db5d2db26": ("sam", "MSYJX48BX3G6"),  # AMERICAN AIRLINES, INC.
    "fec-connected-org:8a0e253f8ab50b9b": ("sam", "JD7QTHZX2CM7"),  # UNITED AIRLINES, INC.
    "fec-connected-org:d179d74130d37e01": ("sam", "LV3QB6H9MJQ9"),  # LIBERTY MUTUAL INSURANCE CO
}


def mention_proposals(mentions: Any, labels: Any, identifiers: Any) -> list[dict[str, Any]]:
    """Queue rows proposing mention = organization where one organization alone carries the mention's text.

    One hash join of mentions to normalized labels (O(M + L)); never pairwise. `labels` and `identifiers`
    are Arrow tables in the linked shapes; the right side of a proposal is the organization's primary anchor.
    Already-settled E3 section 2 mention targets (SETTLED_MENTION_TARGETS) remain preserved if a later wave
    mints a second organization in another registry with the same normalized label.
    """
    import duckdb

    if mentions is None or mentions.num_rows == 0:
        return []
    con = duckdb.connect()
    con.register("mentions", mentions)
    con.register("labels", labels)
    con.register("ids", identifiers)
    families = ", ".join(_sql_str(f) for f in PROPOSAL_FAMILIES)
    categories = " ".join(f"WHEN '{f}' THEN '{c}'" for f, c in PROPOSAL_FAMILIES.items())
    settled_cte = (
        "settled(mention_identifier, source_system, source_identifier) AS (VALUES "
        + ", ".join(f"({_sql_str(mid)}, {_sql_str(sys)}, {_sql_str(val)})"
                    for mid, (sys, val) in sorted(SETTLED_MENTION_TARGETS.items()))
        + ")"
        if SETTLED_MENTION_TARGETS
        else "settled AS (SELECT NULL::VARCHAR AS mention_identifier, NULL::VARCHAR AS source_system, "
             "NULL::VARCHAR AS source_identifier WHERE FALSE)"
    )
    rows = con.execute(f"""
WITH lab AS (
  SELECT DISTINCT entity_id, {normalized_sql('label')} AS n, label FROM labels
  WHERE entity_kind = 'organization' AND label_kind IN ('canonical', 'dba', 'former', 'short', 'alias')
),
uniq AS (SELECT n, MIN(entity_id) AS entity_id, MIN(label) AS label FROM lab GROUP BY n HAVING COUNT(DISTINCT entity_id) = 1),
anchor AS (SELECT org_id, source_system, source_identifier FROM ids WHERE entity_kind = 'organization' AND is_primary),
{settled_cte},
settled_match AS (
  SELECT m.mention_identifier, a.org_id AS entity_id, MIN(lab.label) AS label
  FROM mentions AS m
  JOIN settled AS s ON s.mention_identifier = m.mention_identifier
  JOIN anchor AS a ON a.source_system = s.source_system AND a.source_identifier = s.source_identifier
  JOIN lab ON lab.entity_id = a.org_id AND lab.n = m.normalized_text
  LEFT JOIN uniq AS u ON u.n = m.normalized_text
  WHERE m.mention_family IN ({families}) AND u.n IS NULL
  GROUP BY m.mention_identifier, a.org_id
),
matched AS (
  SELECT m.mention_family, m.mention_system, m.mention_identifier, m.mention_text, m.locator,
    u.label, a.source_system, a.source_identifier, m.source_sha256
  FROM mentions AS m JOIN uniq AS u ON u.n = m.normalized_text JOIN anchor AS a ON a.org_id = u.entity_id
  WHERE m.mention_family IN ({families})
  UNION ALL
  SELECT m.mention_family, m.mention_system, m.mention_identifier, m.mention_text, m.locator,
    sm.label, a.source_system, a.source_identifier, m.source_sha256
  FROM mentions AS m JOIN settled_match AS sm ON sm.mention_identifier = m.mention_identifier
  JOIN anchor AS a ON a.org_id = sm.entity_id
)
SELECT CASE mention_family {categories} END AS category, mention_system, mention_identifier, mention_text,
  locator, label, source_system, source_identifier, source_sha256
FROM matched
ORDER BY mention_identifier""").fetchall()
    out = []
    for category, msys, mid, text, locator, label, asys, aid, source_sha256 in rows:
        left, right = sorted(((msys, mid), (asys, aid)))
        out.append({
            "queue_id": "rq-" + sha256("|".join(str(p) for p in (category, "organization", *left, *right,
                                                                 PROPOSAL_METHOD, locator)).encode()).hexdigest()[:16],
            "category": category,
            "reason": "The mention's normalized text equals the normalized label of exactly one organization (D7): a proposal, never applied by name.",
            "entity_kind": "organization",
            "left_source_system": left[0], "left_source_identifier": left[1],
            "right_source_system": right[0], "right_source_identifier": right[1],
            "proposed": "positive", "evidence_grade": "E5", "method_version": PROPOSAL_METHOD, "locator": locator,
            "detail": f"FEC wrote {text!r}; the organization's label is {label!r}.", "source_sha256": source_sha256,
        })
    return out


CYCLES_BUNDLE = "rl-committee-cycles"


def rule_name_matches(proposals: Sequence[Mapping[str, Any]], pins: Pins
                      ) -> tuple[dict[str, str], list[dict[str, Any]], dict[str, int]]:
    """E3 section 2 (owner ruling 2026-12-05) over the connected-organization name proposals: (queue_id -> ruling, the
    judgements the rulings land, counts).

    A. A multi-word name matching exactly one organization's label resolves the mention by an E5 positive; for a
       committee target only where the target's filing cycles overlap the cycles the naming committee named it in
       (rl-committee-cycles), else held. B. A committee naming itself carries no information: closed, no edge.
    C. A one-word name matching an IPEDS school is a surname, not the school: an E5 negative. D. Any other one-word name
       may be a sole proprietor's (statutory wall): held, read individually.
    """
    from datetime import UTC, datetime

    cycles = {r["committee_id"]: (r["first_cycle"], r["last_cycle"])
              for r in pins.rows(CYCLES_BUNDLE, ["committee_id", "first_cycle", "last_cycle"])}
    decided, judgements, counts = {}, [], defaultdict(int)
    for row in proposals:
        if row["category"] != PROPOSAL_FAMILIES["fec-connected-org"]:
            raise ValueError(f"E3 s2 rules only connected-org proposals, not {row['category']}")
        mention, target = sorted(((row["left_source_system"], row["left_source_identifier"]),
                                  (row["right_source_system"], row["right_source_identifier"])),
                                 key=lambda node: node[0] != "org_mention")
        stated = json.loads(row["locator"].split("#", 1)[1])
        words = [w for w in "".join(c if c.isalnum() else " " for c in stated["connected_organization_name"]).split()]
        if target == ("fec_committee", stated["committee_id"]):
            ruling = "e3-s2-b-self-reference"
        elif len(words) == 1:
            ruling = "e3-s2-c-surname-negative" if target[0] == "ipeds_unitid" else "e3-s2-d-one-word-held"
        elif target[0] == "fec_committee" and not (
                (span := cycles.get(target[1])) and stated["cycles"][0] <= span[1] and span[0] <= stated["cycles"][1]):
            ruling = "e3-s2-a-cycle-held"
        else:
            ruling = "e3-s2-a-landed"
        decided[row["queue_id"]] = ruling
        counts[f"{ruling} {target[0]}"] += 1
        if ruling in ("e3-s2-a-landed", "e3-s2-c-surname-negative"):
            positive = ruling == "e3-s2-a-landed"
            judgements.append({
                "kind": "organization", "left": target, "right": mention, "judgement": "positive" if positive else "negative",
                "grade": "E5", "method": PROPOSAL_METHOD, "created_at": datetime(2026, 12, 5, 12, tzinfo=UTC),
                "actor": "owner:e3-class-ruling", "audience": "internal_evidence_only",
                "rationale": (f"{row['detail']} " + (
                    "A multi-word name equal to exactly one organization's label" + (
                        f", the committee filing in cycles {span[0]}-{span[1]} that overlap the named cycles "
                        f"{stated['cycles'][0]}-{stated['cycles'][1]}" if target[0] == "fec_committee" else "")
                    + ": the mention resolves to it." if positive else
                    "A one-word surname, not the school.") + " Owner class ruling, queue-pass/SHEETS.md section 2."),
            })
    return decided, judgements, dict(counts)


COMMITTEE_MENTION_FAMILY = "house-committee-code"
COMMITTEE_ERA_BUNDLE = "gb-committee-era"


def committee_era_corroboration(pins: Pins) -> dict[str, bool]:
    """systemCode -> whether congress-legislators' era names agree with congress.gov on every Congress GOV-B
    could compare (at least one, none disagreeing), read from `pins` (I1: caller threads its snapshot)."""
    if COMMITTEE_ERA_BUNDLE not in pins:
        return {}
    verdicts: dict[str, list[bool | None]] = {}
    for row in pins.rows(COMMITTEE_ERA_BUNDLE, ["system_code", "name_agrees"]):
        verdicts.setdefault(row["system_code"], []).append(row["name_agrees"])
    return {code: any(v is True for v in vs) and not any(v is False for v in vs) for code, vs in verdicts.items()}
COMMITTEE_MENTION_METHOD = "committee-landing@gov-b-f58afaf8d388"


def committee_mention_judgements(mentions: Any, committee_codes: frozenset[str],
                                 corroboration: Mapping[str, bool]) -> tuple[list[dict[str, Any]], dict[str, int]]:
    """RL0's recorded upgrade: one positive judgement per committee-seat mention whose systemCode is a landed
    committee (house_committee), so committee_member edges answer through mention resolution.

    The mention text is the congress.gov systemCode itself; the grade follows GOV-B's era corroboration:
    E4 where the congress-legislators era names agree with congress.gov on every corroborated Congress,
    E5 where the code has no corroborating era (or a disagreeing one).
    """
    from datetime import UTC, datetime

    rows = [r for r in mentions.to_pylist() if r["mention_family"] == COMMITTEE_MENTION_FAMILY]
    out, counts = [], {"mentions": len(rows), "judged": 0, "no committee entity": 0}
    for r in rows:
        code = r["mention_text"].strip()
        if normalize_name(code) != r["normalized_text"] or code not in committee_codes:
            counts["no committee entity"] += 1
            continue
        corroborated = corroboration.get(code, False)
        grade = "E4" if corroborated else "E5"
        counts[f"grade {grade}"] = counts.get(f"grade {grade}", 0) + 1
        out.append({
            "kind": "organization", "left": ("house_committee", code), "right": (r["mention_system"], r["mention_identifier"]),
            "judgement": "positive", "grade": grade, "method": COMMITTEE_MENTION_METHOD,
            "created_at": datetime(2026, 12, 5, tzinfo=UTC), "actor": "reconciler:ss-wjng",
            "audience": "internal_evidence_only",
            "rationale": f"The committee-seat mention's text is the congress.gov systemCode {code}, the landed "
                         f"committee's anchor ({'era names corroborated by congress-legislators' if corroborated else 'no corroborating era'}).",
        })
    counts["judged"] = len(out)
    return out, counts


# --- RL4: SEC Forms 3/4/5 insider standing roles ---------------------------------------------------

RL4_EDGES, RL4_ISSUERS, RL4_RECEIPTS, RL4_FILINGS = ("rl4-standing-edges", "rl4-issuer-ciks", "rl4-receipts",
                                                     "rl4-filing-edges")
RL4_ASSERTER = "sec:forms345"
RL4_METHOD = "rl4-standing@1"
# The owner-kind rule (ss-wjng D-RL4-b, applied to every flag): the bundle's strong organization tokens make
# an owner an organization; a person-shaped name with a weaker organization marker (or a CIK that is also an
# issuer) is ambiguous and goes to the queue (`sec-owner-kind`); every other owner is a person.
ORG_TOKENS = r"\b(LLC|L\.?L\.?C|L\.?P|INC|CORP|LTD|FUND|TRUST|HOLDINGS|PARTNERS|MANAGEMENT)\b"
WEAK_ORG_MARKERS = (r"(\b(CAPITAL|GROUP|ADVISORS|ADVISERS|VENTURES|BANK|PLC|COMPANY|CO|ASSOCIATES|INVESTMENTS?|"
                    r"FOUNDATION|LLP|GMBH|AG|SA|NV|BV|LIMITED|CORPORATION|INCORPORATED|PARTNERSHIP|ESTATE)\b|[0-9&/])")
RL4_TYPES = ("director_of", "officer_of", "ten_percent_owner_of")
# E3 section 5's buckets of a Forms 3/4/5 'other' role over its verbatim text (the sheet's q33): B a pointer or blank (the
# meaning is in remarks the build does not carry), C former or ceased, A everything else (self-describing).
_ROLE_TEXT = "lower(array_to_string(list_sort(s.role_details), '; '))"
OTHER_ROLE_BUCKET = (
    f"(CASE WHEN trim(COALESCE({_ROLE_TEXT}, ''), ' ' || chr(39)) = '' THEN 'B' "
    f"WHEN regexp_matches({_ROLE_TEXT}, 'see (remark|footnote|explanation|attached|exhibit|note)') THEN 'B' "
    f"WHEN regexp_matches({_ROLE_TEXT}, 'former|retired|resigned|ceased') THEN 'C' ELSE 'A' END)")
# BUNDLE.md counts the landing reconciles against before it lands anything.
RL4_EXPECTED = {"edges": 87_302, "other": 2_901, "self": 29, "issuers": 6_606}


def open_window_refusal(con: Any, years: int) -> str | None:
    """G4: why the standing roles `s` cannot carry the open-ended predicate exactly, or None.

    An as-of read qualifies a role on its most recent filing on or before as_of, within `years`. Over the role's
    filing dates d1 < ... < dn that holds exactly for as_of in the union of [d_i, d_i + years]; when no two
    consecutive filings lie more than `years` apart the union is one interval, [first_filed, last_filed + years],
    so first_observed_on and last_observed_on decide it with no per-filing column. Refuses unless every standing
    role's first/last filing dates and filing count reconcile with its filings `f`, and no gap exceeds the window.
    H2: the proof holds only over dated evidence (a NULL date reconciles under IS DISTINCT FROM and makes the gap
    test NULL, i.e. false), so it refuses first when any filing date or any role's first/last filing date is NULL.
    """
    undated, unreconciled, gapped = con.execute(f"""
WITH g AS (
  SELECT subject_identifier, object_identifier, relationship_type, MIN(filing_date) AS mn, MAX(filing_date) AS mx,
    COUNT(DISTINCT evidence_locator) AS n, COALESCE(bool_or(wide), FALSE) AS wide
  FROM (SELECT *, filing_date > LAG(filing_date) OVER (PARTITION BY subject_identifier, object_identifier,
          relationship_type ORDER BY filing_date) + INTERVAL '{years} years' AS wide FROM f)
  GROUP BY ALL)
SELECT (SELECT COUNT(*) FROM f WHERE filing_date IS NULL)
         + COUNT(*) FILTER (s.first_filed IS NULL OR s.last_filed IS NULL),
  COUNT(*) FILTER (g.mn IS DISTINCT FROM s.first_filed OR g.mx IS DISTINCT FROM s.last_filed
                   OR g.n IS DISTINCT FROM s.observation_count),
  COUNT(*) FILTER (g.wide)
FROM s LEFT JOIN g USING (subject_identifier, object_identifier, relationship_type)""").fetchone()
    if undated:
        return (f"{undated} RL4 filing or standing-role first/last filing dates are NULL: the open-ended predicate "
                "is proven only over dated filings")
    if unreconciled:
        return f"{unreconciled} RL4 standing roles do not reconcile with their filings (first/last filed, count)"
    if gapped:
        return (f"{gapped} RL4 standing roles have consecutive filings more than {years} years apart: first and "
                "last filing no longer decide the open-ended predicate; land their filing dates first")
    return None


@dataclass(frozen=True, slots=True)
class InsiderLanding:
    edges: Any  # pyarrow.Table in the linked/entity-relationships shape (source_sha256 set)
    owners: Any  # pyarrow.Table: cik, name, kind ('person' | 'organization' | 'ambiguous'), edges
    issuers: Any  # pyarrow.Table: cik, issuer_name
    held: Any  # pyarrow.Table: held edges (other flag, ambiguous owner, no usable period) with a reason
    sources: frozenset[str]
    counts: dict[str, int]
    sec_owner_kind: Any = None  # SecOwnerKindLanding over the initially ambiguous sec-owner-kind CIKs


@pinned_once  # H3/I1: keyed by, and read through, one pin snapshot
def landed_insiders(pins: Pins) -> InsiderLanding | None:
    """The pinned RL4 bundle, column-wise: owner kinds, landable edges and the held rest (BUNDLE.md reconciled)."""
    import duckdb
    import pyarrow as pa

    if RL4_EDGES not in pins:
        return None
    require_base_edges(pins, "ACQ-RL4")
    edges_sha = pins[RL4_EDGES].sha256
    edges_table = pins.table(RL4_EDGES)
    issuers_table = pins.table(RL4_ISSUERS)
    con = duckdb.connect()
    con.register("s", edges_table)
    con.register("i", issuers_table)
    got = dict(zip(("edges", "other", "self", "issuers"), con.execute(
        "SELECT COUNT(*), COUNT(*) FILTER (relationship_type = 'other'), COUNT(*) FILTER (self_edge), "
        "(SELECT COUNT(*) FROM i) FROM s").fetchone(), strict=True))
    if got != RL4_EXPECTED:
        raise ValueError(f"RL4 bundle counts {got} do not reconcile with BUNDLE.md {RL4_EXPECTED}")
    bad = con.execute("SELECT COUNT(*) FROM s WHERE subject_system <> 'sec_insider_cik' OR object_system <> 'sec' "
                      "OR relationship_type NOT IN ('director_of', 'officer_of', 'ten_percent_owner_of', 'other')"
                      ).fetchone()[0]
    if bad:
        raise ValueError(f"{bad} RL4 edges fall outside the owner->issuer role shapes")
    con.register("f", pins.table(RL4_FILINGS))
    if refusal := open_window_refusal(con, OPEN_ENDED_ROLES[RL4_ASSERTER]):
        raise ValueError(refusal)
    cik = _sql_str(_pattern("sec"))
    # E3 section 8: the owners the owner re-kinded from person to organization (rulings.S8_REKINDED).
    rekinded = ", ".join(_sql_str(c) for c in sorted(S8_REKINDED))
    con.execute(f"""
CREATE TEMP TABLE owners AS
SELECT subject_identifier AS cik, MAX(owner_name) AS name, COUNT(*) AS edges,
  CASE WHEN subject_identifier IN ({rekinded}) THEN 'organization'
       WHEN regexp_matches(upper(MAX(owner_name)), {_sql_str(ORG_TOKENS)}) THEN 'organization'
       WHEN regexp_matches(upper(MAX(owner_name)), {_sql_str(WEAK_ORG_MARKERS)})
         OR subject_identifier IN (SELECT source_identifier FROM i) OR COUNT(DISTINCT owner_name) > 1
         OR NOT regexp_full_match(subject_identifier, {cik}) THEN 'ambiguous'
       ELSE 'person' END AS kind
FROM s WHERE NOT self_edge GROUP BY subject_identifier""")
    # Wave 2 (ss-szz0): fail-closed triage of the initially ambiguous `sec-owner-kind` owners.
    # Lockstep with landing.py: newly resolved organizations/persons land their edges and update `sec-role-other`.
    from spicyentities.sec_owner_kind import classify_sec_owners_from_edges

    amb_ciks = frozenset(r[0] for r in con.execute("SELECT cik FROM owners WHERE kind = 'ambiguous'").fetchall())
    known_issuers = frozenset(issuers_table["source_identifier"].to_pylist())
    sec_ok = classify_sec_owners_from_edges(
        edges_table,
        known_issuer_ciks=known_issuers,
        known_sec_org_ciks=frozenset(),
        target_ciks=amb_ciks,
        source_sha256=edges_sha,
    )
    resolved_pairs = [(c, k) for c, k in sec_ok.owner_kind_by_cik.items() if k != "ambiguous"]
    if resolved_pairs:
        con.register("owner_kind_updates", pa.table({
            "cik": pa.array([c for c, _ in resolved_pairs], pa.string()),
            "new_kind": pa.array([k for _, k in resolved_pairs], pa.string()),
        }))
        con.execute("UPDATE owners SET kind = u.new_kind FROM owner_kind_updates AS u WHERE owners.cik = u.cik")
    loc = f"'sec-dera:insider_transactions_form345@sha256:{edges_sha}#'"
    # E3 section 5: an 'other' role whose text describes itself lands verbatim as insider_other_role_of; a former or
    # ceased one lands as former_insider_role_of (ended at last-seen, never assumed open); a pointer ("see remarks")
    # or blank stays held. Either lands only where an unflagged role would (a decided owner kind, a usable period).
    con.execute(f"""
CREATE TEMP TABLE typed AS
SELECT *, CASE WHEN relationship_type <> 'other' THEN relationship_type
               WHEN other_bucket = 'A' THEN 'insider_other_role_of'
               WHEN other_bucket = 'C' THEN 'former_insider_role_of' END AS landed_type
FROM (
SELECT s.*, o.kind AS owner_kind, CASE WHEN s.relationship_type = 'other' THEN {OTHER_ROLE_BUCKET} END AS other_bucket,
  CASE WHEN s.self_edge THEN 'self-edge'
       WHEN s.relationship_type = 'other' AND {OTHER_ROLE_BUCKET} = 'B' THEN 'other-flag'
       WHEN o.kind = 'ambiguous' THEN 'owner-kind'
       WHEN COALESCE(s.form3_stated_start, s.first_seen) IS NULL OR s.last_seen IS NULL
         OR COALESCE(s.form3_stated_start, s.first_seen) > s.last_seen THEN 'no-usable-period'
  END AS hold
FROM s LEFT JOIN owners AS o ON o.cik = s.subject_identifier)""")
    edges = con.execute(f"""
SELECT relationship_id, relationship_key, relationship_type, subject_kind, subject_system, subject_identifier,
  object_kind, object_system, object_identifier, valid_from, valid_through, validity_basis, first_observed_on,
  last_observed_on, observation_count, role_detail, asserted_by, method_version, evidence_locator, assertion_basis,
  audience, {_sql_str(edges_sha)} AS source_sha256
FROM (
  SELECT *, 'rel-' || sha256(relationship_key || chr(31) || asserted_by || chr(31) || strftime(valid_from, '%Y-%m-%d'))[:16]
    AS relationship_id
  FROM (
    SELECT landed_type AS relationship_type,
      CASE owner_kind WHEN 'person' THEN 'person' ELSE 'organization' END AS subject_kind,
      CASE owner_kind WHEN 'person' THEN 'sec_person' ELSE 'sec' END AS subject_system,
      subject_identifier, 'organization' AS object_kind, 'sec' AS object_system, object_identifier,
      (CASE owner_kind WHEN 'person' THEN 'sec_person' ELSE 'sec' END) || ':' || subject_identifier || '|'
        || landed_type || '|sec:' || object_identifier AS relationship_key,
      COALESCE(form3_stated_start, first_seen) AS valid_from, last_seen AS valid_through,
      CASE WHEN form3_stated_start IS NOT NULL THEN 'stated' ELSE 'observed_span' END AS validity_basis,
      first_filed AS first_observed_on, last_filed AS last_observed_on, observation_count,
      NULLIF(array_to_string(list_sort(role_details), '; '), '') AS role_detail,
      {_sql_str(RL4_ASSERTER)} AS asserted_by, {_sql_str(RL4_METHOD)} AS method_version,
      {loc} || json_object('owner_cik', subject_identifier, 'issuer_cik', object_identifier,
        'relationship', relationship_type, 'accessions', len(evidence_accessions),
        'first_accession', list_sort(evidence_accessions)[1], 'last_accession', list_sort(evidence_accessions)[-1],
        'quarters', asserted_by_quarters)::VARCHAR AS evidence_locator,
      'publisher_stated' AS assertion_basis, 'internal_evidence_only' AS audience
    FROM typed WHERE hold IS NULL
  )
) ORDER BY relationship_id""").to_arrow_table()
    held = con.execute("SELECT hold, subject_identifier, object_identifier, relationship_type, owner_name, issuer_name, "
                       "role_details, first_seen, last_seen, other_bucket FROM typed "
                       "WHERE hold IS NOT NULL OR relationship_type = 'other' "
                       "ORDER BY hold NULLS FIRST, subject_identifier, object_identifier, relationship_type").to_arrow_table()
    counts = dict(con.execute("SELECT COALESCE(hold, 'landed'), COUNT(*) FROM typed GROUP BY 1").fetchall())
    counts |= {f"other:{b}:{h or 'landed'}": n for b, h, n in con.execute(
        "SELECT other_bucket, hold, COUNT(*) FROM typed WHERE relationship_type = 'other' GROUP BY ALL").fetchall()}
    counts |= {f"owners:{k}": n for k, n in con.execute("SELECT kind, COUNT(*) FROM owners GROUP BY 1").fetchall()}
    return InsiderLanding(
        edges=edges,
        owners=con.execute("SELECT * FROM owners ORDER BY cik").to_arrow_table(),
        issuers=con.execute("SELECT source_identifier AS cik, issuer_name FROM i ORDER BY 1").to_arrow_table(),
        held=held, sources=frozenset({edges_sha, pins[RL4_ISSUERS].sha256}), counts=counts,
        sec_owner_kind=sec_ok)


# --- RL5: USAspending ultimate parents -------------------------------------------------------------

RL5_EDGES, RL5_HELD, RL5_REVIEW, RL5_RECEIPTS = "rl5-edges", "rl5-held", "rl5-review", "rl5-receipts"
RL5_ASSERTERS = ("usaspending:recipient-profile", "usaspending:prime-transaction-parent")
# ACQ-RL5 BUNDLE.md plus followup-children/BUNDLE.md (+3,490 episodes on 2,401 keys, +904 queue rows) and
# out-followup/rl5_summary.json, reconciled before anything lands.
RL5_EXPECTED = {"edges": 19_525, "usaspending:recipient-profile": 10_347, "usaspending:prime-transaction-parent": 9_178,
                "keys": 14_497, "held": 16_878, "route-gov-bodies": 5_026, "held-same-name": 11_852, "queue": 6_651}


RL5_PINS = (RL5_RECEIPTS, RL5_EDGES, RL5_HELD, RL5_REVIEW, "rl5-endpoints", "rl5-summary")
RL5_SEED_FAMILY = "usaspending-recipients"  # the seed input ACQ-RL5 read through the spicy-regs publication index


def require_base_edges(pins: Mapping[str, Any], bundle: str) -> None:
    """H4: the one decision for which relationship bundles land. RL4's and RL5's edges append to the base bundle's
    edges (one column-wise bulk, in its column order), while their other rows (owners, review rows) land by other
    paths; a pinned RL4/RL5 bundle without the base bundle refuses in its landing, which every path reads, so its
    edges and its other rows land together or not at all."""
    if EDGE_BUNDLE not in pins:
        raise ValueError(f"{bundle} is pinned but the base relationship bundle {EDGE_BUNDLE} is not: its edges "
                         "could not land beside its other rows")


def rl5_pins_complete(pins: Mapping[str, Any]) -> bool:
    """G3: False when the manifest pins no ACQ-RL5 file; True when it pins all of them; refuses a partial set (an
    incomplete manifest never silently skips the landing), and (H4) a full set without the base edge bundle."""
    present = {name for name in pins if name.startswith("rl5-")}
    if missing := sorted(set(RL5_PINS) - present):
        if present:
            raise ValueError(f"ACQ-RL5 pins {missing} are missing beside {sorted(present)}: the bundle lands whole")
        return False
    require_base_edges(pins, "ACQ-RL5")
    return True


def check_rl5_receipts(pins: Mapping[str, Any], receipts: Mapping[str, Any], index: str) -> None:
    """G3: the receipts name every pinned output's exact digest, list their inputs, and the designated seed input
    names, explicitly, the publication index the repository pins (no default stands in for a missing field);
    any other input that names an index names that one."""
    outputs = {Path(o["path"]).name: o["sha256"] for o in receipts.get("outputs") or ()}
    for name in RL5_PINS[1:]:
        if outputs.get(pins[name].path.name) != pins[name].sha256:
            raise ValueError(f"ACQ-RL5 receipts do not name the pinned {name} bytes")
    inputs = receipts.get("inputs") or []
    if not inputs:
        raise ValueError("ACQ-RL5 receipts list no inputs")
    seeds = [i for i in inputs if i.get("family") == RL5_SEED_FAMILY]
    if len(seeds) != 1 or seeds[0].get("index_sha256") != index:
        raise ValueError(f"ACQ-RL5 receipts must name one {RL5_SEED_FAMILY} seed input whose index_sha256 is the "
                         "repository's publication index pin")
    if any("index_sha256" in i and i["index_sha256"] != index for i in inputs):
        raise ValueError("An ACQ-RL5 input was read through a publication index other than the repository's pin")


@dataclass(frozen=True, slots=True)
class ParentLanding:
    edges: Any  # pyarrow.Table in the rl-edges column order, source_sha256 appended
    review: tuple[dict[str, Any], ...]
    sources: frozenset[str]
    counts: dict[str, int]


@pinned_once  # H3/I1: keyed by, and read through, one pin snapshot
def landed_ultimate_parents(pins: Pins) -> ParentLanding | None:
    """The pinned ACQ-RL5 bundle: edges land as built (both asserters, B-only keys included), the queue rows land,
    held episodes stay in their pinned file. Refuses a bundle whose receipts do not name these exact outputs, whose
    seed is not read through the repository's pinned publication index, or whose counts drift from BUNDLE.md."""
    import duckdb
    import pyarrow as pa

    if not rl5_pins_complete(pins):
        return None
    check_rl5_receipts(pins, json.loads(pins.bytes(RL5_RECEIPTS)), pinned_publication_index_sha256(pins))
    con = duckdb.connect()
    edges = pins.table(RL5_EDGES)
    con.register("e", edges)
    con.register("h", pins.table(RL5_HELD))
    review = review_rows(pins, RL5_REVIEW)
    got = {"edges": edges.num_rows, "keys": con.execute("SELECT COUNT(DISTINCT relationship_key) FROM e").fetchone()[0],
           **dict(con.execute("SELECT asserted_by, COUNT(*) FROM e GROUP BY 1").fetchall()),
           "held": con.execute("SELECT COUNT(*) FROM h").fetchone()[0],
           **dict(con.execute("SELECT hold, COUNT(*) FROM h GROUP BY 1").fetchall()), "queue": len(review)}
    if got != RL5_EXPECTED:
        raise ValueError(f"ACQ-RL5 counts {got} do not reconcile with BUNDLE.md {RL5_EXPECTED}")
    bad = con.execute(f"""SELECT COUNT(*) FROM e WHERE relationship_type <> 'ultimate_parent' OR subject_system <> 'sam'
        OR object_system <> 'sam' OR subject_identifier = object_identifier OR audience <> 'internal_evidence_only'
        OR asserted_by NOT IN ({', '.join(_sql_str(a) for a in RL5_ASSERTERS)})""").fetchone()[0]
    if bad or {row["category"] for row in review} != {"relationship-source-conflict"}:
        raise ValueError(f"{bad} ACQ-RL5 edges fall outside sam -> sam ultimate_parent, or the queue has another category")
    edges = edges.append_column("source_sha256", pa.array([pins[RL5_EDGES].sha256] * edges.num_rows, pa.string()))
    return ParentLanding(edges, review, frozenset({pins[RL5_EDGES].sha256, pins[RL5_REVIEW].sha256}), got)


def apply_relationship_audience_policy(
    edges: Any,
    *,
    people: Any,
    organizations: Any,
    identifiers: Any,
    judgements: Any,
    redirects: Any | None = None,
    as_of: str = "2026-11-22",
    audience_rules: Mapping[str, str] | None = None,
) -> Any:
    """Assign ``audience`` column-wise on ``edges`` per ``guards.RELATIONSHIP_AUDIENCE_RULES`` (ss-abet).

    An edge receives ``audience = 'publishable'`` if and only if:
    1. Its ``relationship_type`` is named in ``audience_rules`` (default: ``RELATIONSHIP_AUDIENCE_RULES``),
    2. Its subject endpoint resolves at ``as_of`` (via a current ``entity_identifiers`` row or a current
       positive mention judgement, following one redirect hop) to a ``publishable`` entity,
    3. Its object endpoint similarly resolves at ``as_of`` to a ``publishable`` entity, and
    4. For ``connected_organization``, subject and object do not resolve to the same entity (E3 section 2 rule B
       self-references carry no information and are excluded from ``answers/projected-relationships``).

    5. A hearing claim passes the registration, source revision and representation reviews, and
    6. Natural-person ``sec_person`` ``ten_percent_owner_of`` edges stay ``internal_evidence_only``
       even when the reporting owner is ``publishable`` as an officer or director elsewhere under
       ``SEC_SECTION16_OFFICERS_DIRECTORS`` (institutional ``sec -> sec`` ``ten_percent_owner_of``
       remains eligible for ``publishable``).

    Every other edge — including any edge touching a private individual (unpromoted ``sec_person``,
    unratified or quarantined witness, clinician), provisional sub-unit, constructed fixture,
    unresolved endpoint, or a predicate outside ``audience_rules`` — stays ``internal_evidence_only``.
    """
    import duckdb
    import pyarrow as pa

    if edges is None or edges.num_rows == 0:
        return edges
    rules = RELATIONSHIP_AUDIENCE_RULES if audience_rules is None else audience_rules
    if not rules:
        idx = edges.schema.get_field_index("audience")
        return edges.set_column(idx, "audience", pa.array(["internal_evidence_only"] * edges.num_rows, pa.string()))
    if redirects is None:
        redirects = pa.table({"superseded_id": pa.array([], pa.string()), "current_id": pa.array([], pa.string())})

    con = duckdb.connect()
    indexed = edges.append_column("_rn", pa.array(range(edges.num_rows), pa.int64()))
    con.register("indexed_edges", indexed)
    con.register("people", people)
    con.register("organizations", organizations)
    con.register("identifiers", identifiers)
    con.register("judgements", judgements)
    con.register("redirects", redirects)

    allowed_sql = ", ".join(_sql_str(t) for t in sorted(rules))
    mentions_sql = ", ".join(_sql_str(m) for m in sorted(MENTION_SYSTEMS))
    as_of_sql = _sql_str(str(as_of))
    audience_expr = (
        f"CASE WHEN e.relationship_type IN ({allowed_sql}) "
        f"AND NOT {disputed_hearing_target('e')} "
        "AND e.asserted_by <> 'seed:constructed' "
        "AND NOT (e.relationship_type = 'ten_percent_owner_of' AND e.subject_system = 'sec_person') "
        "AND s.entity_id IS NOT NULL AND o.entity_id IS NOT NULL "
        "AND NOT (e.relationship_type = 'connected_organization' AND s.entity_id = o.entity_id) "
        "THEN 'publishable' ELSE 'internal_evidence_only' END AS audience"
    )
    select_cols = ", ".join(audience_expr if col == "audience" else f"e.{col}" for col in edges.column_names)
    result = con.execute(f"""
WITH aud AS (
  SELECT person_id AS entity_id, audience FROM people
  UNION ALL
  SELECT org_id AS entity_id, audience FROM organizations
),
cur_idx AS (
  SELECT i.source_system, i.source_identifier,
    COALESCE(r.current_id, COALESCE(i.person_id, i.org_id)) AS entity_id
  FROM identifiers AS i
  LEFT JOIN redirects AS r ON r.superseded_id = COALESCE(i.person_id, i.org_id)
  WHERE (i.valid_from IS NULL OR i.valid_from <= CAST({as_of_sql} AS DATE))
    AND (i.valid_through IS NULL OR i.valid_through >= CAST({as_of_sql} AS DATE))
),
direct_pub AS (
  SELECT c.source_system, c.source_identifier, MIN(c.entity_id) AS entity_id
  FROM cur_idx AS c
  LEFT JOIN aud ON aud.entity_id = c.entity_id
  GROUP BY c.source_system, c.source_identifier
  HAVING MIN(COALESCE(aud.audience, '')) = 'publishable' AND MAX(COALESCE(aud.audience, '')) = 'publishable'
),
mention_j AS (
  SELECT j.right_source_system AS source_system, j.right_source_identifier AS source_identifier,
    j.left_source_system AS other_system, j.left_source_identifier AS other_identifier
  FROM judgements AS j
  WHERE j.retracted_at IS NULL AND j.judgement = 'positive'
    AND j.right_source_system IN ({mentions_sql})
  UNION ALL
  SELECT j.left_source_system, j.left_source_identifier, j.right_source_system, j.right_source_identifier
  FROM judgements AS j
  WHERE j.retracted_at IS NULL AND j.judgement = 'positive'
    AND j.left_source_system IN ({mentions_sql})
),
mention_pub AS (
  SELECT m.source_system, m.source_identifier, MIN(c.entity_id) AS entity_id
  FROM mention_j AS m
  JOIN cur_idx AS c ON c.source_system = m.other_system AND c.source_identifier = m.other_identifier
  LEFT JOIN aud ON aud.entity_id = c.entity_id
  GROUP BY m.source_system, m.source_identifier
  HAVING COUNT(DISTINCT c.entity_id) = 1
    AND MIN(COALESCE(aud.audience, '')) = 'publishable'
    AND MAX(COALESCE(aud.audience, '')) = 'publishable'
),
pub_endpoint AS (
  SELECT source_system, source_identifier, MIN(entity_id) AS entity_id
  FROM (
    SELECT source_system, source_identifier, entity_id FROM direct_pub
    UNION ALL
    SELECT source_system, source_identifier, entity_id FROM mention_pub
  )
  GROUP BY source_system, source_identifier
)
SELECT {select_cols}
FROM indexed_edges AS e
LEFT JOIN pub_endpoint AS s ON s.source_system = e.subject_system AND s.source_identifier = e.subject_identifier
LEFT JOIN pub_endpoint AS o ON o.source_system = e.object_system AND o.source_identifier = e.object_identifier
ORDER BY e._rn
""").to_arrow_table()
    if result.num_rows != edges.num_rows:
        raise ValueError(f"Relationship audience policy changed row count ({edges.num_rows} -> {result.num_rows})")
    return result.select(edges.column_names).cast(edges.schema)


EXTRACTION_ASSERTERS = tuple(sorted(_extraction_sql(defaultdict(str))))


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = parser.add_subparsers(dest="command", required=True)
    ex = sub.add_parser("extract", help="Build the relationship bundle files from verified spicy-regs parquet")
    ex.add_argument("--raw", type=Path, required=True)
    ex.add_argument("--out", type=Path, required=True)
    # Only asserters this extraction has SQL for (sec:forms345 lands from its own ACQ-RL4 bundle, R9).
    ex.add_argument("--asserter", action="append", choices=EXTRACTION_ASSERTERS)
    args = parser.parse_args(argv)
    print(json.dumps(extract(args.raw, args.out, asserters=args.asserter), indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
