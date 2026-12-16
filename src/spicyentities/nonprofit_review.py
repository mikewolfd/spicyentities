"""Form 990 nonprofit identity and conflict review (ss-yf98): decisions and candidate records, never IDs.

What goes in: the name groups of the December 13 comment comparison (one row per normalized name, with
the tax number on the organization's own Form 990 returns), the retained Form 990 filing and grant
partitions, the retained lobbying client and registrant files, and the tables of one or two pinned
SpicyEntities releases. Every file is named in a manifest with its SHA-256; a missing or changed file
refuses the run.

What happens: three kinds of evidence are kept apart and never folded into each other.

- The organization's own returns: every filing under its tax number, with its tax period, the name it
  used and whether it is an amended return. Amendments stay as their own rows.
- What each grantmaker reported: every Schedule I row that names the group, with the recipient number
  the grantmaker wrote. A reported number is the grantmaker's statement, not the recipient's.
- Lobbying and catalog evidence: client and registrant profiles under the same name, existing
  organizations whose labels or judged name mentions match, and any owner of a tax number.

Each grant-reported number other than the organization's own gets one finding (`NUMBER_FINDINGS`), and
each group gets one decision (`DECISIONS`). The rules are deterministic and versioned (`RULE`): the same
inputs give the same files, byte for byte.

What comes out (private files under `--out`): `decisions` (one row per group), `own-returns`,
`name-history`, `grant-reports`, `reported-numbers`, `own-number-names`, `lobbying-evidence`,
`catalog-evidence`, `prior-queue`, `existing-id-history`, `negative-candidates`, `roster-dependencies`, `candidates`,
`supported-decisions` and `summary.json`.

What it never does: it does not read or write the ID ledger, issue or assign an entity ID, add a label
or judgement, or attribute a filing to anyone. An EIN is never a merge key (AGENTS.md, identity
contract), so two numbers reported under one name stay two numbers, and a candidate record is keyed
`candidate:irs-ein:<number>`, which is not an entity ID. Existing-ID alias proposals emit
`supported_org_id` only when `decision = 'propose_existing_id_alias'` (requiring current catalog
evidence plus a filer-linked location `own_number_state`; held support evidence stays in
`held_supported_org_id`). Per the owner decision of 2026-12-13, EIN + IRS EO BMF roster + own Form 990
filings is approved as an org-ID anchor for clean `candidate_record_no_id_basis` groups only (at most
1,702 groups in the December 13 frame, `NEW_ID_BASIS_APPROVED`), gated on the IRS roster cross-check
(`ss-c56x`/`ss-nxg9`); conflicting-EIN groups and unverified namesakes stay held.

How we check it: `run` re-derives each group's reported numbers from the raw grant partitions and
refuses when they differ from the comparison it was handed; `verify` independently recounts raw grant
rows (per `(group, number)` row counts and filer-linked states), filings, and catalog tables with
pyarrow and Python (no SQL) and recomputes filer status, catalog ownership, support tier, decision,
`supported_org_id`, `sha256(name_key) == key_hash`, and bidirectional `new_id_basis`.

Run with the project's uv: `uv run python -m spicyentities.nonprofit_review run --inputs <manifest>
--out <dir>`.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import re
import sys
from collections import Counter, defaultdict
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import date, datetime
from pathlib import Path
from typing import Any

import duckdb

from spicyentities.guards import CURRENT_STATUSES, FEC_FILER_KINDS
from spicyentities.names import normalize_name, normalized_sql

RULE = "nonprofit-review@2"
CANDIDATE_PREFIX = "candidate:irs-ein:"

# One finding per (group, grant-reported number that is not the organization's own), first match wins.
NUMBER_FINDINGS: Mapping[str, str] = {
    "placeholder_number": "a filler value (one repeated digit or a digit run), not an identifier",
    "grantor_own_number": "the grantmaker wrote its own number in the recipient field",
    "catalog_owned_other_organization": "the number belongs to an existing catalog organization",
    "distinct_filer_related_name": "the number files its own returns under a name that extends this one "
                                   "(an affiliate, chapter, foundation or successor: a different filer)",
    "distinct_filer_other_name": "the number files its own returns under another name "
                                 "(a fiscal sponsor, a successor, a payee or a reporting error: a different filer)",
    "near_miss_unverified": "one digit, one adjacent swap or a dropped leading zero away from the own number and "
                            "never seen as a filer: probably a transcription error, unproven without the roster",
    "unknown_number_roster_needed": "never seen as a filer in the retained returns: an earlier number, a "
                                    "related organization or an error; only the roster can say",
}
ROSTER_FINDINGS = ("near_miss_unverified", "unknown_number_roster_needed")
DISTINCT_FINDINGS = ("catalog_owned_other_organization", "distinct_filer_related_name", "distinct_filer_other_name")

DECISIONS: Mapping[str, str] = {
    "hold_conflicting_numbers": "grantmakers reported more than the organization's own number under this name; "
                                "every number is kept, none is merged, and the name selects no ID",
    "propose_existing_id_alias": "one existing organization is supported by current catalog evidence plus a "
                                 "filer-linked state; the integration writer may add the dated name to that ID, "
                                 "nothing is assigned here",
    "hold_existing_id_unverified": "an existing organization shares the name, a legal-suffix variant or the own tax "
                                   "number, without filer-linked evidence that tells a namesake from the same "
                                   "organization",
    "candidate_record_no_id_basis": "a clean candidate record keyed by the own tax number with no existing ID; "
                                    "eligible for the approved EIN + IRS EO BMF + own Form 990 anchor once "
                                    "cross-checked against the IRS roster (ss-c56x/ss-nxg9)",
}
GRANT_CLASSES = ("consistent", "conflict", "no_usable_number")
NEW_ID_BASIS_APPROVED = "ein_bmf_990_pending_roster"
NEW_ID_BASIS_NOT_NEEDED = "not_needed"
NEW_ID_BASIS_HELD_CONFLICT = "held_conflicting_numbers"
NEW_ID_BASIS_HELD_UNVERIFIED = "held_existing_id_unverified"
NEW_ID_BASIS_BY_DECISION: Mapping[str, str] = {
    "propose_existing_id_alias": NEW_ID_BASIS_NOT_NEEDED,
    "candidate_record_no_id_basis": NEW_ID_BASIS_APPROVED,
    "hold_conflicting_numbers": NEW_ID_BASIS_HELD_CONFLICT,
    "hold_existing_id_unverified": NEW_ID_BASIS_HELD_UNVERIFIED,
}
APPROVED_ANCHOR_FRAME_CAP = 1702
ANCHOR_PRECONDITION = (
    "IRS EO BMF roster cross-check (ss-c56x/ss-nxg9) required before issuing an org ID under the approved "
    "EIN + IRS EO BMF + own Form 990 anchor (clean candidate groups only; conflicts and unverified namesakes stay held)"
)
NO_FILER_LINKED_LOCATION = "no filer-linked location"

# The December 13 bridge's name key (spicygov `comment_labels.install_normalization` at 4f0c011) and its
# legal-ending variant (`compare_names.py`). `key_hash` is sha256 of this key, so the rule is frozen here.
_BRIDGE_MACROS = r"""
CREATE OR REPLACE TEMP MACRO bridge_key(s) AS
    trim(regexp_replace(lower(replace(replace(s, '&amp;', '&'), '&', ' and ')), '[^\p{L}\p{N}]+', ' ', 'g'));
CREATE OR REPLACE TEMP MACRO legal_core(s) AS
    regexp_replace(regexp_replace(s, '^the ', ''),
                   ' (corporation|incorporated|company|inc|corp|co|llc|l l c|ltd|limited|llp|l l p|pllc)$', '');
CREATE OR REPLACE TEMP MACRO name_relation(reported, own) AS CASE
    WHEN reported = own THEN 'group_name'
    WHEN legal_core(reported) = legal_core(own) THEN 'legal_suffix_variant'
    WHEN contains(' ' || legal_core(reported) || ' ', ' ' || legal_core(own) || ' ') THEN 'extends_group_name'
    WHEN length(reported) >= 12 AND starts_with(own, reported) THEN 'truncated_group_name'
    ELSE 'other_name' END;
CREATE OR REPLACE TEMP MACRO xml_text(j, tags) AS
    nullif(trim(regexp_extract(j, '\}(?:' || tags || ')","tail":"[^"]*","text":"([^"]*)"', 1)), '');
"""
_BRIDGE_NON_ALNUM = re.compile(r"[\W_]+")
_LEGAL_END = re.compile(r" (corporation|incorporated|company|inc|corp|co|llc|l l c|ltd|limited|llp|l l p|pllc)$")
_STATE_RE = re.compile(r'\}(?:StateAbbreviationCd|State)","tail":"[^"]*","text":"([^"]*)"')
_SPONSOR_SIGNAL = (r"(^|[^a-z])(c/o|f/?b/?o|fiscal(ly)? sponsor(ed|ship)?|fiscal agent|project of|"
                   r"sponsored (project|program))([^a-z]|$)")
CATALOG_TABLES = ("linked/organizations", "linked/entity-identifiers", "linked/entity-labels",
                  "linked/entity-judgements", "linked/review-queue", "source/relationship-mentions",
                  "source/bundle-identifier-claims")
OUTPUT_TABLES = ("decisions", "own-returns", "name-history", "grant-reports", "reported-numbers",
                 "own-number-names", "lobbying-evidence", "catalog-evidence", "prior-queue", "existing-id-history",
                 "negative-candidates", "roster-dependencies", "candidates", "supported-decisions")


def bridge_key(text: str | None) -> str:
    """Python twin of the `bridge_key` macro (the verifier and the tests hold the two equal)."""
    lowered = (text or "").replace("&amp;", "&").replace("&", " and ").lower()
    return _BRIDGE_NON_ALNUM.sub(" ", lowered).strip()


def legal_core(key: str) -> str:
    return _LEGAL_END.sub("", key.removeprefix("the "))


def key_hash(name: str) -> str:
    return hashlib.sha256(bridge_key(name).encode()).hexdigest()


def hamming(left: str, right: str) -> int:
    return sum(a != b for a, b in zip(left, right, strict=True))


def adjacent_swap(left: str, right: str) -> bool:
    return any(left[:i] + left[i + 1] + left[i] + left[i + 2:] == right for i in range(len(left) - 1))


def near_miss(number: str, own: str) -> bool:
    """One digit differs, two neighbours are swapped, or a leading zero was dropped and the digits shifted."""
    return (hamming(number, own) == 1 or adjacent_swap(own, number)
            or (own.startswith("0") and own[1:] + "0" == number))


def number_finding(*, number: str, own: str, grantor_only: bool, catalog_owned: bool, filer: bool,
                   related_name: bool) -> str:
    """The finding for one grant-reported number, in `NUMBER_FINDINGS` order (the SQL in `_NUMBERS` is its twin)."""
    if len(set(number)) == 1 or number in ("123456789", "987654321", "012345678"):
        return "placeholder_number"
    if grantor_only:
        return "grantor_own_number"
    if catalog_owned:
        return "catalog_owned_other_organization"
    if filer:
        return "distinct_filer_related_name" if related_name else "distinct_filer_other_name"
    if near_miss(number, own):
        return "near_miss_unverified"
    return "unknown_number_roster_needed"


def decide(*, grant_class: str, existing_id_tier: str) -> str:
    """One decision per group. A conflict holds first: no other evidence lifts it in this pass."""
    if grant_class == "conflict":
        return "hold_conflicting_numbers"
    if existing_id_tier == "supported":
        return "propose_existing_id_alias"
    if existing_id_tier == "possible":
        return "hold_existing_id_unverified"
    return "candidate_record_no_id_basis"


def new_id_basis_for(decision: str) -> str:
    """Exact new_id_basis required for each decision (enforced bidirectionally by `verify`)."""
    return NEW_ID_BASIS_BY_DECISION[decision]


@dataclass(frozen=True, slots=True)
class Inputs:
    """The pinned files of one run, digest-checked on load."""

    manifest: dict[str, Any]
    groups: str
    filings: list[str]
    grants: list[str]
    lobbying_clients: str
    lobbying_registrants: str
    name_references: str | None
    catalog: dict[str, str]
    prior_catalog: dict[str, str] | None
    as_of: str


def file_sha256(path: Path) -> str:
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def _pinned(entry: Mapping[str, Any]) -> str:
    path = Path(entry["path"])
    if not path.is_file():
        raise FileNotFoundError(f"Pinned input is missing: {path}")
    if (found := file_sha256(path)) != entry["sha256"]:
        raise ValueError(f"Pinned input changed: {path} is {found}, the manifest pins {entry['sha256']}")
    return str(path)


def load_inputs(manifest_path: Path) -> Inputs:
    manifest = json.loads(Path(manifest_path).read_text(encoding="utf-8"))

    def catalog(version: Mapping[str, Any]) -> dict[str, str]:
        if missing := [name for name in CATALOG_TABLES if name not in version["tables"]]:
            raise ValueError(f"Catalog {version.get('release')} lacks pinned tables {missing}")
        return {name: _pinned(version["tables"][name]) for name in CATALOG_TABLES}

    prior = manifest.get("prior_catalog")
    references = manifest.get("name_references")
    return Inputs(
        manifest=manifest,
        groups=_pinned(manifest["groups"]),
        filings=[_pinned(entry) for entry in manifest["filings"]],
        grants=[_pinned(entry) for entry in manifest["grants"]],
        lobbying_clients=_pinned(manifest["lobbying_clients"]),
        lobbying_registrants=_pinned(manifest["lobbying_registrants"]),
        name_references=_pinned(references) if references else None,
        catalog=catalog(manifest["catalog"]),
        prior_catalog=catalog(prior) if prior else None,
        as_of=manifest["catalog"]["effective_date"],
    )


def _files(paths: Sequence[str]) -> str:
    return "[" + ", ".join("'" + path.replace("'", "''") + "'" for path in paths) + "]"


# Stage 1, the only scans of the large files: slim filings, slim grant rows, then full detail for the
# grant rows that name a group or carry a group's own number. Every join is an equality hash join
# (an OR of two keys falls back to a nested loop over 5.4M rows; each key gets its own join).
_SCAN = """
CREATE OR REPLACE TABLE groups AS
WITH raw AS (SELECT * FROM read_parquet('{groups}')),
keys AS (
    SELECT key_hash, min(CASE WHEN sha256(k) = key_hash THEN k
                              WHEN sha256(legal_core(k)) = key_hash THEN legal_core(k) END) AS name_key
    FROM (SELECT key_hash, bridge_key(unnest(names_on_returns)) AS k FROM raw) GROUP BY key_hash)
SELECT raw.key_hash, keys.name_key, raw.ein, raw.posts, raw.dockets, raw.agencies, raw.review_status,
       coalesce(list_sort(raw.grant_numbers), []::VARCHAR[]) AS compared_numbers
FROM raw LEFT JOIN keys USING (key_hash);

CREATE OR REPLACE TABLE filings AS
SELECT filing_id, ein, organization_name, bridge_key(organization_name) AS name_key,
       legal_core(bridge_key(organization_name)) AS core_key, return_type, return_version, tax_year,
       try_cast(tax_period_begin AS DATE) AS period_begin, try_cast(tax_period_end AS DATE) AS period_end,
       amended_status = 'reported' AS amended, submission_year,
       json_extract_string(source_locator_json, '$.archive.request_url') AS archive_url,
       json_extract_string(source_locator_json, '$.archive_sha256') AS archive_sha256,
       json_extract_string(source_locator_json, '$.member_name') AS member_name,
       json_extract_string(source_locator_json, '$.member_sha256') AS member_sha256
FROM read_parquet({filings});

CREATE OR REPLACE TABLE grant_slim AS
SELECT filing_id, ein AS grantor_ein, source_xpath, nullif(trim(recipient_ein), '') AS recipient_ein,
       recipient_name, bridge_key(recipient_name) AS name_key,
       legal_core(bridge_key(recipient_name)) AS core_key
FROM read_parquet({grants});

CREATE OR REPLACE TABLE grant_hits AS
WITH named AS (
    SELECT g.key_hash, s.filing_id, s.source_xpath, 0 AS name_rule
    FROM grant_slim s JOIN groups g ON s.name_key = g.name_key
    UNION ALL
    SELECT g.key_hash, s.filing_id, s.source_xpath, 1
    FROM grant_slim s JOIN groups g ON s.core_key = g.name_key WHERE s.core_key <> s.name_key),
numbered AS (
    SELECT g.key_hash, s.filing_id, s.source_xpath
    FROM grant_slim s JOIN groups g ON s.recipient_ein = g.ein)
SELECT key_hash, filing_id, source_xpath, min(name_rule) AS name_rule, bool_or(by_number) AS by_own_number
FROM (SELECT *, false AS by_number FROM named
      UNION ALL SELECT key_hash, filing_id, source_xpath, NULL, true FROM numbered)
GROUP BY ALL;

CREATE OR REPLACE TABLE grant_detail AS
SELECT r.filing_id, r.source_xpath, r.entry_ordinal, r.purpose, r.cash_usd, r.noncash_usd,
       xml_text(r.native_entry_json, 'CityNm|City') AS recipient_city,
       xml_text(r.native_entry_json, 'StateAbbreviationCd|State') AS recipient_state,
       xml_text(r.native_entry_json, 'ZIPCd|ZIPCode') AS recipient_zip,
       xml_text(r.native_entry_json, 'IRCSectionDesc|IRCSection') AS irc_section,
       json_extract_string(r.source_locator_json, '$.archive.request_url') AS archive_url,
       json_extract_string(r.source_locator_json, '$.archive_sha256') AS archive_sha256,
       json_extract_string(r.source_locator_json, '$.member_name') AS member_name,
       json_extract_string(r.source_locator_json, '$.member_sha256') AS member_sha256
FROM read_parquet({grants}) r
SEMI JOIN (SELECT DISTINCT filing_id, source_xpath FROM grant_hits) h USING (filing_id, source_xpath);
"""

# Stage 2: evidence tables. Nothing here reads the large files again.
_EVIDENCE = """
CREATE OR REPLACE TABLE own_returns AS
SELECT g.key_hash, f.ein, f.filing_id, f.organization_name, name_relation(f.name_key, g.name_key) AS name_relation,
       f.return_type, f.return_version, f.tax_year, f.period_begin, f.period_end, f.amended,
       count(*) OVER (PARTITION BY g.key_hash, f.period_end) AS filings_for_period,
       f.submission_year, f.archive_url, f.archive_sha256, f.member_name, f.member_sha256
FROM groups g JOIN filings f USING (ein);

-- One row per distinct name (legal endings folded) the filer used on its own returns, with its dates.
CREATE OR REPLACE TABLE name_history AS
WITH named AS (
    SELECT g.key_hash, g.ein, f.core_key, f.organization_name, f.period_begin, f.period_end, f.amended, f.filing_id,
           legal_core(g.name_key) AS group_core
    FROM groups g JOIN filings f USING (ein)),
latest AS (SELECT key_hash, arg_max(core_key, (period_end, filing_id)) AS latest_core FROM named GROUP BY key_hash)
SELECT n.key_hash, n.ein, n.core_key AS name_core, list_sort(list(DISTINCT n.organization_name)) AS spellings,
       min(n.period_begin) AS first_period_begin, max(n.period_end) AS last_period_end,
       count(*) AS filings, count(*) FILTER (WHERE n.amended) AS amended_filings,
       n.core_key = any_value(n.group_core) AS is_group_name, n.core_key = any_value(l.latest_core) AS on_latest_return
FROM named n JOIN latest l USING (key_hash) GROUP BY n.key_hash, n.ein, n.core_key;

-- Other tax numbers that file under the group's name: namesakes, never the same record.
CREATE OR REPLACE TABLE namesake_filers AS
SELECT g.key_hash, g.ein AS own_ein, f.ein AS other_ein, list_sort(list(DISTINCT f.organization_name)) AS names,
       count(*) AS filings, min(f.period_begin) AS first_period_begin, max(f.period_end) AS last_period_end
FROM groups g JOIN filings f ON f.core_key = legal_core(g.name_key)
WHERE f.ein <> g.ein AND (f.name_key = g.name_key OR f.core_key = g.name_key) GROUP BY ALL;

CREATE OR REPLACE TABLE grant_reports AS
SELECT h.key_hash, g.ein AS own_ein, h.name_rule, h.by_own_number, s.grantor_ein, gf.organization_name AS grantor_name,
       s.filing_id, gf.tax_year AS grantor_tax_year, gf.period_end AS grantor_period_end,
       gf.amended AS grantor_return_amended, s.source_xpath, d.entry_ordinal, s.recipient_name, s.recipient_ein,
       CASE WHEN s.recipient_ein IS NULL THEN 'blank'
            WHEN NOT regexp_full_match(s.recipient_ein, '[0-9]{{9}}') THEN 'malformed'
            WHEN s.recipient_ein = g.ein THEN 'own' ELSE 'other' END AS number_class,
       name_relation(s.name_key, g.name_key) AS name_relation,
       d.recipient_city, d.recipient_state, d.recipient_zip, d.irc_section, d.cash_usd, d.noncash_usd, d.purpose,
       regexp_matches(lower(coalesce(s.recipient_name, '') || ' | ' || coalesce(d.purpose, '')), '{sponsor}')
           AS fiscal_sponsor_signal,
       d.archive_url, d.archive_sha256, d.member_name, d.member_sha256
FROM grant_hits h JOIN groups g USING (key_hash)
JOIN grant_slim s USING (filing_id, source_xpath) JOIN grant_detail d USING (filing_id, source_xpath)
LEFT JOIN filings gf USING (filing_id);

-- Where grantmakers place the organization: the commonest state on rows that carry its own number.
CREATE OR REPLACE TABLE group_states AS
SELECT key_hash, arg_min(recipient_state, (-state_rows, recipient_state)) AS own_number_state,
       sum(state_rows)::BIGINT AS state_rows
FROM (SELECT key_hash, recipient_state, count(*) AS state_rows FROM grant_reports
      WHERE number_class = 'own' AND recipient_state IS NOT NULL GROUP BY ALL)
GROUP BY key_hash;

CREATE OR REPLACE TABLE own_number_names AS
SELECT key_hash, own_ein AS ein, name_relation, bridge_key(recipient_name) AS reported_name_key,
       arg_max(recipient_name, (grantor_tax_year, filing_id, source_xpath)) AS example_spelling, count(*) AS grant_rows,
       count(DISTINCT grantor_ein) AS grantmakers, min(grantor_tax_year) AS first_grantor_tax_year,
       max(grantor_tax_year) AS last_grantor_tax_year, bool_or(fiscal_sponsor_signal) AS fiscal_sponsor_signal
FROM grant_reports WHERE number_class = 'own' GROUP BY ALL;

CREATE OR REPLACE TABLE lobbying_evidence AS
WITH registrants AS (
    SELECT registrant_id::VARCHAR AS registrant_id, name, bridge_key(name) AS k, state, url, source_sha256
    FROM read_parquet('{registrants}')),
clients AS (
    SELECT client_id::VARCHAR AS client_id, registrant_id::VARCHAR AS registrant_id, name, bridge_key(name) AS k,
           state, effective_date, client_self_select, url, source_sha256
    FROM read_parquet('{clients}')),
hits AS (
    SELECT g.key_hash, 'lda_registrant' AS source_system, r.registrant_id AS source_identifier, r.name,
           name_relation(r.k, g.name_key) AS name_relation, r.state, NULL::DATE AS effective_date,
           NULL::VARCHAR AS via_registrant_id, NULL::BOOLEAN AS self_filed, r.url, r.source_sha256
    FROM registrants r JOIN groups g ON legal_core(r.k) = legal_core(g.name_key)
    WHERE r.k = g.name_key OR legal_core(r.k) = g.name_key
    UNION ALL
    SELECT g.key_hash, 'lda_client', c.client_id, c.name, name_relation(c.k, g.name_key), c.state, c.effective_date,
           c.registrant_id, c.client_self_select, c.url, c.source_sha256
    FROM clients c JOIN groups g ON legal_core(c.k) = legal_core(g.name_key)
    WHERE c.k = g.name_key OR legal_core(c.k) = g.name_key)
SELECT h.*, cl.claim_id IS NOT NULL AS claim_in_catalog, i.org_id AS catalog_owner_org_id
FROM hits h
LEFT JOIN (SELECT source_system, source_identifier, min(claim_id) AS claim_id FROM read_parquet('{claims}')
           GROUP BY ALL) cl USING (source_system, source_identifier)
LEFT JOIN (SELECT source_system, source_identifier, min(org_id) AS org_id FROM read_parquet('{identifiers}')
           WHERE entity_kind = 'organization' GROUP BY ALL) i USING (source_system, source_identifier);
"""

# Stage 3: what the pinned catalog already holds for these names and numbers.
_CATALOG = """
CREATE OR REPLACE TEMP VIEW orgs AS SELECT * FROM read_parquet('{organizations}');
CREATE OR REPLACE TEMP VIEW idents AS
    SELECT * FROM read_parquet('{identifiers}') WHERE entity_kind = 'organization';
CREATE OR REPLACE TABLE prior_orgs AS {prior_orgs};

-- Every name key the review may match against catalog labels: the group's key and each return name's key.
CREATE OR REPLACE TABLE lookup_names AS
SELECT DISTINCT key_hash, k
FROM (SELECT key_hash, name_key AS k FROM groups
      UNION ALL SELECT key_hash, bridge_key(organization_name) FROM own_returns);

-- Look up mentions across every distinct own-return spelling (and the group key, plus the legal-core
-- spelling when the group key itself stripped a legal suffix from that return name), normalized with
-- name-normalize@2 so `&` spellings are never lost to `min(text)` / `"and"`.
CREATE OR REPLACE TABLE name_mentions AS
WITH norms AS (
    SELECT key_hash, {group_norm} AS norm FROM groups
    UNION
    SELECT r.key_hash, {org_norm} AS norm FROM own_returns r
    UNION
    SELECT g.key_hash, legal_core({org_norm}) AS norm
    FROM own_returns r JOIN groups g USING (key_hash)
    WHERE bridge_key(r.organization_name) <> g.name_key
      AND legal_core(bridge_key(r.organization_name)) = g.name_key)
SELECT DISTINCT n.key_hash, m.mention_identifier, m.mention_text
FROM norms n JOIN read_parquet('{mentions}') m ON m.normalized_text = n.norm
WHERE m.mention_system = 'org_mention';

-- Earlier queue rulings that name this group's mentions, lobbying profiles or own number (two equality joins).
CREATE OR REPLACE TABLE prior_queue AS
WITH keys AS (
    SELECT key_hash, 'org_mention' AS sys, mention_identifier AS id FROM name_mentions
    UNION SELECT key_hash, source_system, source_identifier FROM lobbying_evidence
    UNION SELECT key_hash, 'ein', ein FROM groups),
queue AS (SELECT * FROM read_parquet('{queue}'))
SELECT DISTINCT k.key_hash, k.sys AS matched_system, k.id AS matched_identifier, q.queue_id, q.category,
       q.disposition, q.ruling, q.reason
FROM keys k JOIN queue q ON q.left_source_system = k.sys AND q.left_source_identifier = k.id
UNION
SELECT DISTINCT k.key_hash, k.sys, k.id, q.queue_id, q.category, q.disposition, q.ruling, q.reason
FROM keys k JOIN queue q ON q.right_source_system = k.sys AND q.right_source_identifier = k.id;

CREATE OR REPLACE TABLE catalog_evidence AS
WITH labels AS (
    SELECT entity_id AS org_id, label, label_kind, valid_from, valid_through, bridge_key(label) AS k
    FROM read_parquet('{labels}') WHERE entity_kind = 'organization' AND nullif(trim(label), '') IS NOT NULL),
label_hits AS (
    SELECT n.key_hash, 'label_exact' AS route, l.label AS matched_text, l.org_id, l.label_kind, l.valid_from,
           l.valid_through, NULL::VARCHAR AS judgement, NULL::VARCHAR AS judgement_id, NULL::VARCHAR AS method_version
    FROM lookup_names n JOIN labels l ON l.k = n.k
    UNION
    SELECT n.key_hash, 'label_legal_suffix_variant', l.label, l.org_id, l.label_kind, l.valid_from, l.valid_through,
           NULL, NULL, NULL
    FROM lookup_names n JOIN labels l ON legal_core(l.k) = legal_core(n.k) WHERE l.k <> n.k
        AND NOT EXISTS (SELECT 1 FROM lookup_names m JOIN labels e ON e.k = m.k
                        WHERE m.key_hash = n.key_hash AND e.org_id = l.org_id)),
judged AS (
    SELECT m.key_hash, m.mention_text, j.judgement, j.judgement_id, j.method_version,
           CASE WHEN j.left_source_system = 'org_mention' THEN j.right_source_system ELSE j.left_source_system END AS sys,
           CASE WHEN j.left_source_system = 'org_mention' THEN j.right_source_identifier
                ELSE j.left_source_identifier END AS id
    FROM name_mentions m JOIN read_parquet('{judgements}') j
      ON (j.left_source_system = 'org_mention' AND j.left_source_identifier = m.mention_identifier)
      OR (j.right_source_system = 'org_mention' AND j.right_source_identifier = m.mention_identifier)
    WHERE j.retracted_at IS NULL AND j.entity_kind = 'organization'),
judgement_hits AS (
    SELECT DISTINCT j.key_hash, 'name_judgement', j.mention_text, i.org_id, NULL, i.valid_from, i.valid_through,
           j.judgement, j.judgement_id, j.method_version
    FROM judged j JOIN idents i ON i.source_system = j.sys AND i.source_identifier = j.id),
owner_hits AS (
    SELECT g.key_hash, 'ein_owner', g.ein, i.org_id, NULL, i.valid_from, i.valid_through, NULL, NULL, NULL
    FROM groups g JOIN idents i ON i.source_system = 'ein' AND i.source_identifier = g.ein),
hits AS (SELECT * FROM label_hits UNION ALL SELECT * FROM judgement_hits UNION ALL SELECT * FROM owner_hits),
lda_states AS (SELECT key_hash, list_sort(list(DISTINCT state)) AS states FROM lobbying_evidence
               WHERE source_system = 'lda_registrant' AND state IS NOT NULL GROUP BY key_hash)
SELECT h.key_hash, h.route, h.matched_text, h.org_id, o.canonical_name, o.org_kind, o.status, o.audience,
       o.state AS org_state, h.label_kind, h.valid_from, h.valid_through,
       (h.valid_from IS NULL OR h.valid_from <= DATE '{as_of}')
           AND (h.valid_through IS NULL OR h.valid_through >= DATE '{as_of}') AS current_at_as_of,
       h.judgement, h.judgement_id, h.method_version,
       coalesce(o.status = 'active' AND o.audience = 'publishable' AND o.org_kind NOT IN {fec_kinds}, false)
           AS eligible,
       s.own_number_state, coalesce(ls.states, []::VARCHAR[]) AS lda_registrant_states,
       coalesce(o.state IS NOT NULL AND s.own_number_state IS NOT NULL AND o.state = s.own_number_state, false)
           AS state_agrees,
       CASE WHEN o.state IS NULL THEN false
            WHEN s.own_number_state IS NOT NULL THEN o.state <> s.own_number_state
            WHEN len(coalesce(ls.states, [])) > 0 THEN NOT list_contains(ls.states, o.state)
            ELSE false END AS state_conflict,
       p.org_id IS NOT NULL AS in_prior_release
FROM hits h LEFT JOIN orgs o USING (org_id) LEFT JOIN group_states s USING (key_hash)
LEFT JOIN lda_states ls USING (key_hash) LEFT JOIN prior_orgs p USING (org_id);

-- A name supports an existing ID only on current evidence the catalog already accepts (a positive
-- judgement on a current identifier for the same name text, or an exact current multi-word label),
-- held by exactly one current non-committee organization across all statuses and audiences, with no
-- prior negative or conflicting catalog EIN owner, and whose state agrees with a filer-linked location
-- (`own_number_state` on rows carrying the filer's own EIN; name-only lobbying states never suffice).
CREATE OR REPLACE TABLE existing_ids AS
WITH eligible AS (SELECT * FROM catalog_evidence WHERE eligible),
ein_owners AS (SELECT DISTINCT key_hash, org_id FROM catalog_evidence WHERE route = 'ein_owner'),
strong AS (
    SELECT key_hash, org_id FROM eligible
    WHERE state_agrees AND current_at_as_of
      AND ((route = 'name_judgement' AND judgement = 'positive')
        OR (route = 'label_exact' AND contains(bridge_key(matched_text), ' ')))
    GROUP BY ALL),
exact AS (SELECT key_hash, count(DISTINCT org_id) AS exact_orgs FROM catalog_evidence
          WHERE route IN ('label_exact', 'name_judgement')
            AND status IN {current_statuses}
            AND coalesce(org_kind, '') NOT IN {fec_kinds}
            AND coalesce(judgement, '') <> 'negative'
          GROUP BY key_hash),
negatives AS (SELECT DISTINCT key_hash, org_id FROM catalog_evidence WHERE judgement = 'negative'),
possible_rows AS (
    SELECT key_hash, org_id, route FROM catalog_evidence
    WHERE route = 'ein_owner'
       OR (status IN {current_statuses}
           AND coalesce(org_kind, '') NOT IN {fec_kinds})),
per_group AS (
    SELECT e.key_hash, list_sort(list(DISTINCT e.org_id)) AS possible_org_ids,
           list_sort(list(DISTINCT e.route)) AS routes
    FROM possible_rows e GROUP BY e.key_hash),
supported AS (
    SELECT s.key_hash, min(s.org_id) AS org_id FROM strong s JOIN exact x USING (key_hash)
    WHERE x.exact_orgs = 1
      AND NOT EXISTS (SELECT 1 FROM negatives n WHERE n.key_hash = s.key_hash AND n.org_id = s.org_id)
      AND NOT EXISTS (SELECT 1 FROM ein_owners eo WHERE eo.key_hash = s.key_hash AND eo.org_id <> s.org_id)
    GROUP BY s.key_hash HAVING count(DISTINCT s.org_id) = 1)
SELECT g.key_hash, CASE WHEN s.org_id IS NOT NULL THEN 'supported' WHEN p.key_hash IS NOT NULL THEN 'possible'
                        ELSE 'none' END AS existing_id_tier,
       s.org_id AS supported_org_id, coalesce(p.possible_org_ids, []::VARCHAR[]) AS possible_org_ids,
       coalesce(p.routes, []::VARCHAR[]) AS existing_id_routes,
       coalesce((SELECT list_sort(list(DISTINCT n.org_id)) FROM negatives n WHERE n.key_hash = g.key_hash),
                []::VARCHAR[]) AS negative_org_ids,
       coalesce((SELECT list_sort(list(DISTINCT c.org_id)) FROM catalog_evidence c WHERE c.key_hash = g.key_hash
                 AND c.org_kind = 'political_committee'), []::VARCHAR[]) AS same_name_committee_org_ids,
       coalesce((SELECT list_sort(list(DISTINCT c.org_id)) FROM catalog_evidence c WHERE c.key_hash = g.key_hash
                 AND c.org_kind = 'fec_noncommittee_filer'), []::VARCHAR[]) AS same_name_noncommittee_filer_org_ids,
       coalesce((SELECT bool_or(c.state_conflict) FROM catalog_evidence c WHERE c.key_hash = g.key_hash
                 AND c.route = 'name_judgement' AND c.judgement = 'positive' AND c.eligible), false)
           AS judged_organization_in_another_state
FROM groups g LEFT JOIN per_group p USING (key_hash) LEFT JOIN supported s USING (key_hash);

-- The history of every existing ID this review names: identifiers and labels as the pinned release holds them.
CREATE OR REPLACE TABLE existing_id_history AS
WITH cited AS (SELECT DISTINCT org_id FROM catalog_evidence WHERE org_id IS NOT NULL
               UNION SELECT DISTINCT catalog_org_id FROM reported_numbers WHERE catalog_org_id IS NOT NULL)
SELECT c.org_id, o.canonical_name, o.org_kind, o.status, o.audience, p.org_id IS NOT NULL AS in_prior_release,
       p.canonical_name AS prior_canonical_name, p.status AS prior_status,
       (SELECT list_sort(list(DISTINCT i.source_system || ':' || i.source_identifier
                              || coalesce(' through ' || i.valid_through::VARCHAR, '')))
        FROM idents i WHERE i.org_id = c.org_id) AS identifiers,
       (SELECT count(*) FROM read_parquet('{labels}') l WHERE l.entity_id = c.org_id) AS labels
FROM cited c LEFT JOIN orgs o USING (org_id) LEFT JOIN prior_orgs p USING (org_id);
"""

# Stage 2b (before the catalog stage reads it): one row per (group, reported number).
_NUMBERS = """
CREATE OR REPLACE TABLE filer_names AS
SELECT ein, list_sort(list(DISTINCT organization_name)) AS names, list_sort(list(DISTINCT core_key)) AS cores,
       min(period_begin) AS first_period_begin, max(period_end) AS last_period_end, count(*) AS filings
FROM filings GROUP BY ein;

CREATE OR REPLACE TABLE number_owners AS
SELECT i.source_identifier AS number, min(i.org_id) AS catalog_org_id, count(DISTINCT i.org_id) AS catalog_owners
FROM read_parquet('{identifiers}') i
WHERE i.entity_kind = 'organization' AND i.source_system = 'ein' GROUP BY 1;

CREATE OR REPLACE TABLE reported_numbers AS
WITH named AS (SELECT * FROM grant_reports WHERE name_rule IS NOT NULL),
per AS (
    SELECT key_hash, own_ein, recipient_ein AS number, number_class, count(*) AS grant_rows,
           count(DISTINCT grantor_ein) AS grantmakers, count(DISTINCT filing_id) AS grantor_filings,
           count(DISTINCT filing_id) FILTER (WHERE grantor_return_amended) AS amended_grantor_filings,
           min(grantor_tax_year) AS first_grantor_tax_year, max(grantor_tax_year) AS last_grantor_tax_year,
           list_sort(list(DISTINCT recipient_name)) AS names_used,
           list_sort(list(DISTINCT recipient_state) FILTER (WHERE recipient_state IS NOT NULL)) AS recipient_states,
           bool_and(recipient_ein = grantor_ein) AS grantor_only, sum(cash_usd) AS cash_usd,
           bool_or(fiscal_sponsor_signal) AS fiscal_sponsor_signal
    FROM named GROUP BY ALL),
elsewhere AS (
    SELECT p.key_hash, p.number, count(*) AS rows_any_name, count(DISTINCT s.name_key) AS names_any,
           count(*) FILTER (WHERE name_relation(s.name_key, g.name_key) <> 'other_name') AS rows_this_name_family,
           list_sort(list(DISTINCT s.recipient_name))[:8] AS sample_names
    FROM per p JOIN groups g USING (key_hash) JOIN grant_slim s ON s.recipient_ein = p.number
    WHERE p.number_class = 'other' GROUP BY ALL),
judged AS (
    SELECT p.*, g.name_key, f.names AS filer_names, f.first_period_begin AS filer_first_period_begin,
           f.last_period_end AS filer_last_period_end, coalesce(f.filings, 0) AS filer_filings,
           o.catalog_org_id, e.rows_any_name, e.rows_this_name_family, e.names_any,
           e.sample_names AS names_reported_elsewhere,
           s.own_number_state,
           coalesce(list_contains(list_transform(f.cores, lambda c:
               contains(' ' || c || ' ', ' ' || legal_core(g.name_key) || ' ')
               OR contains(' ' || legal_core(g.name_key) || ' ', ' ' || c || ' ')), true), false) AS related_name,
           CASE WHEN p.number_class = 'other' THEN
               list_sum([(substr(p.number, i, 1) <> substr(p.own_ein, i, 1))::INT FOR i IN range(1, 10)])::INT END
               AS digits_different,
           p.number_class = 'other' AND list_contains(
               [substr(p.own_ein, 1, i - 1) || substr(p.own_ein, i + 1, 1) || substr(p.own_ein, i, 1)
                || substr(p.own_ein, i + 2) = p.number FOR i IN range(1, 9)], true) AS adjacent_swap,
           p.number_class = 'other' AND starts_with(p.own_ein, '0') AND substr(p.own_ein, 2) || '0' = p.number
               AS leading_zero_shift
    FROM per p JOIN groups g USING (key_hash) LEFT JOIN filer_names f ON f.ein = p.number
    LEFT JOIN number_owners o ON o.number = p.number
    LEFT JOIN elsewhere e ON e.key_hash = p.key_hash AND e.number = p.number
    LEFT JOIN group_states s USING (key_hash))
SELECT * EXCLUDE (name_key),
       CASE WHEN number_class <> 'other' THEN NULL
            WHEN length(replace(number, substr(number, 1, 1), '')) = 0
                 OR number IN ('123456789', '987654321', '012345678') THEN 'placeholder_number'
            WHEN grantor_only THEN 'grantor_own_number'
            WHEN catalog_org_id IS NOT NULL THEN 'catalog_owned_other_organization'
            WHEN filer_filings > 0 AND related_name THEN 'distinct_filer_related_name'
            WHEN filer_filings > 0 THEN 'distinct_filer_other_name'
            WHEN digits_different = 1 OR adjacent_swap OR leading_zero_shift THEN 'near_miss_unverified'
            ELSE 'unknown_number_roster_needed' END AS finding,
       CASE WHEN number_class <> 'other' THEN NULL
            WHEN rows_this_name_family = rows_any_name THEN 'only_this_name'
            WHEN 2 * rows_this_name_family >= rows_any_name THEN 'mostly_this_name'
            ELSE 'mostly_other_names' END AS number_use,
       CASE WHEN number_class = 'other' AND own_number_state IS NOT NULL AND len(recipient_states) > 0
            THEN list_contains(recipient_states, own_number_state) END AS state_seen_with_own_number
FROM judged;
"""

# Stage 4: one decision per group and the hand-off tables.
_DECIDE = """
CREATE OR REPLACE TABLE uei_hints AS {uei_hints};

CREATE OR REPLACE TABLE decisions AS
WITH returns AS (
    SELECT key_hash, count(*) AS own_filings, count(*) FILTER (WHERE amended) AS own_amended_filings,
           min(period_begin) AS first_period_begin, max(period_end) AS last_period_end,
           bool_or(regexp_matches(lower(organization_name), 'group return')) AS group_return
    FROM own_returns GROUP BY key_hash),
names AS (
    SELECT key_hash, count(*) AS names_on_returns,
           coalesce(bool_or(is_group_name AND on_latest_return), false) AS group_name_on_latest_return,
           max(last_period_end) FILTER (WHERE is_group_name) AS group_name_last_period_end
    FROM name_history GROUP BY key_hash),
numbers AS (
    SELECT key_hash,
           coalesce(sum(grant_rows) FILTER (WHERE number_class = 'own'), 0)::BIGINT AS grant_rows_own_number,
           coalesce(max(grantmakers) FILTER (WHERE number_class = 'own'), 0)::BIGINT AS grantmakers_own_number,
           coalesce(sum(grant_rows) FILTER (WHERE number_class = 'blank'), 0)::BIGINT AS grant_rows_blank_number,
           coalesce(sum(grant_rows) FILTER (WHERE number_class = 'malformed'), 0)::BIGINT AS grant_rows_malformed_number,
           coalesce(sum(grant_rows) FILTER (WHERE number_class = 'other'), 0)::BIGINT AS grant_rows_other_numbers,
           coalesce(list(number ORDER BY number) FILTER (WHERE number_class = 'other'), []::VARCHAR[]) AS competing_numbers,
           coalesce(list(finding ORDER BY number) FILTER (WHERE number_class = 'other'), []::VARCHAR[])
               AS competing_number_findings,
           list_sort(list(number) FILTER (WHERE number_class IN ('own', 'other'))) AS reported_numbers
    FROM reported_numbers GROUP BY key_hash),
lobbying AS (
    SELECT key_hash,
           coalesce(list_sort(list(DISTINCT source_identifier) FILTER (WHERE source_system = 'lda_registrant')), [])
               AS lda_registrant_ids,
           coalesce(list_sort(list(DISTINCT source_identifier) FILTER (WHERE source_system = 'lda_client')), [])
               AS lda_client_ids
    FROM lobbying_evidence GROUP BY key_hash),
namesakes AS (SELECT key_hash, list_sort(list(other_ein)) AS namesake_filer_numbers FROM namesake_filers GROUP BY 1),
queued AS (SELECT key_hash, list_sort(list(DISTINCT coalesce(ruling, category) || ' (' || disposition || ')'))
               AS prior_queue_rulings FROM prior_queue GROUP BY 1),
classed AS (
    SELECT g.*, '{prefix}' || g.ein AS candidate_key, r.* EXCLUDE (key_hash), n.* EXCLUDE (key_hash),
           coalesce(nm.grant_rows_own_number, 0) AS grant_rows_own_number,
           coalesce(nm.grantmakers_own_number, 0) AS grantmakers_own_number,
           coalesce(nm.grant_rows_blank_number, 0) AS grant_rows_blank_number,
           coalesce(nm.grant_rows_malformed_number, 0) AS grant_rows_malformed_number,
           coalesce(nm.grant_rows_other_numbers, 0) AS grant_rows_other_numbers,
           coalesce(nm.competing_numbers, []::VARCHAR[]) AS competing_numbers,
           coalesce(nm.competing_number_findings, []::VARCHAR[]) AS competing_number_findings,
           coalesce(nm.reported_numbers, []::VARCHAR[]) AS reported_numbers,
           coalesce(l.lda_registrant_ids, []::VARCHAR[]) AS lda_registrant_ids,
           coalesce(l.lda_client_ids, []::VARCHAR[]) AS lda_client_ids,
           coalesce(ns.namesake_filer_numbers, []::VARCHAR[]) AS namesake_filer_numbers,
           gs.own_number_state,
           e.existing_id_tier, e.supported_org_id AS raw_supported_org_id, e.possible_org_ids, e.existing_id_routes,
           e.negative_org_ids, e.same_name_committee_org_ids, e.same_name_noncommittee_filer_org_ids,
           e.judged_organization_in_another_state,
           coalesce(u.ueis, []::VARCHAR[]) AS unverified_uei_hints,
           coalesce(qd.prior_queue_rulings, []::VARCHAR[]) AS prior_queue_rulings,
           CASE WHEN len(coalesce(nm.competing_numbers, [])) > 0 THEN 'conflict'
                WHEN coalesce(nm.grant_rows_own_number, 0) > 0 THEN 'consistent'
                ELSE 'no_usable_number' END AS grant_class,
           CASE WHEN len(coalesce(nm.competing_numbers, [])) > 0 OR coalesce(nm.grant_rows_own_number, 0) > 0 THEN NULL
                WHEN coalesce(nm.grant_rows_blank_number, 0) + coalesce(nm.grant_rows_malformed_number, 0) > 0
                THEN 'recipient_named_without_number' ELSE 'no_matching_recipient' END AS no_number_reason
    FROM groups g LEFT JOIN returns r USING (key_hash) LEFT JOIN names n USING (key_hash)
    LEFT JOIN numbers nm USING (key_hash) LEFT JOIN lobbying l USING (key_hash)
    LEFT JOIN namesakes ns USING (key_hash) LEFT JOIN group_states gs USING (key_hash)
    LEFT JOIN existing_ids e USING (key_hash) LEFT JOIN uei_hints u USING (key_hash)
    LEFT JOIN queued qd USING (key_hash)),
decided AS (
    SELECT *,
           CASE WHEN grant_class = 'conflict' THEN 'hold_conflicting_numbers'
                WHEN existing_id_tier = 'supported' THEN 'propose_existing_id_alias'
                WHEN existing_id_tier = 'possible' THEN 'hold_existing_id_unverified'
                ELSE 'candidate_record_no_id_basis' END AS decision
    FROM classed)
SELECT key_hash, name_key, posts, dockets, agencies, review_status AS compared_status, ein AS own_ein, candidate_key,
       own_filings, own_amended_filings, first_period_begin, last_period_end, group_return, names_on_returns,
       CASE WHEN group_name_on_latest_return THEN 'on_latest_return' ELSE 'earlier_returns_only' END AS name_status,
       CASE WHEN NOT group_name_on_latest_return THEN group_name_last_period_end END AS name_last_used_period_end,
       grant_class, no_number_reason, grant_rows_own_number, grantmakers_own_number, grant_rows_blank_number,
       grant_rows_malformed_number, grant_rows_other_numbers, reported_numbers, competing_numbers,
       competing_number_findings,
       CASE WHEN grant_class <> 'conflict' THEN NULL
            WHEN list_has_any(competing_number_findings, {roster_list}) THEN 'roster_needed'
            ELSE 'other_numbers_identified' END AS conflict_status,
       namesake_filer_numbers, own_number_state, lda_registrant_ids, lda_client_ids, existing_id_tier,
       CASE WHEN decision = 'propose_existing_id_alias' THEN raw_supported_org_id END AS supported_org_id,
       CASE WHEN decision <> 'propose_existing_id_alias' THEN raw_supported_org_id END AS held_supported_org_id,
       possible_org_ids, existing_id_routes, negative_org_ids, same_name_committee_org_ids,
       same_name_noncommittee_filer_org_ids,
       judged_organization_in_another_state, prior_queue_rulings, decision,
       CASE WHEN grant_class = 'consistent' THEN 'own_returns_and_grantmakers_agree'
            WHEN grant_class = 'conflict' THEN 'own_returns_with_disputed_grant_numbers'
            ELSE 'own_returns_only' END AS evidence_level,
       CASE decision
            WHEN 'propose_existing_id_alias' THEN '{basis_not_needed}'
            WHEN 'candidate_record_no_id_basis' THEN '{basis_approved}'
            WHEN 'hold_conflicting_numbers' THEN '{basis_held_conflict}'
            ELSE '{basis_held_unverified}' END AS new_id_basis,
       unverified_uei_hints,
       list_filter([
           CASE WHEN decision = 'candidate_record_no_id_basis' THEN '{anchor_precondition}' END,
           'IRS exempt organization roster row for the own number (ss-c56x): legal name, status and ruling date',
           CASE WHEN grant_class = 'conflict' AND list_has_any(competing_number_findings, {roster_list})
                THEN 'roster identity of each unexplained grant-reported number' END,
           CASE WHEN existing_id_tier = 'possible'
                THEN 'evidence that the existing organization is the same legal organization, not a namesake' END,
           CASE WHEN existing_id_tier = 'possible' AND list_contains(existing_id_routes, 'ein_owner')
                THEN 'own tax number is already an identifier on an existing catalog organization' END,
           CASE WHEN existing_id_tier = 'possible' AND own_number_state IS NULL
                THEN '{no_filer_location}' END,
           CASE WHEN judged_organization_in_another_state
                THEN 'recheck of the existing judgement on this name: it points to an organization in another state' END,
           CASE WHEN len(unverified_uei_hints) > 0
                THEN 'verification of the retained SAM registration that shares the name (ss-yfoh)' END,
           CASE WHEN grant_class = 'no_usable_number' THEN 'no grantmaker report corroborates the own number' END
       ], lambda x: x IS NOT NULL) AS missing_evidence,
       '{rule}' AS rule_version
FROM decided;

CREATE OR REPLACE TABLE negative_candidates AS
SELECT n.key_hash, n.own_ein, n.number AS other_number, n.finding, n.filer_names AS other_filer_names,
       n.catalog_org_id AS other_catalog_org_id, n.grant_rows, n.grantmakers, n.first_grantor_tax_year,
       n.last_grantor_tax_year, n.filer_first_period_begin, n.filer_last_period_end,
       'grantmakers reported this number under the group name; it is a different filer or an existing '
       || 'organization, so the two numbers are never one record' AS basis
FROM reported_numbers n WHERE n.finding IN {distinct_findings};

CREATE OR REPLACE TABLE roster_dependencies AS
SELECT key_hash, own_ein AS number, 'own_number_roster_row' AS question,
       'confirm legal name, status, ruling date and any group exemption for the own number' AS detail
FROM decisions
UNION ALL
SELECT key_hash, number, 'identify_reported_number',
       finding || ': ' || grant_rows || ' grant rows from ' || grantmakers || ' grantmakers, tax years '
       || coalesce(first_grantor_tax_year, '?') || '-' || coalesce(last_grantor_tax_year, '?')
FROM reported_numbers WHERE finding IN {roster_in}
UNION ALL
SELECT key_hash, number, 'confirm_distinct_organization',
       finding || ': files as ' || coalesce(filer_names[1], 'an existing catalog organization')
FROM reported_numbers WHERE finding IN ('distinct_filer_related_name', 'distinct_filer_other_name')
UNION ALL
SELECT key_hash, ein, 'confirm_name_history',
       'returns use ' || count(*) || ' distinct names; confirm which is current and the dates of the others'
FROM name_history GROUP BY key_hash, ein HAVING count(*) > 1;

-- One candidate record per own tax number: the filer's own dated names, and every group that reaches it.
CREATE OR REPLACE TABLE candidates AS
WITH names AS (
    SELECT ein, list({{'name': spellings[1], 'first_period_begin': first_period_begin,
                     'last_period_end': last_period_end, 'filings': filings}}
                    ORDER BY first_period_begin, name_core) AS dated_names
    FROM (SELECT DISTINCT ein, name_core, spellings, first_period_begin, last_period_end, filings FROM name_history)
    GROUP BY ein)
SELECT d.candidate_key, d.own_ein, list_sort(list(d.key_hash)) AS key_hashes, list_sort(list(d.name_key)) AS name_keys,
       any_value(n.dated_names) AS dated_names, any_value(d.own_filings) AS own_filings,
       any_value(d.own_amended_filings) AS own_amended_filings, any_value(d.first_period_begin) AS first_period_begin,
       any_value(d.last_period_end) AS last_period_end, bool_or(d.group_return) AS group_return,
       list_sort(list(DISTINCT d.decision)) AS decisions,
       coalesce(list_sort(list(DISTINCT d.supported_org_id)
                 FILTER (WHERE d.decision = 'propose_existing_id_alias' AND d.supported_org_id IS NOT NULL)),
                []::VARCHAR[]) AS supported_org_ids,
       NULL::VARCHAR AS entity_id, '{rule}' AS rule_version
FROM decisions d LEFT JOIN names n ON n.ein = d.own_ein GROUP BY d.candidate_key, d.own_ein;

-- For ss-zhmb (witness organizations): the groups whose own returns and every grantmaker agree.
CREATE OR REPLACE TABLE supported_decisions AS
SELECT d.key_hash, d.name_key, d.candidate_key, d.own_ein, d.name_status, d.name_last_used_period_end,
       d.first_period_begin, d.last_period_end, d.own_filings, d.own_amended_filings, d.grant_rows_own_number,
       d.grantmakers_own_number, d.decision, d.supported_org_id, d.new_id_basis, d.rule_version
FROM decisions d WHERE d.grant_class = 'consistent' AND len(d.namesake_filer_numbers) = 0;
"""

_ORDER = {
    "decisions": ("decisions", "key_hash"),
    "own-returns": ("own_returns", "key_hash, period_end, filing_id"),
    "name-history": ("name_history", "key_hash, first_period_begin, name_core"),
    "grant-reports": ("grant_reports", "key_hash, filing_id, source_xpath"),
    "reported-numbers": ("reported_numbers", "key_hash, number_class, number"),
    "own-number-names": ("own_number_names", "key_hash, grant_rows DESC, reported_name_key"),
    "lobbying-evidence": ("lobbying_evidence", "key_hash, source_system, source_identifier"),
    "catalog-evidence": ("catalog_evidence", "key_hash, route, org_id, matched_text, label_kind, judgement_id"),
    "prior-queue": ("prior_queue", "key_hash, queue_id, matched_system, matched_identifier"),
    "existing-id-history": ("existing_id_history", "org_id"),
    "negative-candidates": ("negative_candidates", "key_hash, other_number"),
    "roster-dependencies": ("roster_dependencies", "key_hash, question, number"),
    "candidates": ("candidates", "candidate_key"),
    "supported-decisions": ("supported_decisions", "key_hash"),
}


def _connect(database: str, *, threads: int, memory_limit: str) -> duckdb.DuckDBPyConnection:
    con = duckdb.connect(database, config={"threads": threads, "memory_limit": memory_limit})
    con.execute("SET enable_progress_bar = false")
    con.execute(_BRIDGE_MACROS)
    return con


def _quote(path: str) -> str:
    return path.replace("'", "''")


def _sql_list(values: Sequence[str]) -> str:
    return "(" + ", ".join(f"'{value}'" for value in values) + ")"


def _rows(con: duckdb.DuckDBPyConnection, sql: str) -> list[dict[str, Any]]:
    cursor = con.execute(sql)
    columns = [column[0] for column in cursor.description]
    return [dict(zip(columns, row, strict=True)) for row in cursor.fetchall()]


def _inputs_stamp(inputs: Inputs) -> str:
    scan_digest = hashlib.sha256((_BRIDGE_MACROS + _SCAN).encode()).hexdigest()
    return hashlib.sha256(json.dumps([RULE, scan_digest, inputs.manifest], sort_keys=True).encode()).hexdigest()


def _scan(con: duckdb.DuckDBPyConnection, inputs: Inputs) -> bool:
    """Run the large-file stage unless the work database already holds it for these exact inputs."""
    stamp = _inputs_stamp(inputs)
    con.execute("CREATE TABLE IF NOT EXISTS checkpoints (stage VARCHAR PRIMARY KEY, stamp VARCHAR)")
    if con.execute("SELECT 1 FROM checkpoints WHERE stage = 'scan' AND stamp = ?", [stamp]).fetchone():
        return False
    con.execute("DELETE FROM checkpoints")
    con.execute(_SCAN.format(groups=_quote(inputs.groups), filings=_files(inputs.filings), grants=_files(inputs.grants)))
    con.execute("INSERT INTO checkpoints VALUES ('scan', ?)", [stamp])
    return True


def _check_frame(con: duckdb.DuckDBPyConnection, inputs: Inputs) -> None:
    """Refuse a frame the review cannot account for group by group."""
    unkeyed, groups, duplicate = con.execute(
        "SELECT count(*) FILTER (WHERE name_key IS NULL), count(*), count(*) - count(DISTINCT key_hash) FROM groups"
    ).fetchone()
    if unkeyed or duplicate:
        raise ValueError(f"{unkeyed} groups have no return name that hashes to their key; {duplicate} repeat a key")
    expected = inputs.manifest.get("expected", {})
    if "groups" in expected and groups != expected["groups"]:
        raise ValueError(f"The frame holds {groups} groups, the manifest expects {expected['groups']}")
    no_returns = con.execute("SELECT count(*) FROM groups g ANTI JOIN filings f USING (ein)").fetchone()[0]
    if no_returns:
        raise ValueError(f"{no_returns} groups have no retained return under their own number")


def _check_against_comparison(con: duckdb.DuckDBPyConnection, inputs: Inputs) -> dict[str, Any]:
    """The reported numbers re-derived from the raw partitions must equal the comparison's, group by group."""
    differing = _rows(con, """
        SELECT key_hash, d.reported_numbers AS derived, g.compared_numbers AS compared
        FROM decisions d JOIN groups g USING (key_hash)
        WHERE coalesce(d.reported_numbers, []) <> g.compared_numbers ORDER BY key_hash LIMIT 5""")
    if differing:
        raise ValueError(f"Reported numbers differ from the comparison, for example {differing}")
    counts = {row["grant_class"]: row["n"] for row in _rows(
        con, "SELECT grant_class, count(*) AS n FROM decisions GROUP BY 1")}
    expected = inputs.manifest.get("expected", {})
    for name in GRANT_CLASSES:
        if name in expected and counts.get(name, 0) != expected[name]:
            raise ValueError(f"{counts.get(name, 0)} groups are {name}; the manifest expects {expected[name]}")
    return counts


def run(inputs: Inputs, out: Path, *, work: Path | None = None, threads: int = 4,
        memory_limit: str = "4GB") -> dict[str, Any]:
    """Build every evidence table and decision, write them under `out`, and return the summary."""
    out.mkdir(parents=True, exist_ok=True)
    con = _connect(str(work) if work else ":memory:", threads=threads, memory_limit=memory_limit)
    try:
        scanned = _scan(con, inputs)
        _check_frame(con, inputs)
        catalog = inputs.catalog
        con.execute(_EVIDENCE.format(
            sponsor=_SPONSOR_SIGNAL.replace("'", "''"), registrants=_quote(inputs.lobbying_registrants),
            clients=_quote(inputs.lobbying_clients), claims=_quote(catalog["source/bundle-identifier-claims"]),
            identifiers=_quote(catalog["linked/entity-identifiers"])))
        con.execute(_NUMBERS.format(identifiers=_quote(catalog["linked/entity-identifiers"])))
        prior_orgs = (f"SELECT org_id, canonical_name, status FROM read_parquet("
                      f"'{_quote(inputs.prior_catalog['linked/organizations'])}')" if inputs.prior_catalog
                      else "SELECT NULL::VARCHAR AS org_id, NULL::VARCHAR AS canonical_name, NULL::VARCHAR AS status WHERE false")
        con.execute(_CATALOG.format(
            organizations=_quote(catalog["linked/organizations"]), identifiers=_quote(catalog["linked/entity-identifiers"]),
            labels=_quote(catalog["linked/entity-labels"]), mentions=_quote(catalog["source/relationship-mentions"]),
            judgements=_quote(catalog["linked/entity-judgements"]), queue=_quote(catalog["linked/review-queue"]),
            group_norm=normalized_sql("name_key"), org_norm=normalized_sql("r.organization_name"),
            current_statuses=_sql_list(CURRENT_STATUSES), fec_kinds=_sql_list(FEC_FILER_KINDS),
            as_of=inputs.as_of, prior_orgs=prior_orgs))
        uei_hints = (f"""SELECT key_hash, list_sort(list(DISTINCT id)) AS ueis FROM read_parquet('{_quote(inputs.name_references)}')
                         WHERE sys = 'sam' AND org_id IS NULL AND id IS NOT NULL GROUP BY key_hash"""
                     if inputs.name_references else
                     "SELECT NULL::VARCHAR AS key_hash, NULL::VARCHAR[] AS ueis WHERE false")
        con.execute(_DECIDE.format(
            uei_hints=uei_hints, prefix=CANDIDATE_PREFIX, rule=RULE,
            basis_not_needed=NEW_ID_BASIS_NOT_NEEDED, basis_approved=NEW_ID_BASIS_APPROVED,
            basis_held_conflict=NEW_ID_BASIS_HELD_CONFLICT, basis_held_unverified=NEW_ID_BASIS_HELD_UNVERIFIED,
            anchor_precondition=ANCHOR_PRECONDITION.replace("'", "''"),
            no_filer_location=NO_FILER_LINKED_LOCATION.replace("'", "''"),
            roster_list="[" + _sql_list(ROSTER_FINDINGS)[1:-1] + "]",
            roster_in=_sql_list(ROSTER_FINDINGS), distinct_findings=_sql_list(DISTINCT_FINDINGS)))
        classes = _check_against_comparison(con, inputs)
        outputs = _write(con, out)
        summary = _summary(con, inputs, classes, outputs, scanned=scanned)
    finally:
        con.close()
    (out / "summary.json").write_text(json.dumps(summary, indent=2, default=str) + "\n", encoding="utf-8")
    return summary


def _write(con: duckdb.DuckDBPyConnection, out: Path) -> dict[str, Any]:
    """Write each table in a fixed order, so the same inputs give the same bytes."""
    outputs: dict[str, Any] = {}
    con.execute("SET threads = 1")
    for name in OUTPUT_TABLES:
        table, order = _ORDER[name]
        path = out / f"{name}.parquet"
        con.execute(f"COPY (SELECT * FROM {table} ORDER BY {order}) TO '{_quote(str(path))}' "
                    "(FORMAT parquet, COMPRESSION zstd)")
        outputs[name] = {"file": path.name, "rows": con.execute(f"SELECT count(*) FROM {table}").fetchone()[0],
                         "sha256": file_sha256(path)}
    csv = out / "decisions.csv"
    con.execute(f"""COPY (SELECT key_hash, name_key, decision, grant_class, no_number_reason, conflict_status, own_ein,
                          competing_numbers, competing_number_findings, name_status, existing_id_tier, supported_org_id,
                          held_supported_org_id, possible_org_ids, new_id_basis, evidence_level, posts, dockets, agencies
                          FROM decisions ORDER BY grant_class, dockets DESC, posts DESC, key_hash)
                    TO '{_quote(str(csv))}' (FORMAT csv, HEADER)""")
    outputs["decisions.csv"] = {"file": csv.name, "sha256": file_sha256(csv)}
    return outputs


def _summary(con: duckdb.DuckDBPyConnection, inputs: Inputs, classes: Mapping[str, int],
             outputs: Mapping[str, Any], *, scanned: bool) -> dict[str, Any]:
    def table(sql: str) -> list[dict[str, Any]]:
        return _rows(con, sql)

    return {
        "rule": RULE,
        "as_of": inputs.as_of,
        "catalog_release": inputs.manifest["catalog"].get("release"),
        "prior_catalog_release": (inputs.manifest.get("prior_catalog") or {}).get("release"),
        "inputs_stamp": _inputs_stamp(inputs),
        "scan_reused_from_checkpoint": not scanned,
        "groups": sum(classes.values()),
        "grant_classes": dict(sorted(classes.items())),
        "no_number_reasons": table("""SELECT no_number_reason, count(*) AS name_groups FROM decisions
                                      WHERE no_number_reason IS NOT NULL GROUP BY 1 ORDER BY 1"""),
        "decisions": table("""SELECT decision, grant_class, count(*) AS name_groups, count(DISTINCT own_ein) AS tax_numbers,
                              sum(posts) AS posts_by_group FROM decisions GROUP BY ALL ORDER BY 1, 2"""),
        "conflicts": table("""SELECT conflict_status, count(*) AS name_groups FROM decisions
                              WHERE grant_class = 'conflict' GROUP BY 1 ORDER BY 1"""),
        "competing_number_findings": table("""SELECT finding, count(*) AS group_number_pairs, count(DISTINCT key_hash)
                                              AS name_groups, count(DISTINCT number) AS numbers, sum(grant_rows) AS grant_rows
                                              FROM reported_numbers WHERE finding IS NOT NULL GROUP BY 1 ORDER BY 1"""),
        "name_status": table("SELECT name_status, count(*) AS name_groups FROM decisions GROUP BY 1 ORDER BY 1"),
        "existing_ids": table("""SELECT existing_id_tier, decision, count(*) AS name_groups FROM decisions
                                 GROUP BY ALL ORDER BY 1, 2"""),
        "catalog_evidence": table("""SELECT route, eligible, judgement, count(*) AS evidence_rows, count(DISTINCT key_hash)
                                     AS name_groups, count(DISTINCT org_id) AS organizations FROM catalog_evidence
                                     GROUP BY ALL ORDER BY 1, 2, 3"""),
        "own_returns": table("""SELECT count(*) AS filings, count(*) FILTER (WHERE amended) AS amended_filings,
                                count(DISTINCT ein) AS tax_numbers, count(DISTINCT key_hash) AS name_groups,
                                count(DISTINCT (key_hash, period_end)) FILTER (WHERE filings_for_period > 1)
                                    AS periods_with_several_filings FROM own_returns""")[0],
        "candidates": table("""SELECT count(*) AS candidate_records, count(*) FILTER (WHERE len(key_hashes) > 1)
                               AS reached_by_several_names, count(entity_id) AS entity_ids_assigned FROM candidates""")[0],
        "namesake_filers": table("SELECT count(*) AS pairs, count(DISTINCT key_hash) AS name_groups FROM namesake_filers")[0],
        "lobbying": table("""SELECT source_system, count(*) AS profiles, count(DISTINCT key_hash) AS name_groups,
                             count(*) FILTER (WHERE claim_in_catalog) AS claims_in_catalog,
                             count(catalog_owner_org_id) AS owned_in_catalog FROM lobbying_evidence GROUP BY 1 ORDER BY 1"""),
        "roster_dependencies": table("""SELECT question, count(*) AS dependencies, count(DISTINCT key_hash) AS name_groups,
                                        count(DISTINCT number) AS numbers FROM roster_dependencies GROUP BY 1 ORDER BY 1"""),
        "new_id_basis": table("SELECT new_id_basis, count(*) AS name_groups FROM decisions GROUP BY 1 ORDER BY 1"),
        "sponsor_signals": table("""SELECT count(*) FILTER (WHERE fiscal_sponsor_signal) AS grant_rows,
                                    count(DISTINCT key_hash) FILTER (WHERE fiscal_sponsor_signal) AS name_groups
                                    FROM grant_reports""")[0],
        "address_fields_missing": table("""SELECT count(*) AS grant_rows, count(*) FILTER (WHERE recipient_state IS NULL)
                                           AS without_state FROM grant_reports""")[0],
        "outputs": dict(outputs),
    }


def regression_case(out: Path, name: str) -> dict[str, Any]:
    """Everything the record holds for one name: its own number, each reported number, and the decision."""
    con = duckdb.connect(":memory:")
    try:
        key = key_hash(name)
        folder = _quote(str(out))
        decision = _rows(con, f"SELECT * FROM read_parquet('{folder}/decisions.parquet') WHERE key_hash = '{key}'")
        numbers = _rows(con, f"""SELECT number, number_class, finding, grant_rows, grantmakers, first_grantor_tax_year,
                                 last_grantor_tax_year, filer_filings, catalog_org_id, digits_different
                                 FROM read_parquet('{folder}/reported-numbers.parquet') WHERE key_hash = '{key}'
                                 ORDER BY number_class, number""")
        returns = _rows(con, f"""SELECT filing_id, organization_name, tax_year, period_end, amended
                                 FROM read_parquet('{folder}/own-returns.parquet') WHERE key_hash = '{key}'
                                 ORDER BY period_end, filing_id""")
    finally:
        con.close()
    return {"name": name, "key_hash": key, "decision": decision[0] if decision else None, "reported_numbers": numbers,
            "own_returns": returns}


def _as_date(value: Any) -> date | None:
    if value is None:
        return None
    if isinstance(value, datetime):
        return value.date()
    if isinstance(value, date):
        return value
    return date.fromisoformat(str(value))


def _extract_state(native_entry_json: str | None) -> str | None:
    if not native_entry_json:
        return None
    match = _STATE_RE.search(native_entry_json)
    return (match.group(1).strip() or None) if match else None


def verify(inputs: Inputs, out: Path) -> dict[str, Any]:
    """Recount independently with pyarrow + Python (no SQL), then recompute every rule from raw inputs.

    Reads the raw grant partitions, filings and catalog tables directly: recounts per-(group, number)
    row counts, blank/malformed rows and filer-linked states; recomputes filer status, related names,
    catalog EIN ownership, existing-ID support tier, decision, supported/held org IDs,
    `sha256(name_key) == key_hash`, bidirectional `new_id_basis`, and candidate `supported_org_ids`.
    """
    import pyarrow.parquet as pq

    decisions = pq.read_table(out / "decisions.parquet").to_pylist()
    failures: list[str] = []
    by_name: dict[str, dict[str, Any]] = {}
    own_ein_to_groups: dict[str, list[str]] = defaultdict(list)
    for row in decisions:
        key = row["key_hash"]
        expected_hash = hashlib.sha256((row["name_key"] or "").encode()).hexdigest()
        if expected_hash != key:
            failures.append(f"{key}: sha256(name_key) {expected_hash} does not match key_hash")
        by_name[row["name_key"]] = row
        own_ein_to_groups[row["own_ein"]].append(key)

    own_eins = set(own_ein_to_groups)
    number_counts: dict[str, Counter[str]] = {row["key_hash"]: Counter() for row in decisions}
    blank_counts: dict[str, int] = dict.fromkeys(number_counts, 0)
    malformed_counts: dict[str, int] = dict.fromkeys(number_counts, 0)
    not_grantor_only: dict[str, set[str]] = defaultdict(set)
    own_state_counts: dict[str, Counter[str]] = defaultdict(Counter)
    rows_read = 0
    for path in inputs.grants:
        parquet = pq.ParquetFile(path)
        for batch in parquet.iter_batches(
            batch_size=200_000, columns=["ein", "recipient_name", "recipient_ein", "native_entry_json"]
        ):
            grantors, names, numbers, entries = (batch.column(i).to_pylist() for i in range(4))
            rows_read += len(names)
            for grantor, name, raw_number, entry_json in zip(grantors, names, numbers, entries, strict=True):
                number = (raw_number or "").strip()
                valid_ein = bool(re.fullmatch(r"[0-9]{9}", number))
                if valid_ein and number in own_eins:
                    state = _extract_state(entry_json)
                    if state:
                        own_state_counts[number][state] += 1
                key = bridge_key(name)
                core = legal_core(key)
                matched = [group for group in (by_name.get(key), by_name.get(core) if core != key else None) if group]
                if not matched:
                    continue
                grantor_ein = (grantor or "").strip()
                for group in matched:
                    gh = group["key_hash"]
                    if not number:
                        blank_counts[gh] += 1
                    elif not valid_ein:
                        malformed_counts[gh] += 1
                    else:
                        number_counts[gh][number] += 1
                        if number != grantor_ein:
                            not_grantor_only[gh].add(number)

    own_state_by_ein = {
        ein: min(counts.items(), key=lambda item: (-item[1], item[0]))[0]
        for ein, counts in own_state_counts.items() if counts
    }
    competing_eins = {
        number for row in decisions for number in number_counts[row["key_hash"]] if number != row["own_ein"]
    }
    tracked_eins = own_eins | competing_eins
    filed: dict[str, list[int]] = {ein: [0, 0] for ein in tracked_eins}  # filings, amended filings
    filer_names: dict[str, set[str]] = defaultdict(set)
    filer_cores: dict[str, set[str]] = defaultdict(set)
    for path in inputs.filings:
        parquet = pq.ParquetFile(path)
        for batch in parquet.iter_batches(batch_size=200_000, columns=["ein", "organization_name", "amended_status"]):
            for ein, org_name, status in zip(*(batch.column(i).to_pylist() for i in range(3)), strict=True):
                if ein in filed:
                    filed[ein][0] += 1
                    filed[ein][1] += status == "reported"
                    if org_name:
                        filer_names[ein].add(org_name)
                        filer_cores[ein].add(legal_core(bridge_key(org_name)))

    # Independently recompute catalog evidence and support tier from pinned catalog tables.
    group_keys: dict[str, set[str]] = {}
    key_to_groups: dict[str, set[str]] = defaultdict(set)
    core_to_groups: dict[str, set[str]] = defaultdict(set)
    norm_to_groups: dict[str, set[str]] = defaultdict(set)
    for row in decisions:
        gh = row["key_hash"]
        nk = row["name_key"]
        keys = {nk}
        norms = {normalize_name(nk)}
        for org_name in filer_names.get(row["own_ein"], ()):
            bk = bridge_key(org_name)
            keys.add(bk)
            norm = normalize_name(org_name)
            norms.add(norm)
            if bk != nk and legal_core(bk) == nk:
                norms.add(legal_core(norm))
        group_keys[gh] = keys
        for k in keys:
            key_to_groups[k].add(gh)
            core_to_groups[legal_core(k)].add(gh)
        for norm in norms:
            norm_to_groups[norm].add(gh)

    mention_to_groups: dict[str, set[str]] = defaultdict(set)
    mention_texts: dict[str, str] = {}
    mentions_pf = pq.ParquetFile(inputs.catalog["source/relationship-mentions"])
    for batch in mentions_pf.iter_batches(
        batch_size=200_000, columns=["mention_system", "mention_identifier", "mention_text", "normalized_text"]
    ):
        for msys, mid, mtext, mnorm in zip(*(batch.column(i).to_pylist() for i in range(4)), strict=True):
            if msys == "org_mention" and mnorm in norm_to_groups:
                mention_to_groups[mid].update(norm_to_groups[mnorm])
                mention_texts[mid] = mtext or ""

    judged_targets: dict[tuple[str, str], list[tuple[str, str, str]]] = defaultdict(list)
    judgements_pf = pq.ParquetFile(inputs.catalog["linked/entity-judgements"])
    for batch in judgements_pf.iter_batches(
        batch_size=200_000,
        columns=["entity_kind", "left_source_system", "left_source_identifier",
                 "right_source_system", "right_source_identifier", "judgement", "retracted_at"],
    ):
        for kind, lsys, lid, rsys, rid, jval, retracted in zip(
            *(batch.column(i).to_pylist() for i in range(7)), strict=True
        ):
            if retracted is not None or kind != "organization":
                continue
            if lsys == "org_mention" and lid in mention_to_groups:
                mtext = mention_texts[lid]
                for gh in mention_to_groups[lid]:
                    judged_targets[(rsys, rid)].append((gh, jval, mtext))
            elif rsys == "org_mention" and rid in mention_to_groups:
                mtext = mention_texts[rid]
                for gh in mention_to_groups[rid]:
                    judged_targets[(lsys, lid)].append((gh, jval, mtext))

    evidence: dict[str, list[tuple[str, str, str, date | None, date | None, str | None]]] = defaultdict(list)
    ein_catalog_owners: dict[str, set[str]] = defaultdict(set)
    idents_pf = pq.ParquetFile(inputs.catalog["linked/entity-identifiers"])
    for batch in idents_pf.iter_batches(
        batch_size=200_000,
        columns=["entity_kind", "source_system", "source_identifier", "org_id", "valid_from", "valid_through"],
    ):
        for kind, ssys, sid, oid, vf, vt in zip(*(batch.column(i).to_pylist() for i in range(6)), strict=True):
            if kind != "organization":
                continue
            if ssys == "ein" and sid in tracked_eins:
                ein_catalog_owners[sid].add(oid)
                if sid in own_ein_to_groups:
                    dvf, dvt = _as_date(vf), _as_date(vt)
                    for gh in own_ein_to_groups[sid]:
                        evidence[gh].append(("ein_owner", oid, sid, dvf, dvt, None))
            if (ssys, sid) in judged_targets:
                dvf, dvt = _as_date(vf), _as_date(vt)
                for gh, jval, mtext in judged_targets[(ssys, sid)]:
                    evidence[gh].append(("name_judgement", oid, mtext, dvf, dvt, jval))

    exact_label_orgs: dict[str, set[str]] = defaultdict(set)
    variant_hits: dict[str, list[tuple[str, str, date | None, date | None]]] = defaultdict(list)
    labels_pf = pq.ParquetFile(inputs.catalog["linked/entity-labels"])
    for batch in labels_pf.iter_batches(
        batch_size=200_000, columns=["entity_kind", "entity_id", "label", "valid_from", "valid_through"]
    ):
        for kind, oid, label, vf, vt in zip(*(batch.column(i).to_pylist() for i in range(5)), strict=True):
            if kind != "organization" or not (label and label.strip()):
                continue
            lk = bridge_key(label)
            lc = legal_core(lk)
            exact_groups = key_to_groups.get(lk)
            core_groups = core_to_groups.get(lc)
            if not exact_groups and not core_groups:
                continue
            dvf, dvt = _as_date(vf), _as_date(vt)
            if exact_groups:
                for gh in exact_groups:
                    exact_label_orgs[gh].add(oid)
                    evidence[gh].append(("label_exact", oid, label, dvf, dvt, None))
            if core_groups:
                for gh in core_groups:
                    if lk not in group_keys[gh]:
                        variant_hits[gh].append((oid, label, dvf, dvt))
    for gh, hits in variant_hits.items():
        blocked = exact_label_orgs[gh]
        for oid, label, dvf, dvt in hits:
            if oid not in blocked:
                evidence[gh].append(("label_legal_suffix_variant", oid, label, dvf, dvt, None))

    needed_orgs = {oid for rows in evidence.values() for _, oid, _, _, _, _ in rows}
    orgs_by_id: dict[str, tuple[str | None, str | None, str | None, str | None]] = {}
    if needed_orgs:
        orgs_pf = pq.ParquetFile(inputs.catalog["linked/organizations"])
        for batch in orgs_pf.iter_batches(
            batch_size=200_000, columns=["org_id", "org_kind", "status", "audience", "state"]
        ):
            for oid, okind, ostatus, oaud, ostate in zip(*(batch.column(i).to_pylist() for i in range(5)), strict=True):
                if oid in needed_orgs:
                    orgs_by_id[oid] = (okind, ostatus, oaud, ostate)

    numbers_table = pq.read_table(out / "reported-numbers.parquet").to_pylist()
    numbers_by_group: dict[str, dict[str, dict[str, Any]]] = defaultdict(dict)
    for nrow in numbers_table:
        if nrow["number_class"] in ("own", "other"):
            numbers_by_group[nrow["key_hash"]][nrow["number"]] = nrow

    as_of_date = date.fromisoformat(inputs.as_of)
    current_status_set = set(CURRENT_STATUSES)
    expected_candidate_supported: dict[str, set[str]] = defaultdict(set)

    for row in decisions:
        key = row["key_hash"]
        own_ein = row["own_ein"]
        if filed[own_ein] != [row["own_filings"], row["own_amended_filings"]]:
            failures.append(f"{key}: recount finds {filed[own_ein]} own filings and amendments, the record "
                            f"holds {[row['own_filings'], row['own_amended_filings']]}")
        own_state = own_state_by_ein.get(own_ein)
        if own_state != row["own_number_state"]:
            failures.append(f"{key}: recount own_number_state {own_state!r} differs from {row['own_number_state']!r}")
        recounted = dict(number_counts[key])
        recorded = {num: nrow["grant_rows"] for num, nrow in numbers_by_group[key].items()}
        if recounted != recorded:
            failures.append(f"{key}: per-number row counts {sorted(recounted.items())} differ from "
                            f"{sorted(recorded.items())}")
        if sorted(recounted) != sorted(row["reported_numbers"]):
            failures.append(f"{key}: recount {sorted(recounted)} differs from {row['reported_numbers']}")
        if blank_counts[key] != row["grant_rows_blank_number"] or malformed_counts[key] != row["grant_rows_malformed_number"]:
            failures.append(f"{key}: blank/malformed counts ({blank_counts[key]}, {malformed_counts[key]}) differ from "
                            f"({row['grant_rows_blank_number']}, {row['grant_rows_malformed_number']})")
        if recounted.get(own_ein, 0) != row["grant_rows_own_number"]:
            failures.append(f"{key}: own-number grant rows {recounted.get(own_ein, 0)} differ from "
                            f"{row['grant_rows_own_number']}")
        other_rows = sum(count for num, count in recounted.items() if num != own_ein)
        if other_rows != row["grant_rows_other_numbers"]:
            failures.append(f"{key}: competing-number grant rows {other_rows} differ from "
                            f"{row['grant_rows_other_numbers']}")
        competing = sorted(num for num in recounted if num != own_ein)
        grant_class = "conflict" if competing else "consistent" if own_ein in recounted else "no_usable_number"
        if grant_class != row["grant_class"] or competing != sorted(row["competing_numbers"]):
            failures.append(f"{key}: recount class {grant_class} {competing}, the record holds {row['grant_class']}")

        strong_orgs: set[str] = set()
        exact_orgs: set[str] = set()
        negative_orgs: set[str] = set()
        ein_owner_orgs: set[str] = set()
        possible_orgs: set[str] = set()
        for route, oid, mtext, dvf, dvt, jval in evidence.get(key, ()):
            okind, ostatus, oaud, ostate = orgs_by_id.get(oid, (None, None, None, None))
            current = (dvf is None or dvf <= as_of_date) and (dvt is None or dvt >= as_of_date)
            eligible = ostatus == "active" and oaud == "publishable" and okind not in FEC_FILER_KINDS
            state_agrees = ostate is not None and own_state is not None and ostate == own_state
            if route == "ein_owner":
                ein_owner_orgs.add(oid)
                possible_orgs.add(oid)
            elif ostatus in current_status_set and okind not in FEC_FILER_KINDS:
                possible_orgs.add(oid)
            if jval == "negative":
                negative_orgs.add(oid)
            if (route in ("label_exact", "name_judgement") and ostatus in current_status_set
                    and okind not in FEC_FILER_KINDS and jval != "negative"):
                exact_orgs.add(oid)
            if eligible and state_agrees and current and (
                (route == "name_judgement" and jval == "positive")
                or (route == "label_exact" and " " in bridge_key(mtext))
            ):
                strong_orgs.add(oid)
        supported_candidates = {
            oid for oid in strong_orgs
            if len(exact_orgs) == 1 and oid not in negative_orgs and all(eo == oid for eo in ein_owner_orgs)
        }
        raw_supported = next(iter(supported_candidates)) if len(supported_candidates) == 1 else None
        recomputed_tier = "supported" if raw_supported is not None else ("possible" if possible_orgs else "none")
        if recomputed_tier != row["existing_id_tier"]:
            failures.append(f"{key}: recomputed existing_id_tier {recomputed_tier!r} differs from "
                            f"{row['existing_id_tier']!r}")
        recomputed_decision = decide(grant_class=grant_class, existing_id_tier=recomputed_tier)
        if recomputed_decision != row["decision"]:
            failures.append(f"{key}: decision {row['decision']} does not follow from the rules ({recomputed_decision})")
        expected_supported = raw_supported if recomputed_decision == "propose_existing_id_alias" else None
        expected_held = raw_supported if recomputed_decision != "propose_existing_id_alias" else None
        if row["supported_org_id"] != expected_supported:
            failures.append(f"{key}: supported_org_id {row['supported_org_id']!r}, expected {expected_supported!r}")
        if row["held_supported_org_id"] != expected_held:
            failures.append(f"{key}: held_supported_org_id {row['held_supported_org_id']!r}, expected {expected_held!r}")
        if expected_supported is not None:
            expected_candidate_supported[own_ein].add(expected_supported)
        expected_basis = new_id_basis_for(recomputed_decision)
        if row["new_id_basis"] != expected_basis:
            failures.append(f"{key}: new_id_basis {row['new_id_basis']!r}, expected {expected_basis!r} "
                            f"for {recomputed_decision}")

        group_core = legal_core(row["name_key"])
        for number in competing:
            found = numbers_by_group[key].get(number)
            if found is None or found["number_class"] != "other":
                failures.append(f"{key}: competing number {number} has no finding")
                continue
            re_grantor_only = number not in not_grantor_only[key]
            re_catalog_org = min(ein_catalog_owners[number]) if ein_catalog_owners.get(number) else None
            re_filer_filings = filed[number][0]
            re_related = any(
                (f" {group_core} " in f" {core} ") or (f" {core} " in f" {group_core} ")
                for core in filer_cores.get(number, ())
            )
            if bool(found["grantor_only"]) != re_grantor_only:
                failures.append(f"{key}: number {number} grantor_only {found['grantor_only']} != {re_grantor_only}")
            if found["catalog_org_id"] != re_catalog_org:
                failures.append(f"{key}: number {number} catalog_org_id {found['catalog_org_id']!r} != {re_catalog_org!r}")
            if found["filer_filings"] != re_filer_filings:
                failures.append(f"{key}: number {number} filer_filings {found['filer_filings']} != {re_filer_filings}")
            if bool(found["related_name"]) != re_related:
                failures.append(f"{key}: number {number} related_name {found['related_name']} != {re_related}")
            replayed = number_finding(
                number=number, own=own_ein, grantor_only=re_grantor_only,
                catalog_owned=re_catalog_org is not None, filer=re_filer_filings > 0, related_name=re_related)
            if replayed != found["finding"]:
                failures.append(f"{key}: number {number} finding {found['finding']}, the rules give {replayed}")

    candidates = pq.read_table(out / "candidates.parquet").to_pylist()
    if assigned := [row["candidate_key"] for row in candidates if row["entity_id"] is not None
                    or not row["candidate_key"].startswith(CANDIDATE_PREFIX)]:
        failures.append(f"candidate records carry entity IDs: {assigned[:3]}")
    for cand in candidates:
        expected_ids = sorted(expected_candidate_supported.get(cand["own_ein"], ()))
        actual_ids = cand["supported_org_ids"]
        if actual_ids is None or sorted(actual_ids) != expected_ids:
            failures.append(f"{cand['candidate_key']}: supported_org_ids {actual_ids} != {expected_ids}")
    return {"grant_rows_read": rows_read, "groups_checked": len(decisions), "candidates_checked": len(candidates),
            "failures": failures}


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="python -m spicyentities.nonprofit_review", description=__doc__.split("\n")[0])
    commands = parser.add_subparsers(dest="command", required=True)
    run_parser = commands.add_parser("run", help="build the evidence tables and one decision per group")
    run_parser.add_argument("--inputs", type=Path, required=True, help="manifest of pinned input files")
    run_parser.add_argument("--out", type=Path, required=True)
    run_parser.add_argument("--work", type=Path, help="work database; reused as a checkpoint for the same inputs")
    run_parser.add_argument("--threads", type=int, default=4)
    run_parser.add_argument("--memory-limit", default="4GB")
    verify_parser = commands.add_parser("verify", help="recount from the raw partitions without SQL and replay the rules")
    verify_parser.add_argument("--inputs", type=Path, required=True)
    verify_parser.add_argument("--out", type=Path, required=True)
    case_parser = commands.add_parser("case", help="print the record for one name")
    case_parser.add_argument("--out", type=Path, required=True)
    case_parser.add_argument("--name", required=True)
    args = parser.parse_args(argv)
    if args.command == "run":
        summary = run(load_inputs(args.inputs), args.out, work=args.work, threads=args.threads,
                      memory_limit=args.memory_limit)
        print(json.dumps({key: summary[key] for key in ("groups", "grant_classes", "decisions", "conflicts")},
                         indent=2, default=str))
        return 0
    if args.command == "verify":
        result = verify(load_inputs(args.inputs), args.out)
        (args.out / "verification.json").write_text(json.dumps(result, indent=2) + "\n", encoding="utf-8")
        print(json.dumps({**result, "failures": result["failures"][:20]}, indent=2))
        return 1 if result["failures"] else 0
    print(json.dumps(regression_case(args.out, args.name), indent=2, default=str))
    return 0


if __name__ == "__main__":
    sys.exit(main())
