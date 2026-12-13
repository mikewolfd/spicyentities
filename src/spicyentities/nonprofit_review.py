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
`candidate:irs-ein:<number>`, which is not an entity ID. An organization entity needs a once_per_entity
anchor; a tax number is not one, so a group with no existing ID is reported as lacking an approved
basis (`NEW_ID_BASIS_NONE`) until the owner decides otherwise and the IRS roster (ss-c56x) is checked.

How we check it: `run` re-derives each group's reported numbers from the raw grant partitions and
refuses when they differ from the comparison it was handed; `verify` recounts them a second way
(pyarrow and Python regular expressions, no SQL) and replays the decision rules in Python.

Run with the project's uv: `uv run python -m spicyentities.nonprofit_review run --inputs <manifest>
--out <dir>`.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import re
import sys
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import duckdb

from spicyentities.names import normalized_sql

RULE = "nonprofit-review@1"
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
    "propose_existing_id_alias": "one existing organization is supported by an approved kind of evidence; the "
                                 "integration writer may add the dated name to that ID, nothing is assigned here",
    "hold_existing_id_unverified": "an existing organization shares the name or a legal-suffix variant of it, "
                                   "without evidence that tells a namesake from the same organization",
    "candidate_record_no_id_basis": "a candidate record keyed by the own tax number; no existing ID and no "
                                    "approved basis for a new one",
}
GRANT_CLASSES = ("consistent", "conflict", "no_usable_number")
NEW_ID_BASIS_NONE = "none_approved"
MISSING_ANCHOR = ("no once_per_entity anchor (UEI, FEC committee ID, CIK or FDIC certificate): an EIN is the "
                  "`ein` system, never an anchor or merge key; an owner decision is needed before a nonprofit "
                  "known only by tax number can be issued an ID")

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

-- Every name the review may look up: the group's key and each name on its own returns.
CREATE OR REPLACE TABLE lookup_names AS
SELECT key_hash, name_key AS k, min(text) AS text
FROM (SELECT key_hash, name_key, name_key AS text FROM groups
      UNION ALL SELECT key_hash, bridge_key(organization_name), organization_name FROM own_returns)
GROUP BY ALL;

CREATE OR REPLACE TABLE name_mentions AS
SELECT DISTINCT n.key_hash, m.mention_identifier, m.mention_text
FROM lookup_names n JOIN read_parquet('{mentions}') m ON m.normalized_text = {normalized_text}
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
       coalesce(o.status = 'active' AND o.audience = 'publishable' AND o.org_kind <> 'political_committee', false)
           AS eligible,
       s.own_number_state, coalesce(ls.states, []::VARCHAR[]) AS lda_registrant_states,
       coalesce(o.state IS NOT NULL AND (o.state = s.own_number_state OR list_contains(ls.states, o.state)), false)
           AS state_agrees,
       o.state IS NOT NULL AND (s.own_number_state IS NOT NULL OR len(coalesce(ls.states, [])) > 0)
           AND NOT coalesce(o.state = s.own_number_state, false)
           AND NOT coalesce(list_contains(ls.states, o.state), false) AS state_conflict,
       p.org_id IS NOT NULL AS in_prior_release
FROM hits h LEFT JOIN orgs o USING (org_id) LEFT JOIN group_states s USING (key_hash)
LEFT JOIN lda_states ls USING (key_hash) LEFT JOIN prior_orgs p USING (org_id);

-- A name supports an existing ID only on evidence the catalog already accepts (a current positive
-- judgement on the same name text, or an exact current multi-word label), held by exactly one eligible
-- organization, whose state agrees with where grantmakers or the lobbying registration place this
-- organization. Without the state a same-named organization elsewhere would pass as the same one.
CREATE OR REPLACE TABLE existing_ids AS
WITH eligible AS (SELECT * FROM catalog_evidence WHERE eligible AND route <> 'ein_owner'),
strong AS (
    SELECT key_hash, org_id FROM eligible
    WHERE state_agrees AND ((route = 'name_judgement' AND judgement = 'positive')
       OR (route = 'label_exact' AND current_at_as_of AND contains(bridge_key(matched_text), ' ')))
    GROUP BY ALL),
exact AS (SELECT key_hash, count(DISTINCT org_id) AS exact_orgs FROM eligible
          WHERE route IN ('label_exact', 'name_judgement') GROUP BY key_hash),
negatives AS (SELECT DISTINCT key_hash, org_id FROM catalog_evidence WHERE judgement = 'negative'),
per_group AS (
    SELECT e.key_hash, list_sort(list(DISTINCT e.org_id)) AS possible_org_ids,
           list_sort(list(DISTINCT e.route)) AS routes
    FROM eligible e GROUP BY e.key_hash),
supported AS (
    SELECT s.key_hash, min(s.org_id) AS org_id FROM strong s JOIN exact x USING (key_hash)
    WHERE x.exact_orgs = 1 AND NOT EXISTS (SELECT 1 FROM negatives n WHERE n.key_hash = s.key_hash AND n.org_id = s.org_id)
    GROUP BY s.key_hash HAVING count(DISTINCT s.org_id) = 1)
SELECT g.key_hash, CASE WHEN s.org_id IS NOT NULL THEN 'supported' WHEN p.key_hash IS NOT NULL THEN 'possible'
                        ELSE 'none' END AS existing_id_tier,
       s.org_id AS supported_org_id, coalesce(p.possible_org_ids, []::VARCHAR[]) AS possible_org_ids,
       coalesce(p.routes, []::VARCHAR[]) AS existing_id_routes,
       coalesce((SELECT list_sort(list(DISTINCT n.org_id)) FROM negatives n WHERE n.key_hash = g.key_hash),
                []::VARCHAR[]) AS negative_org_ids,
       coalesce((SELECT list_sort(list(DISTINCT c.org_id)) FROM catalog_evidence c WHERE c.key_hash = g.key_hash
                 AND c.org_kind = 'political_committee'), []::VARCHAR[]) AS same_name_committee_org_ids,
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
           e.existing_id_tier, e.supported_org_id, e.possible_org_ids, e.existing_id_routes, e.negative_org_ids,
           e.same_name_committee_org_ids, e.judged_organization_in_another_state,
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
    LEFT JOIN namesakes ns USING (key_hash) LEFT JOIN existing_ids e USING (key_hash)
    LEFT JOIN uei_hints u USING (key_hash) LEFT JOIN queued qd USING (key_hash))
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
       namesake_filer_numbers, lda_registrant_ids, lda_client_ids, existing_id_tier, supported_org_id,
       possible_org_ids, existing_id_routes, negative_org_ids, same_name_committee_org_ids,
       judged_organization_in_another_state, prior_queue_rulings,
       CASE WHEN grant_class = 'conflict' THEN 'hold_conflicting_numbers'
            WHEN existing_id_tier = 'supported' THEN 'propose_existing_id_alias'
            WHEN existing_id_tier = 'possible' THEN 'hold_existing_id_unverified'
            ELSE 'candidate_record_no_id_basis' END AS decision,
       CASE WHEN grant_class = 'consistent' THEN 'own_returns_and_grantmakers_agree'
            WHEN grant_class = 'conflict' THEN 'own_returns_with_disputed_grant_numbers'
            ELSE 'own_returns_only' END AS evidence_level,
       CASE WHEN existing_id_tier = 'supported' AND grant_class <> 'conflict' THEN 'not_needed'
            ELSE '{no_basis}' END AS new_id_basis,
       unverified_uei_hints,
       list_filter([
           CASE WHEN NOT (existing_id_tier = 'supported' AND grant_class <> 'conflict') THEN '{missing_anchor}' END,
           'IRS exempt organization roster row for the own number (ss-c56x): legal name, status and ruling date',
           CASE WHEN grant_class = 'conflict' AND list_has_any(competing_number_findings, {roster_list})
                THEN 'roster identity of each unexplained grant-reported number' END,
           CASE WHEN existing_id_tier = 'possible'
                THEN 'evidence that the existing organization is the same legal organization, not a namesake' END,
           CASE WHEN judged_organization_in_another_state
                THEN 'recheck of the existing judgement on this name: it points to an organization in another state' END,
           CASE WHEN len(unverified_uei_hints) > 0
                THEN 'verification of the retained SAM registration that shares the name (ss-yfoh)' END,
           CASE WHEN grant_class = 'no_usable_number' THEN 'no grantmaker report corroborates the own number' END
       ], lambda x: x IS NOT NULL) AS missing_evidence,
       '{rule}' AS rule_version
FROM classed;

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
       list_sort(list(DISTINCT d.supported_org_id) FILTER (WHERE d.supported_org_id IS NOT NULL)) AS supported_org_ids,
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
    return hashlib.sha256(json.dumps([RULE, inputs.manifest], sort_keys=True).encode()).hexdigest()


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
            normalized_text=normalized_sql("n.text"),
            as_of=inputs.as_of, prior_orgs=prior_orgs))
        uei_hints = (f"""SELECT key_hash, list_sort(list(DISTINCT id)) AS ueis FROM read_parquet('{_quote(inputs.name_references)}')
                         WHERE sys = 'sam' AND org_id IS NULL AND id IS NOT NULL GROUP BY key_hash"""
                     if inputs.name_references else
                     "SELECT NULL::VARCHAR AS key_hash, NULL::VARCHAR[] AS ueis WHERE false")
        con.execute(_DECIDE.format(
            uei_hints=uei_hints, prefix=CANDIDATE_PREFIX, rule=RULE, no_basis=NEW_ID_BASIS_NONE,
            missing_anchor=MISSING_ANCHOR.replace("'", "''"), roster_list="[" + _sql_list(ROSTER_FINDINGS)[1:-1] + "]",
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
                          possible_org_ids, new_id_basis, evidence_level, posts, dockets, agencies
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


def verify(inputs: Inputs, out: Path) -> dict[str, Any]:
    """Recount with a different tool family, then replay the rules.

    The grant partitions are read with pyarrow and matched with Python string functions; no SQL join
    and no macro from `run` is involved. A group whose distinct reported numbers differ from the
    record, or a decision the Python rules would not make, is a failure.
    """
    import pyarrow.parquet as pq

    decisions = pq.read_table(out / "decisions.parquet").to_pylist()
    by_name = {row["name_key"]: row for row in decisions}
    seen: dict[str, set[str]] = {row["key_hash"]: set() for row in decisions}
    blank: dict[str, int] = dict.fromkeys(seen, 0)
    rows_read = 0
    for path in inputs.grants:
        parquet = pq.ParquetFile(path)
        for batch in parquet.iter_batches(batch_size=200_000, columns=["recipient_name", "recipient_ein"]):
            names, numbers = batch.column(0).to_pylist(), batch.column(1).to_pylist()
            rows_read += len(names)
            for name, number in zip(names, numbers, strict=True):
                key = bridge_key(name)
                matched = {id(group): group for group in (by_name.get(key), by_name.get(legal_core(key))) if group}
                number = (number or "").strip()
                for group in matched.values():
                    if re.fullmatch(r"[0-9]{9}", number):
                        seen[group["key_hash"]].add(number)
                    else:
                        blank[group["key_hash"]] += 1
    own = {row["own_ein"] for row in decisions}
    filed: dict[str, list[int]] = {ein: [0, 0] for ein in own}  # filings, amended filings
    for path in inputs.filings:
        table = pq.read_table(path, columns=["ein", "amended_status"])
        for ein, status in zip(table.column(0).to_pylist(), table.column(1).to_pylist(), strict=True):
            if ein in filed:
                filed[ein][0] += 1
                filed[ein][1] += status == "reported"
    numbers_table = pq.read_table(out / "reported-numbers.parquet").to_pylist()
    findings = {(row["key_hash"], row["number"]): row for row in numbers_table if row["number_class"] == "other"}
    failures: list[str] = []
    for row in decisions:
        key = row["key_hash"]
        if filed[row["own_ein"]] != [row["own_filings"], row["own_amended_filings"]]:
            failures.append(f"{key}: recount finds {filed[row['own_ein']]} own filings and amendments, the record "
                            f"holds {[row['own_filings'], row['own_amended_filings']]}")
        if sorted(seen[key]) != sorted(row["reported_numbers"]):
            failures.append(f"{key}: recount {sorted(seen[key])} differs from {row['reported_numbers']}")
        if blank[key] != row["grant_rows_blank_number"] + row["grant_rows_malformed_number"]:
            failures.append(f"{key}: {blank[key]} rows without a usable number, the record holds "
                            f"{row['grant_rows_blank_number'] + row['grant_rows_malformed_number']}")
        competing = sorted(seen[key] - {row["own_ein"]})
        grant_class = "conflict" if competing else "consistent" if row["own_ein"] in seen[key] else "no_usable_number"
        if grant_class != row["grant_class"] or competing != sorted(row["competing_numbers"]):
            failures.append(f"{key}: recount class {grant_class} {competing}, the record holds {row['grant_class']}")
        if decide(grant_class=grant_class, existing_id_tier=row["existing_id_tier"]) != row["decision"]:
            failures.append(f"{key}: decision {row['decision']} does not follow from the rules")
        for number in competing:
            found = findings.get((key, number))
            if found is None:
                failures.append(f"{key}: competing number {number} has no finding")
                continue
            replayed = number_finding(
                number=number, own=row["own_ein"], grantor_only=bool(found["grantor_only"]),
                catalog_owned=found["catalog_org_id"] is not None, filer=found["filer_filings"] > 0,
                related_name=bool(found["related_name"]))
            if replayed != found["finding"]:
                failures.append(f"{key}: number {number} finding {found['finding']}, the rules give {replayed}")
        if row["decision"] != "propose_existing_id_alias" and row["new_id_basis"] != NEW_ID_BASIS_NONE:
            failures.append(f"{key}: a group without a supported existing ID claims a new-ID basis")
    candidates = pq.read_table(out / "candidates.parquet").to_pylist()
    if assigned := [row["candidate_key"] for row in candidates if row["entity_id"] is not None
                    or not row["candidate_key"].startswith(CANDIDATE_PREFIX)]:
        failures.append(f"candidate records carry entity IDs: {assigned[:3]}")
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
