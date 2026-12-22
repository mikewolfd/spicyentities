"""Reconcile hearing-topic lobbying clients and registrants to reviewed organizations (ss-3o5f).

Keeps the congressional-hearing comparison and its nine client ID and one registrant ID differences
strictly separate from the regulatory-comment population in `lobbying_profiles.py` (ss-eych), while
reusing `lobbying_profiles` normalization, grouping, self-filer, source-version, and prior-negative
rules so any profile observed in both populations keeps the same source-keyed `decision_id`.

What goes in (all digest-pinned and lock-verified):
- Hearing difference scope CSVs (`additional-client-ids.csv`, `additional-registrant-ids.csv`) and an
  optional `comment-profile-delta.csv` / `profile_check.json` cross-check proving zero overlap with
  the ss-eych comment delta.
- A defined hearing-organization scope: either all `publishable` current organizations appearing in
  `answers/projected-relationships` (`testified_representing`), a digest-pinned hearing-topic CSV of
  `org_id`s (e.g. `witness-org-recipients.csv`), or difference-only mode.
- Pinned SpicyRegs Senate LDA `lobbying_clients`, `lobbying_registrants`, and `lobbying_filings`
  versions (enforcing the statutory wall against contribution/disclosure tables).
- One lock-verified SpicyEntities catalog release (reading `as_of` from the verified catalog).

What comes out:
- Internal review tables (`decisions`, `difference_cohort`, `hearing_org_links`, `links`, `groups`,
  `profile_names`, `proposed_judgements`, `review_candidates`, `role_separation`).
- Strict fail-closed public views (`public_decisions`, `public_links`, `public_hearing_org_links`)
  enforcing `audience = 'publishable'`: internal-only organizations, internal judgements/review
  queues, rejected candidates, unreviewed name-only matches, and individual lobbyists never leak into
  public views.
- Every accepted or proposed edge carries non-empty reopenable `evidence_locators`.

Read-only with respect to the catalog and ledger: never imports or mutates `ledger/`, never issues
entity IDs, and never lands rows into a release. Deterministic on replay.

`python -m spicyentities.hearing_lobbying reconcile --inputs <inputs.json> --out <dir>`
"""

from __future__ import annotations

import argparse
import json
from collections.abc import Mapping, Sequence
from datetime import date
from pathlib import Path
from typing import Any
from urllib.parse import unquote, urlsplit

from spicyentities import lobbying_profiles as lp
from spicyentities.acquisitions.manifest import sha256_file
from spicyentities.guards import CURRENT_STATUSES, validate_lobbying_link_grade
from spicyentities.names import normalized_sql

HEARING_RULE = "lda-hearing-lobbying@1"
ACTOR = "reconciler:ss-3o5f"
PUBLIC_AUDIENCE = "publishable"
HEARING_RELATIONSHIP_TYPE = "testified_representing"
INDIVIDUAL_LOBBYIST_SYSTEM = "lda_lobbyist"
INDIVIDUAL_LOBBYIST_REL_TYPES = ("lobbyist_at", "lobbied_for")
ALLOWED_HEARING_MODES = ("all_testified_representing", "csv", "difference_only")
ALLOWED_MATCH_MODES = ("exact", "loose")
EXTRA_CATALOG_TABLES: Mapping[str, str] = {
    "in_projected_relationships": "answers/projected-relationships",
}
OUTPUTS = (
    "decisions",
    "difference_cohort",
    "hearing_org_links",
    "links",
    "groups",
    "profile_names",
    "proposed_judgements",
    "review_candidates",
    "role_separation",
    "public_decisions",
    "public_links",
    "public_hearing_org_links",
)


def _hl_id(prefix: str, *parts: str) -> str:
    return f"'{prefix}-' || substr(sha256(concat_ws('|', '{HEARING_RULE}', {', '.join(parts)})), 1, 16)"


def _table_exists(con: Any, name: str) -> bool:
    row = con.execute(
        "SELECT 1 FROM duckdb_tables() WHERE table_name = ? "
        "UNION ALL SELECT 1 FROM duckdb_views() WHERE view_name = ? LIMIT 1",
        [name, name],
    ).fetchone()
    return row is not None


def _table_columns(con: Any, name: str) -> set[str]:
    return {row[0] for row in con.execute(f"DESCRIBE {name}").fetchall()}


def _ensure_optional_views(con: Any) -> None:
    """Create empty companion views when callers invoke `reconcile` directly in unit tests."""
    defaults = {
        "in_diff_clients": (
            "SELECT CAST(NULL AS VARCHAR) AS client_id, CAST(NULL AS BIGINT) AS earliest, "
            "CAST(NULL AS BIGINT) AS latest, CAST(NULL AS BIGINT) AS filing_records, "
            "CAST(NULL AS VARCHAR) AS file_sha256 WHERE FALSE"
        ),
        "in_diff_registrants": (
            "SELECT CAST(NULL AS VARCHAR) AS registrant_id, CAST(NULL AS BIGINT) AS earliest, "
            "CAST(NULL AS BIGINT) AS latest, CAST(NULL AS BIGINT) AS filing_records, "
            "CAST(NULL AS VARCHAR) AS file_sha256 WHERE FALSE"
        ),
        "in_comment_delta": (
            "SELECT CAST(NULL AS VARCHAR) AS channel, CAST(NULL AS VARCHAR) AS ref WHERE FALSE"
        ),
        "in_focus_orgs": "SELECT CAST(NULL AS VARCHAR) AS org_id WHERE FALSE",
        "in_filing_files": (
            "SELECT CAST(NULL AS VARCHAR) AS filing_uuid, CAST(NULL AS VARCHAR) AS file_sha256 WHERE FALSE"
        ),
        "in_profile_capture_meta": (
            "SELECT CAST(NULL AS VARCHAR) AS source_system, CAST(NULL AS VARCHAR) AS source_identifier, "
            "CAST(NULL AS VARCHAR) AS captured_filing_uuid, CAST(NULL AS VARCHAR) AS original_source_sha256 "
            "WHERE FALSE"
        ),
        "in_catalog_digests": (
            "SELECT CAST(NULL AS VARCHAR) AS dataset, CAST(NULL AS VARCHAR) AS file_sha256 WHERE FALSE"
        ),
        "in_discrepancy_holds": (
            "SELECT CAST(NULL AS BIGINT) AS pid, CAST(NULL AS VARCHAR) AS filing_uuid, "
            "CAST(NULL AS BIGINT) AS entry_index, CAST(NULL AS VARCHAR) AS mapping_judgement_id, "
            "CAST(NULL AS VARCHAR) AS discrepancy_kind, CAST(NULL AS VARCHAR) AS recommended_action, "
            "CAST(NULL AS VARCHAR) AS recommended_target_org_id, CAST(NULL AS VARCHAR) AS rationale, "
            "CAST(NULL AS VARCHAR) AS evidence_locator, CAST(NULL AS VARCHAR) AS source_system WHERE FALSE"
        ),
    }
    for name, sql in defaults.items():
        if not _table_exists(con, name):
            con.execute(f"CREATE OR REPLACE TEMP VIEW {name} AS {sql}")


def _catalog_release_tables(catalog_dir: Path, lock_sha256: str, release: str) -> tuple[dict[str, dict[str, str]], str]:
    """Load `lobbying_profiles.CATALOG_TABLES` plus `answers/projected-relationships` from one lock-verified release."""
    from ddk.catalog_delivery import load_catalog_artifacts

    tables, catalog_as_of = lp.release_bundle(catalog_dir, lock_sha256, release)
    catalog = load_catalog_artifacts(Path(catalog_dir), expected_lock_sha256=lock_sha256, audience="local").catalog
    members = next(r["members"] for r in catalog["releases"] if r["id"] == release)
    for view, dataset in EXTRA_CATALOG_TABLES.items():
        version, = (v for v in catalog["versions"] if v["dataset"] == dataset and v["id"] in members)
        reference = version["reference"]["value"]
        parts = urlsplit(reference["location"])
        if parts.scheme != "file" or parts.netloc:
            raise ValueError(f"{dataset} is not an exact local file: {reference['location']}")
        tables[view] = {"path": unquote(parts.path), "sha256": reference["sha256"], "dataset": dataset}
    return tables, catalog_as_of


def load_inputs(con: Any, inputs: Mapping[str, Any]) -> dict[str, Any]:
    """Register all digest-verified input views for hearing-topic lobbying reconciliation."""
    con.execute("SET TimeZone = 'UTC'")
    read: dict[str, Any] = {}

    diff_scope = inputs["difference_scope"]
    hearing_scope = inputs.get("hearing_scope", {"mode": "all_testified_representing", "match_mode": "exact"})
    mode = str(hearing_scope.get("mode", "all_testified_representing"))
    match_mode = str(hearing_scope.get("match_mode", "exact"))
    if mode not in ALLOWED_HEARING_MODES:
        raise ValueError(f"Unsupported hearing_scope.mode {mode!r}; expected one of {ALLOWED_HEARING_MODES}")
    if match_mode not in ALLOWED_MATCH_MODES:
        raise ValueError(f"Unsupported hearing_scope.match_mode {match_mode!r}; expected one of {ALLOWED_MATCH_MODES}")

    # 1. Digest-pinned difference scope CSVs (9 clients + 1 registrant).
    c_entry = diff_scope["additional_clients"]
    c_path = lp._verified(c_entry)
    read["difference_additional_clients"] = {"path": c_entry["path"], "sha256": c_entry["sha256"]}
    con.execute(
        f"CREATE OR REPLACE TEMP VIEW in_diff_clients AS "
        f"SELECT NULLIF(TRIM(CAST(client_id AS VARCHAR)), '') AS client_id, "
        f"CAST(earliest AS BIGINT) AS earliest, CAST(latest AS BIGINT) AS latest, "
        f"CAST(filing_records AS BIGINT) AS filing_records, "
        f"{lp._sql_str(c_entry['sha256'])} AS file_sha256 "
        f"FROM read_csv('{c_path}', header = true, types = {{'client_id': 'VARCHAR'}})"
    )

    r_entry = diff_scope["additional_registrants"]
    r_path = lp._verified(r_entry)
    read["difference_additional_registrants"] = {"path": r_entry["path"], "sha256": r_entry["sha256"]}
    con.execute(
        f"CREATE OR REPLACE TEMP VIEW in_diff_registrants AS "
        f"SELECT NULLIF(TRIM(CAST(registrant_id AS VARCHAR)), '') AS registrant_id, "
        f"CAST(earliest AS BIGINT) AS earliest, CAST(latest AS BIGINT) AS latest, "
        f"CAST(filing_records AS BIGINT) AS filing_records, "
        f"{lp._sql_str(r_entry['sha256'])} AS file_sha256 "
        f"FROM read_csv('{r_path}', header = true, types = {{'registrant_id': 'VARCHAR'}})"
    )

    # Optional ss-eych comment delta CSV & profile_check.json for strict population-separation verification.
    if "comment_delta" in diff_scope:
        cd_entry = diff_scope["comment_delta"]
        cd_path = lp._verified(cd_entry)
        read["comment_delta"] = {"path": cd_entry["path"], "sha256": cd_entry["sha256"]}
        con.execute(
            f"CREATE OR REPLACE TEMP VIEW in_comment_delta AS "
            f"SELECT NULLIF(TRIM(CAST(channel AS VARCHAR)), '') AS channel, "
            f"NULLIF(TRIM(CAST(ref AS VARCHAR)), '') AS ref "
            f"FROM read_csv('{cd_path}', header = true, types = {{'channel': 'VARCHAR', 'ref': 'VARCHAR'}})"
        )
    else:
        con.execute(
            "CREATE OR REPLACE TEMP VIEW in_comment_delta AS "
            "SELECT CAST(NULL AS VARCHAR) AS channel, CAST(NULL AS VARCHAR) AS ref WHERE FALSE"
        )

    comment_profile_check: dict[str, Any] | None = None
    if "comment_profile_check" in diff_scope:
        pc_entry = diff_scope["comment_profile_check"]
        pc_path = Path(lp._verified(pc_entry).replace("''", "'"))
        read["comment_profile_check"] = {"path": pc_entry["path"], "sha256": pc_entry["sha256"]}
        comment_profile_check = json.loads(pc_path.read_text(encoding="utf-8"))

    # Optional hearing-topic focus CSV (`orgs_csv`, e.g., witness-org-recipients.csv).
    if "orgs_csv" in hearing_scope:
        o_entry = hearing_scope["orgs_csv"]
        o_path = lp._verified(o_entry)
        read["hearing_scope_orgs_csv"] = {"path": o_entry["path"], "sha256": o_entry["sha256"]}
        con.execute(
            f"CREATE OR REPLACE TEMP VIEW in_focus_orgs AS "
            f"SELECT DISTINCT NULLIF(TRIM(CAST(org_id AS VARCHAR)), '') AS org_id "
            f"FROM read_csv('{o_path}', header = true, types = {{'org_id': 'VARCHAR'}}) "
            f"WHERE NULLIF(TRIM(CAST(org_id AS VARCHAR)), '') IS NOT NULL"
        )
    elif mode == "csv":
        raise ValueError("hearing_scope.mode = 'csv' requires hearing_scope.orgs_csv")
    else:
        con.execute("CREATE OR REPLACE TEMP VIEW in_focus_orgs AS SELECT CAST(NULL AS VARCHAR) AS org_id WHERE FALSE")

    # 2. Pinned LDA source versions (statutory wall & stem check reused directly from lobbying_profiles).
    clients_sql, registrants_sql, filings_sql, capture_meta_sql = [], [], [], []
    for rank, version in enumerate(inputs["lda_versions"]):
        ver_sql = lp._sql_str(str(version["version"]))
        tag = f"{ver_sql} AS version, {rank} AS version_rank, {str(bool(version['retained'])).upper()} AS retained"
        for kind, into, sys_name, id_col in (
            ("clients", clients_sql, "lda_client", "client_id"),
            ("registrants", registrants_sql, "lda_registrant", "registrant_id"),
        ):
            lp._require_lda_table(kind, version[kind])
            file = lp._verified(version[kind])
            read[f"lda_{kind}@{version['version']}"] = dict(version[kind])
            into.append(
                f"SELECT {tag}, {lp._sql_str(version[kind]['sha256'])} AS file_sha256, * REPLACE "
                f"(CAST(captured_at AS TIMESTAMP) AS captured_at) FROM '{file}'"
            )
            cols = {row[0] for row in con.execute(f"DESCRIBE SELECT * FROM '{file}'").fetchall()}
            cap_uuid = "CAST(captured_filing_uuid AS VARCHAR)" if "captured_filing_uuid" in cols else "CAST(NULL AS VARCHAR)"
            orig_sha = "CAST(source_sha256 AS VARCHAR)" if "source_sha256" in cols else "CAST(NULL AS VARCHAR)"
            capture_meta_sql.append(
                f"SELECT {rank} AS _version_rank, '{sys_name}' AS source_system, "
                f"CAST({id_col} AS VARCHAR) AS source_identifier, {cap_uuid} AS captured_filing_uuid, "
                f"{orig_sha} AS original_source_sha256 FROM '{file}'"
            )
        if "filings" in version:
            lp._require_lda_table("filings", version["filings"])
            file = lp._verified(version["filings"])
            read[f"lda_filings@{version['version']}"] = dict(version["filings"])
            filings_sql.append(
                f"SELECT {rank} AS _version_rank, {lp._sql_str(version['filings']['sha256'])} AS _file_sha256, "
                f"filing_uuid, filing_type_display, filing_year, dt_posted, "
                f"registrant_id, registrant_name, client_id, client_name, termination_date FROM '{file}'"
            )

    if not clients_sql or not registrants_sql:
        raise ValueError("lda_versions must include at least one version with clients and registrants")
    if not filings_sql:
        raise ValueError("At least one lda_versions entry must provide a pinned filings file")

    con.execute("CREATE OR REPLACE TEMP VIEW in_clients AS " + " UNION ALL BY NAME ".join(clients_sql))
    con.execute("CREATE OR REPLACE TEMP VIEW in_registrants AS " + " UNION ALL BY NAME ".join(registrants_sql))
    if len(filings_sql) == 1:
        con.execute(
            f"CREATE OR REPLACE TEMP VIEW in_filings AS "
            f"SELECT * EXCLUDE (_version_rank, _file_sha256) FROM ({filings_sql[0]})"
        )
        con.execute(
            f"CREATE OR REPLACE TEMP VIEW in_filing_files AS "
            f"SELECT filing_uuid, _file_sha256 AS file_sha256 FROM ({filings_sql[0]})"
        )
    else:
        union = " UNION ALL ".join(filings_sql)
        con.execute(
            f"CREATE OR REPLACE TEMP VIEW _in_filings_dedup AS SELECT * FROM ({union}) "
            "QUALIFY row_number() OVER (PARTITION BY filing_uuid ORDER BY _version_rank DESC) = 1"
        )
        con.execute("CREATE OR REPLACE TEMP VIEW in_filings AS SELECT * EXCLUDE (_version_rank, _file_sha256) FROM _in_filings_dedup")
        con.execute("CREATE OR REPLACE TEMP VIEW in_filing_files AS SELECT filing_uuid, _file_sha256 AS file_sha256 FROM _in_filings_dedup")

    con.execute(
        "CREATE OR REPLACE TEMP VIEW in_profile_capture_meta AS "
        "SELECT source_system, source_identifier, captured_filing_uuid, original_source_sha256 FROM ("
        + " UNION ALL ".join(capture_meta_sql)
        + ") QUALIFY row_number() OVER (PARTITION BY source_system, source_identifier ORDER BY _version_rank DESC) = 1"
    )

    # 3. Lock-verified SpicyEntities release (including answers/projected-relationships).
    release = inputs["release"]
    tables, catalog_as_of = _catalog_release_tables(Path(release["catalog"]), release["lock_sha256"], release["id"])
    requested_as_of = release.get("as_of")
    if requested_as_of is not None:
        if date.fromisoformat(str(requested_as_of)).isoformat() != catalog_as_of:
            raise ValueError(
                f"inputs release.as_of ({requested_as_of!r}) differs from the verified catalog's observedAt date "
                f"({catalog_as_of!r}) for release {release['id']!r}"
            )
    digest_rows = []
    for view_name, entry in tables.items():
        verified_path = lp._verified(entry)
        con.execute(f"CREATE OR REPLACE TEMP VIEW {view_name} AS SELECT * FROM '{verified_path}'")
        read[view_name] = {"path": entry["path"], "sha256": entry["sha256"], "dataset": entry["dataset"]}
        digest_rows.append(f"({lp._sql_str(entry['dataset'])}, {lp._sql_str(entry['sha256'])})")
    con.execute(
        "CREATE OR REPLACE TEMP VIEW in_catalog_digests AS "
        "SELECT * FROM (VALUES " + ", ".join(digest_rows) + ") AS t(dataset, file_sha256)"
    )

    if "discrepancy_holds" in inputs:
        h_entry = inputs["discrepancy_holds"]
        lp._check_statutory_wall(Path(h_entry["path"]))
        con.execute(f"CREATE OR REPLACE TEMP VIEW in_discrepancy_holds AS {lp._pinned_table_sql(h_entry)}")
        read["discrepancy_holds"] = {"path": h_entry["path"], "sha256": h_entry["sha256"]}

    return {
        "population": "hearing_lobbying",
        "hearing_scope": {
            "topic": str(hearing_scope.get("topic", "congressional-hearings-testified-representing")),
            "mode": mode,
            "match_mode": match_mode,
            "has_focus_orgs_csv": "orgs_csv" in hearing_scope,
        },
        "release": {
            "id": release["id"],
            "lock_sha256": release["lock_sha256"],
            "catalog": release["catalog"],
            "as_of": catalog_as_of,
        },
        "comment_profile_check": comment_profile_check,
        "files": read,
    }


def _build_hearing_orgs_and_scope(
    con: Any,
    *,
    as_of: str,
    hearing_mode: str,
    match_mode: str,
) -> None:
    """Build `hl_hearing_orgs`, `hl_cohort_membership`, and `in_scope` strictly from hearing + difference inputs."""
    key = normalized_sql
    loose = lp.loose_sql
    current = (
        f"(valid_from IS NULL OR valid_from <= DATE '{as_of}') "
        f"AND (valid_through IS NULL OR valid_through >= DATE '{as_of}')"
    )
    rel_cols = _table_columns(con, "in_relationships")
    rel_has_key = "relationship_key" in rel_cols
    rel_has_locator = "evidence_locator" in rel_cols
    rel_has_audience = "audience" in rel_cols

    # Validate difference CSVs: no nulls or duplicate IDs.
    for table, col in (("in_diff_clients", "client_id"), ("in_diff_registrants", "registrant_id")):
        bad = con.execute(f"SELECT count(*) FROM {table} WHERE {col} IS NULL OR {col} = ''").fetchone()[0]
        if bad:
            raise ValueError(f"{table} contains {bad} blank {col} row(s)")
        dupes = con.execute(
            f"SELECT {col}, count(*) FROM {table} GROUP BY 1 HAVING count(*) > 1 LIMIT 5"
        ).fetchall()
        if dupes:
            raise ValueError(f"{table} contains duplicate {col} row(s): {dupes}")

    # Validate comment_delta channels if supplied.
    bad_channels = con.execute(
        "SELECT DISTINCT channel FROM in_comment_delta WHERE channel NOT IN ('client', 'registrant')"
    ).fetchall()
    if bad_channels:
        raise ValueError(f"in_comment_delta contains unsupported channels: {bad_channels}")

    # Build hearing-organization evidence from `in_projected_relationships` (strictly `publishable`!).
    if _table_exists(con, "in_projected_relationships"):
        if rel_has_key and rel_has_locator:
            aud_filter = "AND r.audience = 'publishable'" if rel_has_audience else ""
            locator_cte = (
                f"rel_loc AS (SELECT relationship_key, min(evidence_locator) AS evidence_locator "
                f"FROM in_relationships AS r WHERE relationship_type = '{HEARING_RELATIONSHIP_TYPE}' "
                f"{aud_filter} AND evidence_locator IS NOT NULL GROUP BY 1)"
            )
            locator_expr = (
                "COALESCE(rl.evidence_locator, "
                "'congressional-tech:witnesses#' || json_object('witness_key', p.subject_identifier)::VARCHAR)"
            )
            locator_join = "LEFT JOIN rel_loc AS rl USING (relationship_key)"
        else:
            locator_cte = "rel_loc AS (SELECT CAST(NULL AS VARCHAR) AS relationship_key, CAST(NULL AS VARCHAR) AS evidence_locator WHERE FALSE)"
            locator_expr = "'congressional-tech:witnesses#' || json_object('witness_key', p.subject_identifier)::VARCHAR"
            locator_join = ""

        con.execute(f"""CREATE OR REPLACE TEMP TABLE hl_all_testified_orgs AS
WITH {locator_cte},
proj AS (
  SELECT p.object_entity_id AS org_id, p.subject_identifier AS witness_key,
    p.valid_from, p.valid_through, {locator_expr} AS hearing_locator
  FROM in_projected_relationships AS p
  {locator_join}
  WHERE p.relationship_type = '{HEARING_RELATIONSHIP_TYPE}'
    AND p.audience = '{PUBLIC_AUDIENCE}'
    AND p.object_entity_id IS NOT NULL
),
anchors AS (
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
  FROM in_identifiers WHERE entity_kind = 'organization' AND org_id IS NOT NULL GROUP BY org_id
)
SELECT o.org_id, o.canonical_name, o.org_kind, o.state, o.status, o.audience,
  a.anchor_system, a.anchor_identifier,
  count(DISTINCT proj.witness_key) AS witness_appearances,
  min(proj.valid_from) AS first_hearing_date,
  max(COALESCE(proj.valid_through, proj.valid_from)) AS last_hearing_date,
  list(DISTINCT proj.hearing_locator ORDER BY proj.hearing_locator)[1:5] AS hearing_evidence_locators,
  EXISTS (SELECT 1 FROM in_focus_orgs AS f WHERE f.org_id = o.org_id) AS in_focus_subcohort
FROM proj
JOIN in_organizations AS o ON o.org_id = proj.org_id
LEFT JOIN anchors AS a ON a.org_id = o.org_id
WHERE o.audience = '{PUBLIC_AUDIENCE}' AND o.status IN ({lp._quoted(CURRENT_STATUSES)})
GROUP BY o.org_id, o.canonical_name, o.org_kind, o.state, o.status, o.audience, a.anchor_system, a.anchor_identifier""")
    else:
        con.execute("""CREATE OR REPLACE TEMP TABLE hl_all_testified_orgs AS
SELECT CAST(NULL AS VARCHAR) AS org_id, CAST(NULL AS VARCHAR) AS canonical_name,
  CAST(NULL AS VARCHAR) AS org_kind, CAST(NULL AS VARCHAR) AS state,
  CAST(NULL AS VARCHAR) AS status, CAST(NULL AS VARCHAR) AS audience,
  CAST(NULL AS VARCHAR) AS anchor_system, CAST(NULL AS VARCHAR) AS anchor_identifier,
  CAST(0 AS BIGINT) AS witness_appearances, CAST(NULL AS DATE) AS first_hearing_date,
  CAST(NULL AS DATE) AS last_hearing_date, CAST([] AS VARCHAR[]) AS hearing_evidence_locators,
  FALSE AS in_focus_subcohort WHERE FALSE""")

    if hearing_mode == "all_testified_representing":
        con.execute("CREATE OR REPLACE TEMP TABLE hl_hearing_orgs AS SELECT * FROM hl_all_testified_orgs")
    elif hearing_mode == "csv":
        con.execute("CREATE OR REPLACE TEMP TABLE hl_hearing_orgs AS SELECT * FROM hl_all_testified_orgs WHERE in_focus_subcohort")
    else:
        con.execute("CREATE OR REPLACE TEMP TABLE hl_hearing_orgs AS SELECT * FROM hl_all_testified_orgs WHERE FALSE")

    # Hearing organization labels used to discover candidate lobbying profiles for the hearing cohort.
    con.execute(f"""CREATE OR REPLACE TEMP TABLE hl_hearing_org_keys AS
SELECT DISTINCT h.org_id, {key('l.label')} AS name_key, {loose('l.label')} AS loose_key
FROM hl_hearing_orgs AS h
JOIN in_labels AS l ON l.entity_id = h.org_id AND l.entity_kind = 'organization'
WHERE {current.replace('valid_', 'l.valid_')} AND l.label_kind IN ({lp._quoted(lp.EXACT_LABEL_KINDS)})
  AND {key('l.label')} <> ''""")

    match_cond = (
        f"({key('p.name')} = hk.name_key AND hk.name_key <> '')"
        if match_mode == "exact"
        else f"({loose('p.name')} = hk.loose_key AND hk.loose_key <> '')"
    )

    con.execute(f"""CREATE OR REPLACE TEMP TABLE hl_cohort_membership AS
WITH diff_members AS (
  SELECT 'lda_client' AS source_system, client_id AS source_identifier, TRUE AS in_diff, FALSE AS in_hearing
  FROM in_diff_clients
  UNION ALL
  SELECT 'lda_registrant', registrant_id, TRUE, FALSE FROM in_diff_registrants
),
all_lda AS (
  SELECT 'lda_client' AS source_system, client_id AS source_identifier, NULLIF(TRIM(name), '') AS name FROM in_clients
  UNION ALL
  SELECT 'lda_registrant', registrant_id, NULLIF(TRIM(name), '') FROM in_registrants
),
hearing_by_name AS (
  SELECT DISTINCT p.source_system, p.source_identifier, FALSE AS in_diff, TRUE AS in_hearing
  FROM all_lda AS p
  JOIN hl_hearing_org_keys AS hk ON {match_cond}
),
hearing_by_owner AS (
  SELECT DISTINCT i.source_system, i.source_identifier, FALSE AS in_diff, TRUE AS in_hearing
  FROM in_identifiers AS i
  JOIN hl_hearing_orgs AS h ON h.org_id = i.org_id
  WHERE i.entity_kind = 'organization' AND i.source_system IN ({lp._quoted(lp.SYSTEMS)})
    AND {current.replace('valid_', 'i.valid_')}
),
combined AS (
  SELECT * FROM diff_members
  UNION ALL SELECT * FROM hearing_by_name
  UNION ALL SELECT * FROM hearing_by_owner
)
SELECT source_system, source_identifier,
  bool_or(in_diff) AS in_difference_cohort,
  bool_or(in_hearing) AS in_hearing_cohort,
  CASE WHEN bool_or(in_diff) AND bool_or(in_hearing) THEN 'both'
       WHEN bool_or(in_diff) THEN 'difference'
       ELSE 'hearing_topic' END AS cohort
FROM combined
GROUP BY source_system, source_identifier""")

    # Register `in_scope` + empty comment-only views expected by `lobbying_profiles.reconcile`.
    con.execute("""CREATE OR REPLACE TEMP VIEW in_scope AS
SELECT sha256(source_system || ':' || source_identifier) AS key_hash,
  replace(source_system, 'lda_', '') AS channel,
  source_identifier AS ref,
  CAST(0 AS BIGINT) AS variant
FROM hl_cohort_membership""")
    con.execute(
        "CREATE OR REPLACE TEMP VIEW in_tax_refs AS "
        "SELECT CAST(NULL AS VARCHAR) AS key_hash, CAST(NULL AS VARCHAR) AS ein WHERE FALSE"
    )
    con.execute(
        "CREATE OR REPLACE TEMP VIEW in_name_groups AS "
        "SELECT CAST(NULL AS VARCHAR) AS key_hash, CAST(NULL AS BIGINT) AS posts, CAST(NULL AS BIGINT) AS dockets, "
        "CAST(NULL AS BIGINT) AS agencies, CAST(NULL AS BOOLEAN) AS tax_form, CAST(NULL AS BOOLEAN) AS lobbying, "
        "CAST(NULL AS BIGINT) AS tax_ids WHERE FALSE"
    )
    con.execute(
        "CREATE OR REPLACE TEMP VIEW in_bridge_leads AS "
        "SELECT CAST(NULL AS VARCHAR) AS channel, CAST(NULL AS VARCHAR) AS ref, "
        "CAST(NULL AS VARCHAR) AS org_id, CAST(NULL AS VARCHAR) AS route WHERE FALSE"
    )


def _build_hearing_tables(con: Any, *, as_of: str) -> None:
    """Build `hl_*` internal review tables, difference-cohort accounting, and strict public projections."""
    del as_of  # currency filtering was applied in `lp.reconcile` and `_build_hearing_orgs_and_scope`
    judg_cols = _table_columns(con, "in_judgements")
    has_judg_audience = "audience" in judg_cols

    # Digest lookups for catalog locators (fall back gracefully to 'unpinned-test' in in-memory unit tests).
    con.execute("""CREATE OR REPLACE TEMP TABLE hl_digests AS
SELECT
  COALESCE((SELECT max(file_sha256) FROM in_catalog_digests WHERE dataset = 'linked/entity-identifiers'), 'in-memory') AS identifiers_sha,
  COALESCE((SELECT max(file_sha256) FROM in_catalog_digests WHERE dataset = 'linked/organizations'), 'in-memory') AS organizations_sha""")

    # Per-profile filing locators and difference CSV locators.
    con.execute("""CREATE OR REPLACE TEMP TABLE hl_profile_evidence AS
WITH diff_loc AS (
  SELECT 'lda_client' AS source_system, client_id AS source_identifier,
    'federal-data-atlas:additional-client-ids@sha256:' || COALESCE(file_sha256, 'in-memory')
      || '#' || json_object('client_id', client_id)::VARCHAR AS diff_locator
  FROM in_diff_clients
  UNION ALL
  SELECT 'lda_registrant', registrant_id,
    'federal-data-atlas:additional-registrant-ids@sha256:' || COALESCE(file_sha256, 'in-memory')
      || '#' || json_object('registrant_id', registrant_id)::VARCHAR
  FROM in_diff_registrants
)
SELECT d.decision_id, d.source_system, d.source_identifier,
  CASE WHEN d.first_filing_uuid IS NOT NULL THEN
    'spicy-regs:lobbying_filings@sha256:' || COALESCE(f1.file_sha256, 'in-memory')
      || '#' || json_object('filing_uuid', d.first_filing_uuid)::VARCHAR END AS first_filing_locator,
  CASE WHEN d.last_filing_uuid IS NOT NULL THEN
    'spicy-regs:lobbying_filings@sha256:' || COALESCE(f2.file_sha256, 'in-memory')
      || '#' || json_object('filing_uuid', d.last_filing_uuid)::VARCHAR END AS last_filing_locator,
  dl.diff_locator,
  CASE WHEN d.owner_org_id IS NOT NULL THEN
    'spicyentities:entity-identifiers@sha256:' || dig.identifiers_sha
      || '#' || json_object('source_system', d.source_system, 'source_identifier', d.source_identifier,
                            'org_id', d.owner_org_id)::VARCHAR END AS owner_identifier_locator,
  CASE WHEN d.owner_org_id IS NOT NULL THEN
    'spicyentities:organizations@sha256:' || dig.organizations_sha
      || '#' || json_object('org_id', d.owner_org_id)::VARCHAR END AS owner_org_locator,
  list_sort(list_distinct(list_filter(
    list_concat(
      COALESCE(d.source_locators, []),
      [
        CASE WHEN d.first_filing_uuid IS NOT NULL THEN
          'spicy-regs:lobbying_filings@sha256:' || COALESCE(f1.file_sha256, 'in-memory')
            || '#' || json_object('filing_uuid', d.first_filing_uuid)::VARCHAR END,
        CASE WHEN d.last_filing_uuid IS NOT NULL THEN
          'spicy-regs:lobbying_filings@sha256:' || COALESCE(f2.file_sha256, 'in-memory')
            || '#' || json_object('filing_uuid', d.last_filing_uuid)::VARCHAR END,
        dl.diff_locator,
        CASE WHEN d.owner_org_id IS NOT NULL THEN
          'spicyentities:entity-identifiers@sha256:' || dig.identifiers_sha
            || '#' || json_object('source_system', d.source_system, 'source_identifier', d.source_identifier,
                                  'org_id', d.owner_org_id)::VARCHAR END
      ]
    ),
    x -> x IS NOT NULL
  ))) AS evidence_locators
FROM lp_decisions AS d
CROSS JOIN hl_digests AS dig
LEFT JOIN in_filing_files AS f1 ON f1.filing_uuid = d.first_filing_uuid
LEFT JOIN in_filing_files AS f2 ON f2.filing_uuid = d.last_filing_uuid
LEFT JOIN diff_loc AS dl USING (source_system, source_identifier)""")

    # Accepted identifier-table ownership links (checked against current org status and prior negatives).
    con.execute(f"""CREATE OR REPLACE TEMP TABLE hl_accepted_links AS
WITH owned AS (
  SELECT d.decision_id, d.source_system, d.source_identifier, d.owner_org_id AS org_id,
    o.canonical_name, o.org_kind, o.state AS org_state, o.status AS org_status, o.audience AS org_audience,
    a.anchor_system, a.anchor_identifier,
    o.org_id IS NOT NULL AND o.status IN ({lp._quoted(CURRENT_STATUSES)}) AS org_current,
    (SELECT min(n.judgement_id) FROM lp_negatives AS n JOIN in_identifiers AS i
       ON i.source_system = n.b_system AND i.source_identifier = n.b_id AND i.org_id = d.owner_org_id
     WHERE n.a_system = d.source_system AND n.a_id = d.source_identifier) AS negative_id,
    pe.evidence_locators, pe.owner_org_locator
  FROM lp_decisions AS d
  JOIN hl_profile_evidence AS pe USING (decision_id)
  LEFT JOIN in_organizations AS o ON o.org_id = d.owner_org_id
  LEFT JOIN lp_org_primary AS a ON a.org_id = d.owner_org_id
  WHERE d.outcome = 'already_owned' AND d.owner_org_id IS NOT NULL
)
SELECT {_hl_id('hll', "'accepted_identifier'", 'source_system', 'source_identifier', 'org_id')} AS link_id,
  'accepted_identifier' AS link_kind,
  source_system AS left_system, source_identifier AS left_identifier,
  CASE WHEN source_system = 'lda_client' THEN 'client' ELSE 'registrant' END AS left_role,
  anchor_system AS right_system, anchor_identifier AS right_identifier,
  'organization' AS right_role,
  org_id AS target_org_id,
  org_audience AS target_org_audience,
  CASE WHEN negative_id IS NOT NULL THEN 'rejected_prior_negative'
       WHEN NOT org_current THEN 'rejected_not_current'
       ELSE 'accepted' END AS decision,
  CASE WHEN negative_id IS NULL AND org_current THEN 'E1' END AS evidence_grade,
  '{HEARING_RULE}' AS method_version,
  negative_id AS prior_judgement_id,
  CASE WHEN negative_id IS NULL AND org_current AND org_audience = '{PUBLIC_AUDIENCE}' THEN '{PUBLIC_AUDIENCE}'
       ELSE 'internal_evidence_only' END AS audience,
  list_sort(list_distinct(list_filter(list_concat(evidence_locators, [owner_org_locator]), x -> x IS NOT NULL))) AS evidence_locators,
  json_object('org_id', org_id, 'canonical_name', canonical_name, 'org_kind', org_kind, 'org_status', org_status,
    'org_audience', org_audience, 'org_state', org_state, 'anchor_system', anchor_system,
    'anchor_identifier', anchor_identifier, 'basis', 'entity_identifiers_owner')::VARCHAR AS evidence
FROM owned""")

    # Unified internal links table (`hl_links`), suppressing redundant `existing_org` review rows already accepted.
    con.execute("""CREATE OR REPLACE TEMP TABLE hl_links AS
SELECT link_id, link_kind, left_system, left_identifier, left_role, right_system, right_identifier, right_role,
  target_org_id, target_org_audience, decision, evidence_grade, method_version, prior_judgement_id,
  audience, evidence_locators, evidence
FROM hl_accepted_links
UNION ALL
SELECT k.link_id, k.link_kind, k.left_system, k.left_identifier,
  CASE WHEN k.left_system = 'lda_client' THEN 'client' ELSE 'registrant' END AS left_role,
  k.right_system, k.right_identifier,
  CASE WHEN k.link_kind = 'self_filer' THEN 'registrant' ELSE 'organization' END AS right_role,
  k.target_org_id,
  o.audience AS target_org_audience,
  k.decision, k.evidence_grade, k.method_version, k.prior_judgement_id,
  'internal_evidence_only' AS audience,
  list_sort(list_distinct(list_filter(
    list_concat(
      COALESCE(pe_l.evidence_locators, []),
      COALESCE(al_l.source_locators, []),
      COALESCE(pe_r.evidence_locators, []),
      COALESCE(al_r.source_locators, []),
      [CASE WHEN k.target_org_id IS NOT NULL THEN
         'spicyentities:organizations@sha256:' || dig.organizations_sha
           || '#' || json_object('org_id', k.target_org_id)::VARCHAR END]
    ),
    x -> x IS NOT NULL
  ))) AS evidence_locators,
  k.evidence
FROM lp_links AS k
CROSS JOIN hl_digests AS dig
LEFT JOIN in_organizations AS o ON o.org_id = k.target_org_id
LEFT JOIN hl_profile_evidence AS pe_l ON pe_l.source_system = k.left_system AND pe_l.source_identifier = k.left_identifier
LEFT JOIN lp_all AS al_l ON al_l.source_system = k.left_system AND al_l.source_identifier = k.left_identifier
LEFT JOIN hl_profile_evidence AS pe_r ON k.link_kind = 'self_filer'
  AND pe_r.source_system = k.right_system AND pe_r.source_identifier = k.right_identifier
LEFT JOIN lp_all AS al_r ON k.link_kind = 'self_filer'
  AND al_r.source_system = k.right_system AND al_r.source_identifier = k.right_identifier
WHERE NOT EXISTS (
  SELECT 1 FROM hl_accepted_links AS acc
  WHERE k.link_kind = 'existing_org'
    AND acc.left_system = k.left_system AND acc.left_identifier = k.left_identifier
    AND acc.target_org_id = k.target_org_id
)""")

    # Internal decisions table (`hl_decisions`).
    con.execute(f"""CREATE OR REPLACE TEMP TABLE hl_decisions AS
SELECT d.decision_id, d.source_system, d.source_identifier,
  CASE WHEN d.source_system = 'lda_client' THEN 'client' ELSE 'registrant' END AS role,
  m.cohort, m.in_difference_cohort, m.in_hearing_cohort,
  d.outcome, d.profile_basis, d.reason, d.issues_org_id, d.candidate_key,
  d.current_name, d.name_key, d.state, d.retained_name, d.other_names, d.renamed,
  d.in_retained, d.in_later, d.versions, d.retained_same_pair_ids,
  d.registrant_id, d.registrant_client_number, d.self_select, d.government_entity,
  d.named_as_own_lobbyist, d.effective_date, d.first_captured_at,
  d.claim_id, d.claims, d.claim_source, d.claim_status,
  d.owner_org_id, o.audience AS owner_org_audience,
  d.prior_hold_categories, d.prior_hold_queue_ids, d.prior_hold_rulings, d.prior_closed_rulings,
  CAST(EXISTS (SELECT 1 FROM hl_accepted_links AS acc
               WHERE acc.left_system = d.source_system AND acc.left_identifier = d.source_identifier
                 AND acc.decision = 'accepted') AS BIGINT) AS accepted_links,
  d.proposed_links, d.review_links, d.held_links, d.rejected_links,
  d.filings, d.amendments, d.registrations, d.counterparties,
  d.first_filing_year, d.last_filing_year, d.first_posted, d.last_posted,
  d.last_termination_date, d.first_filing_uuid, d.last_filing_uuid,
  pe.first_filing_locator, pe.last_filing_locator,
  d.edges, d.edge_valid_from, d.edge_valid_through, d.edge_in_house, d.first_relationship_id,
  pe.evidence_locators, d.rule_version, '{HEARING_RULE}' AS hearing_rule_version,
  '{ACTOR}' AS actor, d.decision_digest
FROM lp_decisions AS d
JOIN hl_cohort_membership AS m USING (source_system, source_identifier)
JOIN hl_profile_evidence AS pe USING (decision_id)
LEFT JOIN in_organizations AS o ON o.org_id = d.owner_org_id""")

    # Proposed self-filer judgements (internal_evidence_only, carrying explicit reopenable evidence_locators).
    con.execute(f"""CREATE OR REPLACE TEMP TABLE hl_proposed_judgements AS
SELECT p.proposal_id, p.link_id, p.entity_kind, p.left_source_system, p.left_source_identifier,
  p.right_source_system, p.right_source_identifier, p.judgement, p.evidence_grade, p.method_version,
  '{ACTOR}' AS actor, p.rationale, 'internal_evidence_only' AS audience,
  k.evidence_locators, p.evidence
FROM lp_proposed_judgements AS p
JOIN hl_links AS k USING (link_id)""")

    # Pre-landing review candidates (aligned to landing._Lander.queue contract + audience metadata).
    con.execute("""CREATE OR REPLACE TEMP TABLE hl_review_candidates AS
SELECT rc.*, o.audience AS target_org_audience, k.evidence_locators
FROM lp_review_candidates AS rc
LEFT JOIN in_organizations AS o ON o.org_id = rc.target_org_id
LEFT JOIN hl_links AS k USING (link_id)""")

    # Candidate groups & profile names.
    con.execute("""CREATE OR REPLACE TEMP TABLE hl_groups AS
WITH mem AS (
  SELECT candidate_key, bool_or(in_difference_cohort) AS has_difference_member,
    bool_or(in_hearing_cohort) AS has_hearing_member
  FROM hl_decisions WHERE name_key IS NOT NULL AND name_key <> '' GROUP BY candidate_key
),
neg AS (
  SELECT d1.candidate_key, count(*) AS internal_negated_pairs
  FROM hl_decisions AS d1
  JOIN hl_decisions AS d2 ON d1.candidate_key = d2.candidate_key
    AND (d1.source_system < d2.source_system
         OR (d1.source_system = d2.source_system AND d1.source_identifier < d2.source_identifier))
  JOIN lp_negatives AS n ON n.a_system = d1.source_system AND n.a_id = d1.source_identifier
    AND n.b_system = d2.source_system AND n.b_id = d2.source_identifier
  GROUP BY d1.candidate_key
)
SELECT g.candidate_key, g.name_key, g.display_name, g.client_profiles, g.registrant_profiles,
  g.client_registrants, g.self_filed_clients, g.states, g.grouping_basis, g.existing_org_leads,
  g.first_posted, g.last_posted, g.outcomes, g.issues_org_id, g.members,
  COALESCE(m.has_difference_member, FALSE) AS has_difference_member,
  COALESCE(m.has_hearing_member, FALSE) AS has_hearing_member,
  COALESCE(n.internal_negated_pairs, 0) AS internal_negated_pairs
FROM lp_groups AS g
LEFT JOIN mem AS m USING (candidate_key)
LEFT JOIN neg AS n USING (candidate_key)""")

    con.execute("CREATE OR REPLACE TEMP TABLE hl_profile_names AS SELECT * FROM lp_profile_names")

    # Difference cohort table: explains EVERY ONE of the 9 client IDs + 1 registrant ID at the pinned releases.
    con.execute("""CREATE OR REPLACE TEMP TABLE hl_difference_cohort AS
WITH diff_in AS (
  SELECT 'lda_client' AS source_system, client_id AS source_identifier,
    earliest AS atlas_earliest_year, latest AS atlas_latest_year, filing_records AS atlas_filing_records
  FROM in_diff_clients
  UNION ALL
  SELECT 'lda_registrant', registrant_id, earliest, latest, filing_records
  FROM in_diff_registrants
),
same_name_ret AS (
  SELECT d.decision_id,
    list(a.source_system || ':' || a.source_identifier ORDER BY a.source_system, a.source_identifier) AS retained_same_name_profiles
  FROM hl_decisions AS d
  JOIN lp_all AS a ON a.in_retained AND a.name_key = d.name_key AND d.name_key <> ''
  WHERE d.in_difference_cohort
  GROUP BY d.decision_id
),
org_leads AS (
  SELECT k.left_system AS source_system, k.left_identifier AS source_identifier,
    list(k.target_org_id || ':' || k.decision || ':' || COALESCE(o.audience, 'unknown')
         ORDER BY k.target_org_id, k.decision) AS existing_org_leads
  FROM hl_links AS k
  LEFT JOIN in_organizations AS o ON o.org_id = k.target_org_id
  WHERE k.link_kind IN ('existing_org', 'accepted_identifier')
  GROUP BY 1, 2
),
self_link AS (
  SELECT source_system, source_identifier, min(decision) AS self_filer_link_decision
  FROM (
    SELECT left_system AS source_system, left_identifier AS source_identifier, decision FROM hl_links WHERE link_kind = 'self_filer'
    UNION ALL
    SELECT right_system, right_identifier, decision FROM hl_links WHERE link_kind = 'self_filer'
  ) GROUP BY 1, 2
)
SELECT di.source_system, di.source_identifier, d.role, d.decision_id,
  di.atlas_earliest_year, di.atlas_latest_year, di.atlas_filing_records,
  COALESCE(d.in_retained, FALSE) AS in_retained_version,
  COALESCE(d.in_later, FALSE) AS in_later_version,
  COALESCE(d.in_retained, FALSE) OR COALESCE(d.in_later, FALSE) AS in_any_pinned_version,
  CASE WHEN COALESCE(d.in_retained, FALSE) THEN 'present_in_retained_version'
       WHEN COALESCE(d.in_later, FALSE) THEN 'later_source_version_addition'
       ELSE 'missing_from_all_pinned_versions' END AS difference_classification,
  d.outcome, d.profile_basis, d.current_name, d.state,
  d.registrant_id, reg.current_name AS registrant_name,
  COALESCE(reg.in_retained, FALSE) AS registrant_in_retained,
  d.self_select, d.effective_date, d.first_captured_at, d.versions,
  cm.captured_filing_uuid, cm.original_source_sha256,
  COALESCE(snr.retained_same_name_profiles, []) AS retained_same_name_profiles,
  d.retained_same_pair_ids,
  COALESCE(ol.existing_org_leads, []) AS existing_org_leads,
  sl.self_filer_link_decision,
  EXISTS (SELECT 1 FROM in_comment_delta AS cd
          WHERE 'lda_' || cd.channel = di.source_system AND cd.ref = di.source_identifier) AS in_ss_eych_delta,
  d.evidence_locators,
  CASE
    WHEN COALESCE(d.in_retained, FALSE) THEN
      'Present in the retained source version (' || array_to_string(d.versions, ', ') || ').'
    WHEN COALESCE(d.in_later, FALSE) AND sl.self_filer_link_decision IS NOT NULL THEN
      'Absent from the retained source version ('
      || COALESCE((SELECT substr(CAST(max(first_captured_at) AS VARCHAR), 1, 10) FROM lp_all WHERE in_retained), 'retained bundle')
      || '); added in later capture ' || d.first_captured_at
      || ' (' || array_to_string(d.versions, ', ') || ') as part of a self-filed pair ('
      || sl.self_filer_link_decision || '). Held until the bundle refreshes.'
    WHEN COALESCE(d.in_later, FALSE) THEN
      'Absent from the retained source version ('
      || COALESCE((SELECT substr(CAST(max(first_captured_at) AS VARCHAR), 1, 10) FROM lp_all WHERE in_retained), 'retained bundle')
      || '); added in later capture ' || d.first_captured_at
      || ' (' || array_to_string(d.versions, ', ') || ') under '
      || CASE WHEN COALESCE(reg.in_retained, FALSE) THEN 'retained registrant ' || COALESCE(d.registrant_id, '')
              ELSE 'later registrant ' || COALESCE(d.registrant_id, d.source_identifier) END
      || '. Held until the bundle refreshes.'
    ELSE
      'Absent from all pinned local LDA directory versions (retained and later); observed only in '
      || 'external spicy-regs lobbying_filings (year ' || CAST(di.atlas_earliest_year AS VARCHAR)
      || ', ' || CAST(di.atlas_filing_records AS VARCHAR) || ' filing record). Held as missing evidence.'
  END AS explanation
FROM diff_in AS di
JOIN hl_decisions AS d USING (source_system, source_identifier)
LEFT JOIN lp_all AS reg ON reg.source_system = 'lda_registrant' AND reg.source_identifier = d.registrant_id
LEFT JOIN in_profile_capture_meta AS cm USING (source_system, source_identifier)
LEFT JOIN same_name_ret AS snr USING (decision_id)
LEFT JOIN org_leads AS ol USING (source_system, source_identifier)
LEFT JOIN self_link AS sl USING (source_system, source_identifier)""")

    # Hearing-organization to lobbying-profile links (`hl_hearing_org_links`).
    con.execute(f"""CREATE OR REPLACE TEMP TABLE hl_hearing_org_links AS
SELECT {_hl_id('hho', 'h.org_id', 'd.source_system', 'd.source_identifier')} AS hearing_link_id,
  h.org_id AS hearing_org_id, h.canonical_name AS hearing_org_name, h.org_kind AS hearing_org_kind,
  h.state AS hearing_org_state, h.status AS hearing_org_status, h.audience AS hearing_org_audience,
  h.anchor_system AS hearing_anchor_system, h.anchor_identifier AS hearing_anchor_identifier,
  h.in_focus_subcohort, h.witness_appearances, h.first_hearing_date, h.last_hearing_date,
  d.decision_id, d.source_system, d.source_identifier, d.role, d.cohort,
  d.current_name AS profile_name, d.state AS profile_state,
  d.in_retained, d.filings, d.amendments, d.first_filing_year, d.last_filing_year,
  d.first_posted, d.last_posted,
  k.link_id, k.link_kind, k.decision AS link_decision,
  CASE WHEN k.decision = 'accepted' THEN 'accepted'
       WHEN k.decision LIKE 'rejected_%' THEN 'rejected'
       ELSE 'review_required' END AS link_status,
  k.prior_judgement_id,
  CASE WHEN h.audience = '{PUBLIC_AUDIENCE}' AND h.status IN ({lp._quoted(CURRENT_STATUSES)})
        AND k.link_kind = 'accepted_identifier' AND k.decision = 'accepted'
        AND k.audience = '{PUBLIC_AUDIENCE}' AND k.prior_judgement_id IS NULL
       THEN '{PUBLIC_AUDIENCE}'
       ELSE 'internal_evidence_only' END AS audience,
  list_sort(list_distinct(list_filter(
    list_concat(h.hearing_evidence_locators, k.evidence_locators),
    x -> x IS NOT NULL
  ))) AS evidence_locators
FROM hl_hearing_orgs AS h
JOIN hl_links AS k ON k.target_org_id = h.org_id AND k.link_kind IN ('accepted_identifier', 'existing_org')
JOIN hl_decisions AS d ON d.source_system = k.left_system AND d.source_identifier = k.left_identifier""")

    # Role separation audit table (`hl_role_separation`): client vs registrant vs excluded individual lobbyist.
    con.execute(f"""CREATE OR REPLACE TEMP TABLE hl_role_separation AS
WITH lob_edges AS (
  SELECT r.relationship_type, r.subject_identifier AS lobbyist_id,
    r.object_system, r.object_identifier
  FROM in_relationships AS r
  JOIN hl_decisions AS d ON d.source_system = r.object_system AND d.source_identifier = r.object_identifier
  WHERE r.relationship_type IN ({lp._quoted(INDIVIDUAL_LOBBYIST_REL_TYPES)})
    AND r.subject_system = '{INDIVIDUAL_LOBBYIST_SYSTEM}'
)
SELECT 'client' AS role, 'lda_client' AS source_system, TRUE AS included_in_org_reconciliation,
  count(*) AS scoped_profiles,
  count(*) FILTER (WHERE accepted_links > 0) AS accepted_org_links,
  count(*) FILTER (WHERE proposed_links > 0) AS proposed_self_filer_profiles,
  count(*) FILTER (WHERE review_links > 0 OR held_links > 0) AS review_or_held_profiles,
  count(*) FILTER (WHERE rejected_links > 0) AS rejected_link_profiles,
  count(*) FILTER (WHERE outcome = 'held_source_version') AS held_source_version_profiles,
  count(*) FILTER (WHERE outcome = 'held_no_source_record') AS missing_source_record_profiles,
  count(*) FILTER (WHERE named_as_own_lobbyist) AS named_as_own_lobbyist_profiles,
  CAST(0 AS BIGINT) AS excluded_individual_lobbyist_edges,
  CAST(0 AS BIGINT) AS excluded_distinct_lobbyists
FROM hl_decisions WHERE source_system = 'lda_client'
UNION ALL
SELECT 'registrant', 'lda_registrant', TRUE,
  count(*),
  count(*) FILTER (WHERE accepted_links > 0),
  count(*) FILTER (WHERE proposed_links > 0),
  count(*) FILTER (WHERE review_links > 0 OR held_links > 0),
  count(*) FILTER (WHERE rejected_links > 0),
  count(*) FILTER (WHERE outcome = 'held_source_version'),
  count(*) FILTER (WHERE outcome = 'held_no_source_record'),
  count(*) FILTER (WHERE named_as_own_lobbyist),
  CAST(0 AS BIGINT), CAST(0 AS BIGINT)
FROM hl_decisions WHERE source_system = 'lda_registrant'
UNION ALL
SELECT 'individual_lobbyist', '{INDIVIDUAL_LOBBYIST_SYSTEM}', FALSE,
  CAST(0 AS BIGINT), CAST(0 AS BIGINT), CAST(0 AS BIGINT), CAST(0 AS BIGINT),
  CAST(0 AS BIGINT), CAST(0 AS BIGINT), CAST(0 AS BIGINT), CAST(0 AS BIGINT),
  count(*) AS excluded_individual_lobbyist_edges,
  count(DISTINCT lobbyist_id) AS excluded_distinct_lobbyists
FROM lob_edges""")

    # --- Strict Fail-Closed Public Views (`audience = 'publishable'` ONLY) ----------------------

    # Resolve discrepancy holds against ALL filing UUIDs for a profile (including middle filings)
    # and JSON-parsed `filing_uuid` locator fragments without letting a client discrepancy suppress
    # an unrelated external lobbying firm's (`lda_registrant`) own identity across its other clients.
    hold_cols = lp._table_columns(con, "in_discrepancy_holds")
    if "source_system" in hold_cols:
        bad_hold_systems = [
            row[0]
            for row in con.execute(
                f"SELECT DISTINCT lower(TRIM(CAST(source_system AS VARCHAR))) "
                f"FROM in_discrepancy_holds "
                f"WHERE NULLIF(TRIM(CAST(source_system AS VARCHAR)), '') IS NOT NULL "
                f"AND lower(TRIM(CAST(source_system AS VARCHAR))) NOT IN ({lp._quoted(lp.SYSTEMS)}) "
                f"ORDER BY 1"
            ).fetchall()
        ]
        if bad_hold_systems:
            raise ValueError(
                f"Unsupported in_discrepancy_holds.source_system value(s) {bad_hold_systems!r}; "
                f"expected one of {lp.SYSTEMS}"
            )
    hold_target_sys = (
        "lower(NULLIF(TRIM(CAST(source_system AS VARCHAR)), ''))"
        if "source_system" in hold_cols
        else "CAST(NULL AS VARCHAR)"
    )
    is_self_filer = (
        "(EXISTS ("
        "  SELECT 1 FROM lp_decisions AS dc "
        "  WHERE dc.source_system = 'lda_client' "
        "    AND dc.source_identifier = f.client_id "
        "    AND dc.registrant_id = f.registrant_id "
        "    AND COALESCE(dc.self_select, FALSE)"
        ") OR EXISTS ("
        "  SELECT 1 FROM hl_links AS sf "
        "  WHERE sf.link_kind = 'self_filer' "
        "    AND sf.left_system = 'lda_client' AND sf.left_identifier = f.client_id "
        "    AND sf.right_system = 'lda_registrant' AND sf.right_identifier = f.registrant_id"
        "))"
    )
    loc_filing_uuid = (
        "CASE "
        "WHEN strpos(_el.loc, '#') > 0 AND json_valid(substr(_el.loc, strpos(_el.loc, '#') + 1)) "
        "  THEN NULLIF(TRIM(json_extract_string(substr(_el.loc, strpos(_el.loc, '#') + 1), '$.filing_uuid')), '') "
        "WHEN json_valid(_el.loc) "
        "  THEN NULLIF(TRIM(json_extract_string(_el.loc, '$.filing_uuid')), '') "
        "ELSE NULL END"
    )
    con.execute(f"""CREATE OR REPLACE TEMP TABLE hl_held_profiles AS
WITH clean_holds AS (
  SELECT DISTINCT
    NULLIF(TRIM(CAST(filing_uuid AS VARCHAR)), '') AS filing_uuid,
    {hold_target_sys} AS target_system
  FROM in_discrepancy_holds
  WHERE NULLIF(TRIM(CAST(filing_uuid AS VARCHAR)), '') IS NOT NULL
),
from_filings AS (
  SELECT 'lda_client' AS source_system, f.client_id AS source_identifier
  FROM in_filings AS f
  JOIN clean_holds AS h ON TRIM(f.filing_uuid) = h.filing_uuid
  WHERE f.client_id IS NOT NULL
    AND (
      h.target_system IS NULL
      OR h.target_system = 'lda_client'
      OR (h.target_system = 'lda_registrant' AND {is_self_filer})
    )
  UNION
  SELECT 'lda_registrant' AS source_system, f.registrant_id AS source_identifier
  FROM in_filings AS f
  JOIN clean_holds AS h ON TRIM(f.filing_uuid) = h.filing_uuid
  WHERE f.registrant_id IS NOT NULL
    AND (
      h.target_system = 'lda_registrant'
      OR (f.client_id IS NULL AND h.target_system IS NULL)
      OR {is_self_filer}
    )
),
from_locators AS (
  SELECT k.left_system AS source_system, k.left_identifier AS source_identifier
  FROM hl_links AS k
  JOIN clean_holds AS h ON (
    (k.left_system = 'lda_client' AND (h.target_system IS NULL OR h.target_system = 'lda_client'))
    OR (k.left_system = 'lda_registrant' AND h.target_system = 'lda_registrant')
  ) AND EXISTS (
    SELECT 1 FROM unnest(k.evidence_locators) AS _el(loc)
    WHERE {loc_filing_uuid} = h.filing_uuid
  )
)
SELECT DISTINCT source_system, source_identifier
FROM (SELECT * FROM from_filings UNION ALL SELECT * FROM from_locators)""")

    con.execute(f"""CREATE OR REPLACE TEMP TABLE hl_held_links AS
WITH clean_holds AS (
  SELECT DISTINCT
    NULLIF(TRIM(CAST(filing_uuid AS VARCHAR)), '') AS filing_uuid,
    {hold_target_sys} AS target_system
  FROM in_discrepancy_holds
  WHERE NULLIF(TRIM(CAST(filing_uuid AS VARCHAR)), '') IS NOT NULL
)
SELECT DISTINCT k.link_id
FROM hl_links AS k
LEFT JOIN hl_held_profiles AS hp_l
  ON hp_l.source_system = k.left_system AND hp_l.source_identifier = k.left_identifier
LEFT JOIN hl_held_profiles AS hp_r
  ON hp_r.source_system = k.right_system AND hp_r.source_identifier = k.right_identifier
WHERE hp_l.source_identifier IS NOT NULL
   OR hp_r.source_identifier IS NOT NULL
   OR EXISTS (
     SELECT 1 FROM clean_holds AS h
     WHERE (
       (k.left_system = 'lda_client' AND (h.target_system IS NULL OR h.target_system = 'lda_client'))
       OR (k.left_system = 'lda_registrant' AND h.target_system = 'lda_registrant')
     ) AND EXISTS (
       SELECT 1 FROM unnest(k.evidence_locators) AS _el(loc)
       WHERE {loc_filing_uuid} = h.filing_uuid
     )
   )""")

    # Public links: ONLY accepted, current, publishable organization links (no internal orgs,
    # no unreviewed name-only leads, no internal judgements/proposals, no rejected negatives,
    # and no links tied to held discrepancy filings).
    judg_pub_check = (
        f"AND NOT EXISTS (SELECT 1 FROM in_judgements AS j WHERE j.judgement_id = k.prior_judgement_id "
        f"AND j.audience <> '{PUBLIC_AUDIENCE}')"
        if has_judg_audience
        else ""
    )
    con.execute(f"""CREATE OR REPLACE TEMP TABLE hl_public_links AS
SELECT k.link_id, k.link_kind, k.left_system, k.left_identifier, k.left_role,
  k.right_system, k.right_identifier, k.right_role,
  k.target_org_id, o.canonical_name AS target_org_name, o.org_kind AS target_org_kind,
  o.state AS target_org_state, k.decision, k.evidence_grade, k.method_version,
  '{PUBLIC_AUDIENCE}' AS audience, k.evidence_locators
FROM hl_links AS k
JOIN in_organizations AS o ON o.org_id = k.target_org_id
WHERE k.link_kind = 'accepted_identifier'
  AND k.decision = 'accepted'
  AND k.audience = '{PUBLIC_AUDIENCE}'
  AND o.audience = '{PUBLIC_AUDIENCE}'
  AND o.status IN ({lp._quoted(CURRENT_STATUSES)})
  AND k.prior_judgement_id IS NULL
  AND NOT EXISTS (SELECT 1 FROM hl_held_links AS hl WHERE hl.link_id = k.link_id)
  {judg_pub_check}""")

    # Public decisions: one row per scoped profile, strictly redacted of internal-only orgs,
    # internal review queues, internal negative judgement IDs, held discrepancy filings, and
    # individual lobbyist person flags.
    con.execute(f"""CREATE OR REPLACE TEMP TABLE hl_public_decisions AS
WITH pub_org_counts AS (
  SELECT k.left_system AS source_system, k.left_identifier AS source_identifier,
    count(*) FILTER (WHERE k.link_kind = 'accepted_identifier' AND k.decision = 'accepted') AS pub_accepted,
    count(*) FILTER (WHERE k.link_kind = 'existing_org' AND k.decision = 'review_name_state') AS pub_review,
    count(*) FILTER (WHERE k.link_kind = 'existing_org' AND k.decision LIKE 'held_%') AS pub_held
  FROM hl_links AS k
  JOIN in_organizations AS o ON o.org_id = k.target_org_id
  WHERE o.audience = '{PUBLIC_AUDIENCE}'
    AND o.status IN ({lp._quoted(CURRENT_STATUSES)})
    AND k.decision NOT LIKE 'rejected_%'
    AND k.prior_judgement_id IS NULL
    AND NOT EXISTS (SELECT 1 FROM hl_held_links AS hl WHERE hl.link_id = k.link_id)
  GROUP BY 1, 2
)
SELECT d.decision_id, d.source_system, d.source_identifier, d.role, d.cohort,
  d.in_difference_cohort, d.in_hearing_cohort,
  CASE
    WHEN hp.source_identifier IS NOT NULL THEN 'held_identity_discrepancy'
    WHEN d.outcome = 'held_no_source_record' THEN 'held_no_source_record'
    WHEN d.outcome = 'held_source_version' THEN 'held_source_version'
    WHEN d.outcome = 'already_owned' AND COALESCE(d.owner_org_audience, '') = '{PUBLIC_AUDIENCE}'
         AND COALESCE(pc.pub_accepted, 0) > 0 THEN 'already_owned'
    WHEN d.outcome = 'already_owned' AND COALESCE(d.owner_org_audience, '') <> '{PUBLIC_AUDIENCE}'
         THEN 'withheld_internal_audience'
    WHEN d.outcome = 'already_owned' THEN 'unassigned_no_anchor'
    WHEN COALESCE(pc.pub_review, 0) > 0 THEN 'existing_org_candidate'
    WHEN COALESCE(pc.pub_held, 0) > 0 THEN 'existing_org_ambiguous'
    ELSE 'unassigned_no_anchor'
  END AS outcome,
  d.issues_org_id, d.current_name, d.name_key, d.state, d.retained_name, d.other_names, d.renamed,
  d.in_retained, d.in_later, d.versions, d.registrant_id, d.self_select, d.government_entity,
  d.effective_date, d.first_captured_at,
  CASE WHEN hp.source_identifier IS NULL
            AND d.outcome = 'already_owned' AND COALESCE(d.owner_org_audience, '') = '{PUBLIC_AUDIENCE}'
            AND COALESCE(pc.pub_accepted, 0) > 0
       THEN d.owner_org_id ELSE NULL END AS owner_org_id,
  CASE WHEN hp.source_identifier IS NULL THEN COALESCE(pc.pub_accepted, 0) ELSE 0 END AS public_accepted_links,
  CASE WHEN hp.source_identifier IS NULL THEN COALESCE(pc.pub_review, 0) ELSE 0 END AS public_review_links,
  CASE WHEN hp.source_identifier IS NULL THEN COALESCE(pc.pub_held, 0) ELSE 0 END AS public_held_links,
  d.filings, d.amendments, d.registrations, d.counterparties,
  d.first_filing_year, d.last_filing_year, d.first_posted, d.last_posted,
  d.last_termination_date, d.first_filing_uuid, d.last_filing_uuid,
  list_sort(list_distinct(list_filter(
    d.evidence_locators,
    loc -> NOT (
      d.owner_org_id IS NOT NULL
      AND (hp.source_identifier IS NOT NULL
           OR NOT (COALESCE(d.owner_org_audience, '') = '{PUBLIC_AUDIENCE}' AND COALESCE(pc.pub_accepted, 0) > 0))
      AND contains(loc, d.owner_org_id)
    )
  ))) AS evidence_locators,
  '{PUBLIC_AUDIENCE}' AS audience,
  d.hearing_rule_version
FROM hl_decisions AS d
LEFT JOIN hl_held_profiles AS hp USING (source_system, source_identifier)
LEFT JOIN pub_org_counts AS pc USING (source_system, source_identifier)""")

    # Public hearing-org links: strictly accepted, current, publishable hearing-org links only
    # (never publishing unreviewed name leads, internal-only orgs, held discrepancy filings, or
    # rejected/held candidates).
    con.execute(f"""CREATE OR REPLACE TEMP TABLE hl_public_hearing_org_links AS
SELECT hearing_link_id, hearing_org_id, hearing_org_name, hearing_org_kind, hearing_org_state,
  hearing_anchor_system, hearing_anchor_identifier, in_focus_subcohort,
  witness_appearances, first_hearing_date, last_hearing_date,
  decision_id, source_system, source_identifier, role, cohort,
  profile_name, profile_state, in_retained, filings, amendments,
  first_filing_year, last_filing_year, first_posted, last_posted,
  link_id, link_kind, link_decision, link_status,
  '{PUBLIC_AUDIENCE}' AS audience, evidence_locators
FROM hl_hearing_org_links
WHERE audience = '{PUBLIC_AUDIENCE}'
  AND hearing_org_audience = '{PUBLIC_AUDIENCE}'
  AND hearing_org_status IN ({lp._quoted(CURRENT_STATUSES)})
  AND link_kind = 'accepted_identifier'
  AND link_decision = 'accepted'
  AND link_status = 'accepted'
  AND prior_judgement_id IS NULL
  AND NOT EXISTS (SELECT 1 FROM hl_held_links AS hl WHERE hl.link_id = hl_hearing_org_links.link_id)""")


def _verify_invariants(con: Any, *, assert_disjoint_from_comments: bool = True) -> None:
    """Fail-closed checks enforcing audience isolation, role separation, evidence locators, and completeness."""
    scope_count = con.execute("SELECT count(*) FROM lp_scope").fetchone()[0]
    dec_count = con.execute("SELECT count(*) FROM hl_decisions").fetchone()[0]
    pub_dec_count = con.execute("SELECT count(*) FROM hl_public_decisions").fetchone()[0]
    if scope_count != dec_count or scope_count != pub_dec_count:
        raise ValueError(
            f"Decision completeness mismatch: scope={scope_count}, internal={dec_count}, public={pub_dec_count}"
        )

    diff_expected = (
        con.execute("SELECT count(*) FROM in_diff_clients").fetchone()[0]
        + con.execute("SELECT count(*) FROM in_diff_registrants").fetchone()[0]
    )
    diff_actual = con.execute("SELECT count(*) FROM hl_difference_cohort").fetchone()[0]
    if diff_expected != diff_actual:
        raise ValueError(
            f"Difference cohort completeness mismatch: expected {diff_expected}, accounted for {diff_actual}"
        )

    # Role separation: individual lobbyists / person systems never enter org decision or link outputs.
    for table, col in (
        ("hl_decisions", "source_system"),
        ("hl_public_decisions", "source_system"),
        ("hl_links", "left_system"),
        ("hl_public_links", "left_system"),
        ("hl_public_hearing_org_links", "source_system"),
    ):
        bad = con.execute(
            f"SELECT count(*) FROM {table} WHERE {col} NOT IN ({lp._quoted(lp.SYSTEMS)})"
        ).fetchone()[0]
        if bad:
            raise ValueError(f"Role-separation violation: {table}.{col} emitted {bad} non-LDA-org row(s)")
    for table in ("hl_links", "hl_public_links"):
        bad_right = con.execute(
            f"SELECT count(*) FROM {table} WHERE right_system = '{INDIVIDUAL_LOBBYIST_SYSTEM}'"
        ).fetchone()[0]
        if bad_right:
            raise ValueError(f"Role-separation violation: {table}.right_system emitted {bad_right} individual lobbyist row(s)")

    # Reopenable evidence locators mandatory on every accepted, proposed, and public link.
    for table, where in (
        ("hl_links", "decision IN ('accepted', 'proposed')"),
        ("hl_proposed_judgements", "TRUE"),
        ("hl_public_links", "TRUE"),
        ("hl_public_hearing_org_links", "TRUE"),
    ):
        missing_ev = con.execute(
            f"SELECT count(*) FROM {table} WHERE ({where}) AND (evidence_locators IS NULL OR len(evidence_locators) = 0)"
        ).fetchone()[0]
        if missing_ev:
            raise ValueError(f"Evidence-locator violation: {table} has {missing_ev} row(s) without reopenable locators")

    # Public audience isolation (verified against underlying source tables, not literal output columns):
    # zero internal-only orgs, non-publishable source links, or unreviewed name leads in any `hl_public_*` table.
    for table, col in (
        ("hl_public_decisions", "owner_org_id"),
        ("hl_public_links", "target_org_id"),
        ("hl_public_hearing_org_links", "hearing_org_id"),
    ):
        leaked = con.execute(
            f"SELECT count(*) FROM {table} AS t LEFT JOIN in_organizations AS o ON o.org_id = t.{col} "
            f"WHERE t.{col} IS NOT NULL AND (o.org_id IS NULL OR o.audience <> '{PUBLIC_AUDIENCE}' "
            f"OR o.status NOT IN ({lp._quoted(CURRENT_STATUSES)}))"
        ).fetchone()[0]
        if leaked:
            raise ValueError(f"Public audience leak: {table}.{col} exposed {leaked} non-public or non-current organization(s)")

    bad_pub_links = con.execute(
        f"SELECT count(*) FROM hl_public_links AS p LEFT JOIN hl_links AS k USING (link_id) "
        f"WHERE k.link_id IS NULL OR k.link_kind <> 'accepted_identifier' "
        f"OR k.decision <> 'accepted' OR k.audience <> '{PUBLIC_AUDIENCE}' OR k.prior_judgement_id IS NOT NULL"
    ).fetchone()[0]
    if bad_pub_links:
        raise ValueError(f"Public link violation: hl_public_links exposed {bad_pub_links} unaccepted or non-public source link(s)")

    bad_pub_hearing = con.execute(
        f"SELECT count(*) FROM hl_public_hearing_org_links AS p "
        f"LEFT JOIN hl_hearing_org_links AS h USING (hearing_link_id) "
        f"LEFT JOIN hl_links AS k ON k.link_id = p.link_id "
        f"WHERE p.link_decision <> 'accepted' OR p.link_status <> 'accepted' OR p.link_kind <> 'accepted_identifier' "
        f"OR h.hearing_link_id IS NULL OR h.audience <> '{PUBLIC_AUDIENCE}' "
        f"OR k.link_id IS NULL OR k.link_kind <> 'accepted_identifier' "
        f"OR k.decision <> 'accepted' OR k.audience <> '{PUBLIC_AUDIENCE}' OR k.prior_judgement_id IS NOT NULL"
    ).fetchone()[0]
    if bad_pub_hearing:
        raise ValueError(
            f"Public hearing-link violation: hl_public_hearing_org_links exposed {bad_pub_hearing} unaccepted or non-public link(s)"
        )

    bad_pub_owner_decisions = con.execute(
        f"SELECT count(*) FROM hl_public_decisions AS pd "
        f"WHERE pd.owner_org_id IS NOT NULL AND NOT EXISTS ("
        f"  SELECT 1 FROM hl_links AS k WHERE k.left_system = pd.source_system "
        f"  AND k.left_identifier = pd.source_identifier AND k.target_org_id = pd.owner_org_id "
        f"  AND k.link_kind = 'accepted_identifier' AND k.decision = 'accepted' AND k.audience = '{PUBLIC_AUDIENCE}'"
        f")"
    ).fetchone()[0]
    if bad_pub_owner_decisions:
        raise ValueError(
            f"Public decision leak: hl_public_decisions exposed {bad_pub_owner_decisions} owner_org_id(s) without an accepted publishable link"
        )

    # Population separation against ss-eych comment delta when provided.
    if assert_disjoint_from_comments:
        overlap = con.execute("SELECT count(*) FROM hl_difference_cohort WHERE in_ss_eych_delta").fetchone()[0]
        if overlap:
            raise ValueError(
                f"Population-separation violation: {overlap} difference-cohort ID(s) overlap ss-eych comment_delta"
            )

    # Discrepancy-hold isolation across all public views.
    leaked_held_links = con.execute(
        "SELECT count(*) FROM hl_public_links AS p JOIN hl_held_links AS hl USING (link_id)"
    ).fetchone()[0]
    leaked_held_hearing = con.execute(
        "SELECT count(*) FROM hl_public_hearing_org_links AS p JOIN hl_held_links AS hl USING (link_id)"
    ).fetchone()[0]
    leaked_held_decisions = con.execute(
        "SELECT count(*) FROM hl_public_decisions AS pd JOIN hl_held_profiles AS hp "
        "USING (source_system, source_identifier) "
        "WHERE pd.owner_org_id IS NOT NULL OR pd.public_accepted_links > 0 "
        "OR pd.public_review_links > 0 OR pd.public_held_links > 0"
    ).fetchone()[0]
    if leaked_held_links or leaked_held_hearing or leaked_held_decisions:
        raise ValueError(
            f"Discrepancy-hold leak: public_links={leaked_held_links}, "
            f"public_hearing_org_links={leaked_held_hearing}, public_decisions={leaked_held_decisions}"
        )

    # REF-035 evidence-grade enforcement across every emitted link.
    for link_kind, decision, evidence_grade in con.execute(
        "SELECT DISTINCT link_kind, decision, evidence_grade FROM hl_links"
    ).fetchall():
        validate_lobbying_link_grade(
            link_kind, decision, evidence_grade, basis=lp._lobbying_basis_for_link(link_kind, decision)
        )


def reconcile(
    con: Any,
    *,
    as_of: str,
    hearing_mode: str = "all_testified_representing",
    match_mode: str = "exact",
    assert_disjoint_from_comments: bool = True,
) -> None:
    """Run hearing-topic lobbying reconciliation over registered `in_*` views. Read-only; issues nothing."""
    as_of = date.fromisoformat(as_of).isoformat()
    if hearing_mode not in ALLOWED_HEARING_MODES:
        raise ValueError(f"Unsupported hearing_mode {hearing_mode!r}")
    if match_mode not in ALLOWED_MATCH_MODES:
        raise ValueError(f"Unsupported match_mode {match_mode!r}")
    for system in lp.SYSTEMS:
        if lp.can_anchor(system):
            raise ValueError(f"{system} became once_per_entity: the grouping rule (ADJUDICATION D8) no longer applies")
    con.execute("SET TimeZone = 'UTC'")
    _ensure_optional_views(con)
    _build_hearing_orgs_and_scope(con, as_of=as_of, hearing_mode=hearing_mode, match_mode=match_mode)
    lp.reconcile(con, as_of=as_of)
    _build_hearing_tables(con, as_of=as_of)
    _verify_invariants(con, assert_disjoint_from_comments=assert_disjoint_from_comments)


def summary(con: Any, *, comment_profile_check: Mapping[str, Any] | None = None) -> dict[str, Any]:
    """Structured summary of the eligible hearing population, 9+1 differences, links, roles, and public slice."""
    def rows(sql: str) -> list[dict[str, Any]]:
        cur = con.execute(sql)
        cols = [c[0] for c in cur.description]
        return [dict(zip(cols, row, strict=True)) for row in cur.fetchall()]

    diff_clients = con.execute("SELECT count(*) FROM in_diff_clients").fetchone()[0]
    diff_registrants = con.execute("SELECT count(*) FROM in_diff_registrants").fetchone()[0]
    comment_clients = con.execute("SELECT count(*) FROM in_comment_delta WHERE channel = 'client'").fetchone()[0]
    comment_registrants = con.execute("SELECT count(*) FROM in_comment_delta WHERE channel = 'registrant'").fetchone()[0]
    overlap_clients = con.execute(
        "SELECT count(*) FROM hl_difference_cohort WHERE source_system = 'lda_client' AND in_ss_eych_delta"
    ).fetchone()[0]
    overlap_registrants = con.execute(
        "SELECT count(*) FROM hl_difference_cohort WHERE source_system = 'lda_registrant' AND in_ss_eych_delta"
    ).fetchone()[0]

    separation: dict[str, Any] = {
        "client": {
            "hearing_difference_cohort": diff_clients,
            "ss_eych_comment_delta": comment_clients,
            "overlap": overlap_clients,
            "disjoint": overlap_clients == 0,
        },
        "registrant": {
            "hearing_difference_cohort": diff_registrants,
            "ss_eych_comment_delta": comment_registrants,
            "overlap": overlap_registrants,
            "disjoint": overlap_registrants == 0,
        },
    }
    if comment_profile_check is not None:
        matches_check = (
            comment_profile_check.get("client", {}).get("atlas") == diff_clients
            and comment_profile_check.get("client", {}).get("overlap") == overlap_clients
            and comment_profile_check.get("registrant", {}).get("atlas") == diff_registrants
            and comment_profile_check.get("registrant", {}).get("overlap") == overlap_registrants
        )
        if not matches_check:
            raise ValueError(
                f"Population-separation mismatch against comment_profile_check: "
                f"computed client=({diff_clients},{overlap_clients}) registrant=({diff_registrants},{overlap_registrants}), "
                f"expected {comment_profile_check!r}"
            )
        separation["profile_check_json_matches"] = True

    return {
        "hearing_rule_version": HEARING_RULE,
        "core_rule_version": lp.RULE,
        "actor": ACTOR,
        "eligible_population": {
            "hearing_organizations_publishable": con.execute("SELECT count(*) FROM hl_hearing_orgs").fetchone()[0],
            "hearing_organizations_focus_subcohort": con.execute(
                "SELECT count(*) FROM hl_hearing_orgs WHERE in_focus_subcohort"
            ).fetchone()[0],
            "hearing_organizations_with_lobbying_match": con.execute(
                "SELECT count(DISTINCT hearing_org_id) FROM hl_hearing_org_links"
            ).fetchone()[0],
            "hearing_organizations_with_accepted_link": con.execute(
                "SELECT count(DISTINCT hearing_org_id) FROM hl_hearing_org_links WHERE link_status = 'accepted'"
            ).fetchone()[0],
            "scoped_profiles_total": con.execute("SELECT count(*) FROM hl_decisions").fetchone()[0],
            "by_cohort_and_system": rows(
                "SELECT cohort, source_system, count(*) AS profiles FROM hl_decisions GROUP BY 1, 2 ORDER BY 1, 2"
            ),
        },
        "difference_cohort": {
            "total": diff_clients + diff_registrants,
            "clients": diff_clients,
            "registrants": diff_registrants,
            "by_classification": rows(
                "SELECT source_system, difference_classification, outcome, count(*) AS profiles "
                "FROM hl_difference_cohort GROUP BY 1, 2, 3 ORDER BY 1, 2, 3"
            ),
            "records": rows(
                "SELECT source_system, source_identifier, role, difference_classification, outcome, profile_basis, "
                "current_name, state, registrant_id, registrant_name, registrant_in_retained, self_select, "
                "effective_date, first_captured_at, versions, retained_same_name_profiles, existing_org_leads, "
                "self_filer_link_decision, in_ss_eych_delta, explanation "
                "FROM hl_difference_cohort ORDER BY source_system, TRY_CAST(source_identifier AS BIGINT), source_identifier"
            ),
        },
        "population_separation": separation,
        "outcomes_internal": rows(
            "SELECT cohort, outcome, profile_basis, source_system, count(*) AS profiles "
            "FROM hl_decisions GROUP BY 1, 2, 3, 4 ORDER BY 1, 2, 3, 4"
        ),
        "outcomes_public": rows(
            "SELECT cohort, outcome, source_system, count(*) AS profiles "
            "FROM hl_public_decisions GROUP BY 1, 2, 3 ORDER BY 1, 2, 3"
        ),
        "links_internal": rows(
            "SELECT link_kind, decision, COALESCE(target_org_audience, 'n/a') AS target_org_audience, "
            "count(*) AS links FROM hl_links GROUP BY 1, 2, 3 ORDER BY 1, 2, 3"
        ),
        "links_public": {
            "accepted_links": con.execute("SELECT count(*) FROM hl_public_links").fetchone()[0],
            "hearing_org_links_by_status": rows(
                "SELECT link_status, link_decision, role, count(*) AS links "
                "FROM hl_public_hearing_org_links GROUP BY 1, 2, 3 ORDER BY 1, 2, 3"
            ),
            "internal_only_org_links_filtered_out": con.execute(
                "SELECT count(*) FROM hl_links WHERE target_org_audience IS NOT NULL "
                f"AND target_org_audience <> '{PUBLIC_AUDIENCE}'"
            ).fetchone()[0],
            "withheld_internal_owner_decisions": con.execute(
                "SELECT count(*) FROM hl_public_decisions WHERE outcome = 'withheld_internal_audience'"
            ).fetchone()[0],
        },
        "role_separation": rows("SELECT * FROM hl_role_separation ORDER BY role"),
        "flags": rows(
            "SELECT count(*) FILTER (WHERE renamed) AS renamed, "
            "count(*) FILTER (WHERE amendments > 0) AS with_amendments, "
            "count(*) FILTER (WHERE len(prior_hold_categories) > 0) AS with_prior_holds, "
            "count(*) FILTER (WHERE len(prior_closed_rulings) > 0) AS with_prior_closed_queue_rows, "
            "count(*) FILTER (WHERE rejected_links > 0) AS with_rejected_links, "
            "count(*) FILTER (WHERE accepted_links > 0) AS with_accepted_links, "
            "count(*) FILTER (WHERE proposed_links > 0) AS with_proposed_self_filer_links, "
            "count(*) FILTER (WHERE self_select IS NULL AND source_system = 'lda_client') AS clients_self_select_unstated, "
            "count(*) FILTER (WHERE named_as_own_lobbyist) AS registrants_named_as_own_lobbyist, "
            "count(*) FILTER (WHERE issues_org_id) AS issuing_an_org_id "
            "FROM hl_decisions"
        ),
    }


def export(con: Any, out: Path) -> dict[str, str]:
    """Write every `hl_*` output table as deterministic ordered CSV and Parquet. Returns CSV SHA-256 digests."""
    out.mkdir(parents=True, exist_ok=True)
    digests: dict[str, str] = {}
    for name in OUTPUTS:
        ordered = f"(SELECT * FROM hl_{name} ORDER BY ALL)"
        csv_sql = lp._sql_str(str(out / f"{name}.csv"))
        parquet_sql = lp._sql_str(str(out / f"{name}.parquet"))
        con.execute(f"COPY {ordered} TO {csv_sql} (FORMAT csv, HEADER)")
        con.execute(f"COPY {ordered} TO {parquet_sql} (FORMAT parquet)")
        digests[name] = sha256_file(out / f"{name}.csv")
    return digests


def run(inputs: Mapping[str, Any], out: Path, *, traces: Sequence[tuple[str, str]] = ()) -> dict[str, Any]:
    """Execute full pinned hearing-topic lobbying reconciliation and write outputs + summary.json."""
    import duckdb

    con = duckdb.connect(config={"threads": 4, "memory_limit": "4GB"})
    manifest = load_inputs(con, inputs)
    hs = manifest["hearing_scope"]
    reconcile(
        con,
        as_of=manifest["release"]["as_of"],
        hearing_mode=hs["mode"],
        match_mode=hs["match_mode"],
        assert_disjoint_from_comments=bool(inputs.get("difference_scope", {}).get("assert_disjoint_from_comments", True)),
    )
    result = {
        "inputs": manifest,
        "summary": summary(con, comment_profile_check=manifest.get("comment_profile_check")),
        "outputs_csv_sha256": export(con, out),
        "traces": {f"{s}:{i}": lp.trace(con, s, i) for s, i in traces},
    }
    (out / "summary.json").write_text(json.dumps(result, indent=2, sort_keys=True, default=str) + "\n", encoding="utf-8")
    return result


def replay(inputs: Mapping[str, Any], out_first: Path, out_second: Path, *, traces: Sequence[tuple[str, str]] = ()) -> dict[str, Any]:
    """Run reconciliation twice into separate directories and assert byte-identical CSV digests."""
    first = run(inputs, out_first, traces=traces)
    second = run(inputs, out_second, traces=traces)
    if first["outputs_csv_sha256"] != second["outputs_csv_sha256"]:
        raise ValueError(
            f"Replay mismatch: first={first['outputs_csv_sha256']} vs second={second['outputs_csv_sha256']}"
        )
    return {
        "deterministic": True,
        "outputs_csv_sha256": first["outputs_csv_sha256"],
        "first_dir": str(out_first),
        "second_dir": str(out_second),
    }


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    sub = parser.add_subparsers(dest="command", required=True)

    rec = sub.add_parser("reconcile", help="reconcile hearing-topic lobbying profiles and write evidence tables")
    rec.add_argument("--inputs", type=Path, required=True, help="pinned inputs JSON")
    rec.add_argument("--out", type=Path, required=True, help="output directory, outside the repository")
    rec.add_argument("--trace", action="append", default=[], metavar="SYSTEM:ID", help="profile to trace in summary.json")

    rep = sub.add_parser("replay", help="run reconciliation twice and verify byte-identical CSV outputs")
    rep.add_argument("--inputs", type=Path, required=True, help="pinned inputs JSON")
    rep.add_argument("--out-first", type=Path, required=True, help="first run output directory")
    rep.add_argument("--out-second", type=Path, required=True, help="second run output directory")
    rep.add_argument("--trace", action="append", default=[], metavar="SYSTEM:ID", help="profile to trace in summary.json")

    args = parser.parse_args(argv)
    inputs = json.loads(args.inputs.read_text(encoding="utf-8"))
    traces = [tuple(t.split(":", 1)) for t in args.trace]
    if args.command == "reconcile":
        result = run(inputs, args.out, traces=traces)
        print(json.dumps({"summary": result["summary"], "outputs_csv_sha256": result["outputs_csv_sha256"]}, indent=2, default=str))
    else:
        result = replay(inputs, args.out_first, args.out_second, traces=traces)
        print(json.dumps(result, indent=2, default=str))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
