"""P2 & VOTEVIEW-R2 acquisition builders: Voteview + DIME v4 crosswalks and Voteview edition diffs.

Ports the P2 DuckDB crosswalk builder (Voteview `HSall_members.csv` + DIME v4 recipients,
strictly excluding committee rows and never reading contributor tables under 52 U.S.C. 30111(a)(4))
and the VOTEVIEW-R2 bounded diff utility comparing two `HSall_members.csv` editions.
"""

from __future__ import annotations

import argparse
import csv
import json
from collections import Counter, defaultdict
from collections.abc import Sequence
from pathlib import Path
from typing import Any

import duckdb

from spicyentities.acquisitions.manifest import atomic_write_json, sha256_file, utc_now_iso


def is_voteview_score_field(field: str) -> bool:
    """True for NOMINATE / Nokken-Poole scaling score fields (non-identity columns)."""
    return field.startswith(("nominate_", "nokken_poole_")) or field == "conditional"


def _sql_literal(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def build_p2_bundle(
    voteview_csv: Path,
    dime_csv: Path,
    output_dir: Path,
    *,
    voteview_version: str,
    dime_version: str = "dime-v4@4.0",
    created_at: str | None = None,
) -> dict[str, int]:
    """Build P2 candidate identifier and crosswalk-judgement tables with DuckDB.

    Computes real SHA-256 digests of the supplied Voteview and DIME input files and writes
    `entity_identifiers_candidates.parquet`, `judgement_candidates.parquet`,
    `voteview_members.parquet`, `dime_person_rids.parquet`, `dime_rid_fec_candidate.parquet`,
    and `dime_rid_icpsr.parquet` under `output_dir`.
    """
    vv_sha = sha256_file(voteview_csv)
    dime_sha = sha256_file(dime_csv)
    created = created_at or utc_now_iso()
    output_dir.mkdir(parents=True, exist_ok=True)

    con = duckdb.connect()
    try:
        con.execute("SET threads = 1")
        con.execute("SET preserve_insertion_order = true")

        con.execute(
            f"""
            CREATE OR REPLACE TABLE vv_raw AS
            SELECT row_number() OVER () AS file_line, *
            FROM read_csv({_sql_literal(str(voteview_csv))}, all_varchar = true, header = true)
            """
        )
        con.execute(
            """
            CREATE OR REPLACE TABLE vv_members AS
            SELECT icpsr, bioguide_id,
                   any_value(bioname ORDER BY congress::int DESC) AS bioname,
                   min(congress::int) AS first_congress, max(congress::int) AS last_congress,
                   string_agg(DISTINCT chamber, '|' ORDER BY chamber) AS chambers,
                   string_agg(DISTINCT state_abbrev, '|' ORDER BY state_abbrev) AS states,
                   string_agg(DISTINCT CAST(party_code::double AS int)::varchar, '|') AS party_codes,
                   count(*) AS member_rows,
                   min(file_line) AS first_file_line,
                   regexp_full_match(icpsr, '[0-9]{1,5}') AND icpsr <> '99999' AS icpsr_grammar_ok,
                   bioguide_id IS NULL OR regexp_full_match(bioguide_id, '[A-Z][0-9]{6}') AS bioguide_grammar_ok
            FROM vv_raw
            GROUP BY icpsr, bioguide_id
            """
        )

        con.execute(
            f"""
            CREATE OR REPLACE TABLE ra AS
            SELECT row_number() OVER () AS file_line, *
            FROM read_csv({_sql_literal(str(dime_csv))}, all_varchar = true, header = true)
            """
        )
        # Person scope: federal candidate seats or <=5-digit ICPSR2; drop committee rows.
        con.execute(
            """
            CREATE OR REPLACE TABLE d AS
            SELECT file_line, "bonica.rid" AS rid, cycle, seat, state, name, "recipient.type" AS rtype,
                   "Cand.ID" AS cand_id, "FEC.ID" AS fec_comm_id, "ICPSR" AS icpsr_row, "ICPSR2" AS icpsr2,
                   "before.switch.ICPSR" AS bsw, "after.switch.ICPSR" AS asw, "NID" AS nid
            FROM ra
            WHERE (seat IN ('federal:house', 'federal:senate', 'federal:president')
                   OR regexp_full_match("ICPSR2", '[0-9]{1,5}'))
              AND coalesce("recipient.type", '') <> 'comm'
              AND seat NOT LIKE '%committee%'
              AND seat <> 'federal:527'
            """
        )
        con.execute(
            """
            CREATE OR REPLACE TABLE d_fec AS
            SELECT rid, cand_id,
                   min(cycle::int) AS first_cycle, max(cycle::int) AS last_cycle, count(*) AS rows,
                   string_agg(DISTINCT seat, '|') AS seats, string_agg(DISTINCT state, '|') AS states,
                   any_value(name ORDER BY cycle::int DESC) AS name, min(file_line) AS first_file_line
            FROM d
            WHERE regexp_full_match(cand_id, '[HS][0-9][A-Z]{2}[0-9]{5}|P[0-9]{8}') AND rid IS NOT NULL
            GROUP BY rid, cand_id
            """
        )
        con.execute(
            """
            CREATE OR REPLACE TABLE d_icpsr AS
            WITH c AS (
              SELECT rid, icpsr2 AS icpsr, 'ICPSR2' AS col, cycle, state, name, file_line
              FROM d WHERE regexp_full_match(icpsr2, '[0-9]+')
              UNION ALL
              SELECT rid, bsw, 'before.switch.ICPSR', cycle, state, name, file_line
              FROM d WHERE regexp_full_match(bsw, '[0-9]+')
              UNION ALL
              SELECT rid, asw, 'after.switch.ICPSR', cycle, state, name, file_line
              FROM d WHERE regexp_full_match(asw, '[0-9]+')
            )
            SELECT rid, icpsr, string_agg(DISTINCT col, '|') AS columns,
                   min(cycle::int) AS first_cycle, max(cycle::int) AS last_cycle,
                   count(*) AS rows, string_agg(DISTINCT state, '|') AS states,
                   any_value(name ORDER BY cycle::int DESC) AS name,
                   min(file_line) AS first_file_line,
                   regexp_full_match(icpsr, '[0-9]{1,5}') AS icpsr_grammar_ok
            FROM c WHERE rid IS NOT NULL
            GROUP BY rid, icpsr
            """
        )
        con.execute(
            """
            CREATE OR REPLACE TABLE d_rid AS
            SELECT rid, any_value(name ORDER BY cycle::int DESC) AS name,
                   min(cycle::int) AS first_cycle, max(cycle::int) AS last_cycle,
                   string_agg(DISTINCT seat, '|') AS seats, count(*) AS rows,
                   min(file_line) AS first_file_line,
                   regexp_full_match(rid, '(cand|comm|lobb)[0-9]+') AS rid_grammar_ok
            FROM d
            WHERE rid IS NOT NULL AND (rid IN (SELECT rid FROM d_fec) OR rid IN (SELECT rid FROM d_icpsr))
            GROUP BY rid
            """
        )

        vv_ver_sql = _sql_literal(voteview_version)
        dime_ver_sql = _sql_literal(dime_version)
        vv_sha_sql = _sql_literal(vv_sha)
        dime_sha_sql = _sql_literal(dime_sha)
        created_sql = _sql_literal(created)

        con.execute(
            f"""
            CREATE OR REPLACE TABLE entity_identifiers_candidates AS
            SELECT 'person' AS entity_kind, 'icpsr' AS source_system, icpsr AS source_identifier,
                   'bioguide' AS anchor_source_system, bioguide_id AS anchor_source_identifier,
                   bioname AS source_label, first_congress::varchar || '-' || last_congress::varchar AS observed_span,
                   icpsr_grammar_ok AS grammar_ok,
                   'voteview:HSall_members.csv' AS source_dataset, 'record ' || first_file_line AS source_locator,
                   {vv_ver_sql} AS method_version, {vv_sha_sql} AS raw_sha256
            FROM vv_members
            UNION ALL
            SELECT 'person', 'bonica_rid', rid, NULL, NULL, name, first_cycle || '-' || last_cycle, rid_grammar_ok,
                   'dime:dime_recipients_all_1979_2024.csv.gz', 'record ' || first_file_line, {dime_ver_sql}, {dime_sha_sql}
            FROM d_rid
            UNION ALL
            SELECT 'person', 'fec_candidate', cand_id, 'bonica_rid', rid, name, first_cycle || '-' || last_cycle, true,
                   'dime:dime_recipients_all_1979_2024.csv.gz', 'record ' || first_file_line, {dime_ver_sql}, {dime_sha_sql}
            FROM d_fec
            """
        )
        con.execute(
            f"""
            CREATE OR REPLACE TABLE judgement_candidates AS
            SELECT 'person' AS entity_kind,
                   'bioguide' AS left_source_system, bioguide_id AS left_source_identifier,
                   'icpsr' AS right_source_system, icpsr AS right_source_identifier,
                   'positive' AS judgement, 'E2' AS evidence_grade, 'published-source' AS evidence_class,
                   {vv_ver_sql} AS method_version, 'agent:spicyentities-phase2-P2' AS actor,
                   {created_sql} AS created_at, CAST(NULL AS VARCHAR) AS retracted_at,
                   'Voteview HSall_members.csv pairs icpsr ' || icpsr || ' with bioguide ' || bioguide_id
                     || ' (' || bioname || ', congresses ' || first_congress || '-' || last_congress
                     || ', ' || member_rows || ' rows; first at record ' || first_file_line || ')' AS rationale,
                   'voteview:HSall_members.csv' AS source_dataset, 'record ' || first_file_line AS source_locator,
                   {vv_sha_sql} AS raw_sha256
            FROM vv_members WHERE bioguide_id IS NOT NULL AND icpsr_grammar_ok
            UNION ALL
            SELECT 'person', 'bonica_rid', rid, 'fec_candidate', cand_id, 'positive', 'E2', 'published-source',
                   {dime_ver_sql}, 'agent:spicyentities-phase2-P2', {created_sql}, NULL,
                   'DIME v4 recipients_all groups Cand.ID ' || cand_id || ' under bonica.rid ' || rid
                     || ' (' || name || ', cycles ' || first_cycle || '-' || last_cycle
                     || ', ' || seats || ', ' || rows || ' rows; first at record ' || first_file_line || ')',
                   'dime:dime_recipients_all_1979_2024.csv.gz', 'record ' || first_file_line, {dime_sha_sql}
            FROM d_fec WHERE rid IN (SELECT rid FROM d_rid WHERE rid_grammar_ok)
            UNION ALL
            SELECT 'person', 'bonica_rid', rid, 'icpsr', icpsr, 'positive', 'E2', 'published-source',
                   {dime_ver_sql}, 'agent:spicyentities-phase2-P2', {created_sql}, NULL,
                   'DIME v4 recipients_all carries ' || columns || '=' || icpsr || ' on bonica.rid ' || rid
                     || ' (' || name || ', cycles ' || first_cycle || '-' || last_cycle
                     || ', ' || rows || ' rows; first at record ' || first_file_line || ')',
                   'dime:dime_recipients_all_1979_2024.csv.gz', 'record ' || first_file_line, {dime_sha_sql}
            FROM d_icpsr WHERE icpsr_grammar_ok AND rid IN (SELECT rid FROM d_rid WHERE rid_grammar_ok)
            """
        )

        exports = {
            "entity_identifiers_candidates": "entity_identifiers_candidates.parquet",
            "judgement_candidates": "judgement_candidates.parquet",
            "vv_members": "voteview_members.parquet",
            "d_rid": "dime_person_rids.parquet",
            "d_fec": "dime_rid_fec_candidate.parquet",
            "d_icpsr": "dime_rid_icpsr.parquet",
        }
        counts: dict[str, int] = {}
        for table_name, filename in exports.items():
            dest = output_dir / filename
            con.execute(f"COPY {table_name} TO {_sql_literal(str(dest))} (FORMAT parquet, COMPRESSION zstd)")
            row_count = con.execute(f"SELECT count(*) FROM {table_name}").fetchone()
            counts[filename] = int(row_count[0]) if row_count is not None else 0
        return counts
    finally:
        con.close()


def _load_voteview_csv(path: Path) -> tuple[list[str], dict[tuple[str, str, str], dict[str, str]], int]:
    with path.open(newline="", encoding="utf-8") as handle:
        reader = csv.DictReader(handle)
        fieldnames = list(reader.fieldnames or [])
        rows: dict[tuple[str, str, str], dict[str, str]] = {}
        dup = 0
        for row in reader:
            key = (row["congress"], row["chamber"], row["icpsr"])
            if key in rows:
                dup += 1
            rows[key] = row
        return fieldnames, rows, dup


def diff_voteview_members(
    old_csv: Path,
    new_csv: Path,
    *,
    output_json: Path | None = None,
) -> dict[str, Any]:
    """Bounded diff of two Voteview `HSall_members.csv` editions keyed by `(congress, chamber, icpsr)`."""
    old_fields, old, old_dup = _load_voteview_csv(old_csv)
    new_fields, new, new_dup = _load_voteview_csv(new_csv)

    def sort_key(k: tuple[str, str, str]) -> tuple[int, str, int]:
        return (int(k[0]), k[1], int(k[2]))

    added = sorted(set(new) - set(old), key=sort_key)
    removed = sorted(set(old) - set(new), key=sort_key)
    changed: dict[tuple[str, str, str], list[str]] = defaultdict(list)
    field_counts: Counter[str] = Counter()

    for key in set(old) & set(new):
        for field in new_fields:
            if old[key].get(field) != new[key].get(field):
                field_counts[field] += 1
                changed[key].append(field)

    by_congress = Counter(k[0] for k in changed)
    ident_changes = []
    for key, fields in changed.items():
        id_fields = [f for f in fields if not is_voteview_score_field(f)]
        if id_fields:
            ident_changes.append({
                "key": list(key),
                "fields": {f: [old[key].get(f), new[key].get(f)] for f in id_fields},
            })
    ident_changes.sort(key=lambda d: (int(d["key"][0]), d["key"][1], int(d["key"][2])))

    def bio_map(table: dict[tuple[str, str, str], dict[str, str]]) -> dict[str, set[str]]:
        mapping: dict[str, set[str]] = defaultdict(set)
        for (_congress, _chamber, icpsr), row in table.items():
            if row.get("bioguide_id"):
                mapping[row["bioguide_id"]].add(icpsr)
        return mapping

    old_bio, new_bio = bio_map(old), bio_map(new)
    remaps = {
        bioguide: [sorted(old_bio[bioguide]), sorted(new_bio[bioguide])]
        for bioguide in sorted(set(old_bio) & set(new_bio))
        if old_bio[bioguide] != new_bio[bioguide]
    }

    report: dict[str, Any] = {
        "header_same": old_fields == new_fields,
        "old_rows": len(old),
        "new_rows": len(new),
        "old_dup_keys": old_dup,
        "new_dup_keys": new_dup,
        "old_distinct_icpsr": len({k[2] for k in old}),
        "new_distinct_icpsr": len({k[2] for k in new}),
        "added": [{f: new[k].get(f) for f in new_fields} for k in added[:50]],
        "added_count": len(added),
        "removed": [{f: old[k].get(f) for f in old_fields} for k in removed[:50]],
        "removed_count": len(removed),
        "changed_row_count": len(changed),
        "changed_field_counts": dict(field_counts.most_common()),
        "changed_by_congress": dict(sorted(by_congress.items(), key=lambda kv: int(kv[0]))),
        "identity_field_changes_count": len(ident_changes),
        "identity_field_changes": ident_changes[:100],
        "bioguide_icpsr_remaps": remaps,
    }
    if output_json is not None:
        atomic_write_json(output_json, report, indent=1, sort_keys=False)
    return report


def run_cli(argv: Sequence[str] | None = None) -> int:
    """CLI entrypoint for P2 crosswalk build and VOTEVIEW-R2 edition diff."""
    parser = argparse.ArgumentParser(description="P2 Voteview/DIME crosswalk builder and Voteview edition differ.")
    sub = parser.add_subparsers(dest="command", required=True)

    build_p = sub.add_parser("build", help="Build P2 candidate tables from Voteview and DIME CSV inputs")
    build_p.add_argument("--voteview-csv", type=Path, required=True, help="Path to HSall_members.csv")
    build_p.add_argument("--dime-csv", type=Path, required=True, help="Path to dime_recipients_all_*.csv.gz")
    build_p.add_argument("--output-dir", type=Path, required=True, help="Destination directory for Parquet outputs")
    build_p.add_argument("--voteview-version", required=True, help="Voteview version label (e.g. voteview@2026-11-30)")
    build_p.add_argument("--dime-version", default="dime-v4@4.0", help="DIME version label")
    build_p.add_argument("--created-at", help="Optional ISO-8601 UTC timestamp for deterministic output")

    diff_p = sub.add_parser("diff", help="Compute a bounded diff between two HSall_members.csv editions")
    diff_p.add_argument("--old-csv", type=Path, required=True, help="Pinned baseline HSall_members.csv")
    diff_p.add_argument("--new-csv", type=Path, required=True, help="Newly acquired HSall_members.csv")
    diff_p.add_argument("--output-json", type=Path, help="Optional output path for the diff report JSON")

    args = parser.parse_args(argv)
    if args.command == "build":
        counts = build_p2_bundle(
            args.voteview_csv,
            args.dime_csv,
            args.output_dir,
            voteview_version=args.voteview_version,
            dime_version=args.dime_version,
            created_at=args.created_at,
        )
        print(json.dumps(counts, indent=2, sort_keys=True))
        return 0

    report = diff_voteview_members(args.old_csv, args.new_csv, output_json=args.output_json)
    summary = {
        k: v
        for k, v in report.items()
        if k not in ("added", "removed", "identity_field_changes")
    }
    print(json.dumps(summary, indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(run_cli())
