"""ACQ-RL4 acquisition builder: SEC Forms 3/4/5 standing insider roles (SUBMISSION + REPORTINGOWNER).

Ports `rl4_build.sql` cleanly as a parameterized DuckDB builder. Reads ONLY identity and role
columns from `SUBMISSION.tsv` and `REPORTINGOWNER.tsv`; personal address columns (7-13) and
transaction/holding tables are NEVER read.
"""

from __future__ import annotations

import argparse
import datetime as dt
import json
from collections.abc import Sequence
from pathlib import Path
from typing import Any

import duckdb

ROLE_MAP = {
    "director": "director_of",
    "officer": "officer_of",
    "tenpercentowner": "ten_percent_owner_of",
    "other": "other",
}


def _sql_literal(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def map_insider_role(raw_flag: str, title: str | None = None, other_txt: str | None = None) -> tuple[str, str | None]:
    """Map one `RPTOWNER_RELATIONSHIP` token to `(relationship_type, role_detail)`."""
    token = (raw_flag or "").strip()
    key = token.lower()
    rel_type = ROLE_MAP.get(key, f"UNMAPPED:{token}")
    clean_title = (title or "").strip()
    clean_other = (other_txt or "").strip()
    if key == "officer":
        return rel_type, clean_title or None
    if key == "director":
        return rel_type, clean_title if clean_title.lower() not in ("", "director") else None
    if key == "other":
        return rel_type, clean_other or None
    return rel_type, None


def is_period_usable(period_of_report: dt.date | None, filing_date: dt.date | None) -> bool:
    """A period of report is usable for tenure when it parses, is >= 1990, and is <= filing_date."""
    if period_of_report is None or filing_date is None:
        return False
    return period_of_report.year >= 1990 and period_of_report <= filing_date


def build_rl4_bundle(extracted_dir: Path, output_dir: Path) -> dict[str, int]:
    """Build RL4 filing-level and standing-role Parquet tables from extracted SEC Form 3/4/5 TSVs."""
    output_dir.mkdir(parents=True, exist_ok=True)
    sub_glob = str(extracted_dir / "*" / "SUBMISSION.tsv")
    own_glob = str(extracted_dir / "*" / "REPORTINGOWNER.tsv")

    con = duckdb.connect()
    try:
        con.execute(
            f"""
            CREATE OR REPLACE TEMP TABLE sub AS
            SELECT ACCESSION_NUMBER, FILING_DATE, PERIOD_OF_REPORT, DOCUMENT_TYPE, ISSUERCIK, ISSUERNAME,
                   regexp_extract(filename, '(\\d{{4}}q\\d)', 1) AS quarter
            FROM read_csv({_sql_literal(sub_glob)}, delim='\\t', header=true, all_varchar=true,
                          filename=true, quote='', escape='')
            """
        )
        con.execute(
            f"""
            CREATE OR REPLACE TEMP TABLE own AS
            SELECT ACCESSION_NUMBER, RPTOWNERCIK, RPTOWNERNAME, RPTOWNER_RELATIONSHIP, RPTOWNER_TITLE, RPTOWNER_TXT,
                   regexp_extract(filename, '(\\d{{4}}q\\d)', 1) AS quarter
            FROM read_csv({_sql_literal(own_glob)}, delim='\\t', header=true, all_varchar=true,
                          filename=true, quote='', escape='')
            """
        )
        con.execute(
            """
            CREATE OR REPLACE TEMP TABLE filing_edges AS
            SELECT
              'sec_insider_cik' AS subject_system,
              o.RPTOWNERCIK AS subject_identifier,
              o.RPTOWNERNAME AS owner_name,
              CASE lower(trim(r))
                WHEN 'director' THEN 'director_of'
                WHEN 'officer' THEN 'officer_of'
                WHEN 'tenpercentowner' THEN 'ten_percent_owner_of'
                WHEN 'other' THEN 'other'
                ELSE 'UNMAPPED:' || trim(r)
              END AS relationship_type,
              'sec' AS object_system,
              s.ISSUERCIK AS object_identifier,
              s.ISSUERNAME AS issuer_name,
              CASE
                WHEN lower(trim(r)) = 'officer' THEN nullif(trim(o.RPTOWNER_TITLE), '')
                WHEN lower(trim(r)) = 'director' AND lower(trim(o.RPTOWNER_TITLE)) NOT IN ('', 'director')
                  THEN trim(o.RPTOWNER_TITLE)
                WHEN lower(trim(r)) = 'other' THEN nullif(trim(o.RPTOWNER_TXT), '')
              END AS role_detail,
              s.DOCUMENT_TYPE AS form,
              try_strptime(s.PERIOD_OF_REPORT, '%d-%b-%Y')::DATE AS period_of_report,
              try_strptime(s.FILING_DATE, '%d-%b-%Y')::DATE AS filing_date,
              'sec-forms345@' || s.quarter AS asserted_by,
              s.ACCESSION_NUMBER AS evidence_locator,
              (o.RPTOWNERCIK = s.ISSUERCIK) AS self_edge
            FROM own o
            JOIN sub s USING (ACCESSION_NUMBER, quarter),
                 unnest(string_split(coalesce(o.RPTOWNER_RELATIONSHIP, ''), ',')) AS t(r)
            WHERE trim(r) <> ''
            """
        )
        con.execute(
            """
            CREATE OR REPLACE TEMP TABLE filing_edges2 AS
            SELECT *, (period_of_report IS NOT NULL AND period_of_report <= filing_date
                       AND year(period_of_report) >= 1990) AS period_ok
            FROM filing_edges
            """
        )
        con.execute(
            """
            CREATE OR REPLACE TEMP TABLE standing AS
            SELECT subject_system, subject_identifier, relationship_type, object_system, object_identifier,
              arg_max(owner_name, filing_date) AS owner_name,
              arg_max(issuer_name, filing_date) AS issuer_name,
              list_distinct(list(role_detail) FILTER (WHERE role_detail IS NOT NULL)) AS role_details,
              min(period_of_report) FILTER (WHERE period_ok) AS first_seen,
              max(period_of_report) FILTER (WHERE period_ok) AS last_seen,
              min(filing_date) AS first_filed,
              max(filing_date) AS last_filed,
              min(period_of_report) FILTER (WHERE period_ok AND form IN ('3', '3/A')) AS form3_stated_start,
              CASE WHEN bool_or(form IN ('3', '3/A') AND period_ok) THEN 'stated' ELSE 'observed_span' END AS validity_basis,
              count(DISTINCT evidence_locator) AS observation_count,
              list(DISTINCT evidence_locator ORDER BY evidence_locator) AS evidence_accessions,
              list(DISTINCT asserted_by ORDER BY asserted_by) AS asserted_by_quarters,
              bool_or(self_edge) AS self_edge,
              bool_and(NOT period_ok) AS no_usable_period
            FROM filing_edges2
            GROUP BY ALL
            """
        )
        con.execute(
            """
            CREATE OR REPLACE TEMP TABLE issuers AS
            SELECT object_identifier AS source_identifier,
                   arg_max(issuer_name, last_filed) AS issuer_name,
                   count(*) AS standing_edge_count
            FROM standing
            GROUP BY 1
            ORDER BY 1
            """
        )

        filing_out = output_dir / "rl4_filing_role_edges.parquet"
        standing_out = output_dir / "rl4_standing_role_edges.parquet"
        issuers_out = output_dir / "rl4_issuer_ciks.parquet"

        con.execute(
            f"COPY (SELECT * EXCLUDE (period_ok) FROM filing_edges2) "
            f"TO {_sql_literal(str(filing_out))} (FORMAT parquet, COMPRESSION zstd)"
        )
        con.execute(
            f"COPY standing TO {_sql_literal(str(standing_out))} (FORMAT parquet, COMPRESSION zstd)"
        )
        con.execute(
            f"COPY issuers TO {_sql_literal(str(issuers_out))} (FORMAT parquet, COMPRESSION zstd)"
        )
        counts = {
            "rl4_filing_role_edges": int(con.execute("SELECT count(*) FROM filing_edges2").fetchone()[0]),
            "rl4_standing_role_edges": int(con.execute("SELECT count(*) FROM standing").fetchone()[0]),
            "rl4_issuer_ciks": int(con.execute("SELECT count(*) FROM issuers").fetchone()[0]),
        }
        return counts
    finally:
        con.close()


def run_cli(argv: Sequence[str] | None = None) -> int:
    """CLI entrypoint for ACQ-RL4 SEC Forms 3/4/5 bundle builder."""
    parser = argparse.ArgumentParser(description="Build ACQ-RL4 SEC Forms 3/4/5 standing role edges.")
    parser.add_argument("--extracted-dir", type=Path, required=True, help="Directory with <quarter>/{SUBMISSION,REPORTINGOWNER}.tsv")
    parser.add_argument("--output-dir", type=Path, required=True, help="Destination output directory")
    args = parser.parse_args(argv)
    summary: dict[str, Any] = build_rl4_bundle(args.extracted_dir, args.output_dir)
    print(json.dumps(summary, indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(run_cli())
