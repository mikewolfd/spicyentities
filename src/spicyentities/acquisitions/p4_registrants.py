"""P4 acquisition pipeline: GLEIF LEI records (EDGAR & FDIC), in-stack registrants, and IRS 527 EINs.

Ports all six P4 scripts (`p4_fetch_gleif.py`, `p4_parse_gleif.py`, `p4_build_gleif.py`,
`p4_ein.sql`, `p4_instack.sql`, `p4_combine.sql`) with explicit path arguments, explicit
`User-Agent`, ISO 17442 mod-97 LEI checksum validation, and the EIN non-merge-key guard note.
"""

from __future__ import annotations

import argparse
import collections
import csv
import json
import re
import time
import urllib.parse
from collections.abc import Mapping, Sequence
from datetime import datetime
from pathlib import Path
from typing import Any

import duckdb

from spicyentities.acquisitions.manifest import (
    USER_AGENT,
    atomic_write_bytes,
    http_get_bytes,
    read_receipts_jsonl,
    sha256_bytes,
    utc_now_iso,
)

GLEIF_API_URL = "https://api.gleif.org/api/v1/lei-records"
GLEIF_FLAT_COLUMNS: tuple[str, ...] = (
    "lei",
    "legal_name",
    "registered_at",
    "registered_as_raw",
    "registered_as_kind",
    "registered_as_norm",
    "category",
    "legal_form",
    "entity_status",
    "registration_status",
    "jurisdiction",
    "associated_lei",
    "associated_name",
    "successor_lei",
    "managing_lou",
    "last_update",
    "validated_at",
    "validated_as",
    "golden_copy_publish_date",
    "page_file",
    "page_sha256",
    "page_url",
)


def _sql_literal(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def lei_checksum_valid(lei: str) -> bool:
    """Validate ISO 17442 LEI syntax (18 alnum + 2 digits) and mod-97 == 1 check digits."""
    if not re.fullmatch(r"[A-Z0-9]{18}[0-9]{2}", lei):
        return False
    expanded = "".join(str(int(ch, 36)) for ch in lei)
    return int(expanded) % 97 == 1


def classify_gleif_registered_as(raw_value: str | None, registered_at: str | None) -> tuple[str, str]:
    """Classify a GLEIF `registeredAs` string under its Registration Authority."""
    text = (raw_value or "").strip()
    if re.fullmatch(r"S\d{9}", text):
        return "sec_series", text
    if registered_at == "RA000665" and re.fullmatch(r"\d{1,10}", text):
        return "cik", text.zfill(10)
    if registered_at == "RA000744" and re.fullmatch(r"\d{1,7}", text):
        return "fdic_cert", str(int(text))
    if re.fullmatch(r"805-\d{10}", text):
        return "sec_private_fund_id", text
    return "unparsed", ""


def gleif_record_flags(
    row: Mapping[str, str],
    *,
    dup_ids: Mapping[str, Sequence[str]],
    lei_counts: Mapping[str, int],
) -> str:
    """Compute semicolon-delimited quality/adjudication flags for one flattened GLEIF row."""
    flags: list[str] = []
    if not lei_checksum_valid(row["lei"]):
        flags.append("lei_checksum_fail")
    if lei_counts.get(row["lei"], 0) > 1:
        flags.append("lei_repeated")
    if row["registered_as_kind"] == "sec_series":
        flags.append("sec_series_not_filer_entity")
    if row["registered_as_kind"] == "unparsed":
        flags.append("registered_as_unparsed")
    if row.get("subset", "").endswith("fdic") and row["registered_as_kind"] == "sec_series":
        flags.append("sec_series_under_fdic_authority")
    if row["registered_as_kind"] == "cik" and len(row["registered_as_raw"].strip()) != 10:
        flags.append("cik_unpadded_in_source")
    if row["registered_as_norm"] in dup_ids:
        flags.append(f"registered_as_shared_by_{len(dup_ids[row['registered_as_norm']])}_leis")
    if row["registration_status"] != "ISSUED":
        flags.append("lei_registration_" + row["registration_status"].lower())
    if row["entity_status"] != "ACTIVE":
        flags.append("entity_status_" + (row["entity_status"].lower() or "null"))
    if row.get("validated_as") and row["validated_as"] != row["registered_as_raw"]:
        flags.append("validated_as_disagrees")
    if row.get("category") == "SOLE_PROPRIETOR":
        flags.append("sole_proprietor_natural_person")
    if row["registered_as_kind"] == "sec_private_fund_id":
        flags.append("sec_private_fund_id_not_cik")
    return ";".join(flags)


def fetch_gleif_ra(
    ra_code: str,
    output_dir: Path,
    *,
    page_size: int = 200,
    delay_seconds: float = 0.3,
    user_agent: str = USER_AGENT,
) -> dict[str, Any]:
    """Fetch every GLEIF LEI record registered at `ra_code` via cursor pagination."""
    output_dir.mkdir(parents=True, exist_ok=False)
    url: str | None = (
        f"{GLEIF_API_URL}?"
        + urllib.parse.urlencode({
            "filter[entity.registeredAt]": ra_code,
            "page[size]": str(page_size),
            "page[cursor]": "*",
        })
    )
    pages = 0
    total: int | None = None
    seen = 0
    receipts_path = output_dir / "receipts.jsonl"

    with receipts_path.open("w", encoding="utf-8") as rec_handle:
        while url:
            status, _headers, body = http_get_bytes(
                url,
                headers={"Accept": "application/vnd.api+json"},
                retries=5,
                user_agent=user_agent,
            )
            if status != 200:
                raise RuntimeError(f"GLEIF API returned HTTP {status} for {url}")
            pages += 1
            page_name = f"page-{pages:04d}.json"
            atomic_write_bytes(output_dir / page_name, body)
            payload = json.loads(body)
            meta = payload.get("meta", {})
            total = meta.get("pagination", {}).get("total", total)
            records = payload.get("data", [])
            seen += len(records)
            receipt = {
                "file": page_name,
                "url": url,
                "fetched_at": utc_now_iso(),
                "sha256": sha256_bytes(body),
                "bytes": len(body),
                "golden_copy_publish_date": meta.get("goldenCopy", {}).get("publishDate"),
                "records": len(records),
            }
            rec_handle.write(json.dumps(receipt) + "\n")
            next_url = payload.get("links", {}).get("next")
            url = next_url if next_url and records else None
            if url and delay_seconds > 0:
                time.sleep(delay_seconds)

    return {"ra": ra_code, "pages": pages, "records": seen, "total": total}


def parse_gleif_pages(raw_dir: Path, output_csv: Path) -> int:
    """Flatten raw GLEIF API pages in `raw_dir` to a CSV with page-level provenance."""
    receipts = {rec["file"]: rec for rec in read_receipts_jsonl(raw_dir / "receipts.jsonl")}
    output_csv.parent.mkdir(parents=True, exist_ok=True)
    count = 0
    with output_csv.open("w", newline="", encoding="utf-8") as fh:
        writer = csv.writer(fh)
        writer.writerow(GLEIF_FLAT_COLUMNS)
        for page_path in sorted(raw_dir.glob("page-*.json")):
            rec = receipts[page_path.name]
            payload = json.loads(page_path.read_text(encoding="utf-8"))
            for item in payload.get("data", []):
                attrs = item["attributes"]
                entity = attrs["entity"]
                reg = attrs["registration"]
                raw_reg_as = entity.get("registeredAs") or ""
                reg_at = (entity.get("registeredAt") or {}).get("id")
                kind, norm = classify_gleif_registered_as(raw_reg_as, reg_at)
                writer.writerow([
                    attrs["lei"],
                    entity["legalName"]["name"],
                    reg_at,
                    raw_reg_as,
                    kind,
                    norm,
                    entity.get("category"),
                    (entity.get("legalForm") or {}).get("id"),
                    entity.get("status"),
                    reg.get("status"),
                    entity.get("jurisdiction"),
                    (entity.get("associatedEntity") or {}).get("lei"),
                    (entity.get("associatedEntity") or {}).get("name"),
                    (entity.get("successorEntity") or {}).get("lei"),
                    reg.get("managingLou"),
                    reg.get("lastUpdateDate"),
                    (reg.get("validatedAt") or {}).get("id"),
                    reg.get("validatedAs"),
                    rec.get("golden_copy_publish_date"),
                    page_path.name,
                    rec["sha256"],
                    rec["url"],
                ])
                count += 1
    return count


def build_gleif_candidates(
    edgar_csv: Path,
    fdic_csv: Path,
    output_dir: Path,
    created_at: str,
) -> dict[str, Any]:
    """Build GLEIF candidate identifier and crosswalk-judgement CSVs from flattened EDGAR & FDIC CSVs."""
    created_iso = datetime.fromisoformat(created_at).isoformat()
    with edgar_csv.open(newline="", encoding="utf-8") as fh:
        edgar_rows = [dict(r, subset="RA000665-edgar") for r in csv.DictReader(fh)]
    with fdic_csv.open(newline="", encoding="utf-8") as fh:
        fdic_rows = [dict(r, subset="RA000744-fdic") for r in csv.DictReader(fh)]
    rows = edgar_rows + fdic_rows
    if not rows:
        raise ValueError("No GLEIF rows present in EDGAR or FDIC CSV inputs")

    by_id: dict[str, list[str]] = collections.defaultdict(list)
    for row in rows:
        if row["registered_as_kind"] in ("cik", "sec_series"):
            by_id[row["registered_as_norm"]].append(row["lei"])
    dup_ids = {k: v for k, v in by_id.items() if len(v) > 1}
    lei_counts = collections.Counter(row["lei"] for row in rows)

    id_cols = [
        "entity_kind", "source_system", "source_identifier", "source_identifier_raw", "name",
        "attributes", "flags", "source_table", "locator", "provenance_url", "provenance_sha256",
        "provenance_version",
    ]
    j_cols = [
        "judgement_id", "entity_kind", "left_source_system", "left_source_identifier",
        "right_source_system", "right_source_identifier", "judgement", "evidence_grade",
        "method_version", "actor", "created_at", "retracted_at", "rationale", "audience",
        "flags", "provenance_url", "provenance_sha256", "provenance_version",
    ]
    system_map = {"cik": "sec", "sec_series": "sec_series"}
    method = "gleif-edgar@" + rows[0]["golden_copy_publish_date"][:10]
    seen_id: set[tuple[str, str]] = set()
    output_dir.mkdir(parents=True, exist_ok=True)

    with (
        (output_dir / "gleif_entity_identifiers.csv").open("w", newline="", encoding="utf-8") as fi,
        (output_dir / "gleif_crosswalk_judgements.csv").open("w", newline="", encoding="utf-8") as fj,
    ):
        wi, wj = csv.writer(fi), csv.writer(fj)
        wi.writerow(id_cols)
        wj.writerow(j_cols)
        for row in rows:
            fl = gleif_record_flags(row, dup_ids=dup_ids, lei_counts=lei_counts)
            prov = [row["page_url"], row["page_sha256"], "gleif-golden-copy@" + row["golden_copy_publish_date"]]
            loc = f"{row['subset']}/{row['page_file']}:lei={row['lei']}"
            attrs = {
                k: row[k]
                for k in (
                    "registered_at", "registered_as_raw", "registered_as_kind", "category",
                    "legal_form", "entity_status", "registration_status", "jurisdiction",
                    "associated_lei", "successor_lei", "managing_lou", "last_update",
                    "validated_at", "validated_as",
                )
                if row.get(k)
            }
            wi.writerow([
                "organization", "lei", row["lei"], row["lei"], row["legal_name"],
                json.dumps(attrs), fl, "gleif lei-records " + row["subset"], loc, *prov,
            ])
            if row["registered_as_kind"] not in system_map:
                continue
            sysname = system_map[row["registered_as_kind"]]
            if (sysname, row["registered_as_norm"]) not in seen_id:
                seen_id.add((sysname, row["registered_as_norm"]))
                wi.writerow([
                    "organization", sysname, row["registered_as_norm"], row["registered_as_raw"],
                    row["legal_name"], json.dumps({"asserted_by_lei": by_id[row["registered_as_norm"]]}),
                    fl, "gleif lei-records " + row["subset"] + " registeredAs", loc, *prov,
                ])
            (ls, li), (rs, ri) = sorted((("lei", row["lei"]), (sysname, row["registered_as_norm"])))
            key = "|".join(("organization", ls, li, rs, ri, created_iso))
            wj.writerow([
                f"jdg-{sha256_bytes(key.encode('utf-8'))[:16]}",
                "organization", ls, li, rs, ri, "positive", "E2", method,
                "agent:spicyentities-phase2-P4 (proposal for reconciler review)",
                created_iso, "",
                f"GLEIF LEI record {row['lei']} ({row['legal_name']}) states registeredAt "
                f"{row['registered_at']} registeredAs {row['registered_as_raw']}; {loc}",
                "internal_evidence_only", fl, *prov,
            ])

    kinds = collections.Counter((r["subset"], r["registered_as_kind"]) for r in rows)
    return {
        "records": len(rows),
        "kinds": {"/".join(k): v for k, v in kinds.items()},
        "shared_registered_as": len(dup_ids),
        "leis_in_shared": sum(len(v) for v in dup_ids.values()),
        "lei_checksum_fail": sum(not lei_checksum_valid(r["lei"]) for r in rows),
        "lei_repeated": sum(1 for v in lei_counts.values() if v > 1),
        "method": method,
    }


def build_irs527_ein_table(raw_stack_dir: Path, output_dir: Path) -> dict[str, int]:
    """Extract IRS 527 EIN attributes (explicitly marked `ein_never_merge_key`) via DuckDB."""
    output_dir.mkdir(parents=True, exist_ok=True)
    receipts_path = raw_stack_dir / "receipts.jsonl"
    form_path = raw_stack_dir / "irs527_form8871.parquet"
    out_parquet = output_dir / "ein_entity_identifiers_irs527.parquet"
    out_clusters = output_dir / "shared_ein_clusters_irs527.csv"

    con = duckdb.connect()
    try:
        con.execute(
            f"CREATE TEMP TABLE rc AS SELECT * FROM read_json_auto({_sql_literal(str(receipts_path))}) "
            "WHERE file = 'irs527_form8871.parquet'"
        )
        con.execute(
            f"""
            CREATE TEMP TABLE f AS
            SELECT ein, trim(organization_name) AS name,
                   upper(regexp_replace(trim(organization_name), '\\s+', ' ', 'g')) AS nname,
                   form_id_number, insert_datetime_raw, mailing_address_state AS st
            FROM read_parquet({_sql_literal(str(form_path))})
            """
        )
        con.execute(
            """
            CREATE TEMP TABLE e AS
            SELECT 'organization' AS entity_kind, 'ein' AS source_system, ein AS source_identifier,
                   ein AS source_identifier_raw, arg_max(name, insert_datetime_raw) AS name,
                   json_object('form8871_filings', count(*), 'distinct_names', count(DISTINCT nname),
                               'names', list(DISTINCT nname)[1:6]) AS attributes,
                   concat_ws(';', 'ein_never_merge_key',
                             CASE WHEN count(DISTINCT nname) > 1 THEN 'shared_ein_multiple_names' END) AS flags,
                   'spicy-regs irs527_form8871 (supplementary, outside the three named anchors)' AS source_table,
                   'irs527_form8871.parquet:ein=' || ein AS locator,
                   (SELECT url FROM rc) AS provenance_url,
                   (SELECT sha256 FROM rc) AS provenance_sha256,
                   (SELECT generation_prefix FROM rc) AS provenance_version,
                   'EIN is a crosswalk attribute, never a merge key (NON_MERGE_KEY_SYSTEMS).' AS note
            FROM f GROUP BY ein
            """
        )
        con.execute(f"COPY e TO {_sql_literal(str(out_parquet))} (FORMAT parquet, COMPRESSION zstd)")
        con.execute(
            f"COPY (SELECT source_identifier AS ein, attributes FROM e WHERE flags LIKE '%shared%' "
            f"ORDER BY (attributes->>'distinct_names')::INT DESC, ein) "
            f"TO {_sql_literal(str(out_clusters))} (HEADER)"
        )
        row = con.execute(
            "SELECT count(*), count(*) FILTER (WHERE flags LIKE '%shared%') FROM e"
        ).fetchone()
        return {"eins": int(row[0]), "shared_clusters": int(row[1])} if row else {"eins": 0, "shared_clusters": 0}
    finally:
        con.close()


def build_instack_identifiers(raw_stack_dir: Path, output_dir: Path) -> dict[str, int]:
    """Extract SAM, FEC committee, LDA registrant, and LDA client identifier candidates via DuckDB."""
    output_dir.mkdir(parents=True, exist_ok=True)
    receipts_path = raw_stack_dir / "receipts.jsonl"
    out_parquet = output_dir / "instack_entity_identifiers.parquet"

    con = duckdb.connect()
    try:
        con.execute(f"CREATE TEMP TABLE rc AS SELECT * FROM read_json_auto({_sql_literal(str(receipts_path))})")
        con.execute(
            "CREATE TEMP MACRO prov(f) AS ("
            "SELECT struct_pack(url := url, sha256 := sha256, generation := generation_prefix, fetched_at := fetched_at) "
            "FROM rc WHERE file = f)"
        )
        con.execute(
            f"""
            CREATE TEMP TABLE sam AS
            SELECT 'organization' AS entity_kind, 'sam' AS source_system, uei AS source_identifier,
                   uei AS source_identifier_raw,
                   arg_min(trim(legal_business_name), coalesce(entity_eft_indicator, '')) AS name,
                   json_object('registrations', count(*), 'distinct_names', count(DISTINCT trim(legal_business_name)),
                               'cage_codes', list(DISTINCT cage_code) FILTER (WHERE cage_code IS NOT NULL),
                               'dba_names', list(DISTINCT trim(dba_name)) FILTER (WHERE dba_name IS NOT NULL AND trim(dba_name) <> ''),
                               'state', any_value(state), 'ein', NULL) AS attributes,
                   concat_ws(';', CASE WHEN count(*) > 1 THEN 'multi_eft_registrations' END,
                                  CASE WHEN bool_or(legal_business_name IS NULL OR trim(legal_business_name) = '') THEN 'blank_name' END,
                                  CASE WHEN count(DISTINCT trim(legal_business_name)) > 1 THEN 'names_differ_across_eft' END) AS flags,
                   'spicy-regs sam_entities' AS source_table, 'sam_entities.parquet:uei=' || uei AS locator
            FROM read_parquet({_sql_literal(str(raw_stack_dir / 'sam_entities.parquet'))}) GROUP BY uei
            """
        )
        con.execute(
            f"""
            CREATE TEMP TABLE fec AS
            WITH h AS (
              SELECT committee_id, arg_max(connected_organization_name, cycle) AS conn,
                     max(cycle) AS last_cycle, count(DISTINCT connected_organization_name) AS n_conn
              FROM read_parquet({_sql_literal(str(raw_stack_dir / 'fec_committee_history.parquet'))}) GROUP BY 1
            )
            SELECT 'organization' AS entity_kind, 'fec_committee' AS source_system, c.committee_id AS source_identifier,
                   c.committee_id AS source_identifier_raw, trim(c.name) AS name,
                   json_object('committee_type', c.committee_type, 'designation', c.designation, 'state', c.state,
                               'organization_type_full', c.organization_type_full, 'candidate_ids', c.candidate_ids,
                               'connected_organization_name_latest', h.conn, 'connected_org_names_over_history', h.n_conn,
                               'last_file_date', c.last_file_date) AS attributes,
                   concat_ws(';', CASE WHEN c.name IS NULL OR trim(c.name) = '' THEN 'blank_name' END,
                                  CASE WHEN h.committee_id IS NULL THEN 'absent_from_committee_history' END) AS flags,
                   'spicy-regs fec_committees (+fec_committee_history connected org)' AS source_table,
                   'fec_committees.parquet:committee_id=' || c.committee_id AS locator
            FROM read_parquet({_sql_literal(str(raw_stack_dir / 'fec_committees.parquet'))}) c
            LEFT JOIN h USING (committee_id)
            """
        )
        con.execute(
            f"""
            CREATE TEMP TABLE ldar AS
            WITH dup AS (
              SELECT house_registrant_id
              FROM read_parquet({_sql_literal(str(raw_stack_dir / 'lobbying_registrants.parquet'))})
              WHERE house_registrant_id IS NOT NULL GROUP BY 1 HAVING count(*) > 1
            )
            SELECT 'organization' AS entity_kind, 'lda_registrant' AS source_system, registrant_id AS source_identifier,
                   registrant_id AS source_identifier_raw, trim(name) AS name,
                   json_object('house_registrant_id', r.house_registrant_id, 'state', state,
                               'country', country, 'dt_updated', dt_updated) AS attributes,
                   CASE WHEN dup.house_registrant_id IS NOT NULL THEN 'house_registrant_id_shared_across_registrants' ELSE '' END AS flags,
                   'spicy-regs lobbying_registrants' AS source_table,
                   'lobbying_registrants.parquet:registrant_id=' || registrant_id AS locator
            FROM read_parquet({_sql_literal(str(raw_stack_dir / 'lobbying_registrants.parquet'))}) r
            LEFT JOIN dup USING (house_registrant_id)
            """
        )
        con.execute(
            f"""
            CREATE TEMP TABLE ldac AS
            SELECT 'organization' AS entity_kind, 'lda_client' AS source_system, client_id AS source_identifier,
                   client_id AS source_identifier_raw, trim(name) AS name,
                   json_object('registrant_id', registrant_id, 'registrant_client_number', registrant_client_number,
                               'state', state, 'country', country) AS attributes,
                   'client_id_is_per_registrant_pair' AS flags,
                   'spicy-regs lobbying_clients' AS source_table,
                   'lobbying_clients.parquet:client_id=' || client_id AS locator
            FROM read_parquet({_sql_literal(str(raw_stack_dir / 'lobbying_clients.parquet'))})
            """
        )
        con.execute(
            """
            CREATE TEMP TABLE instack AS
            SELECT *, prov('sam_entities.parquet') AS provenance FROM sam
            UNION ALL SELECT *, prov('fec_committees.parquet') FROM fec
            UNION ALL SELECT *, prov('lobbying_registrants.parquet') FROM ldar
            UNION ALL SELECT *, prov('lobbying_clients.parquet') FROM ldac
            """
        )
        con.execute(f"COPY instack TO {_sql_literal(str(out_parquet))} (FORMAT parquet, COMPRESSION zstd)")
        rows = con.execute("SELECT source_system, count(*) FROM instack GROUP BY 1 ORDER BY 1").fetchall()
        return {str(sysname): int(cnt) for sysname, cnt in rows}
    finally:
        con.close()


def combine_p4_candidates(gleif_dir: Path, instack_dir: Path, output_dir: Path) -> dict[str, int]:
    """Combine GLEIF, in-stack registrant, and IRS 527 EIN candidate tables into final P4 Parquet files."""
    output_dir.mkdir(parents=True, exist_ok=True)
    con = duckdb.connect()
    try:
        con.execute(
            f"CREATE TEMP TABLE gi AS SELECT * FROM read_csv({_sql_literal(str(gleif_dir / 'gleif_entity_identifiers.csv'))}, all_varchar=true)"
        )
        con.execute(
            f"CREATE TEMP TABLE gj AS SELECT * FROM read_csv({_sql_literal(str(gleif_dir / 'gleif_crosswalk_judgements.csv'))}, all_varchar=true)"
        )
        con.execute(
            f"""
            CREATE TEMP TABLE ins AS
            SELECT entity_kind, source_system, source_identifier, source_identifier_raw, name,
                   attributes::VARCHAR AS attributes, flags, source_table, locator,
                   provenance.url AS provenance_url, provenance.sha256 AS provenance_sha256,
                   'spicy-regs ' || provenance.generation AS provenance_version
            FROM read_parquet({_sql_literal(str(instack_dir / 'instack_entity_identifiers.parquet'))})
            """
        )
        con.execute(
            f"""
            CREATE TEMP TABLE ein AS
            SELECT entity_kind, source_system, source_identifier, source_identifier_raw, name,
                   attributes::VARCHAR AS attributes, flags, source_table, locator,
                   provenance_url, provenance_sha256, 'spicy-regs ' || provenance_version AS provenance_version
            FROM read_parquet({_sql_literal(str(instack_dir / 'ein_entity_identifiers_irs527.parquet'))})
            """
        )
        con.execute("CREATE TEMP TABLE allids AS SELECT * FROM gi UNION ALL SELECT * FROM ins UNION ALL SELECT * FROM ein")
        con.execute("ALTER TABLE allids ADD COLUMN identifier_note VARCHAR")
        con.execute(
            """
            UPDATE allids SET identifier_note = CASE source_system
              WHEN 'ein' THEN 'EIN: crosswalk attribute, never a merge key (shared by sponsors and their committees).'
              WHEN 'sec_series' THEN 'SEC series id (S + 9 digits): a fund series, not the EDGAR filer entity.'
              WHEN 'lei' THEN 'LEI (ISO 17442): Legal Entity Identifier.'
              WHEN 'sec' THEN 'SEC CIK, 10-digit zero-padded.'
              ELSE NULL END
            """
        )
        con.execute(
            f"COPY (SELECT * FROM allids ORDER BY source_system, source_identifier) "
            f"TO {_sql_literal(str(output_dir / 'entity_identifiers_candidates.parquet'))} (FORMAT parquet, COMPRESSION zstd)"
        )
        con.execute(
            f"COPY (SELECT * FROM gj) "
            f"TO {_sql_literal(str(output_dir / 'crosswalk_judgement_candidates.parquet'))} (FORMAT parquet, COMPRESSION zstd)"
        )
        id_count = con.execute("SELECT count(*) FROM allids").fetchone()
        j_count = con.execute("SELECT count(*) FROM gj").fetchone()
        return {
            "entity_identifiers_candidates": int(id_count[0]) if id_count else 0,
            "crosswalk_judgement_candidates": int(j_count[0]) if j_count else 0,
        }
    finally:
        con.close()


def run_cli(argv: Sequence[str] | None = None) -> int:
    """CLI entrypoint for P4 GLEIF, in-stack registrant, and IRS 527 EIN builders."""
    parser = argparse.ArgumentParser(description="P4 registrants, GLEIF LEI, and IRS 527 EIN acquisition pipeline.")
    sub = parser.add_subparsers(dest="command", required=True)

    fg = sub.add_parser("fetch-gleif", help="Fetch GLEIF LEI pages for one Registration Authority")
    fg.add_argument("--ra-code", required=True, help="GLEIF RA code (e.g. RA000665, RA000744)")
    fg.add_argument("--output-dir", type=Path, required=True, help="Fresh directory for raw GLEIF pages")
    fg.add_argument("--delay", type=float, default=0.3, help="Seconds between API pages")

    pg = sub.add_parser("parse-gleif", help="Flatten raw GLEIF pages into CSV")
    pg.add_argument("--raw-dir", type=Path, required=True)
    pg.add_argument("--output-csv", type=Path, required=True)

    bg = sub.add_parser("build-gleif", help="Build GLEIF identifier and judgement candidate CSVs")
    bg.add_argument("--edgar-csv", type=Path, required=True)
    bg.add_argument("--fdic-csv", type=Path, required=True)
    bg.add_argument("--output-dir", type=Path, required=True)
    bg.add_argument("--created-at", required=True, help="ISO-8601 timestamp for deterministic judgement IDs")

    be = sub.add_parser("build-ein", help="Build IRS 527 EIN attribute table")
    be.add_argument("--raw-stack-dir", type=Path, required=True)
    be.add_argument("--output-dir", type=Path, required=True)

    bi = sub.add_parser("build-instack", help="Build SAM/FEC/LDA in-stack identifier table")
    bi.add_argument("--raw-stack-dir", type=Path, required=True)
    bi.add_argument("--output-dir", type=Path, required=True)

    cb = sub.add_parser("combine", help="Combine GLEIF, in-stack, and EIN tables into P4 Parquet outputs")
    cb.add_argument("--gleif-dir", type=Path, required=True)
    cb.add_argument("--instack-dir", type=Path, required=True)
    cb.add_argument("--output-dir", type=Path, required=True)

    args = parser.parse_args(argv)
    if args.command == "fetch-gleif":
        res = fetch_gleif_ra(args.ra_code, args.output_dir, delay_seconds=args.delay)
    elif args.command == "parse-gleif":
        res = {"rows": parse_gleif_pages(args.raw_dir, args.output_csv)}
    elif args.command == "build-gleif":
        res = build_gleif_candidates(args.edgar_csv, args.fdic_csv, args.output_dir, args.created_at)
    elif args.command == "build-ein":
        res = build_irs527_ein_table(args.raw_stack_dir, args.output_dir)
    elif args.command == "build-instack":
        res = build_instack_identifiers(args.raw_stack_dir, args.output_dir)
    else:
        res = combine_p4_candidates(args.gleif_dir, args.instack_dir, args.output_dir)
    print(json.dumps(res, indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(run_cli())
