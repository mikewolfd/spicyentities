"""LAND-3 E3 section 7 landing-gate builder: IPEDS UnitID reuse candidate city/state history.

Reads P5 raw IPEDS `HDYYYY.zip` archives, verifying every archive's SHA-256 against
`<p5_dir>/receipts.jsonl`, and writes `unitid_locations.parquet` (`unitid`, `year`,
`city`, `state`, `hd_file`) for every UnitID in `ipeds_unitid_reuse_candidates.parquet`.
"""

from __future__ import annotations

import argparse
import csv
import io
import json
import zipfile
from collections.abc import Sequence
from pathlib import Path
from typing import Any

import duckdb

from spicyentities.acquisitions.manifest import read_receipts_jsonl, sha256_bytes


def extract_unitid_locations(
    p5_dir: Path,
    output_parquet: Path,
    *,
    reuse_candidates_parquet: Path | None = None,
) -> dict[str, int]:
    """Extract city/state history across all receipt-verified P5 IPEDS HD zips for reuse candidates."""
    receipts = {rec["path"]: rec for rec in read_receipts_jsonl(p5_dir / "receipts.jsonl")}
    reuse_path = reuse_candidates_parquet or (p5_dir / "tables" / "ipeds_unitid_reuse_candidates.parquet")

    con = duckdb.connect()
    try:
        reuse = {
            str(r[0])
            for r in con.execute(
                f"SELECT unitid FROM read_parquet('{str(reuse_path).replace(chr(39), chr(39) * 2)}')"
            ).fetchall()
        }

        rows: list[tuple[str, int, str, str, str]] = []
        for zip_path in sorted((p5_dir / "raw" / "ipeds_hd").glob("HD[0-9][0-9][0-9][0-9].zip")):
            rel = f"raw/ipeds_hd/{zip_path.name}"
            if rel not in receipts:
                raise ValueError(f"Missing receipt entry for {rel} in {p5_dir / 'receipts.jsonl'}")
            body = zip_path.read_bytes()
            actual_sha = sha256_bytes(body)
            if actual_sha != receipts[rel]["sha256"]:
                raise ValueError(f"{rel} SHA-256 ({actual_sha}) differs from its receipt ({receipts[rel]['sha256']})")
            year = int(zip_path.stem[2:6])
            with zipfile.ZipFile(io.BytesIO(body)) as zf:
                csvs = sorted(n for n in zf.namelist() if n.lower().endswith(".csv"))
                member = next((n for n in csvs if "_rv" in n.lower()), csvs[0])
                raw = zf.read(member).removeprefix(b"\xef\xbb\xbf")
                try:
                    text = raw.decode("utf-8")
                except UnicodeDecodeError:
                    text = raw.decode("latin-1")
            reader = csv.DictReader(io.StringIO(text))
            field_map = {k.strip().upper(): k for k in (reader.fieldnames or [])}
            for rec in reader:
                unitid = rec[field_map["UNITID"]].strip()
                if unitid in reuse:
                    rows.append((
                        unitid,
                        year,
                        rec[field_map["CITY"]].strip(),
                        rec[field_map["STABBR"]].strip(),
                        f"{rel}:{member}",
                    ))

        output_parquet.parent.mkdir(parents=True, exist_ok=True)
        con.execute("CREATE TEMP TABLE t (unitid VARCHAR, year INT, city VARCHAR, state VARCHAR, hd_file VARCHAR)")
        if rows:
            con.executemany("INSERT INTO t VALUES (?, ?, ?, ?, ?)", rows)
        escaped_out = str(output_parquet).replace("'", "''")
        con.execute(f"COPY (SELECT * FROM t ORDER BY unitid, year) TO '{escaped_out}' (FORMAT parquet, COMPRESSION zstd)")
        distinct_row = con.execute("SELECT count(DISTINCT unitid) FROM t").fetchone()
        return {
            "rows": len(rows),
            "unitids": int(distinct_row[0]) if distinct_row else 0,
        }
    finally:
        con.close()


def run_cli(argv: Sequence[str] | None = None) -> int:
    """CLI entrypoint for LAND-3 UnitID location extraction."""
    parser = argparse.ArgumentParser(description="Extract IPEDS UnitID reuse candidate city/state history.")
    parser.add_argument("--p5-dir", type=Path, required=True, help="Path to P5 bundle directory")
    parser.add_argument("--output", type=Path, required=True, help="Output unitid_locations.parquet path")
    parser.add_argument(
        "--reuse-candidates",
        type=Path,
        help="Optional path to ipeds_unitid_reuse_candidates.parquet (defaults to <p5-dir>/tables/...)",
    )
    args = parser.parse_args(argv)
    summary: dict[str, Any] = extract_unitid_locations(
        args.p5_dir,
        args.output,
        reuse_candidates_parquet=args.reuse_candidates,
    )
    print(json.dumps(summary, indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(run_cli())
