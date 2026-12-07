"""P5 schools composite acquisition pipeline: IPEDS HD, College Scorecard, ROR, and Wikidata.

Ports `P5/scripts/wd_fetch.py`, `P5/scripts/receipts.py`, and `P5/scripts/build.py` cleanly
without requiring `pandas` (uses Python stdlib + `pyarrow` + `openpyxl`), with explicit paths
and explicit `User-Agent`. No entity IDs are issued: rows are keyed by `(source_system, source_identifier)`.
"""

from __future__ import annotations

import argparse
import collections
import csv
import io
import json
import re
import time
import zipfile
from collections.abc import Iterable, Mapping, Sequence
from datetime import timedelta
from email.utils import parsedate_to_datetime
from pathlib import Path
from typing import Any

import openpyxl
import pyarrow as pa
import pyarrow.parquet as pq

from spicyentities.acquisitions.manifest import (
    USER_AGENT,
    atomic_write_bytes,
    atomic_write_json,
    read_receipts_jsonl,
    sha256_bytes,
    sha256_file,
    sparql_post_json,
    utc_now_iso,
    write_receipts_jsonl,
)

WD_ENDPOINT = "https://query.wikidata.org/sparql"
WD_ENTITY_PREFIX = "http://www.wikidata.org/entity/"
IPEDS_MISSING_CODES = frozenset({"-2", "-1", ".", "-3", "-9"})

IALIAS_SPLIT_METHOD = (
    "ialias-split@1: split on | ; and runs of 2+ spaces; then on ',' or '/' only when the field has no |;"
)
SUBUNIT_CLASS_METHOD = (
    "wd-subunit-class@2 (keyword rules over P31 en/mul labels, per type label; "
    "precedence school>campus>department>research>other; a type label naming a "
    "building/library/team/chair etc. never counts as school)"
)

_SCHOOL_RE = re.compile(
    r"\b(school|college|faculty|conservatory|seminary|academy|graduate|university|institution|division of an educational)\b",
    re.I,
)
_NONUNIT_RE = re.compile(
    r"building|library|museum|dormitor|team|club|band|hall|house|press|publish|chair|professorship|fellowship",
    re.I,
)
_DEPT_RE = re.compile(r"\b(department|program|degree)\b", re.I)
_RESEARCH_RE = re.compile(r"\b(research|laborator|institute|center|centre|observatory|think tank|herbarium)\b", re.I)

WD_QUERIES: Mapping[str, str] = {
    "q1_ipeds_items": """
SELECT ?item ?ipeds ?ror ?inst ?dissolved ?replaces ?replacedBy ?country WHERE {
  ?item wdt:P1771 ?ipeds .
  OPTIONAL { ?item wdt:P6782 ?ror }
  OPTIONAL { ?item wdt:P31 ?inst }
  OPTIONAL { ?item wdt:P576 ?dissolved }
  OPTIONAL { ?item wdt:P1365 ?replaces }
  OPTIONAL { ?item wdt:P1366 ?replacedBy }
  OPTIONAL { ?item wdt:P17 ?country }
}""",
    "q2_ipeds_parents": """
SELECT ?item ?prop ?parent ?parentIpeds ?parentRor WHERE {
  ?item wdt:P1771 [] .
  VALUES ?prop { wdt:P749 wdt:P361 }
  ?item ?prop ?parent .
  OPTIONAL { ?parent wdt:P1771 ?parentIpeds }
  OPTIONAL { ?parent wdt:P6782 ?parentRor }
}""",
    "q3_subunits": """
SELECT ?sub ?prop ?parent ?parentIpeds ?subIpeds ?subRor ?subInst ?subDissolved WHERE {
  ?parent wdt:P1771 ?parentIpeds .
  { ?sub wdt:P749 ?parent . BIND("P749" AS ?prop) }
  UNION { ?sub wdt:P361 ?parent . BIND("P361" AS ?prop) }
  UNION { ?parent wdt:P355 ?sub . BIND("P355_rev" AS ?prop) }
  UNION { ?parent wdt:P527 ?sub . BIND("P527_rev" AS ?prop) }
  OPTIONAL { ?sub wdt:P1771 ?subIpeds }
  OPTIONAL { ?sub wdt:P6782 ?subRor }
  OPTIONAL { ?sub wdt:P31 ?subInst }
  OPTIONAL { ?sub wdt:P576 ?subDissolved }
}""",
}

WD_LABELS_QUERY = """
SELECT ?item ?kind ?name WHERE {
  VALUES ?item { %s }
  { ?item rdfs:label ?name . BIND("label" AS ?kind) }
  UNION { ?item skos:altLabel ?name . BIND("alias" AS ?kind) }
  UNION { ?item wdt:P1448 ?name . BIND("official_name" AS ?kind) }
  FILTER(LANG(?name) IN ("en", "mul", "en-us"))
}"""


def clean_ipeds_value(value: Any) -> str:
    """Trim an IPEDS field and map IPEDS sentinel missing codes (-1, -2, -3, -9, '.') to ''."""
    if value is None:
        return ""
    text = str(value).strip()
    return "" if text in IPEDS_MISSING_CODES else text


def normalize_opeid8(value: Any) -> str:
    """Normalize an IPEDS/Scorecard OPEID to an 8-digit zero-padded string (or '' if blank/invalid)."""
    cleaned = clean_ipeds_value(value)
    return cleaned.zfill(8) if cleaned.isdigit() else ""


def normalize_ein(value: Any) -> str:
    """Normalize an IPEDS EIN to 9 digits (stripping dashes and restoring dropped leading zeros)."""
    digits = re.sub(r"\D", "", str(value or ""))
    return digits.zfill(9) if 7 <= len(digits) <= 9 else ""


def split_ialias(text: str) -> list[str]:
    """Split an IPEDS `IALIAS` free-text field using `IALIAS_SPLIT_METHOD`."""
    parts = re.split(r"\s*[|;]\s*|\s{2,}", text)
    if len(parts) == 1 and ("," in text or "/" in text):
        parts = re.split(r"\s*[,/]\s*", text)
    return [part.strip() for part in parts if part.strip()]


def classify_ipeds_status(
    act: str,
    newid: str,
    closedat: str,
    deathyr: str,
    year: int,
    *,
    latest_year: int = 2024,
) -> str:
    """Classify an IPEDS institution's lifecycle status from its latest HD row."""
    if act == "C" or clean_ipeds_value(newid):
        return "merged"
    if act in ("D", "M") or clean_ipeds_value(closedat) or clean_ipeds_value(deathyr):
        return "closed"
    if year < latest_year:
        return "absent_from_latest"
    return "active"


def classify_wikidata_subunit(type_labels: Iterable[str]) -> str:
    """Classify a Wikidata sub-unit from its English/multilingual P31 type labels."""
    labels = list(type_labels)
    if any(_SCHOOL_RE.search(lbl) and not _NONUNIT_RE.search(lbl) for lbl in labels):
        return "school_level"
    if any(re.search(r"\bcampus\b", lbl, re.I) for lbl in labels):
        return "campus"
    if any(_DEPT_RE.search(lbl) for lbl in labels):
        return "department"
    if any(_RESEARCH_RE.search(lbl) for lbl in labels):
        return "research_unit"
    return "other"


def fetch_p5_wikidata(output_dir: Path, *, chunk_size: int = 1500, delay_seconds: float = 2.0) -> dict[str, int]:
    """Run the bounded Wikidata SPARQL pulls for P5 schools and write verbatim JSON + receipts."""
    output_dir.mkdir(parents=True, exist_ok=True)
    counts: dict[str, int] = {}
    items: set[str] = set()

    def run_query(name: str, query: str) -> dict[str, Any]:
        fetched_at = utc_now_iso()
        _status, _headers, raw = sparql_post_json(WD_ENDPOINT, query, user_agent=USER_AGENT)
        parsed = json.loads(raw)
        atomic_write_bytes(output_dir / f"{name}.json", raw)
        atomic_write_bytes(output_dir / f"{name}.rq", query.encode("utf-8"))
        n_rows = len(parsed["results"]["bindings"])
        rec = {
            "file": f"{name}.json",
            "url": WD_ENDPOINT,
            "method": "POST",
            "query_file": f"{name}.rq",
            "fetched_at": fetched_at,
            "sha256": sha256_bytes(raw),
            "bytes": len(raw),
            "rows": n_rows,
        }
        with (output_dir / "receipts.jsonl").open("a", encoding="utf-8") as fh:
            fh.write(json.dumps(rec) + "\n")
        counts[name] = n_rows
        return parsed

    for name, query in WD_QUERIES.items():
        res = run_query(name, query)
        for binding in res["results"]["bindings"]:
            for var in ("item", "sub", "parent"):
                if var in binding and binding[var].get("type") == "uri":
                    items.add(binding[var]["value"].rsplit("/", 1)[1])

    sorted_items = sorted(items)
    for idx in range(0, len(sorted_items), chunk_size):
        chunk = " ".join(f"wd:{qid}" for qid in sorted_items[idx : idx + chunk_size])
        run_query(f"q4_labels_{idx // chunk_size:03d}", WD_LABELS_QUERY % chunk)
        if delay_seconds > 0:
            time.sleep(delay_seconds)
    return counts


def _parse_headers_file(path: Path) -> dict[str, str]:
    headers: dict[str, str] = {}
    if path.exists():
        for line in path.read_text(encoding="utf-8", errors="replace").splitlines():
            if ":" in line:
                k, v = line.split(":", 1)
                headers[k.strip().lower()] = v.strip()
    return headers


def _fetched_from_headers(headers: Mapping[str, str]) -> str:
    if "date" not in headers:
        return ""
    age = int(headers.get("age", "0")) if str(headers.get("age", "0")).isdigit() else 0
    return (parsedate_to_datetime(headers["date"]) + timedelta(seconds=age)).isoformat()


def write_p5_receipts(p5_dir: Path) -> int:
    """Write `<p5_dir>/receipts.jsonl` with one SHA-256 capture receipt per retained raw file."""
    raw_dir = p5_dir / "raw"
    wd_receipts_path = raw_dir / "wikidata" / "receipts.jsonl"
    wd_receipts = {r["file"]: r for r in read_receipts_jsonl(wd_receipts_path)} if wd_receipts_path.exists() else {}
    out: list[dict[str, Any]] = []

    for path in sorted(raw_dir.rglob("*")):
        if path.is_dir() or path.suffix in (".headers", ".rq") or path.name in ("receipts.jsonl", "raw_zip.sha256"):
            continue
        rel = path.relative_to(p5_dir).as_posix()
        rec: dict[str, Any] = {"path": rel, "sha256": sha256_file(path), "bytes": path.stat().st_size}
        parent_name = path.parent.name
        if parent_name == "ipeds_hd":
            h = _parse_headers_file(path.with_name(path.name + ".headers"))
            rec.update(
                url=f"https://nces.ed.gov/ipeds/datacenter/data/{path.name}",
                fetched_at=_fetched_from_headers(h),
                upstream_version=f"IPEDS {path.stem} Last-Modified {h.get('last-modified', '')}",
                license="US federal government work (NCES/IPEDS), public domain in the US (17 U.S.C. 105)",
            )
        elif parent_name == "scorecard":
            h = _parse_headers_file(path.with_name(path.name + ".headers"))
            rec.update(
                url=f"https://ed-public-download.scorecard.network/downloads/{path.name}",
                fetched_at=_fetched_from_headers(h),
                upstream_version=f"{path.stem}; etag {h.get('etag', '')}",
                license="US Department of Education College Scorecard, US government work, public domain",
            )
        elif parent_name.startswith("raw_data_") and parent_name.endswith("_members"):
            raw_zip_sha_path = raw_dir / "scorecard" / "raw_zip.sha256"
            parent_sha = raw_zip_sha_path.read_text(encoding="utf-8").split()[0] if raw_zip_sha_path.exists() else ""
            rec.update(
                member=f"Crosswalks/{path.name}" if path.suffix == ".xlsx" else path.name,
                upstream_version=f"College Scorecard crosswalk member; parent sha256={parent_sha}",
                license="US Department of Education College Scorecard, US government work, public domain",
            )
        elif parent_name == "ror":
            h = _parse_headers_file(path.with_name(path.name + ".headers"))
            rec.update(
                url=f"https://zenodo.org/api/records/24378467/files/{path.name}/content",
                doi="10.5281/zenodo.24378467",
                fetched_at=_fetched_from_headers(h),
                upstream_version=f"ROR data dump {path.stem}",
                license="CC0 1.0 (https://creativecommons.org/publicdomain/zero/1.0)",
            )
        elif parent_name == "wikidata" and path.name in wd_receipts:
            wr = wd_receipts[path.name]
            if wr["sha256"] != rec["sha256"]:
                raise ValueError(f"Wikidata receipt SHA-256 mismatch for {path.name}")
            rec.update(
                url="https://query.wikidata.org/sparql (POST)",
                query_file=f"raw/wikidata/{wr['query_file']}",
                fetched_at=wr["fetched_at"],
                upstream_version="WDQS live main graph at fetched_at",
                license="Wikidata structured data CC0 1.0",
            )
        out.append(rec)

    write_receipts_jsonl(p5_dir / "receipts.jsonl", out)
    return len(out)


def _read_ipeds_hd_zip(zip_path: Path) -> tuple[list[dict[str, str]], str]:
    with zipfile.ZipFile(zip_path) as zf:
        csvs = sorted(n for n in zf.namelist() if n.lower().endswith(".csv"))
        member = next((n for n in csvs if "_rv" in n.lower()), csvs[0])
        raw = zf.read(member)
    text: str | None = None
    for enc in ("utf-8-sig", "cp1252", "latin-1"):
        try:
            text = raw.decode(enc)
            break
        except UnicodeDecodeError:
            continue
    assert text is not None
    reader = csv.DictReader(io.StringIO(text))
    rows: list[dict[str, str]] = []
    for line_no, raw_row in enumerate(reader, start=2):
        row = {k.strip().upper(): (v or "").strip() for k, v in raw_row.items() if k is not None}
        row["SRCLINE"] = str(line_no)
        rows.append(row)
    return rows, member


def _write_str_parquet(path: Path, rows: Sequence[Mapping[str, Any]]) -> int:
    if not rows:
        return 0
    keys = list(dict.fromkeys(k for r in rows for k in r))
    normalized = [{k: "" if r.get(k) is None else str(r.get(k)) for k in keys} for r in rows]
    pq.write_table(pa.Table.from_pylist(normalized), path, compression="zstd")
    return len(rows)


def build_p5_bundle(
    p5_dir: Path,
    *,
    output_dir: Path | None = None,
    wd_version: str = "wikidata-sparql-20261204",
    ror_version: str = "ror-v2.16",
    scorecard_version: str = "scorecard-11022026",
    latest_hd_year: int = 2024,
) -> dict[str, int]:
    """Normalize P5 raw captures (IPEDS HD, Scorecard, ROR, Wikidata) into candidate Parquet tables."""
    raw_dir = p5_dir / "raw"
    out_dir = output_dir or (p5_dir / "tables")
    out_dir.mkdir(parents=True, exist_ok=True)
    receipts = {r["path"]: r for r in read_receipts_jsonl(p5_dir / "receipts.jsonl")}

    def prov(path: Path, locator: str = "") -> dict[str, str]:
        rel = path.relative_to(p5_dir).as_posix()
        rec = receipts[rel]
        return {
            "source_file": rec["path"],
            "source_sha256": rec["sha256"],
            "fetched_at": rec.get("fetched_at", ""),
            "source_version": rec.get("upstream_version", ""),
            "locator": locator,
        }

    # --- IPEDS HD ---
    hd_rows: list[dict[str, Any]] = []
    for zp in sorted((raw_dir / "ipeds_hd").glob("HD[0-9][0-9][0-9][0-9].zip")):
        year = int(zp.stem[2:6])
        rows, member = _read_ipeds_hd_zip(zp)
        p = prov(zp)
        for r in rows:
            opeid8 = normalize_opeid8(r.get("OPEID", ""))
            hd_rows.append({
                **r,
                "YEAR": year,
                "SRCFILE": p["source_file"],
                "SRCMEMBER": member,
                "OPEID8": opeid8,
                "OPEID6": opeid8[:6] if opeid8 else "",
                "EIN": normalize_ein(r.get("EIN", "")),
            })

    by_unitid: dict[str, list[dict[str, Any]]] = collections.defaultdict(list)
    for r in hd_rows:
        by_unitid[r["UNITID"]].append(r)

    inst_rows: list[dict[str, Any]] = []
    id_rows: list[dict[str, Any]] = []
    alias_rows: list[dict[str, Any]] = []
    edge_rows: list[dict[str, Any]] = []
    life_rows: list[dict[str, Any]] = []
    reuse_rows: list[dict[str, Any]] = []

    def group_spans(rows: Iterable[dict[str, Any]], key_cols: Sequence[str]) -> list[tuple[tuple[Any, ...], int, int, dict[str, Any]]]:
        grouped: dict[tuple[Any, ...], list[dict[str, Any]]] = collections.defaultdict(list)
        for r in rows:
            grouped[tuple(r.get(c, "") for c in key_cols)].append(r)
        out = []
        for k, grp in sorted(grouped.items()):
            grp_sorted = sorted(grp, key=lambda x: x["YEAR"])
            out.append((k, grp_sorted[0]["YEAR"], grp_sorted[-1]["YEAR"], grp_sorted[-1]))
        return out

    for uid, grp in sorted(by_unitid.items()):
        grp_sorted = sorted(grp, key=lambda x: x["YEAR"])
        first_y, last_y, latest = grp_sorted[0]["YEAR"], grp_sorted[-1]["YEAR"], grp_sorted[-1]
        zp = raw_dir / "ipeds_hd" / Path(latest["SRCFILE"]).name
        inst_rows.append({
            "source_system": "ipeds",
            "source_identifier": uid,
            "record_kind": "institution",
            "display_name": latest.get("INSTNM", ""),
            "status": classify_ipeds_status(
                latest.get("ACT", ""), latest.get("NEWID", ""), latest.get("CLOSEDAT", ""),
                latest.get("DEATHYR", ""), last_y, latest_year=latest_hd_year,
            ),
            "country": "US",
            "state": latest.get("STABBR", ""),
            "city": latest.get("CITY", ""),
            "types": f"sector={latest.get('SECTOR', '')};instcat={clean_ipeds_value(latest.get('INSTCAT', ''))}",
            "website": clean_ipeds_value(latest.get("WEBADDR", "")),
            "first_seen": str(first_y),
            "last_seen": str(last_y),
            "anchor_unitid_asserted": uid,
            "anchor_ror_asserted": "",
            **prov(zp, f"{latest['SRCMEMBER']}:line {latest['SRCLINE']}"),
        })
        id_rows.append({
            "source_system": "ipeds",
            "source_identifier": uid,
            "id_scheme": "ipeds_unitid",
            "id_value": uid,
            "valid_from": str(first_y),
            "valid_to": str(last_y),
            **prov(zp),
        })
        o6 = sorted({r["OPEID6"] for r in grp_sorted if clean_ipeds_value(r["OPEID6"])})
        eins = sorted({r["EIN"] for r in grp_sorted if clean_ipeds_value(r["EIN"])})
        if len(o6) > 1 or len(eins) > 1:
            seen_names: set[str] = set()
            hist = []
            for r in grp_sorted:
                nm = r.get("INSTNM", "")
                if nm not in seen_names:
                    seen_names.add(nm)
                    hist.append(f"{r['YEAR']}:{nm}")
            reuse_rows.append({
                "unitid": uid,
                "opeid6_values": "|".join(o6),
                "ein_values": "|".join(eins),
                "name_history": " > ".join(hist),
                "n_names": len(hist),
                "first": first_y,
                "last": last_y,
            })

    for col, scheme in (("OPEID8", "opeid"), ("OPEID6", "opeid6"), ("EIN", "ein")):
        sub = [r for r in hd_rows if clean_ipeds_value(r.get(col, ""))]
        for (uid, val), first_y, last_y, last_r in group_spans(sub, ("UNITID", col)):
            zp = raw_dir / "ipeds_hd" / Path(last_r["SRCFILE"]).name
            id_rows.append({
                "source_system": "ipeds",
                "source_identifier": uid,
                "id_scheme": scheme,
                "id_value": val,
                "valid_from": str(first_y),
                "valid_to": str(last_y),
                **prov(zp, f"{last_r['SRCMEMBER']}:line {last_r['SRCLINE']}"),
            })

    # Names and IALIAS
    for (uid, nm), first_y, last_y, last_r in group_spans(hd_rows, ("UNITID", "INSTNM")):
        cur = sorted(by_unitid[uid], key=lambda x: x["YEAR"])[-1].get("INSTNM", "")
        kind = "current_name" if nm == cur else ("former_name_case_variant" if nm.lower() == cur.lower() else "former_name")
        zp = raw_dir / "ipeds_hd" / Path(last_r["SRCFILE"]).name
        alias_rows.append({
            "source_system": "ipeds",
            "source_identifier": uid,
            "name": nm,
            "kind": kind,
            "language": "",
            "valid_from": str(first_y),
            "valid_to": str(last_y),
            "split_method": "",
            **prov(zp, f"{last_r['SRCMEMBER']}:line {last_r['SRCLINE']}"),
        })

    for (uid, ialias), first_y, last_y, last_r in group_spans(
        (r for r in hd_rows if clean_ipeds_value(r.get("IALIAS", ""))),
        ("UNITID", "IALIAS"),
    ):
        zp = raw_dir / "ipeds_hd" / Path(last_r["SRCFILE"]).name
        base = {
            "source_system": "ipeds",
            "source_identifier": uid,
            "language": "",
            "valid_from": str(first_y),
            "valid_to": str(last_y),
            **prov(zp, f"{last_r['SRCMEMBER']}:line {last_r['SRCLINE']}"),
        }
        alias_rows.append({**base, "name": ialias, "kind": "ialias_raw", "split_method": ""})
        for tok in split_ialias(ialias):
            alias_rows.append({**base, "name": tok, "kind": "ialias_token", "split_method": IALIAS_SPLIT_METHOD})

    # System edges and lifecycle events
    sys_rows = [r for r in hd_rows if clean_ipeds_value(r.get("F1SYSCOD", ""))]
    for (uid, syscod, sysnam), first_y, last_y, last_r in group_spans(sys_rows, ("UNITID", "F1SYSCOD", "F1SYSNAM")):
        zp = raw_dir / "ipeds_hd" / Path(last_r["SRCFILE"]).name
        edge_rows.append({
            "child_system": "ipeds",
            "child_id": uid,
            "parent_system": "ipeds_system",
            "parent_id": syscod,
            "parent_label": sysnam,
            "relation": "member_of_system",
            "asserted_by": "ipeds:F1SYSCOD",
            "sub_unit_class": "",
            "valid_from": str(first_y),
            "valid_to": str(last_y),
            **prov(zp, f"{last_r['SRCMEMBER']}:line {last_r['SRCLINE']}"),
        })

    for r in hd_rows:
        if (
            clean_ipeds_value(r.get("NEWID", ""))
            or clean_ipeds_value(r.get("CLOSEDAT", ""))
            or clean_ipeds_value(r.get("DEATHYR", ""))
            or r.get("ACT", "") in ("C", "D", "M", "G", "O")
        ):
            act = r.get("ACT", "")
            zp = raw_dir / "ipeds_hd" / Path(r["SRCFILE"]).name
            life_rows.append({
                "source_system": "ipeds",
                "source_identifier": r["UNITID"],
                "event": {
                    "C": "combined",
                    "D": "deleted_out_of_business",
                    "M": "closed_this_year",
                    "G": "combined_child",
                    "O": "out_of_scope",
                }.get(act, "status_" + act),
                "target_system": "ipeds" if clean_ipeds_value(r.get("NEWID", "")) else "",
                "target_id": clean_ipeds_value(r.get("NEWID", "")),
                "date": clean_ipeds_value(r.get("CLOSEDAT", "")),
                "year": str(clean_ipeds_value(r.get("DEATHYR", "")) or r["YEAR"]),
                "detail": f"ACT={act};HD{r['YEAR']}",
                **prov(zp, f"{r['SRCMEMBER']}:line {r['SRCLINE']}"),
            })

    # Optional College Scorecard crosswalks
    sc_pairs: list[dict[str, Any]] = []
    cw_dirs = sorted((raw_dir / "scorecard").glob("raw_data_*_members")) if (raw_dir / "scorecard").is_dir() else []
    for cw_dir in cw_dirs:
        for xp in sorted(cw_dir.glob("CW*.xlsx")):
            yr = xp.stem[2:]
            wb = openpyxl.load_workbook(xp, read_only=True, data_only=True)
            ws = wb["Crosswalk"]
            it = ws.iter_rows(values_only=True)
            headers = [str(c or "").strip() for c in next(it)]
            idx_map = {h: i for i, h in enumerate(headers)}
            for row_no, vals in enumerate(it, start=2):
                get = lambda col: str(vals[idx_map[col]] or "").strip() if col in idx_map and idx_map[col] < len(vals) else ""
                op = get("OPEID").zfill(8)
                primary_u = get("IPEDSMatch")
                for u in [primary_u, *re.split(r"[|,; ]+", get("AddMatch"))]:
                    u = u.strip()
                    if u.isdigit() and clean_ipeds_value(u):
                        sc_pairs.append({
                            "opeid": op, "unitid": u, "cw_year": yr,
                            "match_source": get("Source"), "is_addmatch": u != primary_u,
                            "file": xp.name, "row": row_no, "path": xp,
                        })
            wb.close()

    # Crosswalk judgements
    judgements: list[dict[str, Any]] = []

    def add_judgement(ls: str, lv: str, rs: str, rv: str, method: str, src_sys: str, src_id: str, p: Mapping[str, str], extra: str = "") -> None:
        judgements.append({
            "left_scheme": ls, "left_value": lv, "right_scheme": rs, "right_value": rv,
            "judgement": "positive", "method": method, "evidence_grade": "published-source",
            "asserted_by_system": src_sys, "asserted_by_record": src_id, "detail": extra, **p,
        })

    for row in id_rows:
        if row["source_system"] == "ipeds" and row["id_scheme"] == "opeid":
            add_judgement(
                "opeid", row["id_value"], "ipeds_unitid", row["source_identifier"],
                "upstream-crosswalk@ipeds-hd2002-2024", "ipeds", row["source_identifier"],
                {k: row[k] for k in ("source_file", "source_sha256", "fetched_at", "source_version", "locator")},
                f"years={row['valid_from']}-{row['valid_to']}",
            )

    sc_by_pair: dict[tuple[str, str], list[dict[str, Any]]] = collections.defaultdict(list)
    for sp in sc_pairs:
        sc_by_pair[(sp["opeid"], sp["unitid"])].append(sp)
    for (op, u), grp in sorted(sc_by_pair.items()):
        grp_sorted = sorted(grp, key=lambda x: x["cw_year"])
        last_sp = grp_sorted[-1]
        yrs = sorted({g["cw_year"] for g in grp_sorted})
        add_judgement(
            "opeid", op, "ipeds_unitid", u, f"upstream-crosswalk@{scorecard_version}-CW",
            "scorecard_cw", op, prov(last_sp["path"], f"Crosswalk row {last_sp['row']}"),
            f"cw_years={','.join(yrs)};match_source={'|'.join(sorted({g['match_source'] for g in grp_sorted}))}",
        )

    counts = {
        "institutions": _write_str_parquet(out_dir / "institutions.parquet", inst_rows),
        "identifiers": _write_str_parquet(out_dir / "identifiers.parquet", id_rows),
        "aliases": _write_str_parquet(out_dir / "aliases.parquet", alias_rows),
        "edges": _write_str_parquet(out_dir / "edges.parquet", edge_rows),
        "lifecycle": _write_str_parquet(out_dir / "lifecycle.parquet", life_rows),
        "crosswalk_judgements": _write_str_parquet(out_dir / "crosswalk_judgements.parquet", judgements),
        "ipeds_unitid_reuse_candidates": _write_str_parquet(out_dir / "ipeds_unitid_reuse_candidates.parquet", reuse_rows),
    }
    atomic_write_json(
        out_dir / "methods.json",
        {
            "subunit_class_method": SUBUNIT_CLASS_METHOD,
            "ialias_split_method": IALIAS_SPLIT_METHOD,
            "versions": {"wikidata": wd_version, "ror": ror_version, "scorecard": scorecard_version},
        },
        indent=1,
        sort_keys=True,
    )
    return counts


def run_cli(argv: Sequence[str] | None = None) -> int:
    """CLI entrypoint for P5 schools acquisition pipeline."""
    parser = argparse.ArgumentParser(description="P5 schools (IPEDS, Scorecard, ROR, Wikidata) acquisition pipeline.")
    sub = parser.add_subparsers(dest="command", required=True)

    fw = sub.add_parser("fetch-wikidata", help="Run bounded Wikidata SPARQL pulls for IPEDS items and sub-units")
    fw.add_argument("--output-dir", type=Path, required=True)
    fw.add_argument("--chunk-size", type=int, default=1500)
    fw.add_argument("--delay", type=float, default=2.0)

    rc = sub.add_parser("receipts", help="Write receipts.jsonl for all retained P5 raw files")
    rc.add_argument("--p5-dir", type=Path, required=True)

    bd = sub.add_parser("build", help="Build P5 candidate Parquet tables from raw captures")
    bd.add_argument("--p5-dir", type=Path, required=True)
    bd.add_argument("--output-dir", type=Path, help="Optional output directory (defaults to <p5-dir>/tables)")

    args = parser.parse_args(argv)
    if args.command == "fetch-wikidata":
        res: Any = fetch_p5_wikidata(args.output_dir, chunk_size=args.chunk_size, delay_seconds=args.delay)
    elif args.command == "receipts":
        res = {"receipts": write_p5_receipts(args.p5_dir)}
    else:
        res = build_p5_bundle(args.p5_dir, output_dir=args.output_dir)
    print(json.dumps(res, indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(run_cli())
