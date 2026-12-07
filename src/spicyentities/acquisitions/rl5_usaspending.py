"""ACQ-RL5 acquisition & bundle-builder pipeline: USAspending ultimate-parent edges on SAM UEIs.

Version-controlled port of `ACQ-RL5/scripts/build_rl5_bundle.py`, `fetch_children.py`,
`aggregate_pairs.sql`, and `followup-children/scripts/{derive_children.sql,make_recipient_ids.py,
receipts.py}` (resolving Blind Review F6 so every pinned RL5 bundle build is reproducible from git).

Statutory wall: organization-to-organization parentage only. A sole proprietorship or individual
on either end is excluded and counted, never written to any output file.
"""

from __future__ import annotations

import argparse
import csv
import datetime as dt
import hashlib
import io
import json
import re
import threading
import time
import uuid
import zipfile
from collections import Counter, defaultdict
from collections.abc import Iterable, Mapping, Sequence
from concurrent.futures import ThreadPoolExecutor
from hashlib import sha256
from pathlib import Path
from typing import Any

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq

from spicyentities.acquisitions.manifest import (
    USER_AGENT,
    HashingReader,
    atomic_write_json,
    http_get_bytes,
    read_once_with_receipt,
    relative_posix,
    sha256_bytes,
    utc_now_iso,
)
from spicyentities.names import NAME_RULE, normalize_name

METHOD = "rl5-usaspending-parent@1"
RTYPE = "ultimate_parent"
SYSTEM = "sam"
ASSERT_A = "usaspending:recipient-profile"
ASSERT_B = "usaspending:prime-transaction-parent"
TABLE_A, TABLE_B = "recipient_profile", "prime_transaction"
RECIPIENT_API_BASE = "https://api.usaspending.gov/api/v2/recipient/{}/"

UEI_RE = re.compile(r"^[A-Z0-9]{12}$")
DATE_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")
LOCATOR_RE = re.compile(r"^usaspending:([a-z0-9_]+)@sha256:[0-9a-f]{64}#.+$")
BULK_COLUMNS = ["recipient_uei", "recipient_name", "recipient_parent_uei", "recipient_parent_name", "action_date"]
INDIVIDUAL_TYPES = frozenset({"sole_proprietorship", "individuals"})
GOVERNMENT_TYPE = "government"

CONTRACT_COLUMNS: tuple[str, ...] = (
    "relationship_type", "subject_kind", "subject_system", "subject_identifier",
    "object_kind", "object_system", "object_identifier", "relationship_key",
    "valid_from", "valid_through", "validity_basis", "first_observed_on",
    "last_observed_on", "observation_count", "role_detail", "asserted_by",
    "method_version", "evidence_locator", "assertion_basis", "audience",
    "relationship_id",
)
REVIEW_COLUMNS: tuple[str, ...] = (
    "category", "reason", "entity_kind", "left_source_system", "left_source_identifier",
    "right_source_system", "right_source_identifier", "proposed", "locator", "detail",
    "method_version",
)


def same_name(a: str | None, b: str | None) -> bool:
    """Compare two organization names under the repo's shared `name-normalize@2` rule."""
    na = normalize_name(a)
    return na != "" and na == normalize_name(b)


def rel_key(child: str, parent: str) -> str:
    return f"{SYSTEM}:{child}|{RTYPE}|{SYSTEM}:{parent}"


def rel_id(key: str, asserter: str, valid_from: str) -> str:
    return "rel-" + sha256("\x1f".join((key, asserter, valid_from)).encode("utf-8")).hexdigest()[:16]


def _jdump(obj: Any) -> str:
    return json.dumps(obj, separators=(",", ":"), ensure_ascii=False)


def recipient_id_for_uei(uei: str, level: str = "C") -> str:
    """USAspending's deterministic recipient hash: `UUID(md5(upper('uei-' || UEI))) + '-' + level`."""
    digest = hashlib.md5(("uei-" + uei).upper().encode("utf-8")).hexdigest()  # noqa: S324
    return f"{uuid.UUID(digest)}-{level}"


def classify_recipient_kind(business_types: Iterable[str] | None) -> str | None:
    """Classify a USAspending profile's `business_types` list; None when unprofiled."""
    if business_types is None:
        return None
    types = set(business_types)
    if types & INDIVIDUAL_TYPES:
        return "individual"
    if GOVERNMENT_TYPE in types:
        return "government"
    for cat in ("nonprofit", "higher_education", "category_business"):
        if cat in types:
            return cat.replace("category_", "")
    return "other"


def classify_parent_outcome(
    child_kind: str | None,
    parent_kind: str | None,
    child_name: str | None,
    parent_name: str | None,
) -> str:
    """Apply the RL5 disposition order (statutory wall -> gov-bodies -> same-name hold -> landed)."""
    if child_kind is None:
        return "excluded-child-unprofiled"
    if child_kind == "individual":
        return "excluded-individual-child"
    if parent_kind == "individual":
        return "excluded-individual-parent"
    if child_kind == "government":
        return "route-gov-bodies"
    if same_name(child_name, parent_name):
        return "held-same-name"
    return "landed"


def fetch_recipient_profiles(
    ids_path: Path,
    output_jsonl: Path,
    *,
    workers: int = 6,
    delay_seconds: float = 0.3,
    user_agent: str = USER_AGENT,
) -> dict[str, int]:
    """Resumably fetch USAspending C-level recipient profile JSONL with bounded concurrency."""
    ids = [line.strip() for line in ids_path.read_text(encoding="utf-8").splitlines() if line.strip()]
    done: set[str] = set()
    if output_jsonl.exists():
        for line in output_jsonl.read_text(encoding="utf-8").splitlines():
            if not line.strip():
                continue
            rec = json.loads(line)
            if rec.get("status") in (200, 400, 404):
                done.add(rec["recipient_id"])

    todo = [rid for rid in ids if rid not in done]
    output_jsonl.parent.mkdir(parents=True, exist_ok=True)
    lock = threading.Lock()
    consecutive_fails = [0]
    fetched = [0]

    def work(rid: str) -> None:
        if consecutive_fails[0] >= 20:
            time.sleep(900)
            with lock:
                consecutive_fails[0] = 0
        if delay_seconds > 0:
            time.sleep(delay_seconds)
        url = RECIPIENT_API_BASE.format(rid)
        try:
            status, _hdrs, raw = http_get_bytes(
                url,
                headers={"Accept": "application/json"},
                retries=6,
                user_agent=user_agent,
            )
            body = raw.decode("utf-8", "replace")
        except RuntimeError as exc:
            status, body = -1, str(exc)

        with lock:
            consecutive_fails[0] = consecutive_fails[0] + 1 if status == -1 else 0
            rec = {
                "recipient_id": rid,
                "url": url,
                "status": status,
                "fetched_at": utc_now_iso(),
                "body": body,
            }
            out_fh.write(json.dumps(rec) + "\n")
            fetched[0] += 1
            if fetched[0] % 500 == 0:
                out_fh.flush()

    with output_jsonl.open("a", encoding="utf-8") as out_fh, ThreadPoolExecutor(max_workers=workers) as pool:
        list(pool.map(work, todo))

    return {"total": len(ids), "previously_done": len(done), "fetched_now": fetched[0]}


def aggregate_bulk_pairs(csv_dir: Path, output_parquet: Path) -> int:
    """Aggregate extracted USAspending prime-transaction CSVs into `pairs.parquet`."""
    output_parquet.parent.mkdir(parents=True, exist_ok=True)
    glob_expr = str(csv_dir / "*.csv").replace("'", "''")
    out_expr = str(output_parquet).replace("'", "''")
    con = duckdb.connect()
    try:
        con.execute(
            f"""
            CREATE TEMP TABLE t AS
            SELECT *, regexp_extract(filename, 'All_(Contracts|Assistance)', 1) AS fam
            FROM read_csv('{glob_expr}', all_varchar=true, filename=true)
            """
        )
        con.execute(
            f"""
            COPY (
              SELECT recipient_uei AS child, recipient_parent_uei AS parent, count(*) AS n,
                     min(action_date) AS first_d, max(action_date) AS last_d,
                     arg_max(recipient_name, action_date) AS child_name,
                     arg_max(recipient_parent_name, action_date) AS parent_name,
                     string_agg(DISTINCT fam, ';') AS fams
              FROM t
              WHERE recipient_uei IS NOT NULL AND recipient_parent_uei IS NOT NULL
              GROUP BY 1, 2
            ) TO '{out_expr}' (FORMAT parquet, COMPRESSION zstd)
            """
        )
        row = con.execute(f"SELECT count(*) FROM read_parquet('{out_expr}')").fetchone()
        return int(row[0]) if row else 0
    finally:
        con.close()


def derive_unprofiled_children(profiles_jsonl: Path, pairs_parquet: Path, output_ueis_txt: Path) -> int:
    """Derive non-self grammar-valid transaction child UEIs missing an HTTP-200 profile."""
    prof_expr = str(profiles_jsonl).replace("'", "''")
    pairs_expr = str(pairs_parquet).replace("'", "''")
    con = duckdb.connect()
    try:
        rows = con.execute(
            f"""
            WITH prof AS (
              SELECT DISTINCT json_extract_string(body, '$.uei') AS uei
              FROM read_json('{prof_expr}',
                             columns={{recipient_id:'VARCHAR', url:'VARCHAR', status:'BIGINT',
                                      fetched_at:'VARCHAR', body:'VARCHAR'}},
                             format='newline_delimited')
              WHERE status = 200
            ),
            bpairs AS (
              SELECT * FROM read_parquet('{pairs_expr}')
              WHERE child <> parent
                AND regexp_full_match(child, '[A-Z0-9]{{12}}')
                AND regexp_full_match(parent, '[A-Z0-9]{{12}}')
            )
            SELECT DISTINCT child FROM bpairs
            WHERE child NOT IN (SELECT uei FROM prof WHERE uei IS NOT NULL)
            ORDER BY 1
            """
        ).fetchall()
    finally:
        con.close()

    ueis = [str(r[0]) for r in rows]
    output_ueis_txt.parent.mkdir(parents=True, exist_ok=True)
    output_ueis_txt.write_text("\n".join(ueis) + ("\n" if ueis else ""), encoding="utf-8")
    return len(ueis)


def make_recipient_ids(seed_parquet: Path, ueis_path: Path, output_ids_path: Path) -> dict[str, int]:
    """Verify `recipient_id_for_uei` against every UEI-bearing seed row, then map `ueis_path`."""
    seed_expr = str(seed_parquet).replace("'", "''")
    con = duckdb.connect()
    try:
        rows = con.execute(
            f"SELECT recipient_id, uei, recipient_level FROM read_parquet('{seed_expr}') WHERE uei IS NOT NULL"
        ).fetchall()
    finally:
        con.close()

    mismatches = [r for r in rows if recipient_id_for_uei(str(r[1]), str(r[2])) != str(r[0])]
    if mismatches:
        raise ValueError(f"USAspending recipient_id hash rule mismatch on {len(mismatches)} seed rows: {mismatches[:3]}")

    ueis = [tok for tok in ueis_path.read_text(encoding="utf-8").split() if tok]
    output_ids_path.parent.mkdir(parents=True, exist_ok=True)
    output_ids_path.write_text("".join(recipient_id_for_uei(u) + "\n" for u in ueis), encoding="utf-8")
    return {"seed_rows_verified": len(rows), "ids_written": len(ueis)}


def write_followup_receipts(followup_dir: Path, *, bundles_root: Path | None = None) -> dict[str, Any]:
    """Write `RECEIPTS.json` from an append-only follow-up child profile JSONL journal."""
    base = bundles_root or followup_dir.parent.parent
    ids = [tok for tok in (followup_dir / "child_ids.txt").read_text(encoding="utf-8").split() if tok]
    journal = followup_dir / "raw" / "child_profiles_followup.jsonl"
    raw = journal.read_bytes() if journal.exists() else b""
    raw = raw[: raw.rfind(b"\n") + 1] if b"\n" in raw else b""

    items: dict[str, dict[str, Any]] = {}
    lines = 0
    for line_no, line in enumerate(raw.splitlines(), 1):
        rec = json.loads(line)
        lines = line_no
        items[rec["recipient_id"]] = {
            "recipient_id": rec["recipient_id"],
            "line": line_no,
            "url": rec["url"],
            "status": rec["status"],
            "fetched_at": rec["fetched_at"],
            "body_sha256": sha256_bytes(rec["body"].encode("utf-8")),
        }

    status_counts = Counter(str(v["status"]) for v in items.values())
    times = sorted(v["fetched_at"] for v in items.values())
    receipts_doc: dict[str, Any] = {
        "lane": "ACQ-RL5/followup-children",
        "ticket": "ss-wjng",
        "method_version": METHOD,
        "user_agent": USER_AGENT,
        "inputs": [{
            "path": relative_posix(journal, base),
            "sha256": sha256_bytes(raw),
            "bytes": len(raw),
            "lines": lines,
            "ids_attempted": len(items),
            "ids_listed": len(ids),
            "status_counts_last_line_per_id": dict(sorted(status_counts.items())),
            "url": "https://api.usaspending.gov/api/v2/recipient/<recipient_id>/",
            "fetched_at": f"per line fetched_at, {times[0]} .. {times[-1]}" if times else None,
            "upstream_version": "live API, no version header",
        }],
        "items": [items[i] for i in ids if i in items],
    }
    atomic_write_json(followup_dir / "RECEIPTS.json", receipts_doc, indent=1, sort_keys=False)
    return {"attempted": len(items), "of": len(ids), "status": dict(status_counts), "journal_lines": lines}


def _load_seed(seed: Path, index: Path, *, root: Path) -> tuple[list[tuple[str, str]], list[dict[str, Any]]]:
    idx_body, idx_rec = read_once_with_receipt(index, root=root)
    body, rec = read_once_with_receipt(seed, root=root)
    family = json.loads(idx_body)["families"]["usaspending-recipients"]
    entry = family["tables"][seed.name]
    if entry["sha256"] != f"sha256:{rec['sha256']}" or entry["byteSize"] != rec["bytes"]:
        raise ValueError("The seed parquet does not match the pinned publication index")
    table = pq.read_table(io.BytesIO(body), columns=["recipient_id", "uei", "recipient_level"])
    if table.num_rows != entry["rows"]:
        raise ValueError("Seed row count differs from the publication index")
    rows = table.to_pylist()
    c_level = sorted((r["recipient_id"], r["uei"]) for r in rows if r["recipient_level"] == "C")
    rec.update({
        "family": "usaspending-recipients",
        "generation_prefix": family["prefix"],
        "artifactDigest": family["artifactDigest"],
        "index": idx_rec["path"],
        "index_sha256": idx_rec["sha256"],
        "rows": table.num_rows,
        "c_level_rows": len(c_level),
        "url": f"https://data.spicygov.ai/{family['prefix']}/{seed.name}",
    })
    idx_rec.update({"url": "https://data.spicygov.ai/publication.v2.json"})
    return c_level, [idx_rec, rec]


def _load_extra_ueis(path: Path, *, root: Path) -> tuple[dict[str, str], dict[str, Any]]:
    body, rec = read_once_with_receipt(path, root=root)
    ueis = [x for x in body.decode("utf-8").split() if x]
    if len(set(ueis)) != len(ueis) or not all(UEI_RE.match(u) for u in ueis):
        raise ValueError(f"{path}: extra children repeat or fail the UEI grammar")
    rec.update({"rows": len(ueis)})
    return {recipient_id_for_uei(u): u for u in ueis}, rec


def _load_profiles(
    paths: Sequence[Path],
    ids: set[str],
    *,
    root: Path,
) -> tuple[dict[str, dict[str, Any]], list[dict[str, Any]], Counter[str]]:
    lines_by_id: dict[str, list[dict[str, Any]]] = defaultdict(list)
    receipts: list[dict[str, Any]] = []
    counts: Counter[str] = Counter()
    for path in paths:
        body, rec = read_once_with_receipt(path, root=root)
        status: Counter[str] = Counter()
        stamps: list[str] = []
        for n, line in enumerate(body.splitlines(), 1):
            if not line.strip():
                continue
            r = json.loads(line)
            status[str(r["status"])] += 1
            stamps.append(r["fetched_at"])
            lines_by_id[r["recipient_id"]].append({
                "status": r["status"],
                "body": r["body"],
                "line": n,
                "file_sha": rec["sha256"],
                "file": rec["path"],
                "fetched_at": r["fetched_at"],
            })
        rec.update({
            "lines": sum(status.values()),
            "status_counts": dict(sorted(status.items())),
            "url": "https://api.usaspending.gov/api/v2/recipient/<recipient_id>/",
            "fetched_at": f"per line fetched_at, {min(stamps, default=None)} .. {max(stamps, default=None)}",
        })
        receipts.append(rec)
        counts["jsonl_lines"] += rec["lines"]
    unexpected = set(lines_by_id) - ids
    if unexpected:
        raise ValueError(f"{len(unexpected)} answered recipient_ids are not declared C-level IDs")
    chosen: dict[str, dict[str, Any]] = {}
    for rid in ids:
        answers = lines_by_id.get(rid, [])
        ok = [a for a in answers if a["status"] == 200]
        counts[f"ids_with_{len(ok)}_ok_answers"] += 1
        counts["superseded_lines"] += len(answers) - (1 if answers else 0)
        if len(ok) > 1:
            raise ValueError(f"{rid} has {len(ok)} HTTP-200 answers; expected at most one")
        chosen[rid] = ok[0] if ok else (answers[-1] if answers else {"status": None})
    return chosen, receipts, counts


def _load_bulk_zip(path: Path, *, root: Path) -> tuple[dict[tuple[str, str], list[Any]], dict[str, Any], Counter[str]]:
    body, rec = read_once_with_receipt(path, root=root)
    pairs: dict[tuple[str, str], list[Any]] = {}
    counts: Counter[str] = Counter()
    members: dict[str, dict[str, Any]] = {}
    with zipfile.ZipFile(io.BytesIO(body)) as zf:
        infos = zf.infolist()
        for mi, info in enumerate(infos):
            match = re.match(r"All_(Contracts|Assistance)_", info.filename)
            if match is None:
                raise ValueError(f"Unexpected bulk archive member name: {info.filename}")
            family = match.group(1)
            with zf.open(info) as raw:
                hashing = HashingReader(raw)
                reader = csv.reader(io.TextIOWrapper(io.BufferedReader(hashing, 1 << 20), encoding="utf-8", newline=""))
                if next(reader) != BULK_COLUMNS:
                    raise ValueError(f"{info.filename}: unexpected bulk CSV header")
                rows = 0
                for row_no, (child, child_name, parent, parent_name, day) in enumerate(reader, 1):
                    rows = row_no
                    child, parent = child.strip(), parent.strip()
                    if not child:
                        counts["rows_child_uei_blank"] += 1
                        continue
                    if not parent:
                        counts["rows_parent_uei_blank"] += 1
                        continue
                    if not DATE_RE.match(day):
                        raise ValueError(f"{info.filename} record {row_no}: invalid action_date {day!r}")
                    counts["rows_with_both_ueis"] += 1
                    pos = (mi, row_no)
                    agg = pairs.get((child, parent))
                    if agg is None:
                        pairs[(child, parent)] = [1, day, pos, day, pos, child_name or None, parent_name or None, {family}]
                        continue
                    agg[0] += 1
                    if day < agg[1]:
                        agg[1], agg[2] = day, pos
                    if day >= agg[3]:
                        agg[3], agg[4], agg[5], agg[6] = day, pos, child_name or None, parent_name or None
                    agg[7].add(family)
            counts["rows"] += rows
            counts[f"rows_{family.lower()}"] += rows
            members[info.filename] = {
                "sha256": hashing.hexdigest,
                "bytes": hashing.byte_count,
                "records": rows,
                "zip_date": "%04d-%02d-%02dT%02d:%02d" % info.date_time[:5],
            }
        names = [info.filename for info in infos]
    rec.update({"records": counts["rows"], "members": members})
    return pairs, {"names": names, "receipt": rec}, counts


def build_rl5_bundle(
    *,
    profiles: Sequence[Path],
    bulk_zip: Path,
    seed_parquet: Path,
    publication_index: Path,
    output_dir: Path,
    bundles_root: Path | None = None,
    landed_csv: Path | None = None,
    child_ids_path: Path | None = None,
    extra_ueis_path: Path | None = None,
    provenance_paths: Sequence[Path] = (),
) -> dict[str, Any]:
    """Deterministically build the RL5 ultimate-parent Parquet bundle and `RECEIPTS.json`."""
    root = (bundles_root or output_dir.parent).resolve()
    summary: dict[str, Any] = {"method_version": METHOD, "name_rule": NAME_RULE}
    seed_c, seed_receipts = _load_seed(seed_parquet, publication_index, root=root)
    seed_uei = dict(seed_c)
    ids = set(seed_uei)
    if len(ids) != len(seed_c):
        raise ValueError("Seed C-level recipient_ids repeat")

    child_ids_rec = None
    if child_ids_path is not None:
        body, child_ids_rec = read_once_with_receipt(child_ids_path, root=root)
        listed = [x for x in body.decode("utf-8").splitlines() if x]
        if sorted(listed) != sorted(ids):
            raise ValueError("child_ids file does not equal the seed's C-level id list")
        child_ids_rec["rows"] = len(listed)

    extra_rec = None
    if extra_ueis_path is not None:
        extra, extra_rec = _load_extra_ueis(extra_ueis_path, root=root)
        clash = sorted(rid for rid, u in extra.items() if seed_uei.get(rid, u) != u)
        if clash:
            raise ValueError(f"{len(clash)} extra recipient_ids name a different UEI in the seed")
        seed_uei.update(extra)
        ids |= set(extra)

    chosen, profile_receipts, pc = _load_profiles(profiles, ids, root=root)
    landed_set: set[str] | None = None
    landed_rec = None
    if landed_csv is not None:
        body, landed_rec = read_once_with_receipt(landed_csv, root=root)
        landed_set = {r["uei"] for r in csv.DictReader(io.StringIO(body.decode("utf-8")))}
        landed_rec["rows"] = len(landed_set)

    pairs, bulk, bc = _load_bulk_zip(bulk_zip, root=root)

    # A: recipient profiles
    a_stats: Counter[str] = Counter(seed_c_level_ids=len(seed_c), **pc)
    if extra_rec is not None:
        a_stats["extra_ids"] = len(ids) - len(seed_c)
    prof: dict[str, dict[str, Any]] = {}
    a_claims: list[tuple[str, str]] = []
    for rid in sorted(ids):
        ans = chosen[rid]
        if ans["status"] != 200:
            a_stats["not_found_400" if ans["status"] == 400 else "unanswered"] += 1
            continue
        a_stats["answered_200"] += 1
        body_obj = json.loads(ans["body"])
        if body_obj.get("recipient_id") != rid or body_obj.get("recipient_level") != "C":
            raise ValueError(f"{rid}: response is not the requested C-level profile")
        child, parent = body_obj.get("uei"), body_obj.get("parent_uei")
        if not child:
            a_stats["child_uei_blank"] += 1
            continue
        if child in prof:
            raise ValueError(f"UEI {child} answers two C-level IDs")
        prof[child] = {
            "name": body_obj.get("name"),
            "types": set(body_obj.get("business_types") or []),
            "parent": parent,
            "parent_name": body_obj.get("parent_name"),
            "listed": body_obj.get("parents") or [],
            **ans,
            "rid": rid,
        }
        if not parent:
            a_stats["parent_uei_blank"] += 1
        elif not (UEI_RE.match(child) and UEI_RE.match(parent)):
            a_stats["identifier_fails_uei_grammar"] += 1
        elif parent == child:
            a_stats["self_parent"] += 1
        else:
            a_stats["non_self"] += 1
            a_claims.append((child, parent))

    def kind_of(uei: str) -> str | None:
        p = prof.get(uei)
        return classify_recipient_kind(p["types"]) if p is not None else None

    def a_locator(child: str) -> str:
        p = prof[child]
        return f"usaspending:{TABLE_A}@sha256:{p['file_sha']}#" + _jdump({"line": p["line"], "recipient_id": p["rid"]})

    edges: list[dict[str, Any]] = []
    held: list[dict[str, Any]] = []

    def add_episode(
        child: str, parent: str, asserter: str, start: str, end: str, basis: str, n: int,
        locator: str, child_name: str | None, parent_name: str | None, outcome: str,
    ) -> None:
        key = rel_key(child, parent)
        row = {
            "relationship_type": RTYPE, "subject_kind": "organization", "subject_system": SYSTEM,
            "subject_identifier": child, "object_kind": "organization", "object_system": SYSTEM,
            "object_identifier": parent, "relationship_key": key, "valid_from": start, "valid_through": end,
            "validity_basis": basis, "first_observed_on": start, "last_observed_on": end,
            "observation_count": n, "role_detail": None, "asserted_by": asserter, "method_version": METHOD,
            "evidence_locator": locator, "assertion_basis": "publisher_stated",
            "audience": "internal_evidence_only", "relationship_id": rel_id(key, asserter, start),
        }
        if outcome == "landed":
            edges.append(row)
        elif not outcome.startswith("excluded"):
            held.append({**row, "hold": outcome, "subject_name": child_name, "object_name": parent_name})

    a_out: dict[str, str] = {}
    for child, parent in a_claims:
        p = prof[child]
        out_label = classify_parent_outcome(kind_of(child), kind_of(parent), p["name"], p["parent_name"])
        a_out[child] = out_label
        a_stats[f"non_self:{out_label}"] += 1
        day = p["fetched_at"][:10]
        add_episode(child, parent, ASSERT_A, day, day, "snapshot", 1, a_locator(child), p["name"], p["parent_name"], out_label)
    summary["A_recipient_profile"] = dict(sorted(a_stats.items()))

    # B: prime-transaction parents
    b_stats: Counter[str] = Counter(bc)
    b_stats["distinct_pairs"] = len(pairs)
    member_names = bulk["names"]
    zip_sha = bulk["receipt"]["sha256"]
    by_child: dict[str, list[tuple[str, list[Any]]]] = defaultdict(list)

    def b_locator(child: str, parent: str, agg: list[Any]) -> str:
        return f"usaspending:{TABLE_B}@sha256:{zip_sha}#" + _jdump({
            "recipient_uei": child,
            "recipient_parent_uei": parent,
            "transactions": agg[0],
            "first": {"member": member_names[agg[2][0]], "record": agg[2][1]},
            "last": {"member": member_names[agg[4][0]], "record": agg[4][1]},
            "families": sorted(agg[7]),
        })

    b_out: dict[tuple[str, str], str] = {}
    for (child, parent), agg in sorted(pairs.items()):
        by_child[child].append((parent, agg))
        if child == parent:
            b_stats["self_pairs"] += 1
            continue
        b_stats["non_self_pairs"] += 1
        if not (UEI_RE.match(child) and UEI_RE.match(parent)):
            out_label = "excluded-identifier-fails-uei-grammar"
        else:
            out_label = classify_parent_outcome(kind_of(child), kind_of(parent), agg[5], agg[6])
        b_out[(child, parent)] = out_label
        b_stats[f"non_self:{out_label}"] += 1
        add_episode(child, parent, ASSERT_B, agg[1], agg[3], "observed_span", agg[0], b_locator(child, parent, agg), agg[5], agg[6], out_label)
    summary["B_prime_transaction_parent"] = dict(sorted(b_stats.items()))

    # A vs B source-conflict queue
    q_stats: Counter[str] = Counter()
    queue: list[dict[str, Any]] = []
    for child in sorted(prof):
        p = prof[child]
        parent = p["parent"]
        if not parent or child not in by_child:
            continue
        q_stats["comparable_children"] += 1
        claims = by_child[child]
        latest = max(agg[3] for _, agg in claims)
        latest_parents = sorted(par for par, agg in claims if agg[3] == latest)
        a_self = parent == child
        if parent in latest_parents:
            q_stats["agree"] += 1
            continue
        q_stats["disagree"] += 1
        k = kind_of(child)
        if k == "individual" or any(kind_of(x) == "individual" for x in (parent, *latest_parents)):
            q_stats["disagree:not_queued:individual_endpoint"] += 1
            continue
        if k == "government":
            q_stats["disagree:not_queued:government_child_routed"] += 1
            continue
        a_o = "self" if a_self else a_out[child]
        b_os = {par: ("self" if par == child else b_out[(child, par)]) for par in latest_parents}
        if not (a_o == "landed" or any(o == "landed" for o in b_os.values())):
            q_stats["disagree:not_queued:neither_claim_lands"] += 1
            continue
        q_stats["disagree:queued"] += 1
        b_locs = [b_locator(child, par, agg) for par, agg in claims if par in latest_parents]
        history = "; ".join(
            f"{par}{' (self)' if par == child else ''} {agg[1]}..{agg[3]} x{agg[0]}"
            for par, agg in sorted(claims, key=lambda t: (t[1][1], t[0]))
        )
        queue.append({
            "category": "relationship-source-conflict",
            "reason": "The recipient profile and the prime transactions name different ultimate parents for one "
                      "child UEI; both claims are listed with their locators.",
            "entity_kind": "organization",
            "left_source_system": SYSTEM,
            "left_source_identifier": child,
            "right_source_system": SYSTEM,
            "right_source_identifier": parent,
            "proposed": "unsure",
            "locator": " | ".join([a_locator(child), *b_locs]),
            "detail": (
                f"profile ({p['fetched_at'][:10]}) -> {parent} [{a_o}]; transactions latest {latest} -> "
                + ", ".join(f"{par} [{o}]" for par, o in b_os.items())
                + f"; all transaction parents: {history}"
            ),
            "method_version": METHOD,
        })
    summary["A_vs_B"] = dict(sorted(q_stats.items()))

    # Contract guard pre-checks
    for row in edges + held:
        if not LOCATOR_RE.match(row["evidence_locator"]):
            raise ValueError(f"Invalid RL5 evidence locator shape: {row['evidence_locator'][:80]}")
        if row["valid_from"] > row["valid_through"] or row["observation_count"] < 1:
            raise ValueError(f"Invalid date span or observation count on {row['relationship_id']}")
        if row["subject_identifier"] == row["object_identifier"]:
            raise ValueError(f"Self-loop edge rejected: {row['relationship_id']}")

    # Endpoint identifier claims
    names_b: dict[str, str | None] = {}
    stated_parent_name: dict[str, str] = {}
    for (c, par), agg in sorted(pairs.items()):
        names_b.setdefault(c, agg[5])
        names_b.setdefault(par, agg[6])
    for c, par in a_claims:
        if prof[c]["parent_name"]:
            stated_parent_name.setdefault(par, prof[c]["parent_name"])

    def name_of(u: str) -> tuple[str | None, str]:
        if u in prof:
            return prof[u]["name"], "own recipient profile"
        if u in stated_parent_name:
            return stated_parent_name[u], "parent_name on a child's profile"
        return names_b.get(u), "prime transaction"

    ep: dict[str, dict[str, Any]] = defaultdict(lambda: {"as_child": 0, "as_parent": 0, "asserters": set()})
    for r in edges:
        ep[r["subject_identifier"]]["as_child"] += 1
        ep[r["object_identifier"]]["as_parent"] += 1
        ep[r["subject_identifier"]]["asserters"].add(r["asserted_by"])
        ep[r["object_identifier"]]["asserters"].add(r["asserted_by"])

    endpoints = []
    for u in sorted(ep):
        nm, src = name_of(u)
        endpoints.append({
            "source_system": SYSTEM,
            "source_identifier": u,
            "entity_kind": "organization",
            "proposed": "identifier",
            "name": nm,
            "name_source": src,
            "profile_category": kind_of(u),
            "edges_as_child": ep[u]["as_child"],
            "edges_as_parent": ep[u]["as_parent"],
            "asserters": sorted(ep[u]["asserters"]),
            "in_landed_sam_snapshot": (u in landed_set) if landed_set is not None else None,
        })

    edges.sort(key=lambda r: r["relationship_id"])
    held.sort(key=lambda r: (r["hold"], r["relationship_id"]))
    queue.sort(key=lambda r: (r["left_source_identifier"], r["right_source_identifier"]))
    summary["edges"] = len(edges)
    summary["held"] = len(held)
    summary["queue_rows"] = len(queue)
    summary["endpoints_count"] = len(endpoints)

    date_t, str_t = pa.date32(), pa.string()
    contract_schema = pa.schema([
        (
            c,
            date_t if c in ("valid_from", "valid_through", "first_observed_on", "last_observed_on")
            else pa.int64() if c == "observation_count"
            else str_t,
        )
        for c in CONTRACT_COLUMNS
    ])

    def to_table(rows: Sequence[Mapping[str, Any]], schema: pa.Schema) -> pa.Table:
        date_cols = [f.name for f in schema if f.type == date_t]
        return pa.Table.from_pylist(
            [{**r, **{c: dt.date.fromisoformat(r[c]) for c in date_cols}} for r in rows],
            schema=schema,
        )

    output_dir.mkdir(parents=True, exist_ok=True)
    tables = {
        "rl5_ultimate_parent_edges.parquet": to_table(edges, contract_schema),
        "rl5_held_edges.parquet": to_table(
            held,
            contract_schema.append(pa.field("hold", str_t))
            .append(pa.field("subject_name", str_t))
            .append(pa.field("object_name", str_t)),
        ),
        "rl5_review_queue.parquet": to_table(queue, pa.schema([(c, str_t) for c in REVIEW_COLUMNS])),
        "rl5_endpoint_ueis.parquet": to_table(
            endpoints,
            pa.schema([
                ("source_system", str_t), ("source_identifier", str_t), ("entity_kind", str_t),
                ("proposed", str_t), ("name", str_t), ("name_source", str_t), ("profile_category", str_t),
                ("edges_as_child", pa.int64()), ("edges_as_parent", pa.int64()),
                ("asserters", pa.list_(str_t)), ("in_landed_sam_snapshot", pa.bool_()),
            ]),
        ),
    }
    outputs = []
    for fname, tbl in tables.items():
        path = output_dir / fname
        pq.write_table(tbl, path, compression="zstd", row_group_size=32_768)
        body = path.read_bytes()
        outputs.append({"path": relative_posix(path, root), "sha256": sha256_bytes(body), "bytes": len(body), "rows": tbl.num_rows})

    summary_path = output_dir / "rl5_summary.json"
    atomic_write_json(summary_path, summary, indent=1, sort_keys=True)
    s_body = summary_path.read_bytes()
    outputs.append({"path": relative_posix(summary_path, root), "sha256": sha256_bytes(s_body), "bytes": len(s_body)})

    receipts_doc = {
        "lane": "ACQ-RL5",
        "ticket": "ss-wjng",
        "method_version": METHOD,
        "user_agent": USER_AGENT,
        "builder": "spicyentities.acquisitions.rl5_usaspending",
        "inputs": [
            *seed_receipts,
            *profile_receipts,
            bulk["receipt"],
            *([child_ids_rec] if child_ids_rec else []),
            *([landed_rec] if landed_rec else []),
            *([extra_rec] if extra_rec else []),
        ],
        "provenance": [read_once_with_receipt(p, root=root)[1] for p in provenance_paths],
        "outputs": outputs,
    }
    atomic_write_json(output_dir / "RECEIPTS.json", receipts_doc, indent=1, sort_keys=False)
    return summary


def run_cli(argv: Sequence[str] | None = None) -> int:
    """CLI entrypoint for ACQ-RL5 USAspending acquisition and bundle building."""
    parser = argparse.ArgumentParser(description="ACQ-RL5 USAspending ultimate-parent acquisition pipeline.")
    sub = parser.add_subparsers(dest="command", required=True)

    fp = sub.add_parser("fetch-profiles", help="Resumably fetch USAspending recipient profile JSONL")
    fp.add_argument("--ids", type=Path, required=True)
    fp.add_argument("--output-jsonl", type=Path, required=True)
    fp.add_argument("--workers", type=int, default=6)
    fp.add_argument("--delay", type=float, default=0.3)

    ap = sub.add_parser("aggregate-pairs", help="Aggregate prime-transaction CSVs into pairs.parquet")
    ap.add_argument("--csv-dir", type=Path, required=True)
    ap.add_argument("--output-parquet", type=Path, required=True)

    dc = sub.add_parser("derive-children", help="Derive unprofiled child UEIs from pairs.parquet and profiles JSONL")
    dc.add_argument("--profiles-jsonl", type=Path, required=True)
    dc.add_argument("--pairs-parquet", type=Path, required=True)
    dc.add_argument("--output-ueis", type=Path, required=True)

    mr = sub.add_parser("make-recipient-ids", help="Verify hash rule on seed parquet and map UEIs to recipient_ids")
    mr.add_argument("--seed-parquet", type=Path, required=True)
    mr.add_argument("--ueis", type=Path, required=True)
    mr.add_argument("--output-ids", type=Path, required=True)

    fr = sub.add_parser("followup-receipts", help="Write followup-children RECEIPTS.json from fetch journal")
    fr.add_argument("--followup-dir", type=Path, required=True)
    fr.add_argument("--bundles-root", type=Path)

    bd = sub.add_parser("build", help="Deterministically build RL5 Parquet bundle and RECEIPTS.json")
    bd.add_argument("--profiles", type=Path, action="append", required=True)
    bd.add_argument("--bulk", type=Path, required=True)
    bd.add_argument("--seed", type=Path, required=True)
    bd.add_argument("--index", type=Path, required=True)
    bd.add_argument("--output-dir", type=Path, required=True)
    bd.add_argument("--bundles-root", type=Path)
    bd.add_argument("--landed", type=Path)
    bd.add_argument("--child-ids", type=Path)
    bd.add_argument("--extra-ueis", type=Path)
    bd.add_argument("--provenance", type=Path, action="append", default=[])

    args = parser.parse_args(argv)
    if args.command == "fetch-profiles":
        res: Any = fetch_recipient_profiles(args.ids, args.output_jsonl, workers=args.workers, delay_seconds=args.delay)
    elif args.command == "aggregate-pairs":
        res = {"pairs": aggregate_bulk_pairs(args.csv_dir, args.output_parquet)}
    elif args.command == "derive-children":
        res = {"unprofiled_children": derive_unprofiled_children(args.profiles_jsonl, args.pairs_parquet, args.output_ueis)}
    elif args.command == "make-recipient-ids":
        res = make_recipient_ids(args.seed_parquet, args.ueis, args.output_ids)
    elif args.command == "followup-receipts":
        res = write_followup_receipts(args.followup_dir, bundles_root=args.bundles_root)
    else:
        res = build_rl5_bundle(
            profiles=args.profiles,
            bulk_zip=args.bulk,
            seed_parquet=args.seed,
            publication_index=args.index,
            output_dir=args.output_dir,
            bundles_root=args.bundles_root,
            landed_csv=args.landed,
            child_ids_path=args.child_ids,
            extra_ueis_path=args.extra_ueis,
            provenance_paths=args.provenance,
        )
    print(json.dumps(res, indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(run_cli())
