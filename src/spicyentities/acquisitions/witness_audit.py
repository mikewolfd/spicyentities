"""WIT-S1 / WIT-AUDIT / WIT-R utilities: witness decision hash-chain check, stratified draw, and span replay.

Ports the witness audit scripts (`chain.py`, `draw.py`, `render.py` helpers, and `WIT-R/replay.py`)
with explicit CLI/function path arguments and zero developer-specific paths.
"""

from __future__ import annotations

import argparse
import html
import json
import re
from collections.abc import Collection, Mapping, Sequence
from pathlib import Path
from typing import Any

import duckdb
import pyarrow.parquet as pq

from spicyentities.acquisitions.manifest import atomic_write_json, sha256_bytes

AUDIT_STRATA: tuple[tuple[str, int, str], ...] = (
    ("H1 one witness, several LDA IDs", 3, "wk_lobbyists > 1"),
    ("H2 common name (>=5 LDA IDs share first+last)", 3, "lda_same_name_ids >= 5"),
    ("H3 org mismatch: hearing org is the LDA client, registrant is another firm", 3, "lda_role = 'client'"),
    ("H4 org strings differ; normalizer bridged them", 1, "org_raw_differs"),
    ("H5a time edge: 4-5 years between hearing and filings", 1, "gap between 4 and 5"),
    ("H5b undated hearing (Congress window or corroboration)", 1, "tbound <> 'hearing_date'"),
    ("T typical", 8, "true"),
)


def verify_decision_hash_chain(decisions_parquet: Path) -> dict[str, Any]:
    """Verify `previous_event_id` continuity and canonical JSON `event_id` hashes."""
    escaped = str(decisions_parquet).replace("'", "''")
    con = duckdb.connect()
    try:
        rows = con.execute(
            f"SELECT event_ordinal, event_id, previous_event_id, event_json "
            f"FROM read_parquet('{escaped}') ORDER BY event_ordinal"
        ).fetchall()
    finally:
        con.close()

    chain_breaks = 0
    event_id_mismatches = 0
    prev: str | None = None
    for _ordinal, event_id, prev_event_id, event_json in rows:
        if prev_event_id != prev:
            chain_breaks += 1
        payload = json.loads(event_json)
        payload.pop("event_id", None)
        canonical = json.dumps(payload, sort_keys=True, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
        expected_id = "sha256:" + sha256_bytes(canonical)
        if expected_id != event_id:
            event_id_mismatches += 1
        prev = event_id

    return {
        "rows": len(rows),
        "chain_breaks": chain_breaks,
        "event_id_mismatch": event_id_mismatches,
        "head": rows[-1][1] if rows else None,
    }


def stratified_order_key(seed: int, candidate_id: str) -> str:
    """Engine-independent deterministic ordering hash `sha256(f'{seed}:{candidate_id}')`."""
    return sha256_bytes(f"{seed}:{candidate_id}".encode("utf-8"))


def draw_stratified_audit_picks(
    feature_rows: Sequence[Mapping[str, Any]],
    *,
    seed: int = 20261205,
    prior_candidate_ids: Collection[str] = (),
) -> list[dict[str, Any]]:
    """Deterministically draw stratified witness-audit pairs with disjoint witness keys and lobbyist IDs."""
    prior = set(prior_candidate_ids)

    def matches_stratum(row: Mapping[str, Any], code: str) -> bool:
        if code == "H1":
            return int(row.get("wk_lobbyists") or 0) > 1
        if code == "H2":
            return int(row.get("lda_same_name_ids") or 0) >= 5
        if code == "H3":
            return row.get("lda_role") == "client"
        if code == "H4":
            return bool(row.get("org_raw_differs"))
        if code == "H5a":
            gap = row.get("gap")
            return gap is not None and 4 <= int(gap) <= 5
        if code == "H5b":
            return row.get("tbound") != "hearing_date"
        return not any(matches_stratum(row, hard) for hard in ("H1", "H2", "H3", "H4", "H5a", "H5b"))

    eligible_pool = [
        r for r in feature_rows
        if r["candidate_id"] not in prior and not bool(r.get("in_prior_sample"))
    ]
    taken: set[str] = set()
    used_wk: set[str] = set()
    used_lob: set[str] = set()
    picks: list[dict[str, Any]] = []

    for name, quota, _pred in AUDIT_STRATA:
        code = name.split(" ", 1)[0]
        cands = [r for r in eligible_pool if matches_stratum(r, code)]
        cands.sort(key=lambda r: stratified_order_key(seed, str(r["candidate_id"])))
        got = 0
        for row in cands:
            if got == quota:
                break
            cid = str(row["candidate_id"])
            wk = str(row["witness_key"])
            lob = str(row["external_native_id"])
            if cid in taken or wk in used_wk or lob in used_lob:
                continue
            taken.add(cid)
            used_wk.add(wk)
            used_lob.add(lob)
            got += 1
            picks.append({
                "stratum": name,
                "candidate_id": cid,
                "witness_key": wk,
                "external_native_id": lob,
                "order_hash": stratified_order_key(seed, cid),
                "stratum_eligible": len(cands),
            })
    return picks


def extract_printed_snippet(raw_text: str, source_locator: str, surname: str) -> str | None:
    """Extract a concise raw witness snippet from MODS XML, congress.gov JSON, House XML, or HTML."""
    loc = source_locator or ""
    m = re.match(r"mods:witness\[(\d+)\]", loc)
    if m:
        ws = re.findall(r"<witness>(.*?)</witness>", raw_text, re.S)
        idx = int(m.group(1)) - 1
        if 0 <= idx < len(ws):
            return html.unescape(ws[idx].strip())

    m = re.match(r"congress_gov:witness\[(\d+)\]", loc)
    if m:
        ws = json.loads(raw_text).get("committeeMeeting", {}).get("witnesses") or []
        idx = int(m.group(1)) - 1
        if 0 <= idx < len(ws):
            item = ws[idx]
            return f"{item.get('name')}, {item.get('position')}, {item.get('organization')}"

    if loc.startswith("house_xml"):
        for blk in re.findall(r"<witness\b[^>]*>(.*?)</witness>", raw_text, re.S):
            if re.search(rf"<lastname>\s*{re.escape(surname)}\s*</lastname>", blk, re.I):
                def grab(tag: str) -> str:
                    hit = re.search(rf"<{tag}>(.*?)</{tag}>", blk, re.S)
                    return html.unescape(hit.group(1).strip()) if hit else ""
                full_name = " ".join(p for p in (grab("honorific"), grab("firstname"), grab("middlename"), grab("lastname")) if p)
                return ", ".join(p for p in (full_name, grab("position"), grab("organization")) if p)

    flat = html.unescape(re.sub(r"\s+", " ", re.sub(r"<[^>]+>", " ", raw_text)))
    pos = flat.lower().find(surname.lower())
    if pos < 0:
        return None
    return "…" + flat[max(0, pos - 60) : pos + 140].strip() + "…"


def witness_source_url(witness: Mapping[str, Any]) -> tuple[str | None, str | None]:
    """Derive a human-readable upstream link and label for a CT witness record."""
    source = witness.get("source")
    if source == "senate_page" and witness.get("page_url"):
        return str(witness["page_url"]), "Senate committee page (CT-recorded URL)"
    if source == "mods" and witness.get("package_id"):
        return f"https://www.govinfo.gov/app/details/{witness['package_id']}", "govinfo package page (built from CT package_id)"
    if source == "house_xml" and witness.get("event_id"):
        return (
            f"https://docs.house.gov/Committee/Calendar/ByEvent.aspx?EventID={witness['event_id']}",
            "docs.house.gov event page (built from CT event_id)",
        )
    meeting = witness.get("meeting") or {}
    if source == "congress_gov" and meeting.get("congress_gov_api_url"):
        return str(meeting["congress_gov_api_url"]), "congress.gov API record (CT-recorded URL; needs an API key)"
    return None, None


def replay_read_sheet(
    texts_parquet: Path,
    read_sheet_jsonl: Path,
    *,
    output_dir: Path | None = None,
    context_bytes: int = 700,
) -> dict[str, Any]:
    """Re-slice every witness-claim read-sheet byte span from frozen texts and verify SHA-256."""
    texts = {r["body_sha"]: r for r in pq.read_table(texts_parquet).to_pylist()}
    rows = [
        json.loads(line)
        for line in read_sheet_jsonl.read_text(encoding="utf-8").splitlines()
        if line.strip()
    ]

    results: list[dict[str, Any]] = []
    context_blocks: list[str] = []
    for idx, row in enumerate(rows, 1):
        text_row = texts.get(row["body_sha"])
        rec: dict[str, Any] = {"n": idx, "claim_id": row["claim_id"], "found_text": text_row is not None}
        if text_row is None:
            results.append(rec)
            continue
        encoded = text_row["text"].encode("utf-8")
        rec["text_sha_ok"] = sha256_bytes(encoded) == text_row["text_sha256"] == row["text_sha256"]
        start, end = row["span"]
        sliced = encoded[start:end].decode("utf-8", "replace")
        rec["span_bytes_match"] = sliced == row["evidence"]
        offsets = text_row.get("page_offsets") or []
        ocr_pages = set(text_row.get("ocr_pages") or [])

        def page_for(pos: int) -> int:
            page = 0
            for p_idx, off in enumerate(offsets):
                if off <= pos:
                    page = p_idx
            return page

        char_start = len(encoded[:start].decode("utf-8", "replace"))
        rec["page_byte"] = page_for(start)
        rec["page_char"] = page_for(char_start)
        rec["ocr_byte"] = rec["page_byte"] in ocr_pages or (rec["page_byte"] + 1) in ocr_pages
        rec["ocr_pages"] = sorted(ocr_pages)
        rec["sheet_ocr"] = row.get("on_ocr_page")
        rec["n_pages"] = len(offsets)
        results.append(rec)

        pre = encoded[max(0, start - context_bytes) : start].decode("utf-8", "replace")
        post = encoded[end : end + context_bytes].decode("utf-8", "replace")
        context_blocks.append(
            f"===== #{idx} {row['claim_id']} type={row.get('type')} subject={row.get('subject')!r} "
            f"ocr={row.get('on_ocr_page')}\n"
            f"--- before\n{pre}\n>>>>> SPAN\n{sliced}\n<<<<< END\n{post}\n"
        )

    if output_dir is not None:
        output_dir.mkdir(parents=True, exist_ok=True)
        (output_dir / "context.txt").write_text("\n".join(context_blocks), encoding="utf-8")
        atomic_write_json(output_dir / "replay.json", results, indent=1, sort_keys=False)

    failures = [
        r for r in results
        if not (r.get("found_text") and r.get("text_sha_ok") and r.get("span_bytes_match"))
    ]
    return {"rows": len(results), "replay_failures": len(failures), "results": results}


def run_cli(argv: Sequence[str] | None = None) -> int:
    """CLI entrypoint for witness audit chain verification and read-sheet replay."""
    parser = argparse.ArgumentParser(description="Witness audit hash-chain verifier and read-sheet span replayer.")
    sub = parser.add_subparsers(dest="command", required=True)

    vc = sub.add_parser("verify-chain", help="Verify person_identity_decisions.parquet hash chain")
    vc.add_argument("--decisions-parquet", type=Path, required=True)

    rp = sub.add_parser("replay", help="Replay and verify witness-claims read-sheet spans")
    rp.add_argument("--texts-parquet", type=Path, required=True)
    rp.add_argument("--read-sheet", type=Path, required=True)
    rp.add_argument("--output-dir", type=Path)
    rp.add_argument("--context-bytes", type=int, default=700)

    args = parser.parse_args(argv)
    if args.command == "verify-chain":
        result = verify_decision_hash_chain(args.decisions_parquet)
        print(json.dumps(result, indent=2, sort_keys=True))
        return 0 if result["chain_breaks"] == 0 and result["event_id_mismatch"] == 0 else 1

    res = replay_read_sheet(
        args.texts_parquet,
        args.read_sheet,
        output_dir=args.output_dir,
        context_bytes=args.context_bytes,
    )
    print(json.dumps({"rows": res["rows"], "replay_failures": res["replay_failures"]}, indent=2, sort_keys=True))
    return 0 if res["replay_failures"] == 0 else 1


if __name__ == "__main__":
    raise SystemExit(run_cli())
