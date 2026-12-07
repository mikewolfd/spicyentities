"""P3 acquisition bundle builder: Wikidata SPARQL pulls and member/judge crosswalk tables.

Reads verbatim SPARQL-JSON captures and sibling `.receipt.json` files from `pullA` (members
carrying P1157) and `pullB` (federal judges carrying P12000), separating ambiguous, deprecated,
or grammar-misfit claims into `*_held.parquet` and `anomalies.parquet` without guessing.
"""

from __future__ import annotations

import argparse
import collections
import json
import re
import time
from collections.abc import Iterator, Mapping, Sequence
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq

from spicyentities.acquisitions.manifest import (
    USER_AGENT,
    atomic_write_bytes,
    atomic_write_json,
    sha256_bytes,
    sparql_post_json,
    utc_now_iso,
)

WIKIDATA_ENDPOINTS: Mapping[str, str] = {
    "wdqs": "https://query.wikidata.org/sparql",
    "qlever": "https://qlever.dev/api/wikidata",
}

# Wikidata property -> (source_system, grammar_label, regex_pattern)
WIKIDATA_SYSTEMS: Mapping[str, tuple[str, str, str]] = {
    "P1157": ("bioguide", "refspec:bioguide-id", r"^[A-Z][0-9]{6}$"),
    "P1839": ("fec_candidate", "refspec:fec-candidate-id", r"^[HSP][0-9][A-Z0-9]{2}[0-9]{5}$"),
    "P12644": ("govtrack", "inferred", r"^[0-9]+$"),
    "P2686": ("opensecrets", "inferred", r"^N[0-9]{8}$"),
    "P2390": ("ballotpedia", "inferred", r"^\S(.*\S)?$"),
    "P12000": ("fjc", r"inferred(wikidata P1793 ^\d+$)", r"^[0-9]+$"),
}
QID_SYSTEM: tuple[str, str, str] = ("wikidata", "inferred", r"^Q[0-9]+$")
IN_ENUM = frozenset({"bioguide", "fjc", "fec_candidate"})
RANKS: Mapping[str, str] = {
    "http://wikiba.se/ontology#NormalRank": "normal",
    "http://wikiba.se/ontology#PreferredRank": "preferred",
    "http://wikiba.se/ontology#DeprecatedRank": "deprecated",
}


def grammar_ok(system_tuple: tuple[str, str, str], value: str) -> bool:
    """True when `value` matches the system tuple's full regex grammar."""
    return re.fullmatch(system_tuple[2].strip("^$"), value) is not None


def ordered_pair(left: tuple[str, str], right: tuple[str, str]) -> tuple[tuple[str, str], tuple[str, str]]:
    """Canonical judgement pair ordering: `(left, right)` with `left <= right`."""
    return (left, right) if left <= right else (right, left)


def run_sparql_query(endpoint_name: str, query_path: Path, output_json: Path) -> dict[str, Any]:
    """Execute one SPARQL query, saving the verbatim JSON body and a `.receipt.json`."""
    if endpoint_name not in WIKIDATA_ENDPOINTS:
        raise ValueError(f"Unknown SPARQL endpoint {endpoint_name!r}; expected one of {sorted(WIKIDATA_ENDPOINTS)}")
    endpoint = WIKIDATA_ENDPOINTS[endpoint_name]
    query_text = query_path.read_text(encoding="utf-8")
    t0 = time.monotonic()
    status, headers, body = sparql_post_json(endpoint, query_text, user_agent=USER_AGENT)
    elapsed = round(time.monotonic() - t0, 2)
    parsed = json.loads(body)  # verify valid JSON before writing
    atomic_write_bytes(output_json, body)

    receipt = {
        "url": endpoint,
        "method": "POST",
        "endpoint": endpoint_name,
        "query_file": query_path.name,
        "query": query_text,
        "query_sha256": sha256_bytes(query_text.encode("utf-8")),
        "fetched_at": utc_now_iso(),
        "http_status": status,
        "elapsed_s": elapsed,
        "sha256": sha256_bytes(body),
        "bytes": len(body),
        "user_agent": USER_AGENT,
        "upstream_version": "live endpoint; see response headers / dump date note",
        "response_headers": {
            k: v
            for k, v in headers.items()
            if k in ("date", "x-served-by", "server", "x-first-solution-millis", "last-modified")
        },
        "license": "CC0 1.0 (Wikidata structured data)",
        "rows": len(parsed.get("results", {}).get("bindings", [])),
    }
    atomic_write_json(Path(f"{output_json}.receipt.json"), receipt, indent=1, sort_keys=False)
    return receipt


def _load_pull(raw_dir: Path, pull: str) -> Iterator[tuple[str, dict[str, Any]]]:
    pull_dir = raw_dir / pull
    if not pull_dir.is_dir():
        return
    for json_path in sorted(pull_dir.glob("*.json")):
        if json_path.name.endswith(".receipt.json") or "novalue" in json_path.name:
            continue
        receipt = json.loads(Path(f"{json_path}.receipt.json").read_text(encoding="utf-8"))
        match = re.search(r"ps:(P\d+)", receipt["query"])
        if match is None:
            raise ValueError(f"Could not extract Wikidata property from query in {json_path}.receipt.json")
        prop = match.group(1)
        payload = json.loads(json_path.read_text(encoding="utf-8"))
        for binding in payload.get("results", {}).get("bindings", []):
            statement = binding["st"]["value"].rsplit("/", 1)[1]
            yield prop, {
                "qid": binding["item"]["value"].rsplit("/", 1)[1],
                "statement": statement,
                "value": binding["value"]["value"],
                "rank": RANKS[binding["rank"]["value"]],
                "label_en": binding.get("label_en", {}).get("value"),
                "source_file": f"raw/{pull}/{json_path.name}",
                "source_url": receipt["url"],
                "query_sha256": receipt["query_sha256"],
                "file_sha256": receipt["sha256"],
                "fetched_at": receipt["fetched_at"],
            }


def _collect_pull(raw_dir: Path, pull: str) -> dict[str, list[dict[str, Any]]]:
    by_prop: dict[str, list[dict[str, Any]]] = collections.defaultdict(list)
    seen: set[str] = set()
    for prop, row in _load_pull(raw_dir, pull):
        if row["statement"] in seen:
            raise ValueError(f"Duplicate Wikidata statement across batches: {row['statement']}")
        seen.add(row["statement"])
        by_prop[prop].append(row)
    return by_prop


def build_p3_bundle(raw_dir: Path, output_dir: Path) -> dict[str, Any]:
    """Build P3 candidate tables (`bundle/*.parquet` and `stats.json`) from raw SPARQL captures."""
    output_dir.mkdir(parents=True, exist_ok=True)
    pull_a = _collect_pull(raw_dir, "pullA")
    pull_b = _collect_pull(raw_dir, "pullB")

    labels = {
        r["qid"]: r["label_en"]
        for rows in (pull_a.get("P1157", []), pull_b.get("P12000", []))
        for r in rows
        if r.get("label_en")
    }
    for rows in (*pull_a.values(), *pull_b.values()):
        for row in rows:
            row["label_en"] = row["label_en"] or labels.get(row["qid"])

    all_fetched = [r["fetched_at"] for rows in (*pull_a.values(), *pull_b.values()) for r in rows]
    retrieved = min(all_fetched)[:10] if all_fetched else "1970-01-01"
    method = f"wikidata@{retrieved}"
    stats: dict[str, Any] = {"method_version": method}

    anomalies: list[dict[str, Any]] = []
    ids: list[dict[str, Any]] = []
    ids_held: list[dict[str, Any]] = []
    jdg: list[dict[str, Any]] = []
    jdg_held: list[dict[str, Any]] = []

    def prov(row: Mapping[str, Any], locator_prop: str) -> dict[str, Any]:
        return {
            "source_locator": f"wikidata:{row['qid']}#{locator_prop}/{row['statement']}",
            "source_file": row["source_file"],
            "source_url": row["source_url"],
            "query_sha256": row["query_sha256"],
            "file_sha256": row["file_sha256"],
            "fetched_at": row["fetched_at"],
            "wikidata_rank": row["rank"],
        }

    def ident_row(
        system_tuple: tuple[str, str, str],
        value: str,
        hub: str | None,
        row: Mapping[str, Any],
        prop: str,
        *,
        primary: bool = False,
    ) -> dict[str, Any]:
        sysname, gname, pat = system_tuple
        return {
            "entity_kind": "person",
            "source_system": sysname,
            "source_identifier": value,
            "wikidata_property": prop,
            "is_primary": primary,
            "in_current_enum": sysname in IN_ENUM,
            "grammar": gname,
            "grammar_pattern": pat,
            "grammar_ok": grammar_ok(system_tuple, value),
            "hub_bioguide": hub,
            "qid": row["qid"],
            "label_en": row.get("label_en"),
            **prov(row, prop),
        }

    def jrow(
        left: tuple[str, str],
        right: tuple[str, str],
        row: Mapping[str, Any],
        prop: str,
        rationale: str,
        hold: str | None = None,
    ) -> dict[str, Any]:
        (ls, li), (rs, ri) = ordered_pair(left, right)
        return {
            "entity_kind": "person",
            "left_source_system": ls,
            "left_source_identifier": li,
            "right_source_system": rs,
            "right_source_identifier": ri,
            "judgement": "positive",
            "evidence_grade_label": "published-source",
            "evidence_grade_proposed": "E3",
            "method_version": method,
            "actor": "worker:P3-acquire",
            "audience": "publishable",
            "wikidata_property": prop,
            "qid": row["qid"],
            "rationale": rationale,
            "hold_reason": hold,
            **prov(row, prop),
        }

    def hub_index(rows: Sequence[Mapping[str, Any]], label: str) -> tuple[dict[str, list[Mapping[str, Any]]], dict[str, set[str]]]:
        by_qid: dict[str, list[Mapping[str, Any]]] = collections.defaultdict(list)
        by_bg: dict[str, set[str]] = collections.defaultdict(set)
        for row in rows:
            if not grammar_ok(WIKIDATA_SYSTEMS["P1157"], row["value"]):
                anomalies.append({
                    "kind": "grammar_misfit",
                    "pull": label,
                    "property": "P1157",
                    "qid": row["qid"],
                    "value_verbatim": row["value"],
                    "detail": f"rank={row['rank']} label={row['label_en']!r}",
                })
            if row["rank"] == "deprecated":
                anomalies.append({
                    "kind": "deprecated_claim",
                    "pull": label,
                    "property": "P1157",
                    "qid": row["qid"],
                    "value_verbatim": row["value"],
                    "detail": f"label={row['label_en']!r}",
                })
                continue
            by_qid[row["qid"]].append(row)
            by_bg[row["value"]].add(row["qid"])
        return by_qid, by_bg

    # Pull A: Congress members (P1157 hub)
    p1157_rows = pull_a.get("P1157", [])
    a_qid, a_bg = hub_index(p1157_rows, "A")
    dup_bg = {bg: sorted(qs) for bg, qs in a_bg.items() if len(qs) > 1}
    multi_qid = {q: sorted(r["value"] for r in rs) for q, rs in a_qid.items() if len(rs) > 1}
    for bg, qs in sorted(dup_bg.items()):
        anomalies.append({
            "kind": "duplicate_claim_bioguide_multi_qid",
            "pull": "A",
            "property": "P1157",
            "qid": ",".join(qs),
            "value_verbatim": bg,
            "detail": f"{len(qs)} items claim this bioguide",
        })
    for q, bgs in sorted(multi_qid.items()):
        anomalies.append({
            "kind": "qid_multi_bioguide",
            "pull": "A",
            "property": "P1157",
            "qid": q,
            "value_verbatim": ",".join(bgs),
            "detail": "one item carries several bioguide ids",
        })

    def hold_reason_for(qid: str, bioguide: str) -> str | None:
        reasons: list[str] = []
        if qid in multi_qid:
            reasons.append(f"item {qid} carries {len(multi_qid[qid])} bioguide ids {multi_qid[qid]}")
        if bioguide in dup_bg:
            reasons.append(f"bioguide {bioguide} claimed by {len(dup_bg[bioguide])} items {dup_bg[bioguide]}")
        if not grammar_ok(WIKIDATA_SYSTEMS["P1157"], bioguide):
            reasons.append(f"bioguide value {bioguide!r} fails ^[A-Z][0-9]{{6}}$")
        return "; ".join(reasons) or None

    for qid, rows in a_qid.items():
        for row in rows:
            bg = row["value"]
            hold = hold_reason_for(qid, bg)
            target_ids = ids_held if hold else ids
            target_jdg = jdg_held if hold else jdg
            target_ids.append(ident_row(WIKIDATA_SYSTEMS["P1157"], bg, bg, row, "P1157", primary=True) | {"hold_reason": hold})
            target_ids.append(ident_row(QID_SYSTEM, qid, bg, row, "P1157") | {"hold_reason": hold})
            target_jdg.append(jrow(
                ("bioguide", bg),
                ("wikidata", qid),
                row,
                "P1157",
                f"Wikidata {qid} ({row['label_en']}) states P1157 US Congress Bio ID = {bg} "
                f"[statement {row['statement']}, rank {row['rank']}]",
                hold,
            ))

    stats["A"] = {
        "P1157_statements": len(p1157_rows),
        "P1157_items": len({r["qid"] for r in p1157_rows}),
        "P1157_distinct_values": len({r["value"] for r in p1157_rows}),
        "bioguide_claimed_by_multiple_qids": len(dup_bg),
        "qids_with_multiple_bioguides": len(multi_qid),
    }

    for prop in ("P1839", "P12644", "P2686", "P2390"):
        sys_tuple = WIKIDATA_SYSTEMS[prop]
        rows = pull_a.get(prop, [])
        owners: dict[str, set[str]] = collections.defaultdict(set)
        for row in rows:
            owners[row["value"]].add(row["qid"])
        shared = {val: sorted(qs) for val, qs in owners.items() if len(qs) > 1}
        for val, qs in sorted(shared.items()):
            anomalies.append({
                "kind": f"duplicate_claim_{sys_tuple[0]}_multi_qid",
                "pull": "A",
                "property": prop,
                "qid": ",".join(qs),
                "value_verbatim": val,
                "detail": f"{len(qs)} member items claim this {sys_tuple[0]} id",
            })
        n_bad = 0
        for row in rows:
            val, qid = row["value"], row["qid"]
            if not grammar_ok(sys_tuple, val):
                n_bad += 1
                anomalies.append({
                    "kind": "grammar_misfit",
                    "pull": "A",
                    "property": prop,
                    "qid": qid,
                    "value_verbatim": val,
                    "detail": f"fails {sys_tuple[2]} rank={row['rank']} label={row['label_en']!r}",
                })
            hubs = [h["value"] for h in a_qid.get(qid, [])]
            reasons = []
            if row["rank"] == "deprecated":
                reasons.append("statement is deprecated-rank on Wikidata")
            if len(hubs) != 1:
                reasons.append(f"item has {len(hubs)} non-deprecated bioguide ids {hubs}")
            if val in shared:
                reasons.append(f"{sys_tuple[0]} {val} claimed by {len(shared[val])} items {shared[val]}")
            if not grammar_ok(sys_tuple, val):
                reasons.append(f"value fails {sys_tuple[2]}")
            hub = hubs[0] if len(hubs) == 1 else None
            if hub and (hr := hold_reason_for(qid, hub)):
                reasons.append(hr)
            hold = "; ".join(reasons) or None
            (ids_held if hold else ids).append(ident_row(sys_tuple, val, hub, row, prop) | {"hold_reason": hold})
            if hub:
                (jdg_held if hold else jdg).append(jrow(
                    ("bioguide", hub),
                    (sys_tuple[0], val),
                    row,
                    prop,
                    f"Wikidata {qid} carries P1157={hub} and {prop}={val} "
                    f"[statement {row['statement']}, rank {row['rank']}]",
                    hold,
                ))
        stats["A"][prop] = {
            "system": sys_tuple[0],
            "statements": len(rows),
            "items": len({r["qid"] for r in rows}),
            "distinct_values": len(owners),
            "values_shared_by_multiple_items": len(shared),
            "grammar_misfits": n_bad,
            "deprecated": sum(r["rank"] == "deprecated" for r in rows),
        }

    # Pull B: federal judges (P12000) and judge-legislators
    fjc_rows = pull_b.get("P12000", [])
    fjc_by_qid: dict[str, list[Mapping[str, Any]]] = collections.defaultdict(list)
    fjc_owners: dict[str, set[str]] = collections.defaultdict(set)
    for row in fjc_rows:
        if not grammar_ok(WIKIDATA_SYSTEMS["P12000"], row["value"]):
            anomalies.append({
                "kind": "grammar_misfit",
                "pull": "B",
                "property": "P12000",
                "qid": row["qid"],
                "value_verbatim": row["value"],
                "detail": f"rank={row['rank']} label={row['label_en']!r}",
            })
        if row["rank"] == "deprecated":
            anomalies.append({
                "kind": "deprecated_claim",
                "pull": "B",
                "property": "P12000",
                "qid": row["qid"],
                "value_verbatim": row["value"],
                "detail": f"label={row['label_en']!r}",
            })
            continue
        fjc_by_qid[row["qid"]].append(row)
        fjc_owners[row["value"]].add(row["qid"])

    fjc_shared = {v: sorted(qs) for v, qs in fjc_owners.items() if len(qs) > 1}
    fjc_multi = {q: sorted(x["value"] for x in rs) for q, rs in fjc_by_qid.items() if len(rs) > 1}
    b_qid, _b_bg = hub_index(pull_b.get("P1157", []), "B")
    label_of = {r["qid"]: r["label_en"] for r in fjc_rows}
    judge_leg = 0

    for qid, rows in fjc_by_qid.items():
        for row in rows:
            val = row["value"]
            reasons = []
            if val in fjc_shared:
                reasons.append(f"fjc {val} claimed by {len(fjc_shared[val])} items {fjc_shared[val]}")
            if qid in fjc_multi:
                reasons.append(f"item {qid} carries several FJC nids {fjc_multi[qid]}")
            hold = "; ".join(reasons) or None
            hub_vals = [h["value"] for h in b_qid.get(qid, [])]
            hub1 = hub_vals[0] if len(hub_vals) == 1 else None
            (ids_held if hold else ids).append(ident_row(WIKIDATA_SYSTEMS["P12000"], val, hub1, row, "P12000") | {"hold_reason": hold})
            (ids_held if hold else ids).append(ident_row(QID_SYSTEM, qid, hub1, row, "P12000") | {"hold_reason": hold})
            (jdg_held if hold else jdg).append(jrow(
                ("fjc", val),
                ("wikidata", qid),
                row,
                "P12000",
                f"Wikidata {qid} ({row['label_en']}) states P12000 FJC numeric ID = {val} "
                f"[statement {row['statement']}, rank {row['rank']}]",
                hold,
            ))
            for h_row in b_qid.get(qid, []):
                judge_leg += 1
                hreasons = list(reasons)
                if len(hub_vals) != 1:
                    hreasons.append(f"item has {len(hub_vals)} bioguide ids {hub_vals}")
                if h_row["value"] in dup_bg:
                    hreasons.append(f"bioguide {h_row['value']} claimed by {dup_bg[h_row['value']]}")
                if not grammar_ok(WIKIDATA_SYSTEMS["P1157"], h_row["value"]):
                    hreasons.append(f"bioguide value {h_row['value']!r} fails grammar")
                hh = "; ".join(hreasons) or None
                (jdg_held if hh else jdg).append(
                    jrow(
                        ("bioguide", h_row["value"]),
                        ("fjc", val),
                        row,
                        "P12000+P1157",
                        f"Wikidata {qid} ({label_of.get(qid)}) carries both P1157={h_row['value']} "
                        f"[{h_row['statement']}] and P12000={val} [{row['statement']}]",
                        hh,
                    )
                    | {"pair_kind": "judge_legislator"}
                )

    stats["B"] = {
        "P12000_statements": len(fjc_rows),
        "P12000_items": len({r["qid"] for r in fjc_rows}),
        "P12000_distinct_values": len({r["value"] for r in fjc_rows}),
        "fjc_shared_by_multiple_items": len(fjc_shared),
        "items_with_multiple_fjc": len(fjc_multi),
        "judge_legislator_pairs": judge_leg,
    }

    def dedupe(rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
        seen: set[tuple[Any, Any, Any]] = set()
        out: list[dict[str, Any]] = []
        for row in rows:
            key = (row["source_system"], row["source_identifier"], row["hub_bioguide"])
            if key not in seen:
                seen.add(key)
                out.append(row)
        return out

    ids = dedupe(ids)
    ids_held = dedupe(ids_held)

    def write_table(name: str, rows: list[dict[str, Any]]) -> int:
        if rows:
            keys = list(dict.fromkeys(k for r in rows for k in r))
            pq.write_table(
                pa.Table.from_pylist([{k: r.get(k) for k in keys} for r in rows]),
                output_dir / f"{name}.parquet",
                compression="zstd",
            )
        return len(rows)

    stats["rows"] = {
        name: write_table(name, rows)
        for name, rows in (
            ("entity_identifiers", ids),
            ("entity_identifiers_held", ids_held),
            ("crosswalk_judgements", jdg),
            ("crosswalk_judgements_held", jdg_held),
            ("anomalies", anomalies),
        )
    }
    stats["anomaly_kinds"] = dict(collections.Counter(a["kind"] for a in anomalies))
    atomic_write_json(output_dir / "stats.json", stats, indent=1, sort_keys=False)
    return stats


def run_cli(argv: Sequence[str] | None = None) -> int:
    """CLI entrypoint for P3 Wikidata SPARQL pulls and bundle builds."""
    parser = argparse.ArgumentParser(description="P3 Wikidata SPARQL fetcher and crosswalk bundle builder.")
    sub = parser.add_subparsers(dest="command", required=True)

    fetch_p = sub.add_parser("fetch-sparql", help="Execute one SPARQL query and write JSON + .receipt.json")
    fetch_p.add_argument("--endpoint", choices=sorted(WIKIDATA_ENDPOINTS), default="wdqs")
    fetch_p.add_argument("--query-file", type=Path, required=True)
    fetch_p.add_argument("--output-json", type=Path, required=True)

    build_p = sub.add_parser("build", help="Build P3 Parquet bundle tables from raw pullA/pullB captures")
    build_p.add_argument("--raw-dir", type=Path, required=True, help="Directory holding pullA/ and pullB/")
    build_p.add_argument("--output-dir", type=Path, required=True, help="Destination bundle directory")

    args = parser.parse_args(argv)
    if args.command == "fetch-sparql":
        receipt = run_sparql_query(args.endpoint, args.query_file, args.output_json)
        print(json.dumps(receipt, indent=2, sort_keys=True))
        return 0
    stats = build_p3_bundle(args.raw_dir, args.output_dir)
    print(json.dumps(stats, indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(run_cli())
