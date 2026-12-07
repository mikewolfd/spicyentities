"""CC cross-cutting evaluation helpers: challenge assembly, source-health fixture recording, and Wikidata refs.

Ports `CC/scripts/{assemble_challenge.py,record_health.py,refs.py}` cleanly with explicit CLI
arguments, explicit `User-Agent`, and zero developer-specific paths.
"""

from __future__ import annotations

import argparse
import ast
import csv
import json
import random
from collections import Counter
from collections.abc import Mapping, Sequence
from itertools import combinations
from pathlib import Path
from typing import Any

import duckdb

from spicyentities.acquisitions.manifest import (
    USER_AGENT,
    atomic_write_json,
    sha256_bytes,
    sha256_file,
    sparql_post_json,
)

WIKIDATA_SPARQL_URL = "https://query.wikidata.org/sparql"
DEFAULT_REF_PROPERTIES: tuple[str, ...] = ("P1157", "P12000", "P1839", "P1771", "P6782")


def make_challenge_item(
    category: str,
    entity_kind: str,
    left: tuple[str, str],
    right: tuple[str, str],
    expected: str,
    basis: str,
    provenance: Mapping[str, Any],
    *,
    added: str,
    label_status: str = "verified",
    negative_required: bool = False,
) -> dict[str, Any]:
    """Construct one canonical `evaluation/challenge.jsonl` entry with deterministic `ch-<sha12>` ID."""
    (ls, li), (rs, ri) = sorted((left, right))
    item_id = "ch-" + sha256_bytes("|".join((category, entity_kind, ls, li, rs, ri)).encode("utf-8"))[:12]
    return {
        "item_id": item_id,
        "category": category,
        "entity_kind": entity_kind,
        "left": {"system": ls, "id": li},
        "right": {"system": rs, "id": ri},
        "expected": expected,
        "label_status": label_status,
        "negative_required": negative_required,
        "basis": basis,
        "provenance": dict(provenance),
        "added": added,
    }


def _csv_rows(path: Path) -> list[dict[str, str]]:
    with path.open(newline="", encoding="utf-8") as fh:
        return list(csv.DictReader(fh))


def assemble_challenge(
    bundles_root: Path,
    release_data_dir: Path,
    output_jsonl: Path,
    *,
    seed: int = 20261204,
    added: str = "2026-12-04",
    adjudication_md: Path | None = None,
) -> dict[str, Any]:
    """Assemble `evaluation/challenge.jsonl` deterministically from pinned P1/P2 outputs and a release."""
    tables = release_data_dir / "tables"
    lock_sha = json.loads((release_data_dir / "release-summary.json").read_text(encoding="utf-8"))["lockSha256"]
    items: list[dict[str, Any]] = []

    def add(
        category: str, kind: str, left: tuple[str, str], right: tuple[str, str],
        expected: str, basis: str, prov: Mapping[str, Any], *,
        label_status: str = "verified", negative: bool = False,
    ) -> None:
        items.append(make_challenge_item(
            category, kind, left, right, expected, basis, prov,
            added=added, label_status=label_status, negative_required=negative,
        ))

    # 1. DIME wrong-person ICPSR & same-person format differences
    flags_path = bundles_root / "P2/out/flag_voteview_vs_dime_icpsr.csv"
    fsha = sha256_file(flags_path)
    for line, r in enumerate(_csv_rows(flags_path), start=2):
        loc = {"file": "P2/out/flag_voteview_vs_dime_icpsr.csv", "sha256": fsha, "line": line}
        pair = (("bonica_rid", r["rid"]), ("icpsr", r["vv_icpsr"]))
        if r["p2_label"].startswith("different_person"):
            add(
                "dime-wrong-person-icpsr", "person", *pair, "different",
                f"Voteview gives {r['vv_icpsr']} to {r['vv_name']} ({r['bioguide_id']}); DIME rid is "
                f"{r['dime_name']}. P2 checked by hand: {r['p2_label']}.",
                loc, negative=True,
            )
        else:
            add(
                "hard-positive:dime-name-format", "person", *pair, "same",
                f"P2 checked by hand: {r['p2_label']} ({r['dime_name']} = {r['vv_name']}).",
                loc,
            )

    # 2 & 3. DIME shared FEC IDs
    dups_path = bundles_root / "P2/out/dup_dime_fec_id_multiple_rids.csv"
    dsha = sha256_file(dups_path)
    split_rows = []
    for line, r in enumerate(_csv_rows(dups_path), start=2):
        rids = [x.strip() for x in r["rids"].strip("[]").split(",")]
        names = ast.literal_eval(r["names"])
        loc = {"file": "P2/out/dup_dime_fec_id_multiple_rids.csv", "sha256": dsha, "line": line}
        if r["p2_label"] == "likely_different_people":
            for (ra, na), (rb, nb) in combinations(zip(rids, names, strict=True), 2):
                if na.split(",")[0].strip() != nb.split(",")[0].strip():
                    add(
                        "dime-shared-fec-different-people", "person", ("bonica_rid", ra), ("bonica_rid", rb),
                        "different", f"DIME puts FEC {r['cand_id']} under {ra} ({na}) and {rb} ({nb}).",
                        loc, label_status="provisional: P2 surname screen",
                    )
        else:
            split_rows.append((line, r, rids, names))

    rng = random.Random(seed)
    for line, r, rids, names in sorted(rng.sample(split_rows, min(20, len(split_rows))), key=lambda t: t[0]):
        loc = {"file": "P2/out/dup_dime_fec_id_multiple_rids.csv", "sha256": dsha, "line": line, "draw": f"seed={seed}"}
        add(
            "hard-positive:dime-split-rid", "person", ("bonica_rid", rids[0]), ("bonica_rid", rids[1]),
            "same", f"DIME puts FEC {r['cand_id']} under {rids[0]} and {rids[1]} ({'; '.join(names[:2])}).",
            loc, label_status="provisional: P2 surname screen",
        )

    # 4. Multi-ICPSR Voteview members
    multi_path = bundles_root / "P2/out/dup_voteview_bioguide_multiple_icpsr.csv"
    msha = sha256_file(multi_path)
    mrows = list(enumerate(_csv_rows(multi_path), start=2))
    if mrows:
        cols = list(mrows[0][1])
        bio_col = next(c for c in cols if "bioguide" in c)
        icpsr_col = next(c for c in cols if "icpsr" in c and c != bio_col)
        kiley = [t for t in mrows if t[1][bio_col] == "K000401"]
        others = [t for t in mrows if t[1][bio_col] != "K000401"]
        picked = [*kiley, *sorted(rng.sample(others, min(20, len(others))), key=lambda t: t[0])]
        for line, r in picked:
            values = [v for v in (x.strip(" '\"") for x in r[icpsr_col].strip("[]").replace("|", ",").split(",")) if v]
            loc = {"file": "P2/out/dup_voteview_bioguide_multiple_icpsr.csv", "sha256": msha, "line": line}
            for a, b in combinations(values, 2):
                add("hard-positive:multi-icpsr", "person", ("icpsr", a), ("icpsr", b), "same",
                    f"Voteview gives bioguide {r[bio_col]} both ICPSR {a} and {b}.", loc)

    # 5. Re-issued bioguides and UnitID 118888
    p1_bundle_md = bundles_root / "P1/BUNDLE.md"
    p1_prov = {"file": "P1/BUNDLE.md", "sha256": sha256_file(p1_bundle_md), "section": "bioguide_previous re-issues"}
    for val, earlier, later in (
        ("F000246", "F000247 Samuel A. Foot", "Patrick Fallon"),
        ("L000266", "Y000061 David Levy Yulee", "Jacob LaTurner"),
        ("W000790", "G000408 Enid Greene Waldholtz", "Raphael Warnock"),
    ):
        add("reissued-bioguide", "person", ("bioguide_previous", val), ("bioguide", val), "different",
            f"Bioguide re-issued {val}: formerly {earlier}, now {later}.", p1_prov)
    add("hard-positive:reissued-bioguide", "person", ("bioguide_previous", "S000605"), ("bioguide", "R000184"), "same",
        "S000605 is Robert Barnwell Rhett's retired bioguide.", p1_prov)

    adj_path = adjudication_md or (bundles_root.parent / "ADJUDICATION.md")
    adj_prov = {"file": "ADJUDICATION.md", "sha256": sha256_file(adj_path) if adj_path.exists() else "", "section": "D4"}
    add("reissued-unitid", "organization", ("ipeds_unitid_previous", "118888"), ("ipeds_unitid", "118888"), "different",
        "IPEDS re-issued UnitID 118888 in 2022: Mills College vs Northeastern University Oakland.", adj_prov)
    add("reissued-unitid", "organization", ("wikidata_org", "Q638859"), ("ipeds_unitid", "118888"), "different",
        "Q638859 is Mills College, the earlier holder; current 118888 is Northeastern University Oakland.", adj_prov)

    # 6. Same-name legislators and legislator/judge collisions from the compiled release
    con = duckdb.connect()
    try:
        p_path = str(tables / "linked/people.parquet").replace("'", "''")
        i_path = str(tables / "linked/entity-identifiers.parquet").replace("'", "''")
        release_loc = {"release_lock_sha256": lock_sha, "table": "linked/people + linked/entity-identifiers"}
        leg = con.execute(
            f"""
            SELECT p.normalized_name, i.source_identifier
            FROM read_parquet('{p_path}') p
            JOIN read_parquet('{i_path}') i ON i.person_id = p.person_id AND i.source_system = 'bioguide'
            WHERE p.primary_role = 'legislator' AND p.status = 'active'
            ORDER BY 1, 2
            """
        ).fetchall()
        groups: dict[str, list[str]] = {}
        for name, bg in leg:
            groups.setdefault(name, []).append(bg)
        for name, bgs in sorted(groups.items()):
            for a, b in combinations(bgs, 2):
                add("same-name-legislators", "person", ("bioguide", a), ("bioguide", b), "different",
                    f"Two bioguide IDs share normalized_name '{name}'.", release_loc,
                    label_status="provisional: issuing-authority distinct IDs")

        judges = con.execute(
            f"""
            WITH ids AS (
              SELECT person_id, source_system, source_identifier
              FROM read_parquet('{i_path}') WHERE source_system IN ('bioguide', 'fjc')
            )
            SELECT l.normalized_name, li.source_identifier, ji.source_identifier
            FROM read_parquet('{p_path}') l
            JOIN read_parquet('{p_path}') j USING (normalized_name)
            JOIN ids li ON li.person_id = l.person_id AND li.source_system = 'bioguide'
            JOIN ids ji ON ji.person_id = j.person_id AND ji.source_system = 'fjc'
            WHERE l.primary_role = 'legislator' AND j.primary_role = 'judge'
            ORDER BY 1, 2, 3
            """
        ).fetchall()
        for name, bg, fjc in judges:
            add("legislator-judge-same-name", "person", ("bioguide", bg), ("fjc", fjc), "unlabeled",
                f"A legislator and an FJC judge share normalized_name '{name}'.", release_loc,
                label_status="unlabeled")
    finally:
        con.close()

    items.sort(key=lambda it: (it["category"], it["item_id"]))
    if len({it["item_id"] for it in items}) != len(items):
        raise ValueError("Duplicate item_id generated while assembling challenge set")

    output_jsonl.parent.mkdir(parents=True, exist_ok=True)
    output_jsonl.write_text("".join(json.dumps(it, sort_keys=True) + "\n" for it in items), encoding="utf-8")
    return {"items": len(items), "by_category": dict(Counter(it["category"] for it in items))}


def trim_health_response(url: str, response: Any) -> dict[str, Any]:
    """Trim a `spicyentities.sources.Response` into a compact deterministic offline fixture entry."""
    body = response.body
    if url.endswith("publication.v2.json"):
        fams = json.loads(body)["families"]
        keep = {"sam-entities", "fec-committees", "fec-committee-history", "lobbying-filings", "irs-527"}
        body = json.dumps({
            "families": {
                k: {"prefix": v["prefix"], "publishedAt": v.get("publishedAt")}
                for k, v in fams.items()
                if k in keep
            }
        }).encode("utf-8")
    elif "api.github.com" in url:
        doc = json.loads(body)
        body = json.dumps({"sha": doc["sha"], "commit": {"committer": {"date": doc["commit"]["committer"]["date"]}}}).encode("utf-8")
    elif "zenodo.org" in url:
        doc = json.loads(body)
        body = json.dumps({"id": doc["id"], "metadata": {k: doc["metadata"].get(k) for k in ("version", "publication_date")}}).encode("utf-8")

    keep_headers = {
        k: v for k, v in response.headers.items()
        if k in ("content-type", "content-length", "etag", "last-modified")
    }
    return {
        "status": response.status,
        "headers": keep_headers,
        "body": body.decode("utf-8", "replace"),
        "url": response.url,
        "redirects": response.redirects,
        "error": response.error,
    }


def record_health_fixture(output_json: Path) -> dict[str, str]:
    """Run one live `spicyentities.sources.health` pass and write trimmed responses to `output_json`."""
    from spicyentities import sources

    recorded: dict[str, Any] = {}

    def fetch(method: str, url: str, headers: Mapping[str, str], data: bytes | None) -> Any:
        resp = sources.http_fetch(method, url, headers, data)
        key = f"{method} {url}" + (f" {data.decode()}" if data else "")
        recorded[key] = trim_health_response(url, resp)
        return resp

    report = sources.health(fetch)
    statuses = {r["source"]: r["status"] for r in report["results"]}
    atomic_write_json(
        output_json,
        {"checked_at": report["checked_at"], "statuses": statuses, "responses": recorded},
        indent=1,
        sort_keys=True,
    )
    return statuses


def fetch_wikidata_reference_counts(
    output_json: Path,
    *,
    properties: Sequence[str] = DEFAULT_REF_PROPERTIES,
) -> dict[str, Any]:
    """Query Wikidata WDQS for reference-provenance counts across tracked identifier properties."""
    def query_bindings(sparql: str) -> list[dict[str, Any]]:
        _status, _headers, body = sparql_post_json(WIKIDATA_SPARQL_URL, sparql, timeout=120, user_agent=USER_AGENT)
        return json.loads(body)["results"]["bindings"]

    out: dict[str, Any] = {}
    for prop in properties:
        tot = int(query_bindings(f"SELECT (COUNT(*) AS ?n) WHERE {{ ?i p:{prop} ?st . ?st ps:{prop} ?v . }}")[0]["n"]["value"])
        noref = int(query_bindings(
            f"SELECT (COUNT(*) AS ?n) WHERE {{ ?i p:{prop} ?st . ?st ps:{prop} ?v . "
            "FILTER NOT EXISTS { ?st prov:wasDerivedFrom ?r } }}"
        )[0]["n"]["value"])
        rows = query_bindings(
            f"SELECT ?kind ?src (COUNT(DISTINCT ?st) AS ?n) WHERE {{ "
            f"?i p:{prop} ?st . ?st ps:{prop} ?v ; prov:wasDerivedFrom ?r . "
            "VALUES ?kind { pr:P143 pr:P248 } ?r ?kind ?src . "
            'SERVICE wikibase:label { bd:serviceParam wikibase:language "en". } } '
            "GROUP BY ?kind ?src ?srcLabel ORDER BY DESC(?n) LIMIT 8"
        )
        ref_url = int(query_bindings(
            f"SELECT (COUNT(DISTINCT ?st) AS ?n) WHERE {{ ?i p:{prop} ?st . ?st ps:{prop} ?v ; "
            "prov:wasDerivedFrom ?r . ?r pr:P854 ?u . }}"
        )[0]["n"]["value"])
        out[prop] = {
            "statements": tot,
            "no_reference": noref,
            "with_reference_url_P854": ref_url,
            "top_sources": [
                (
                    r["kind"]["value"].rsplit("/", 1)[1],
                    r["src"]["value"].rsplit("/", 1)[1],
                    r.get("srcLabel", {}).get("value"),
                    int(r["n"]["value"]),
                )
                for r in rows
            ],
        }
    atomic_write_json(output_json, out, indent=1, sort_keys=True)
    return out


def run_cli(argv: Sequence[str] | None = None) -> int:
    """CLI entrypoint for CC evaluation and source-health fixture helpers."""
    parser = argparse.ArgumentParser(description="CC challenge assembly, source-health recorder, and Wikidata ref counts.")
    sub = parser.add_subparsers(dest="command", required=True)

    ac = sub.add_parser("assemble-challenge", help="Assemble evaluation/challenge.jsonl")
    ac.add_argument("--bundles-root", type=Path, required=True)
    ac.add_argument("--release-data-dir", type=Path, required=True)
    ac.add_argument("--output-jsonl", type=Path, required=True)
    ac.add_argument("--seed", type=int, default=20261204)
    ac.add_argument("--added", default="2026-12-04")
    ac.add_argument("--adjudication-md", type=Path)

    rh = sub.add_parser("record-health", help="Record trimmed live source-health responses to a fixture JSON")
    rh.add_argument("--output-json", type=Path, required=True)

    wr = sub.add_parser("wikidata-refs", help="Fetch Wikidata reference-provenance counts across tracked properties")
    wr.add_argument("--output-json", type=Path, required=True)

    args = parser.parse_args(argv)
    if args.command == "assemble-challenge":
        res: Any = assemble_challenge(
            args.bundles_root,
            args.release_data_dir,
            args.output_jsonl,
            seed=args.seed,
            added=args.added,
            adjudication_md=args.adjudication_md,
        )
    elif args.command == "record-health":
        res = record_health_fixture(args.output_json)
    else:
        res = fetch_wikidata_reference_counts(args.output_json)
    print(json.dumps(res, indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(run_cli())
