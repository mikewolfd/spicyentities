"""Release evaluation: replay the challenge set, and draw the estimation sample (plan G1, G2, G4).

Two sets, kept apart (crosscutting plan, PHASE2-DECISIONS section 4):

- `evaluation/challenge.jsonl`: deliberately hard pairs with an expected outcome. `challenge` replays
  every item against a built release and exits 1 on any violation, so a failure blocks the release.
  An item expected `different` fails when its sides resolve to one entity, a current positive joins
  them, or (when it cites a negative) the release lacks that current negative. An item expected
  `same` fails when its sides resolve to two entities or a current negative separates them. A side
  the release does not index is reported as not landed: the set gates wrong merges and splits, not
  coverage. `unlabeled` items (recall probes awaiting blind labels) are reported, never gated.
- `evaluation/samples/<id>.json`: a seeded stratified probability sample of landed positive
  judgements for the precision estimate. `sample` records its frame (release lock, table digest,
  strata with N_h and n_h, inclusion probabilities); labeling it is a separate blind run.

Run with the project's uv (`uv run python -m spicyentities.report ...`).
"""

from __future__ import annotations

import argparse
import json
import random
import sys
from collections import Counter, defaultdict
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass
from hashlib import sha256
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

from spicyentities.paths import REPO_ROOT

CHALLENGE_PATH = REPO_ROOT / "evaluation/challenge.jsonl"
SAMPLES_DIR = REPO_ROOT / "evaluation/samples"
EXPECTED = ("same", "different", "unlabeled")
Node = tuple[str, str]


def data_dir(release: Path) -> Path:
    """The data directory of a compiled catalog (`<dir>/spicyentities-cat` -> `<dir>/spicyentities-cat-data`)."""
    release = Path(release)
    if (release / "tables").is_dir():
        return release
    return release.with_name(release.name + "-data")


def release_lock(release: Path) -> str:
    return json.loads((data_dir(release) / "release-summary.json").read_text())["lockSha256"]


def load_challenge(path: Path = CHALLENGE_PATH) -> list[dict[str, Any]]:
    items = [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines() if line.strip()]
    ids = Counter(item["item_id"] for item in items)
    if dupes := [item_id for item_id, n in ids.items() if n > 1]:
        raise ValueError(f"Duplicate challenge item ids: {dupes}")
    if bad := [item["item_id"] for item in items if item["expected"] not in EXPECTED]:
        raise ValueError(f"Challenge items with an unknown expected outcome: {bad}")
    return items


def _node(side: Mapping[str, str]) -> Node:
    return side["system"], side["id"]


@dataclass(frozen=True, slots=True)
class ReleaseView:
    """What the challenge needs from a release: who each identifier resolves to, and the current judgements."""

    entity: Mapping[tuple[str, str, str], str]  # (kind, system, id) -> current entity (one redirect hop)
    judgements: Mapping[tuple[str, Node, Node], set[str]]  # (kind, left, right), sides ordered -> current judgements

    def resolve(self, kind: str, node: Node) -> str | None:
        return self.entity.get((kind, *node))

    def current(self, kind: str, left: Node, right: Node) -> set[str]:
        return self.judgements.get((kind, *sorted((left, right))), set())


def read_view(release: Path, items: Sequence[Mapping[str, Any]]) -> ReleaseView:
    """Read only the identifier, redirect and judgement rows the challenge items name."""
    tables = data_dir(release) / "tables/linked"
    return view_from_tables(pq.read_table(tables / "entity-identifiers.parquet"),
                            pq.read_table(tables / "entity-redirects.parquet"),
                            pq.read_table(tables / "entity-judgements.parquet"), items)


def _keys(system: pa.ChunkedArray, ident: pa.ChunkedArray) -> pa.ChunkedArray:
    return pc.binary_join_element_wise(system, ident, "\x1f")


def view_from_tables(identifiers: pa.Table, redirects: pa.Table, judgements: pa.Table,
                     items: Sequence[Mapping[str, Any]]) -> ReleaseView:
    wanted = pa.array(sorted({f"{s}\x1f{v}" for item in items for s, v in (_node(item["left"]), _node(item["right"]))}))
    ids = identifiers.filter(pc.is_in(_keys(identifiers["source_system"], identifiers["source_identifier"]), wanted))
    hop = dict(zip(redirects["superseded_id"].to_pylist(), redirects["current_id"].to_pylist(), strict=True))
    entity = {}
    for row in ids.to_pylist():
        held = row["person_id"] or row["org_id"]
        entity[(row["entity_kind"], row["source_system"], row["source_identifier"])] = hop.get(held, held)
    current = judgements.filter(pc.and_(
        pc.is_null(judgements["retracted_at"]),
        pc.is_in(_keys(judgements["left_source_system"], judgements["left_source_identifier"]), wanted)))
    by_pair: dict[tuple[str, Node, Node], set[str]] = defaultdict(set)
    for row in current.to_pylist():
        left = (row["left_source_system"], row["left_source_identifier"])
        right = (row["right_source_system"], row["right_source_identifier"])
        by_pair[(row["entity_kind"], *sorted((left, right)))].add(row["judgement"])
    return ReleaseView(entity, by_pair)


def replay(items: Iterable[Mapping[str, Any]], view: ReleaseView) -> list[dict[str, Any]]:
    """One outcome per item: `status` and, for a gated item that fails, `violation`."""
    outcomes = []
    for item in items:
        kind, left, right = item["entity_kind"], _node(item["left"]), _node(item["right"])
        a, b = view.resolve(kind, left), view.resolve(kind, right)
        judged = view.current(kind, left, right)
        if a is None or b is None:
            status = "not-landed"
        else:
            status = "one-entity" if a == b else "two-entities"
        violation = None
        if item["expected"] == "different":
            if status == "one-entity":
                violation = "merged"
            elif "positive" in judged:
                violation = "positive-judgement"
            elif item.get("negative_required") and "negative" not in judged:
                violation = "negative-missing"
        elif item["expected"] == "same":
            if status == "two-entities":
                violation = "split"
            elif "negative" in judged:
                violation = "negative-judgement"
        outcomes.append({"item_id": item["item_id"], "category": item["category"], "expected": item["expected"],
                         "status": status, "violation": violation})
    return outcomes


def summarize(outcomes: Sequence[Mapping[str, Any]]) -> dict[str, Any]:
    by_category: dict[str, Counter[str]] = defaultdict(Counter)
    for o in outcomes:
        by_category[o["category"]][o["violation"] and f"VIOLATION:{o['violation']}" or o["status"]] += 1
    return {"items": len(outcomes), "violations": sum(o["violation"] is not None for o in outcomes),
            "by_category": {c: dict(sorted(n.items())) for c, n in sorted(by_category.items())}}


def check_challenge(release: Path, *, lock: str | None = None, path: Path = CHALLENGE_PATH) -> tuple[dict, list]:
    if lock is not None and release_lock(release) != lock:
        raise ValueError(f"The release at {release} is not lock {lock}")
    items = load_challenge(path)
    outcomes = replay(items, read_view(release, items))
    return summarize(outcomes), [o for o in outcomes if o["violation"]]


# -- estimation sample (plan G1: seeded, frame recorded; labels come later, blind) -----------------
# Strata are (system pair x method_version) of the landed positives; a stratum whose system pair is
# here gets its own floor of `n`, every other people stratum is pooled into `people-attribute`, and a
# stratum smaller than its allocation is taken whole (a census).
STRATUM_SIZES: Mapping[tuple[str, str, str], int] = {
    ("person", "bioguide", "wikidata"): 40,
    ("person", "bioguide", "icpsr"): 40,
    ("person", "bioguide", "fec_candidate"): 40,
    ("person", "bonica_rid", "fec_candidate"): 40,
    ("person", "bonica_rid", "icpsr"): 40,
    ("person", "fjc", "wikidata"): 40,
    ("person", "bioguide", "fjc"): 40,
    ("organization", "ipeds_unitid", "opeid"): 60,
    ("organization", "ror", "wikidata_org"): 60,
    ("organization", "ipeds_unitid", "wikidata_org"): 60,
    ("organization", "ipeds_unitid", "ror"): 60,
}
POOLED_PEOPLE = 100
SAMPLED_SYSTEMS = {system for _, left, right in STRATUM_SIZES for system in (left, right)}


def _stratum(row: Mapping[str, Any]) -> tuple[str, str, str]:
    left, right = sorted((row["left_source_system"], row["right_source_system"]))
    return row["entity_kind"], left, right


def draw_sample(judgements: pa.Table, *, seed: int, release_lock_sha256: str, table_sha256: str,
                sample_id: str) -> dict[str, Any]:
    """A stratified simple random sample, without replacement, of current positive judgements."""
    frame = judgements.filter(pc.and_(pc.and_(pc.is_null(judgements["retracted_at"]),
                                              pc.equal(judgements["judgement"], "positive")),
                                      pc.invert(pc.starts_with(judgements["method_version"], "seed-fixture@"))))
    rows = sorted(frame.select(["judgement_id", "entity_kind", "left_source_system", "left_source_identifier",
                                "right_source_system", "right_source_identifier", "method_version", "rationale",
                                "audience"]).to_pylist(), key=lambda r: r["judgement_id"])
    strata: dict[str, list[dict[str, Any]]] = defaultdict(list)
    floors: dict[str, int] = {}
    pooled: list[dict[str, Any]] = []
    unmeasured: Counter[str] = Counter()
    for row in rows:
        key = _stratum(row)
        if key in STRATUM_SIZES:
            name = f"{key[0]}:{key[1]}~{key[2]}@{row['method_version']}"
            strata[name].append(row)
            floors[name] = STRATUM_SIZES[key]
        elif key[0] == "person":
            pooled.append(row)
        else:
            unmeasured[f"{key[0]}:{key[1]}~{key[2]}@{row['method_version']}"] += 1
    rng = random.Random(seed)
    out_strata, drawn = [], []

    def take(name: str, population: list[dict[str, Any]], n: int, proportional_to: str | None = None) -> None:
        n_h = min(n, len(population))
        picked = rng.sample(population, n_h)
        out_strata.append({"stratum": name, "N_h": len(population), "n_h": n_h, "census": n_h == len(population),
                           **({"allocation": proportional_to} if proportional_to else {})})
        for row in sorted(picked, key=lambda r: r["judgement_id"]):
            drawn.append({
                "sample_item_id": f"{sample_id}:{row['judgement_id']}", "stratum": name,
                "inclusion_probability": n_h / len(population), "judgement_id": row["judgement_id"],
                "entity_kind": row["entity_kind"],
                "left": {"system": row["left_source_system"], "id": row["left_source_identifier"]},
                "right": {"system": row["right_source_system"], "id": row["right_source_identifier"]},
                "corroborated": "Also asserted by" in (row["rationale"] or ""),
                "audience": row["audience"],
            })

    for name in sorted(strata):
        take(name, strata[name], floors[name])
    if pooled:
        # The attribute systems are pooled at one size; within the pool selection is equal-probability.
        take("person:attribute-systems(pooled)", sorted(pooled, key=lambda r: r["judgement_id"]), POOLED_PEOPLE,
             "equal-probability within the pool")
    # Strata outside v1 (P4 organizations, ...) are reported with their row counts, never dropped.
    out_strata += [{"stratum": name, "N_h": n, "n_h": 0, "census": False, "unmeasured": True}
                   for name, n in sorted(unmeasured.items())]
    return {
        "sample_id": sample_id, "kind": "estimation", "seed": seed,
        "frame": {"release_lock_sha256": release_lock_sha256, "table": "linked/entity-judgements",
                  "table_sha256": table_sha256,
                  "query": "current (retracted_at IS NULL) positive judgements, constructed seed fixtures "
                           "(seed-fixture@*) excluded, stratified by "
                           "(entity_kind, ordered system pair, method_version)"},
        "labeling": {"status": "deferred",
                     "protocol": "two blind labelers from different model families read each identifier's "
                                 "issuing-authority record only (never the judgement, its rationale or the "
                                 "'Also asserted by' text); ~5% planted controls; owner reviews disagreements, "
                                 "unsure and a 5% audit; labels append to evaluation/labels.jsonl"},
        "strata": out_strata, "items": drawn,
    }


def write_sample(release: Path, *, seed: int, sample_id: str, out_dir: Path = SAMPLES_DIR) -> Path:
    path = data_dir(release) / "tables/linked/entity-judgements.parquet"
    body = path.read_bytes()
    sample = draw_sample(pq.read_table(path), seed=seed, release_lock_sha256=release_lock(release),
                         table_sha256=sha256(body).hexdigest(), sample_id=sample_id)
    out_dir.mkdir(parents=True, exist_ok=True)
    out = out_dir / f"{sample_id}.json"
    out.write_text(json.dumps(sample, indent=1, sort_keys=True) + "\n", encoding="utf-8")
    return out


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = parser.add_subparsers(dest="command", required=True)
    ch = sub.add_parser("challenge", help="replay evaluation/challenge.jsonl; exit 1 on any violation")
    ch.add_argument("--release", type=Path, required=True, help="compiled catalog dir (or its -data dir)")
    ch.add_argument("--lock", help="refuse unless the release is this lockSha256")
    ch.add_argument("--challenge", type=Path, default=CHALLENGE_PATH)
    sa = sub.add_parser("sample", help="draw the stratified estimation sample (labels are a later, blind run)")
    sa.add_argument("--release", type=Path, required=True)
    sa.add_argument("--seed", type=int, required=True)
    sa.add_argument("--sample-id", required=True)
    args = parser.parse_args(argv)
    if args.command == "challenge":
        summary, violations = check_challenge(args.release, lock=args.lock, path=args.challenge)
        print(json.dumps(summary, indent=1))
        for v in violations:
            print(f"VIOLATION {v['item_id']} [{v['category']}] expected {v['expected']}: {v['violation']}",
                  file=sys.stderr)
        return 1 if violations else 0
    print(write_sample(args.release, seed=args.seed, sample_id=args.sample_id))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
