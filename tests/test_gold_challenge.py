"""The challenge set (evaluation/challenge.jsonl) gates releases: any violation blocks (PHASE2-DECISIONS section 4)."""

from __future__ import annotations

import os
from collections import Counter
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from spicyentities.report import check_challenge, data_dir, load_challenge, replay, view_from_tables

ID_SCHEMA = pa.schema([("entity_kind", pa.string()), ("source_system", pa.string()),
                       ("source_identifier", pa.string()), ("person_id", pa.string()), ("org_id", pa.string())])
REDIRECT_SCHEMA = pa.schema([("superseded_id", pa.string()), ("current_id", pa.string())])
JUDGEMENT_SCHEMA = pa.schema([(c, pa.string()) for c in (
    "entity_kind", "left_source_system", "left_source_identifier", "right_source_system", "right_source_identifier",
    "judgement")] + [("retracted_at", pa.timestamp("us", tz="UTC"))])


def _ids(*rows: tuple[str, str, str]) -> pa.Table:
    return pa.Table.from_pylist([{"entity_kind": "person", "source_system": s, "source_identifier": v,
                                  "person_id": e, "org_id": None} for s, v, e in rows], ID_SCHEMA)


def _judgements(*rows: tuple[str, str, str, str, str]) -> pa.Table:
    return pa.Table.from_pylist([{"entity_kind": "person", "left_source_system": ls, "left_source_identifier": li,
                                  "right_source_system": rs, "right_source_identifier": ri, "judgement": j,
                                  "retracted_at": None} for ls, li, rs, ri, j in rows], JUDGEMENT_SCHEMA)


def _item(item_id: str, left: tuple[str, str], right: tuple[str, str], expected: str, **extra) -> dict:
    return {"item_id": item_id, "category": "t", "entity_kind": "person", "expected": expected,
            "left": {"system": left[0], "id": left[1]}, "right": {"system": right[0], "id": right[1]}, **extra}


def test_the_challenge_set_v1_is_assembled_with_provenance() -> None:
    items = load_challenge()
    assert len(items) >= 300
    counts = Counter(item["category"] for item in items)
    assert counts["dime-wrong-person-icpsr"] == 19
    assert counts["same-name-legislators"] == 236
    assert counts["legislator-judge-same-name"] == 34
    for item in items:
        assert item["provenance"] and item["basis"], item["item_id"]
        if item["category"] == "dime-wrong-person-icpsr":
            assert (item["expected"], item["negative_required"]) == ("different", True)
    assert {item["expected"] for item in items} == {"same", "different", "unlabeled"}


def test_replay_flags_merges_splits_and_contradicting_judgements() -> None:
    items = [
        _item("merged", ("bonica_rid", "r1"), ("icpsr", "1"), "different"),
        _item("negated", ("bonica_rid", "r2"), ("icpsr", "2"), "different", negative_required=True),
        _item("negative-missing", ("bonica_rid", "r3"), ("icpsr", "3"), "different", negative_required=True),
        _item("asserted", ("bonica_rid", "r4"), ("icpsr", "4"), "different"),
        _item("split", ("icpsr", "5"), ("icpsr", "6"), "same"),
        _item("kept", ("icpsr", "7"), ("icpsr", "8"), "same"),
        _item("not-landed", ("icpsr", "9"), ("icpsr", "10"), "same"),
        _item("redirected", ("bioguide", "A"), ("bioguide", "B"), "different"),
        _item("probe", ("bioguide", "C"), ("fjc", "1"), "unlabeled"),
    ]
    ids = _ids(("bonica_rid", "r1", "p1"), ("icpsr", "1", "p1"), ("bonica_rid", "r2", "p2"), ("icpsr", "2", "p9"),
               ("icpsr", "5", "p5"), ("icpsr", "6", "p6"), ("icpsr", "7", "p7"), ("icpsr", "8", "p7"),
               ("bioguide", "A", "pa"), ("bioguide", "B", "pb"), ("bioguide", "C", "pc"), ("fjc", "1", "pc"))
    redirects = pa.Table.from_pylist([{"superseded_id": "pb", "current_id": "pa"}], REDIRECT_SCHEMA)
    judgements = _judgements(("bonica_rid", "r2", "icpsr", "2", "negative"),
                             ("bonica_rid", "r4", "icpsr", "4", "positive"))
    outcomes = {o["item_id"]: o for o in replay(items, view_from_tables(ids, redirects, judgements, items))}
    assert {k: o["violation"] for k, o in outcomes.items() if o["violation"]} == {
        "merged": "merged", "negative-missing": "negative-missing", "asserted": "positive-judgement",
        "split": "split", "redirected": "merged"}
    assert outcomes["probe"]["status"] == "one-entity"  # unlabeled: reported, never gated
    assert outcomes["not-landed"]["status"] == "not-landed"


PREVIEW = os.environ.get("DDK_PREVIEW_SPICYENTITIES_DIR", "").strip()


@pytest.mark.ddk_integration("DDK_PREVIEW_SPICYENTITIES_DIR", "DDK_PREVIEW_SPICYENTITIES_LOCK_SHA256")
def test_the_built_release_passes_every_challenge_item_and_a_planted_merge_fails() -> None:
    release = Path(PREVIEW)
    summary, violations = check_challenge(release, lock=os.environ["DDK_PREVIEW_SPICYENTITIES_LOCK_SHA256"])
    assert violations == [], violations
    assert summary["items"] == len(load_challenge())

    # Plant the threat the negatives exist for: Jesse Jackson's DIME rid lands on Henry Jackson (ICPSR 4851).
    tables = data_dir(release) / "tables/linked"
    ids = pq.read_table(tables / "entity-identifiers.parquet")
    henry = ids.filter(pa.compute.equal(ids["source_identifier"], "J000013")).column("person_id")[0].as_py()
    planted = pa.concat_tables([ids, pa.Table.from_pylist([{
        **{c: None for c in ids.column_names}, "entity_kind": "person", "source_system": "bonica_rid",
        "source_identifier": "cand1610", "person_id": henry}], ids.schema)])
    items = load_challenge()
    view = view_from_tables(planted, pq.read_table(tables / "entity-redirects.parquet"),
                            pq.read_table(tables / "entity-judgements.parquet"), items)
    failed = {o["item_id"]: o["violation"] for o in replay(items, view) if o["violation"]}
    jackson, = (i["item_id"] for i in items if i["left"]["id"] == "cand1610" or i["right"]["id"] == "cand1610")
    assert failed == {jackson: "merged"}


def test_the_estimation_sample_is_seeded_stratified_and_reports_unmeasured_strata() -> None:
    from spicyentities.report import draw_sample

    def j(n: int, kind: str, ls: str, rs: str, method: str) -> list[dict]:
        return [{"judgement_id": f"jdg-{ls}-{rs}-{method}-{i:04d}", "entity_kind": kind, "left_source_system": ls,
                 "left_source_identifier": str(i), "right_source_system": rs, "right_source_identifier": str(i),
                 "judgement": "positive", "method_version": method, "retracted_at": None,
                 "rationale": "Also asserted by x." if i % 2 else None, "audience": "publishable"} for i in range(n)]
    rows = (j(500, "person", "bioguide", "icpsr", "voteview@1") + j(12, "person", "bioguide", "fjc", "wikidata@1")
            + j(300, "person", "bioguide", "govtrack", "upstream@1") + j(50, "organization", "lei", "sec", "gleif@1")
            + j(3, "person", "bioguide", "fec_candidate", "seed-fixture@4"))
    table = pa.Table.from_pylist(rows)
    one = draw_sample(table, seed=7, release_lock_sha256="L", table_sha256="T", sample_id="s")
    assert one == draw_sample(table, seed=7, release_lock_sha256="L", table_sha256="T", sample_id="s")
    strata = {s["stratum"]: s for s in one["strata"]}
    assert (strata["person:bioguide~icpsr@voteview@1"]["n_h"], strata["person:bioguide~fjc@wikidata@1"]["census"]) == (
        40, True)
    assert strata["person:attribute-systems(pooled)"]["n_h"] == 100
    assert strata["organization:lei~sec@gleif@1"]["unmeasured"] and strata["organization:lei~sec@gleif@1"]["N_h"] == 50
    assert not any("seed-fixture" in name for name in strata)
    assert len(one["items"]) == 152 and one["labeling"]["status"] == "deferred"
