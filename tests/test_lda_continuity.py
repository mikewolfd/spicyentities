"""Exercise LDA rebuilds through the real loader, ledger, resolution and public search paths."""

from __future__ import annotations

import json
from datetime import datetime
from hashlib import sha256
from pathlib import Path

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from spicyentities import _seed_data, guards, publish_public
from spicyentities.acquisitions import lda_lobbyists as lda
from spicyentities.bundles import BundleFile, Pins
from spicyentities.ledger import EntityClaim, Ledger
from tests.test_lda_lobbyists import _alias_fixture
from _artifacts import empty_unit_tables

SYSTEM = "lda_lobbyist"
FIRST = "person:1111111111111111"
SECOND = "person:2222222222222222"
DECIDED = "2026-12-20T14:55:00Z"
PUBLIC_SHA = "95b83c1f752d3e9b812b74582dcee1afe829b59515f40c3ab0a68e0918a91517"
PAIR = [
    ("900", "Jason", None, "Alias", None, "Capitol Counsel LLC", "Bridge Street Group ON BEHALF OF Green Future"),
    ("901", "Jason", None, "Alias", None, "Bridge Street Group", "Green Future"),
]
MIXED = [("899", "Jason", None, "Alias", None, "Capitol Counsel LLC", "Other Group"), *PAIR]


def _build(path: Path, rows=PAIR) -> dict:
    return lda.build_lda_lobbyists_bundle(
        _alias_fixture(path, rows),
        path / "out",
        verify_pins=False,
        receipts_path=path / "RECEIPTS.json",
    )


def _pins(path: Path, receipt: dict, monkeypatch: pytest.MonkeyPatch) -> Pins:
    monkeypatch.setitem(lda.LDA_PIN_KEYS, "dedupe_alias", "lda-lobbyists-dedupe-alias")
    (path / "RECEIPTS.json").write_text(json.dumps(receipt))
    files = {}
    for key in ("receipts", *lda.OUTPUT_FILENAMES):
        pin = lda.LDA_PIN_KEYS[key]
        file = path / "RECEIPTS.json" if key == "receipts" else path / "out" / lda.OUTPUT_FILENAMES[key]
        body = file.read_bytes()
        files[pin] = BundleFile(pin, lda.BUNDLE_NAME, file, sha256(body).hexdigest(), len(body), None, DECIDED)
    return Pins(files, (str(path), files[lda.LDA_PIN_KEYS["receipts"]].sha256))


def test_decision_times_survive_fresh_receipts_for_unchanged_tables(tmp_path, monkeypatch):
    receipt = _build(tmp_path, MIXED)
    receipt["alias_decided_at"] = DECIDED
    prior_sha = next(o["sha256"] for o in receipt["outputs"] if o["name"] == "dedupe_corrob")
    monkeypatch.setitem(lda._ORIGINAL_DECISION_SHA256, "dedupe_corrob", prior_sha)
    ids = []
    for minute in ("01", "02"):
        receipt["generated_at"] = f"2026-12-20T15:{minute}:00Z"
        bundle = lda.load_lda_lobbyists_bundle(_pins(tmp_path, receipt, monkeypatch))
        decisions = lda.build_lda_lobbyists_landing(bundle).judgements
        assert {j["method"]: j["created_at"] for j in decisions} == {
            lda.METHOD_DEDUPE_CORROB: datetime.fromisoformat("2026-12-08T11:17:37Z"),
            lda.METHOD_DEDUPE_ALIAS: datetime.fromisoformat(DECIDED),
        }
        ids.append({guards.judgement_id(j["kind"], j["left"], j["right"], j["created_at"]) for j in decisions})
    assert ids[0] == ids[1]
    monkeypatch.setitem(lda._ORIGINAL_DECISION_SHA256, "dedupe_corrob", "0" * 64)
    replay = lda.build_lda_lobbyists_landing(bundle)
    assert (
        next(j["created_at"] for j in replay.judgements if j["method"] == lda.METHOD_DEDUPE_CORROB) == bundle.fetched_at
    )


def test_pinned_alias_needs_a_dated_decision_and_checked_public_history(tmp_path, monkeypatch):
    receipt = _build(tmp_path)
    receipt.pop("alias_decided_at", None)
    with pytest.raises(ValueError, match="alias_decided_at"):
        lda.load_lda_lobbyists_bundle(_pins(tmp_path, receipt, monkeypatch))
    receipt.update(
        alias_decided_at=DECIDED, previous_public_person_ids=[FIRST, SECOND], previous_public_sha256="0" * 64
    )
    with pytest.raises(ValueError, match="previous_public_sha256"):
        lda.load_lda_lobbyists_bundle(_pins(tmp_path, receipt, monkeypatch))


@pytest.mark.parametrize("bad", ["missing", "unreported", "repeated", "cross_group"])
def test_digest_valid_but_incomplete_decisions_refuse(tmp_path, bad):
    # Keep the receipt's byte count and digest correct. Duplicate and cross-group
    # edges also preserve its row count, so cardinality alone cannot detect them.
    rows = MIXED + [("902", "Dana", None, "Other", None, "Third Company", "Neither Client")]
    receipt = _build(tmp_path, rows)
    path = tmp_path / "out" / lda.OUTPUT_FILENAMES["dedupe_alias"]
    table = pq.read_table(path)
    if bad in ("missing", "unreported"):
        table = table.slice(0, 0)
        if bad == "unreported":
            receipt["counts"]["dedupe_alias_judgements"] = 0
    else:
        (row,) = table.to_pylist()
        row["left_source_identifier"], row["right_source_identifier"] = (
            ("899", "900") if bad == "repeated" else ("901", "902")
        )
        table = pa.Table.from_pylist([row], schema=table.schema)
    pq.write_table(table, path)
    entry = next(o for o in receipt["outputs"] if o["name"] == "dedupe_alias")
    entry.update(sha256=sha256(path.read_bytes()).hexdigest(), bytes=path.stat().st_size, rows=table.num_rows)
    (tmp_path / "RECEIPTS.json").write_text(json.dumps(receipt))
    with pytest.raises(ValueError, match="dedupe|membership"):
        lda.load_lda_lobbyists_bundle(tmp_path)


@pytest.mark.parametrize("issued", [{"901": FIRST}, {"900": FIRST, "901": SECOND}])
def test_new_low_anchor_recovers_an_issued_person_before_retiring_others(tmp_path, issued):
    _build(tmp_path, MIXED)
    bundle = lda.load_lda_lobbyists_bundle(tmp_path)
    ledger = Ledger(tmp_path / "ledger", {("person", SYSTEM, k): v for k, v in issued.items()}, "0" * 64)
    landing = lda.build_lda_lobbyists_landing(bundle, ledger=ledger)
    specs = []
    _seed_data.apply_lda_retired_specs(specs, {}, set(), landing.retired_specs, set())
    claims = [EntityClaim("person", s["anchor"], ()) for s in specs]
    members = tuple((SYSTEM, lid) for lid in landing.people_landing.identifiers["source_identifier"].to_pylist())
    claims.append(EntityClaim("person", (SYSTEM, "899"), members))
    resolved, missing = ledger.resolve(claims, recovery_systems=guards.anchor_recovery_systems())
    assert not missing
    assert resolved[SYSTEM, "899"] == FIRST
    assert {p.superseded_id for p in landing.redirect_plans} == set(issued.values()) - {FIRST}
    assert all(p.current_id == FIRST for p in landing.redirect_plans)


def test_attachment_provenance_follows_the_path_from_existing_person(tmp_path):
    _build(tmp_path, MIXED)
    bundle = lda.load_lda_lobbyists_bundle(tmp_path)
    for anchor, expected in [
        ("899", {"900": lda.METHOD_DEDUPE_CORROB, "901": lda.METHOD_DEDUPE_ALIAS}),
        ("901", {"900": lda.METHOD_DEDUPE_ALIAS, "899": lda.METHOD_DEDUPE_CORROB}),
    ]:
        spine = [{"anchor": (SYSTEM, anchor), "person_id": FIRST, "audience": lda.PUBLIC_AUDIENCE}]
        result = lda.build_lda_lobbyists_landing(bundle, existing_spine_entities=spine)
        assert {a["source_identifier"]: a["method_version"] for a in result.existing_attachments} == expected


@pytest.mark.parametrize("case", ["public", "missing_old", "missing_new", "quarantine", "internal", "unpinned"])
def test_only_confirmed_public_retirements_reach_public_resolution_and_search(tmp_path, monkeypatch, case):
    receipt = _build(tmp_path)
    verified_ids = {"missing_old": [FIRST], "missing_new": [SECOND]}.get(case, [FIRST, SECOND])
    receipt.update(alias_decided_at=DECIDED, previous_public_person_ids=verified_ids, previous_public_sha256=PUBLIC_SHA)
    pins = _pins(tmp_path, receipt, monkeypatch)
    bundle = lda.load_lda_lobbyists_bundle(tmp_path if case == "unpinned" else pins)
    ledger = Ledger(
        tmp_path / "ledger", {("person", SYSTEM, "900"): FIRST, ("person", SYSTEM, "901"): SECOND}, "0" * 64
    )
    spine = []
    if case == "internal":
        spine.append(
            {
                "anchor": (SYSTEM, "900"),
                "audience": lda.INTERNAL_AUDIENCE,
                "identifiers": [(SYSTEM, "900"), ("ct_witness_appearance", "wit-900")],
            }
        )
    result = lda.build_lda_lobbyists_landing(
        bundle,
        existing_spine_entities=spine,
        ledger=ledger,
        open_quarantine_lda_ids={"900"} if case == "quarantine" else (),
    )
    (retired,) = result.retired_specs
    (plan,) = result.redirect_plans
    assert (plan.superseded_id, plan.current_id) == (SECOND, FIRST)
    target_aud = spine[0]["audience"] if spine else result.people_landing.entities["audience"][0].as_py()
    people = pa.Table.from_pylist(
        [
            {"person_id": FIRST, "canonical_name": "Jason Alias", "status": "active", "audience": target_aud},
            {"person_id": SECOND, **retired["row"]},
        ]
    )
    redirects = pa.table({"superseded_id": [plan.superseded_id], "current_id": [plan.current_id]})
    (event,) = retired["events"]
    with duckdb.connect() as conn:
        conn.register("people", people)
        conn.register(
            "organizations", pa.table({k: pa.array([], pa.string()) for k in ("org_id", "status", "audience")})
        )
        conn.register("entity_redirects", redirects)
        conn.register(
            "entity_lifecycle_events",
            pa.table(
                {
                    "entity_id": [SECOND],
                    "event_kind": [event[0]],
                    "effective_on": [event[1]],
                    "related_entity_id": [FIRST],
                }
            ),
        )
        empty_unit_tables(conn)
        sql = Path("datamap/answers/sql/entity_resolution.sql").read_text()
        answers = conn.execute(sql, {"as_of": "2026-11-22"}).to_arrow_table()
    visible = publish_public._filter_publishable_audience(people)
    for column in ("superseded_id", "current_id"):
        redirects = publish_public._filter_in_set(redirects, column, visible["person_id"])
    answers = publish_public._filter_in_set(
        publish_public._filter_publishable_audience(answers), "entity_id", visible["person_id"]
    )
    search, _ = publish_public.build_search_entities_table(
        pa.table({"audience": pa.array([], pa.string())}),
        pa.table({}),
        visible,
        entity_redirects=redirects,
    )
    targets = [r["current_entity_id"] for r in answers.to_pylist() if r["entity_id"] == SECOND]
    assert targets == ([FIRST] if case == "public" else [])
    found = [r["member_key"] for r in search.to_pylist() if r["source_id"] == "entity_redirects"]
    assert found == ([SECOND] if case == "public" else [])


def test_explicit_nonminimum_anchor_preserves_the_selected_person_id(tmp_path):
    receipt = _build(tmp_path, MIXED)
    for item in receipt["outputs"]:
        if item["name"] not in ("people", "memberships"):
            continue
        path = tmp_path / item["path"]
        table = pq.read_table(path)
        rows = table.to_pylist()
        for row in rows:
            row["anchor_identifier"] = "901"
            if item["name"] == "people":
                row["source_identifier_raw"] = "901"
            else:
                row["is_primary"] = row["source_identifier"] == "901"
        pq.write_table(pa.Table.from_pylist(rows, schema=table.schema), path)
        item.update(sha256=sha256(path.read_bytes()).hexdigest(), bytes=path.stat().st_size)
    (tmp_path / "RECEIPTS.json").write_text(json.dumps(receipt))
    ledger = Ledger(
        tmp_path / "ledger", {("person", SYSTEM, "899"): FIRST, ("person", SYSTEM, "901"): SECOND}, "0" * 64
    )
    result = lda.build_lda_lobbyists_landing(lda.load_lda_lobbyists_bundle(tmp_path), ledger=ledger)
    assert result.people_landing.entities["anchor_identifier"].to_pylist() == ["901"]
    (plan,) = result.redirect_plans
    assert (plan.superseded_id, plan.current_id) == (FIRST, SECOND)
