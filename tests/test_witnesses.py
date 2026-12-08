"""Witness bridge S1 (witnesses.py, plans/witness-s1.md T2/T7): the replay of spicy-regs' identity_review log.

The oracle is copied here, never imported from spicy-regs: canonical JSON (sort_keys, ensure_ascii=False, compact
separators) and spicy-regs identity_review.PERSON_DIGEST_FIELDS. Every mutation of the pinned table must refuse.
"""

from __future__ import annotations

import copy
from collections import Counter
import hashlib
import io
import json

import pyarrow.parquet as pq
import pytest

from spicyentities.bundles import load_pins
from _artifacts import require_ledger_shards, require_phase2_bundles
from spicyentities.witnesses import (
    DIGEST_FIELDS,
    EXPECTED,
    IMPORT_CATEGORY,
    LOBBYIST,
    MAX_COMPONENT_NODES,
    MINTED_RULING,
    QUARANTINE_CATEGORY,
    RULE,
    SYSTEM,
    CtRelease,
    classify,
    components,
    landed_witnesses,
    mint,
    quarantine_problems,
    replay_problems,
)

# spicy-regs identity_review.PERSON_DIGEST_FIELDS at 4705c8518, copied.
ORACLE_FIELDS = ("stated_name", "stated_org", "body_sha256", "page_or_offset", "quoted_span", "external_native_id",
                 "rule_version")


def _oracle_digest(value: object) -> str:
    body = json.dumps(value, sort_keys=True, ensure_ascii=False, separators=(",", ":")).encode()
    return "sha256:" + hashlib.sha256(body).hexdigest()


@pytest.fixture(scope="module")
def rows() -> list[dict]:
    require_phase2_bundles("wit-decisions", "wit-quarantine")
    return pq.read_table(io.BytesIO(load_pins().bytes("wit-decisions"))).to_pylist()


@pytest.fixture(scope="module")
def landing():
    require_phase2_bundles(
        "wit-decisions", "wit-quarantine", "wit-ct-witnesses", "wit-ct-witness-key-map",
        "wit-ct-manifest", "wit-ct-meetings", "wit-ct-people", "wit-audit-v2",
        "wit-publication-index", "wit-receipts",
    )
    require_ledger_shards()
    return landed_witnesses()


def test_the_oracle_is_spicy_regs_own(rows) -> None:
    assert DIGEST_FIELDS == ORACLE_FIELDS
    event = json.loads(rows[0]["event_json"])
    event_id = event.pop("event_id")
    assert _oracle_digest(event) == event_id == rows[0]["event_id"]
    assert _oracle_digest({f: event["candidate"][f] for f in ORACLE_FIELDS}) == rows[0]["candidate_digest"]


def test_the_pinned_import_replays_clean_and_reconciles_to_the_plan(rows, landing) -> None:
    assert replay_problems(rows) == []
    r = landing.reconcile
    assert (r["rows"], r["witness_keys"], r["lobbyist_ids"], r["quarantined"]["pairs"]) == (
        EXPECTED["events"], EXPECTED["witness_keys"], EXPECTED["lobbyists"], EXPECTED["quarantined"])
    assert r["decisions"] == {"accepted": 3370}
    assert sum(r["witness_key_status"].values()) == 3288
    # 679a3112: five keys are superseded inside the release by a live key of the same meeting (one hop).
    assert r["witness_key_status"] == {"live": 3283, "redirected": 5, "ambiguous": 0, "unresolved": 0, "absent": 0}
    # Validity is unbounded upstream in every row and is carried verbatim, never synthesized.
    assert all(e["valid_from"] is None and e["valid_to"] is None for e in landing.events)
    assert all(e["validity_basis"].startswith("LDA None-None filing period") for e in landing.events)


def test_every_decision_is_queued_and_nothing_is_published(landing) -> None:
    queued = {category: [q for q in landing.queue if q["category"] == category]
              for category in (IMPORT_CATEGORY, QUARANTINE_CATEGORY)}
    assert (len(queued[IMPORT_CATEGORY]), len(queued[QUARANTINE_CATEGORY])) == (3370, 553)
    # Ratified v1 pairs close under the v1 mint ruling; Wave 2 witness v2 closes 522/553 quarantine rows
    # under owner-witness-v2-ratified-minted and keeps 31 held under owner-witness-quarantine-held.
    assert {landing.decided[q["queue_id"]] for q in queued[IMPORT_CATEGORY]} == {MINTED_RULING}
    assert Counter(landing.decided[q["queue_id"]] for q in queued[QUARANTINE_CATEGORY]) == {
        "owner-witness-v2-ratified-minted": 522,
        "owner-witness-quarantine-held": 31,
    }
    for q in landing.queue:
        assert (q["left_source_system"], q["right_source_system"], q["proposed"]) == (SYSTEM, "lda_lobbyist", "positive")
        assert q["method_version"] in (
            "spicy-regs-person-identity-review@1",
            "spicy-regs-person-identity-review@2",
        )
    # One queue row per accepted event, named by its locator; cross-source decisions name witness_keys only.
    assert {q["locator"] for q in queued[IMPORT_CATEGORY]} == {
        f"spicy-regs:person_identity_decisions#{e['event_id']}" for e in landing.events}
    assert {e["audience"] for e in landing.events} | {a["audience"] for a in landing.appearances} == {
        "internal_evidence_only"}
    assert all(e["rule"] == e["policy_version"] == RULE for e in landing.events)
    # The join surface carries no names, positions or biography text.
    assert set(landing.appearances[0]) == {"witness_key", "person_key", "occasion", "source", "event_id", "audience",
                                           "source_sha256"}


def _rewrite(row: dict, event: dict) -> None:
    row["event_json"] = json.dumps(event, sort_keys=True, ensure_ascii=False, separators=(",", ":"))


def test_a_flipped_quoted_span_byte_refuses_even_with_its_candidate_digest_recomputed(rows) -> None:
    mutated = copy.deepcopy(rows)
    row = mutated[7]
    event = json.loads(row["event_json"])
    span = event["candidate"]["quoted_span"]
    event["candidate"]["quoted_span"] = span[:-1] + chr(ord(span[-1]) ^ 1)
    event["candidate_digest"] = _oracle_digest({f: event["candidate"][f] for f in ORACLE_FIELDS})
    row["quoted_span"], row["candidate_digest"] = event["candidate"]["quoted_span"], event["candidate_digest"]
    _rewrite(row, event)
    assert any("event_id does not recompute" in p for p in replay_problems(mutated))


def test_a_broken_previous_event_id_refuses(rows) -> None:
    mutated = copy.deepcopy(rows)
    row = mutated[100]
    event = json.loads(row["event_json"])
    event["previous_event_id"] = row["previous_event_id"] = "sha256:" + "0" * 64
    _rewrite(row, event)
    problems = replay_problems(mutated)
    assert any("chain break" in p for p in problems), problems


def test_an_uppercased_witness_key_refuses(rows) -> None:
    mutated = copy.deepcopy(rows)
    mutated[3]["witness_key"] = mutated[3]["witness_key"].upper()
    problems = replay_problems(mutated)
    assert any("misfits the RefSpec" in p for p in problems) and any("column witness_key differs" in p for p in problems)


def test_two_swapped_events_refuse(rows) -> None:
    mutated = copy.deepcopy(rows)
    mutated[10]["event_ordinal"], mutated[11]["event_ordinal"] = mutated[11]["event_ordinal"], mutated[10]["event_ordinal"]
    assert any("chain break" in p for p in replay_problems(mutated))


def test_a_quarantined_pair_that_was_also_accepted_or_altered_refuses(rows) -> None:
    quarantined = json.loads(load_pins().bytes("wit-quarantine"))
    accepted = [(r["witness_key"], r["external_native_id"]) for r in rows]
    assert quarantine_problems(quarantined, accepted) == []
    tampered = copy.deepcopy(quarantined)
    tampered[0]["stated_org"] += " "
    assert any("content_digest does not recompute" in p for p in quarantine_problems(tampered, accepted))
    assert any("also an accepted decision" in p
               for p in quarantine_problems(quarantined, [*accepted, (quarantined[0]["witness_key"],
                                                                     quarantined[0]["external_native_id"])]))


def test_classification_follows_one_hop_only() -> None:
    ct = CtRelease(live={"a" * 16: {}, "b" * 16: {}}, superseded={"c" * 16: "a" * 16, "d" * 16: "e" * 16},
                   key_map={"f" * 16: {"status": "unambiguous", "witness_key": "b" * 16},
                            "0" * 16: {"status": "ambiguous", "witness_key": None},
                            "1" * 16: {"status": "unambiguous", "witness_key": "c" * 16},
                            "2" * 16: {"status": "unresolved", "witness_key": None}},
                   person_keys=frozenset(), chambers={})
    assert classify("a" * 16, ct) == ("live", "a" * 16)
    assert classify("c" * 16, ct) == ("redirected", "a" * 16)  # superseded inside the release
    assert classify("f" * 16, ct) == ("redirected", "b" * 16)  # an earlier release's key
    assert classify("d" * 16, ct) == ("unresolved", None)  # its target is not live
    assert classify("1" * 16, ct) == ("unresolved", None)  # a second hop is never walked
    assert classify("0" * 16, ct) == ("ambiguous", None)
    assert classify("2" * 16, ct) == ("unresolved", None)
    assert classify("9" * 16, ct) == ("absent", None)


def test_mint_on_demand_lands_one_person_per_ratified_component(landing) -> None:
    """Owner rulings 3, 4 & Wave 2 witness v2 (seed-v32): 1,464 specs (1,463 active components + 1 retired
    merged Robert A. Armitage anchor), every key and lobbyist ID on exactly one active person, one owner-ratified
    positive per accepted event (3,370 v1 E4 retracted + 3,370 v1 E5 + 522 v2 E5 = 7,262 judgements). The
    publication rule publishes a person and its E5 positives unless one of the 31 remaining held quarantined
    pairs names one of its values (6 active + 1 merged = 7 people, 14 v1 + 4 v2 = 18 active positives stay internal)."""
    from datetime import UTC, datetime

    assert len(landing.specs) == 1464
    active_specs = [s for s in landing.specs if s["row"]["status"] == "active"]
    merged_specs = [s for s in landing.specs if s["row"]["status"] == "merged"]
    assert len(active_specs) == 1463 and len(merged_specs) == 1
    held = [(spec["anchor"], i[0], i[1]) for spec in active_specs for i in spec["identifiers"]]
    assert len({(s, v) for _, s, v in held}) == len(held)  # one owner per value
    assert {s: sum(1 for _, x, _ in held if x == s) for s in (SYSTEM, LOBBYIST)} == {SYSTEM: 3744, LOBBYIST: 1528}
    audience = {spec["anchor"]: spec["row"]["audience"] for spec in active_specs}
    assert Counter(audience.values()) == {"publishable": 1457, "internal_evidence_only": 6}
    assert all(spec["anchor"][0] == LOBBYIST and spec["anchor"] == (LOBBYIST, min(
        (i[1] for i in spec["identifiers"] if i[0] == LOBBYIST), key=int)) for spec in active_specs)
    owner = {(s, v): anchor for anchor, s, v in held}
    held_quarantined = {(q["left_source_system"], q["left_source_identifier"]) for q in landing.queue
                        if q["category"] == QUARANTINE_CATEGORY
                        and landing.decided[q["queue_id"]] == "owner-witness-quarantine-held"} | {
        (q["right_source_system"], q["right_source_identifier"]) for q in landing.queue
        if q["category"] == QUARANTINE_CATEGORY
        and landing.decided[q["queue_id"]] == "owner-witness-quarantine-held"}
    touched = {owner[node] for node in held_quarantined if node in owner}
    assert {a for a, tier in audience.items() if tier == "internal_evidence_only"} == touched
    assert len(landing.judgements) == 7262
    regrade = datetime(2026, 12, 6, 12, tzinfo=UTC)
    v1_judgements = [j for j in landing.judgements if j["method"] == "spicy-regs-person-identity-review@1"]
    v2_judgements = [j for j in landing.judgements if j["method"] == "spicy-regs-person-identity-review@2"]
    assert len(v1_judgements) == 6740 and len(v2_judgements) == 522
    old, new = v1_judgements[0::2], v1_judgements[1::2]
    for e4, e5 in zip(old, new, strict=True):
        assert owner[e4["left"]] == owner[e4["right"]] and (e4["left"], e4["right"]) == (e5["left"], e5["right"])
        assert (e4["actor"], e4["method"], e4["grade"], e4["audience"], e4["retracted_at"]) == (
            "owner:rule-ratification@2026-12-05", "spicy-regs-person-identity-review@1", "E4", "internal_evidence_only",
            regrade)
        assert (e5["actor"], e5["method"], e5["grade"], e5["created_at"], e5.get("retracted_at")) == (
            e4["actor"], e4["method"], "E5", regrade, None)
        assert e5["audience"] == audience[owner[e5["left"]]]  # never more public than its person
    for e5 in v2_judgements:
        assert owner[e5["left"]] == owner[e5["right"]]
        assert e5["grade"] == "E5" and e5.get("retracted_at") is None
        assert e5["audience"] == audience[owner[e5["left"]]]
    assert Counter(j["audience"] for j in new) == {"publishable": 3356, "internal_evidence_only": 14}
    assert Counter(j["audience"] for j in v2_judgements) == {"publishable": 518, "internal_evidence_only": 4}
    assert max(len(spec["identifiers"]) for spec in active_specs) <= MAX_COMPONENT_NODES
    assert not [q for q in landing.queue if q["category"] == "witness-component-oversize"]  # largest is 54 nodes
    # The 31 remaining held quarantined pairs never become judgements.
    held_pairs = {(q["left_source_identifier"], q["right_source_identifier"])
                  for q in landing.queue
                  if q["category"] == QUARANTINE_CATEGORY
                  and landing.decided[q["queue_id"]] == "owner-witness-quarantine-held"}
    assert len(held_pairs) == 31
    assert not held_pairs & {(j["left"][1], j["right"][1]) for j in landing.judgements}


def _event(key: str, lobbyist: str, name: str = "A Witness") -> dict:
    return {"event_id": f"sha256:{key}{lobbyist}", "witness_key": key, "external_native_id": f"lda_lobbyist:{lobbyist}",
            "stated_name": name, "reason": "r", "evidence_json": "[]", "decided_at": "t", "reviewer": "x"}


def test_components_join_only_through_ratified_pairs() -> None:
    assert components([("a" * 16, "7"), ("b" * 16, "7"), ("c" * 16, "10"), ("c" * 16, "9")]) == [
        (["a" * 16, "b" * 16], ["7"]), (["c" * 16], ["9", "10"])]


def test_mint_refuses_an_oversized_component_and_a_redirect_across_components() -> None:
    # Owner ruling 6 (2026-12-06): 150 keys + 1 lobbyist = 151 nodes still refuses.
    star = [_event(f"{n:016x}", "1") for n in range(MAX_COMPONENT_NODES)]
    status = {e["witness_key"]: ("live", e["witness_key"]) for e in star}
    with pytest.raises(ValueError, match="over 150 nodes"):
        mint(star, status, "0" * 64)
    two = [_event("a" * 16, "1"), _event("b" * 16, "2")]
    with pytest.raises(ValueError, match="would join two ratified components"):
        mint(two, {"a" * 16: ("redirected", "b" * 16), "b" * 16: ("live", "b" * 16)}, "0" * 64)
    # A redirect to a key no ratified pair names stays on its own person; the most printed name wins.
    specs, judgements, claims, flags = mint([_event("a" * 16, "1", "Jo Doe"), _event("c" * 16, "1", "Jo Doe"),
                                      _event("d" * 16, "1", "J. Doe")],
                                     {"a" * 16: ("redirected", "e" * 16), "c" * 16: ("live", "c" * 16),
                                      "d" * 16: ("live", "d" * 16)}, "0" * 64)
    assert [(s["anchor"], s["row"]["canonical_name"], sorted(i[1] for i in s["identifiers"])) for s in specs] == [
        ((LOBBYIST, "1"), "Jo Doe", ["1", "a" * 16, "c" * 16, "d" * 16, "e" * 16])]
    assert (len(judgements), len(claims), flags) == (6, 6, [])


def test_a_component_over_60_nodes_mints_and_writes_one_held_flag_row() -> None:
    """Owner ruling 6 (2026-12-06, ss-37fx): 60 keys + 1 lobbyist = 61 nodes no longer refuses; it lands as one person
    and one held witness-component-oversize row naming its anchor and node count. 60 nodes writes none."""
    from spicyentities.rulings import rule_queue
    from spicyentities.witnesses import OVERSIZE_CATEGORY, OVERSIZE_FLAG_NODES

    for keys, expected in ((OVERSIZE_FLAG_NODES - 1, 0), (OVERSIZE_FLAG_NODES, 1), (MAX_COMPONENT_NODES - 1, 1)):
        star = [_event(f"{n:016x}", "7") for n in range(keys)]
        specs, judgements, _, flags = mint(star, {e["witness_key"]: ("live", e["witness_key"]) for e in star}, "0" * 64)
        assert (len(specs), len(judgements), len(flags)) == (1, 2 * keys, expected)
    flag, = flags
    assert (flag["category"], flag["left_source_system"], flag["left_source_identifier"], flag["right_source_system"]) == (
        OVERSIZE_CATEGORY, LOBBYIST, "7", None)
    assert json.loads(flag["detail"]) == {"anchor": "lda_lobbyist:7", "nodes": 150, "witness_keys": 149,
                                          "lobbyist_ids": 1}
    ruled, = rule_queue(flags, {flag["queue_id"]: "owner-witness-component-oversize-held"})
    assert (ruled["disposition"], ruled["ruling"]) == ("held", "owner-witness-component-oversize-held")


def test_a_quarantine_touched_component_stays_internal_with_its_positives() -> None:
    """owner-witness-publication@2026-12-06: ratified links publish; a person holding a value a quarantined pair names
    stays internal, and so do its E5 positives (a judgement is never more public than its person)."""
    events = [_event("a" * 16, "1"), _event("b" * 16, "2")]
    specs, judgements, _, _ = mint(events, {e["witness_key"]: ("live", e["witness_key"]) for e in events}, "0" * 64,
                                   frozenset({(LOBBYIST, "2")}))
    assert [(s["anchor"], s["row"]["audience"]) for s in specs] == [
        ((LOBBYIST, "1"), "publishable"), ((LOBBYIST, "2"), "internal_evidence_only")]
    assert [(j["right"][1], j["grade"], j["audience"], j.get("retracted_at") is None) for j in judgements] == [
        ("1", "E4", "internal_evidence_only", False), ("1", "E5", "publishable", True),
        ("2", "E4", "internal_evidence_only", False), ("2", "E5", "internal_evidence_only", True)]


def test_partial_wave2_witness_pins_refuse_fail_closed() -> None:
    """P1-2: landed_witnesses() refuses when only one of wit-ct-people / wit-audit-v2 is pinned."""
    from spicyentities.bundles import Pins

    require_phase2_bundles(
        "wit-decisions", "wit-quarantine", "wit-ct-witnesses", "wit-ct-witness-key-map",
        "wit-ct-manifest", "wit-ct-meetings", "wit-ct-people", "wit-audit-v2",
        "wit-publication-index", "wit-receipts",
    )
    pins = load_pins()
    for drop in ("wit-ct-people", "wit-audit-v2"):
        partial = Pins({k: v for k, v in pins.items() if k != drop}, pins.key)
        with pytest.raises(ValueError, match=f"Partial Wave 2 witness pin set.*{drop}"):
            landed_witnesses(partial)
