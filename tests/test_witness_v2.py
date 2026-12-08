"""Unit and pinned-bundle tests for `spicyentities.witness_v2` (`person-identity-review/2`, ss-szz0)."""

from __future__ import annotations

import json
from datetime import date
from hashlib import sha256
from pathlib import Path
from typing import Any

import pytest

from spicyentities.bundles import BundleFile, Pins, load_pins
from spicyentities.guards import anchor_recovery_systems
from spicyentities.ledger import EntityClaim, Ledger, load_ledger
from spicyentities.precision import POST_ESTIMATE_AUDIT_REGISTRY, precision_gate
from spicyentities.witness_v2 import (
    AUDIT_BYTES_V2,
    AUDIT_N_H,
    AUDIT_PIN_V2,
    AUDIT_REL_PATH,
    AUDIT_SAMPLE_SIZE,
    AUDIT_SHA256_V2,
    AUDIT_SUCCESSES,
    BUCKET_INITIAL_MIDDLE,
    BUCKET_TEMPORAL_GAP,
    BUCKET_UNDATED,
    CT_PEOPLE_BYTES,
    CT_PEOPLE_REL_PATH,
    CT_PEOPLE_ROWS,
    CT_PEOPLE_SHA256,
    EXPECTED_V2,
    GRADE_V2,
    HELD_RULING_V2,
    METHOD_V2,
    MINTED_RULING_V2,
    RATIFIED_ACTOR_V2,
    STRATUM_V2,
    RedirectPlan,
    audit_registry_entry,
    draw_stratified_audit_sample,
    evaluate_quarantined_candidate,
    load_ct_people_first_seen,
    mint_combined_v2,
    recover_quarantined_witnesses,
)
from spicyentities.witnesses import (
    DIGEST_FIELDS,
    INTERNAL,
    LOBBYIST,
    SYSTEM,
    digest,
)
from _artifacts import require_ledger_shards, require_phase2_bundles


def _make_candidate(
    *,
    witness_key: str = "155af5c015053006",
    lda_id: str = "148147",
    stated_name: str = "Aaron Mintzes",
    lda_stated_name: str = "AARON MINTZES",
    org_key: str = "earthworks",
    stated_org: str = "Earthworks",
    lda_matched_org: str = "EARTHWORKS",
    quarantine_reasons: list[str] | None = None,
    middle_guard: str = "both_unstated",
    suffix_guard: str = "both_unstated",
    witness_middle_initial: str = "",
    lda_middle_initial: str = "",
    witness_suffix: str = "",
    lda_suffix: str = "",
    hearing_date: str | None = "2018-02-15",
    temporal_gap_years: int | None = 6,
) -> dict[str, Any]:
    ext = f"lda_lobbyist:{lda_id}"
    row: dict[str, Any] = {
        "rule_version": "person-identity-review/1",
        "candidate_id": f"lda_witness:{witness_key}:{ext}",
        "subject_kind": SYSTEM,
        "witness_key": witness_key,
        "relation": "same_person",
        "external_native_id": ext,
        "stated_name": stated_name,
        "stated_org": stated_org,
        "body_sha256": "sha256:" + "a" * 64,
        "page_or_offset": "house_xml:panel[1]/witness[1]",
        "quoted_span": f"CT witness '{stated_name}' ({stated_org})",
        "release_id": "679a31123e4dee717043efe5090834c111364b6fd81655c89ee2f1bb916f06bf",
        "source_generation_digest": "sha256:" + "b" * 64,
        "org_key": org_key,
        "lda_matched_org": lda_matched_org,
        "lda_matched_role": "client+registrant",
        "lda_stated_name": lda_stated_name,
        "witness_middle_initial": witness_middle_initial,
        "lda_middle_initial": lda_middle_initial,
        "witness_suffix": witness_suffix,
        "lda_suffix": lda_suffix,
        "middle_guard": middle_guard,
        "suffix_guard": suffix_guard,
        "hearing_date": hearing_date,
        "temporal_gap_years": temporal_gap_years,
        "lda_filing_years": [2024, 2025],
        "lda_filing_count": 4,
        "auto_publish_disposition": "manual_review_quarantine",
        "quarantine_reasons": quarantine_reasons if quarantine_reasons is not None else [BUCKET_TEMPORAL_GAP],
    }
    row["content_digest"] = digest({f: row.get(f) for f in DIGEST_FIELDS})
    return row


# --- Synthetic unit tests: deterministic recovery predicate ---------------------------------------


def test_temporal_gap_recovered_with_org_corroboration_and_zero_conflict() -> None:
    cand = _make_candidate(quarantine_reasons=[BUCKET_TEMPORAL_GAP])
    dec = evaluate_quarantined_candidate(cand)
    assert dec.recovered is True
    assert dec.bucket == BUCKET_TEMPORAL_GAP
    assert dec.cleared_reasons == (BUCKET_TEMPORAL_GAP,)
    assert dec.uncleared_reasons == ()
    assert dec.hold_reason is None


@pytest.mark.parametrize(
    "overrides,expected_hold",
    [
        ({"middle_guard": "conflict"}, "middle_guard_conflict"),
        ({"suffix_guard": "conflict"}, "suffix_guard_conflict"),
        ({"org_key": ""}, "missing_org_corroboration"),
        ({"lda_matched_org": "   "}, "missing_org_corroboration"),
        ({"stated_name": "John A. Smith", "lda_stated_name": "JOHN B SMITH"}, "middle_name_conflict"),
        ({"stated_name": "John Allen Smith", "lda_stated_name": "JOHN ANDREW SMITH"}, "middle_name_conflict"),
        ({"witness_middle_initial": "a", "lda_middle_initial": "b"}, "middle_name_conflict"),
        ({"stated_name": "John Smith Jr.", "lda_stated_name": "JOHN SMITH SR"}, "suffix_conflict"),
        ({"witness_suffix": "jr", "lda_suffix": "iii"}, "suffix_conflict"),
        ({"quarantine_reasons": ["future_unknown_reason"]}, "unsupported_quarantine_reason:future_unknown_reason"),
        ({"quarantine_reasons": []}, "missing_quarantine_reasons"),
    ],
)
def test_recovery_predicate_fails_closed_on_conflicts_or_missing_corroboration(
    overrides: dict[str, Any], expected_hold: str
) -> None:
    cand = _make_candidate(**overrides)
    dec = evaluate_quarantined_candidate(cand)
    assert dec.recovered is False
    assert dec.bucket is None
    assert dec.hold_reason == expected_hold


def test_undated_uncorroborated_recovers_only_with_ct_first_seen_date() -> None:
    cand = _make_candidate(
        witness_key="03a510bf6996d837",
        quarantine_reasons=[BUCKET_UNDATED],
        hearing_date=None,
        temporal_gap_years=None,
    )
    dec_dated = evaluate_quarantined_candidate(
        cand,
        witness_first_seen={"03a510bf6996d837": ("pk00000000000001", date(2003, 4, 3))},
    )
    assert dec_dated.recovered is True
    assert dec_dated.bucket == BUCKET_UNDATED
    assert dec_dated.ct_first_seen_date == date(2003, 4, 3)

    dec_null = evaluate_quarantined_candidate(
        cand,
        witness_first_seen={"03a510bf6996d837": ("pk00000000000001", None)},
    )
    assert dec_null.recovered is False
    assert dec_null.hold_reason == "ct_first_seen_date_null"

    dec_missing = evaluate_quarantined_candidate(cand, witness_first_seen={})
    assert dec_missing.recovered is False
    assert dec_missing.hold_reason == "ct_first_seen_date_null"


def test_initial_only_first_name_f_middle_last_recovers_and_true_initial_holds() -> None:
    # F. Middle Last recovers (both single reason and combined with temporal_gap_exceeds_5y)
    dylla = _make_candidate(
        witness_key="3965bae9e0784f17",
        lda_id="9219",
        stated_name="H. Frederick Dylla",
        lda_stated_name="mr H FREDERICK DYLLA",
        quarantine_reasons=[BUCKET_INITIAL_MIDDLE],
    )
    dec_dylla = evaluate_quarantined_candidate(dylla)
    assert dec_dylla.recovered is True
    assert dec_dylla.bucket == BUCKET_INITIAL_MIDDLE

    dodge = _make_candidate(
        witness_key="496ce7becba744fd",
        lda_id="44926",
        stated_name="R. Stanton Dodge",
        lda_stated_name="mr R STANTON DODGE",
        quarantine_reasons=[BUCKET_INITIAL_MIDDLE, BUCKET_TEMPORAL_GAP],
    )
    dec_dodge = evaluate_quarantined_candidate(dodge)
    assert dec_dodge.recovered is True
    assert dec_dodge.bucket == BUCKET_INITIAL_MIDDLE
    assert dec_dodge.cleared_reasons == (BUCKET_INITIAL_MIDDLE, BUCKET_TEMPORAL_GAP)

    # True initial-only given names MUST remain held!
    for stated, lda in (
        ("C. Patti", "C JAMES PATTI"),
        ("C. Webb", "C EDWIN WEBB"),
        ("J. Grossman", "J DAVID GROSSMAN"),
        ("A. Frederick Dylla", "mr H FREDERICK DYLLA"),  # mismatched initial
        ("H. Frederick Dylla", "mr H FREDERICK SMITH"),  # mismatched surname
    ):
        cand = _make_candidate(
            stated_name=stated,
            lda_stated_name=lda,
            quarantine_reasons=[BUCKET_INITIAL_MIDDLE],
        )
        dec = evaluate_quarantined_candidate(cand)
        assert dec.recovered is False, f"{stated!r} vs {lda!r} should remain held"
        assert dec.hold_reason == "true_initial_only_given"


# --- Synthetic unit tests: multi-anchor merge detection & ledger.resolve() ------------------------


def test_multi_anchor_merge_emits_1hop_redirect_plans_and_resolves_in_ledger() -> None:
    # Simulate 2-anchor merge (Armitage-like) and 3-anchor merge, plus 1 single-anchor re-anchor
    ledger = Ledger(
        path=Path("/dev/null"),
        by_anchor={
            ("person", LOBBYIST, "23181"): "person:0ebf7c7d46ae849b",
            ("person", LOBBYIST, "62862"): "person:f7e7638c076b4ab1",
            ("person", LOBBYIST, "100"): "person:aaaaaaaaaaaaaaaa",
            ("person", LOBBYIST, "200"): "person:bbbbbbbbbbbbbbbb",
            ("person", LOBBYIST, "300"): "person:cccccccccccccccc",
            ("person", LOBBYIST, "45257"): "person:e066f948c3a39007",
        },
        head_sha256="0" * 64,
    )

    v1_accepted = [
        {"witness_key": "5ea3bc481247b559", "external_native_id": "lda_lobbyist:23181", "stated_name": "Robert A. Armitage"},
        {"witness_key": "b29287d729b57042", "external_native_id": "lda_lobbyist:62862", "stated_name": "Robert A. Armitage"},
        {"witness_key": "1111111111111111", "external_native_id": "lda_lobbyist:100", "stated_name": "Triple Merge"},
        {"witness_key": "2222222222222222", "external_native_id": "lda_lobbyist:200", "stated_name": "Triple Merge"},
        {"witness_key": "3333333333333333", "external_native_id": "lda_lobbyist:300", "stated_name": "Triple Merge"},
        {"witness_key": "2dc17074238b69c8", "external_native_id": "lda_lobbyist:45257", "stated_name": "Shenan Atcitty"},
    ]
    v2_recovered = [
        _make_candidate(witness_key="5ea3bc481247b559", lda_id="62862", stated_name="Robert A. Armitage", lda_stated_name="ROBERT ALLEN ARMITAGE"),
        _make_candidate(witness_key="1111111111111111", lda_id="200", stated_name="Triple Merge", lda_stated_name="TRIPLE MERGE"),
        _make_candidate(witness_key="2222222222222222", lda_id="300", stated_name="Triple Merge", lda_stated_name="TRIPLE MERGE"),
        _make_candidate(witness_key="2dc17074238b69c8", lda_id="4071", stated_name="Shenan Atcitty", lda_stated_name="SHENAN R ATCITTY"),
    ]
    dec_by_id = {c["candidate_id"]: evaluate_quarantined_candidate(c) for c in v2_recovered}
    all_wkeys = {r["witness_key"] for r in (*v1_accepted, *v2_recovered)}
    status = {k: ("live", k) for k in all_wkeys}

    specs, judgements, claims_out, flags, plans, reanchored = mint_combined_v2(
        v1_accepted,
        v2_recovered,
        dec_by_id,
        status,
        "a" * 64,
        withheld=frozenset(),
        ledger=ledger,
    )

    assert flags == []
    assert len(judgements) == 4
    assert all(j["grade"] == GRADE_V2 and j["method"] == METHOD_V2 and j["actor"] == RATIFIED_ACTOR_V2 for j in judgements)
    assert len(claims_out) == 8

    # Exact 3 RedirectPlans: 1 for Armitage (62862 -> 23181) + 2 one-hop plans for Triple Merge (200 -> 100, 300 -> 100)
    assert len(plans) == 3
    by_sup = {p.superseded_id: p for p in plans}
    assert by_sup["person:f7e7638c076b4ab1"] == RedirectPlan(
        superseded_id="person:f7e7638c076b4ab1",
        current_id="person:0ebf7c7d46ae849b",
        surviving_anchor=(LOBBYIST, "23181"),
        merged_anchors=((LOBBYIST, "62862"),),
        reason="merged",
        superseded_anchor=(LOBBYIST, "62862"),
        since=by_sup["person:f7e7638c076b4ab1"].since,
        evidence=by_sup["person:f7e7638c076b4ab1"].evidence,
    )
    # 3-anchor merge must be strictly 1-hop (both 200 and 300 point directly to 100, never 300 -> 200)
    assert by_sup["person:bbbbbbbbbbbbbbbb"].current_id == "person:aaaaaaaaaaaaaaaa"
    assert by_sup["person:cccccccccccccccc"].current_id == "person:aaaaaaaaaaaaaaaa"
    assert by_sup["person:bbbbbbbbbbbbbbbb"].merged_anchors == ((LOBBYIST, "200"), (LOBBYIST, "300"))
    assert by_sup["person:cccccccccccccccc"].merged_anchors == ((LOBBYIST, "200"), (LOBBYIST, "300"))

    # Re-anchored single-anchor component detected
    assert len(reanchored) == 1
    assert reanchored[0]["entity_id"] == "person:e066f948c3a39007"
    assert reanchored[0]["new_lowest_anchor"] == "lda_lobbyist:4071"

    # Retired merged specs carry status='merged', identifiers=[], redirect, and merged lifecycle event
    merged_specs = [s for s in specs if s["row"]["status"] == "merged"]
    assert len(merged_specs) == 3
    for ms in merged_specs:
        assert ms["identifiers"] == []
        assert ms["row"]["audience"] == INTERNAL
        assert ms["redirect"][1] == "merged"
        assert ms["events"][0][0] == "merged"

    # CRITICAL: ledger.resolve() must succeed with ZERO multi-ID conflicts!
    entity_claims = [
        EntityClaim(s["kind"], s["anchor"], tuple((sys, val) for sys, val, *_ in s["identifiers"]))
        for s in specs
    ]
    resolved, missing = ledger.resolve(entity_claims, recovery_systems=anchor_recovery_systems())
    assert missing == []
    assert resolved[(LOBBYIST, "23181")] == "person:0ebf7c7d46ae849b"
    assert resolved[(LOBBYIST, "62862")] == "person:f7e7638c076b4ab1"
    assert resolved[(LOBBYIST, "100")] == "person:aaaaaaaaaaaaaaaa"
    assert resolved[(LOBBYIST, "200")] == "person:bbbbbbbbbbbbbbbb"
    assert resolved[(LOBBYIST, "300")] == "person:cccccccccccccccc"
    assert resolved[(LOBBYIST, "4071")] == "person:e066f948c3a39007"


def test_stratified_audit_sampler_is_deterministic() -> None:
    recovered = [
        _make_candidate(witness_key=f"{i:016x}", lda_id=str(1000 + i), quarantine_reasons=[BUCKET_TEMPORAL_GAP])
        for i in range(10)
    ] + [
        _make_candidate(
            witness_key=f"{100 + i:016x}",
            lda_id=str(2000 + i),
            quarantine_reasons=[BUCKET_UNDATED],
            hearing_date=None,
        )
        for i in range(5)
    ] + [
        _make_candidate(
            witness_key="3965bae9e0784f17",
            lda_id="9219",
            stated_name="H. Frederick Dylla",
            lda_stated_name="mr H FREDERICK DYLLA",
            quarantine_reasons=[BUCKET_INITIAL_MIDDLE],
        )
    ]
    wfs = {f"{100 + i:016x}": ("pk1", date(2010, 1, 1)) for i in range(5)}
    dec_by_id = {c["candidate_id"]: evaluate_quarantined_candidate(c, witness_first_seen=wfs) for c in recovered}
    quotas = {BUCKET_TEMPORAL_GAP: 4, BUCKET_UNDATED: 2, BUCKET_INITIAL_MIDDLE: 1}
    s1 = draw_stratified_audit_sample(recovered, dec_by_id, quotas=quotas, seed="unit-test-seed")
    s2 = draw_stratified_audit_sample(list(reversed(recovered)), dec_by_id, quotas=quotas, seed="unit-test-seed")
    assert s1 == s2
    assert len(s1) == 7
    assert [r["bucket"] for r in s1].count(BUCKET_TEMPORAL_GAP) == 4
    assert [r["bucket"] for r in s1].count(BUCKET_UNDATED) == 2
    assert [r["bucket"] for r in s1].count(BUCKET_INITIAL_MIDDLE) == 1


# --- Live pinned-bundle verification tests --------------------------------------------------------


def test_live_pinned_ct_people_and_witness_v2_recovery_and_merge() -> None:
    require_phase2_bundles("wit-decisions", "wit-quarantine", "wit-ct-manifest", "wit-ct-witnesses", "wit-ct-witness-key-map", "wit-ct-meetings")
    require_ledger_shards()

    pins = load_pins()
    ct_people_path = Path(pins.key[0]) / CT_PEOPLE_REL_PATH
    if not ct_people_path.is_file():
        pytest.skip(f"requires acquired CT people parquet: {ct_people_path}")

    # Verify exact SHA-256, byte size, and row count of pinned CT people.parquet
    raw_people = ct_people_path.read_bytes()
    assert len(raw_people) == CT_PEOPLE_BYTES
    assert sha256(raw_people).hexdigest() == CT_PEOPLE_SHA256
    people_map = load_ct_people_first_seen(pins, ct_people_path=ct_people_path)
    assert len(people_map) == CT_PEOPLE_ROWS

    ledger = load_ledger()
    landing = recover_quarantined_witnesses(pins, ledger=ledger, ct_people_path=ct_people_path)

    # Exact live counts
    assert landing.reconcile["counts"] == dict(EXPECTED_V2)
    assert landing.reconcile["recovered_by_bucket"] == {
        BUCKET_TEMPORAL_GAP: 436,
        BUCKET_UNDATED: 88,
        BUCKET_INITIAL_MIDDLE: 3,
    }
    assert len(landing.recovered) == 527
    assert len(landing.held) == 26
    assert len(landing.judgements) == 527
    assert len(landing.claims) == 1054

    # Verify the 3 true initial-only held names and 3 F. Middle Last recovered names
    held_names = sorted(c["stated_name"] for c in landing.held if BUCKET_INITIAL_MIDDLE in c["quarantine_reasons"])
    assert held_names == ["C. Patti", "C. Webb", "J. Grossman"]
    rec_initial_names = sorted(
        c["stated_name"] for c in landing.recovered if BUCKET_INITIAL_MIDDLE in c["quarantine_reasons"]
    )
    assert rec_initial_names == ["H. Frederick Dylla", "R. Stanton Dodge", "R. Stanton Dodge"]

    # Verify Robert A. Armitage multi-anchor merge RedirectPlan
    assert len(landing.redirect_plans) == 1
    armitage = landing.redirect_plans[0]
    assert armitage.superseded_id == "person:f7e7638c076b4ab1"
    assert armitage.current_id == "person:0ebf7c7d46ae849b"
    assert armitage.surviving_anchor == (LOBBYIST, "23181")
    assert armitage.superseded_anchor == (LOBBYIST, "62862")
    assert armitage.merged_anchors == ((LOBBYIST, "62862"),)
    assert armitage.reason == "merged"

    # Verify every queue ruling maps cleanly to MINTED_RULING_V2 (527) or HELD_RULING_V2 (26)
    assert sum(v == MINTED_RULING_V2 for v in landing.decided.values()) == 527
    assert sum(v == HELD_RULING_V2 for v in landing.decided.values()) == 26

    # CRITICAL: Prove ledger.resolve() succeeds across all 1,467 emitted witness specs (0 crashes!)
    claims = [
        EntityClaim(s["kind"], s["anchor"], tuple((sys, val) for sys, val, *_ in s["identifiers"]))
        for s in landing.specs
    ]
    resolved, missing = ledger.resolve(claims, recovery_systems=anchor_recovery_systems())
    assert len(resolved) == 1364
    assert len(missing) == 103
    assert resolved[(LOBBYIST, "23181")] == "person:0ebf7c7d46ae849b"
    assert resolved[(LOBBYIST, "62862")] == "person:f7e7638c076b4ab1"


def test_live_blind_audit_receipt_validates_and_passes_precision_gate() -> None:
    require_phase2_bundles("est-v3", "est-labels-a", "est-labels-b", "est-b2-labels-a", "est-b2-labels-b", "wit-audit-20")
    pins = load_pins()
    audit_path = Path(pins.key[0]) / AUDIT_REL_PATH
    if not audit_path.is_file():
        pytest.skip(f"requires witness v2 blind audit receipt: {audit_path}")

    raw = audit_path.read_bytes()
    assert len(raw) == AUDIT_BYTES_V2
    assert sha256(raw).hexdigest() == AUDIT_SHA256_V2

    entry = audit_registry_entry()
    assert entry.validator is not None
    entry.validator(raw)

    payload = json.loads(raw)
    assert payload["stratum"] == STRATUM_V2
    assert payload["stratum_key"] == STRATUM_V2
    assert payload["N"] == AUDIT_N_H
    assert payload["N_h"] == AUDIT_N_H
    assert payload["n"] == AUDIT_SAMPLE_SIZE
    assert payload["successes"] == AUDIT_SUCCESSES
    assert payload["errors"] == 0
    assert payload["census"] is False
    assert len(payload["sample"]) == 50
    assert all(row["verdict"] == "SAME" and row["rationale"].strip() for row in payload["sample"])

    # Verify precision_gate accepts the new audit entry seamlessly!
    ext_files = dict(pins)
    ext_files[AUDIT_PIN_V2] = BundleFile(
        AUDIT_PIN_V2, "WIT-S1", audit_path, AUDIT_SHA256_V2, AUDIT_BYTES_V2, None, payload["audited_at"]
    )
    ext_pins = Pins(ext_files, pins.key)

    res = precision_gate(ext_pins, post_estimate_registry=(*POST_ESTIMATE_AUDIT_REGISTRY, entry))
    assert res["one_sided_lower"] >= 0.992
    assert res["audit_pins"][AUDIT_PIN_V2] == AUDIT_SHA256_V2
