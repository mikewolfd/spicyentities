"""Unit and pinned-bundle tests for `spicyentities.witness_v2` (`person-identity-review/2`, ss-szz0)."""

from __future__ import annotations

import json
from datetime import date
from hashlib import sha256
from pathlib import Path
from typing import Any

import pytest

from _artifacts import require_ledger_shards, require_phase2_bundles
from spicyentities.bundles import BundleFile, Pins, load_pins
from spicyentities.guards import anchor_recovery_systems
from spicyentities.ledger import EntityClaim, Ledger, load_ledger
from spicyentities.precision import POST_ESTIMATE_AUDIT_REGISTRY, precision_gate
from spicyentities.rulings import S8_REKIND_SINCE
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
    DEFAULT_MERGE_SINCE,
    EXPECTED_V2,
    GRADE_V2,
    HELD_RULING_V2,
    MAX_TEMPORAL_GAP_YEARS,
    METHOD_V2,
    MINTED_RULING_V2,
    RATIFIED_ACTOR_V2,
    STRATUM_V2,
    RedirectPlan,
    audit_registry_entry,
    draw_stratified_audit_sample,
    evaluate_quarantined_candidate,
    filter_component_conflicts,
    load_ct_people_first_seen,
    mint_combined_v2,
    recover_quarantined_witnesses,
    refresh_v1_judgements,
)
from spicyentities.witnesses import (
    DIGEST_FIELDS,
    INTERNAL,
    LOBBYIST,
    PUBLISHABLE,
    SYSTEM,
    digest,
    landed_witnesses,
)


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
    lda_filing_years: list[int] | None = None,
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
        "lda_filing_years": lda_filing_years if lda_filing_years is not None else [2024, 2025],
        "lda_filing_count": 4,
        "auto_publish_disposition": "manual_review_quarantine",
        "quarantine_reasons": quarantine_reasons if quarantine_reasons is not None else [BUCKET_TEMPORAL_GAP],
    }
    row["content_digest"] = digest({f: row.get(f) for f in DIGEST_FIELDS})
    return row


# --- Synthetic unit tests: deterministic recovery predicate (P0-2, P1-4) --------------------------


def test_temporal_gap_recovered_within_20y_and_rejected_above_20y() -> None:
    cand_ok = _make_candidate(quarantine_reasons=[BUCKET_TEMPORAL_GAP], temporal_gap_years=20)
    dec_ok = evaluate_quarantined_candidate(cand_ok)
    assert dec_ok.recovered is True
    assert dec_ok.bucket == BUCKET_TEMPORAL_GAP
    assert dec_ok.cleared_reasons == (BUCKET_TEMPORAL_GAP,)

    # P0-2: 26y father-son gap (James Williams Sr. 1999 vs Jr. 2025) MUST be held!
    cand_26 = _make_candidate(
        stated_name="James Williams",
        lda_stated_name="JAMES A WILLIAMS",
        quarantine_reasons=[BUCKET_TEMPORAL_GAP],
        temporal_gap_years=26,
    )
    dec_26 = evaluate_quarantined_candidate(cand_26)
    assert dec_26.recovered is False
    assert dec_26.hold_reason == f"temporal_gap_exceeds_{MAX_TEMPORAL_GAP_YEARS}y"

    # Missing temporal_gap_years fails closed
    cand_none = _make_candidate(quarantine_reasons=[BUCKET_TEMPORAL_GAP], temporal_gap_years=None)
    assert evaluate_quarantined_candidate(cand_none).hold_reason == "missing_or_invalid_temporal_gap"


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
        # P1-4 self-contained guards across ALL buckets (even without initial_only_first_name tag)
        ({"stated_name": "J. Smith", "lda_stated_name": "J DAVID SMITH"}, "true_initial_only_given"),
        ({"stated_name": "John Smith", "lda_stated_name": "JOHN JONES"}, "surname_mismatch"),
        ({"stated_name": "Alice Smith", "lda_stated_name": "ROBERT SMITH"}, "given_name_mismatch"),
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


def test_hyphenated_compound_surname_still_compatible() -> None:
    cand = _make_candidate(
        stated_name="Marcia Johnson-Blanco",
        lda_stated_name="MARCIA JOHNSON BLANCO",
        quarantine_reasons=[BUCKET_TEMPORAL_GAP],
        temporal_gap_years=10,
    )
    assert evaluate_quarantined_candidate(cand).recovered is True


def test_undated_uncorroborated_enforces_first_seen_date_and_20y_gap_cap() -> None:
    cand = _make_candidate(
        witness_key="03a510bf6996d837",
        quarantine_reasons=[BUCKET_UNDATED],
        hearing_date=None,
        temporal_gap_years=None,
        lda_filing_years=[2003, 2004],
    )
    dec_dated = evaluate_quarantined_candidate(
        cand,
        witness_first_seen={"03a510bf6996d837": ("pk00000000000001", date(2003, 4, 3))},
    )
    assert dec_dated.recovered is True
    assert dec_dated.bucket == BUCKET_UNDATED
    assert dec_dated.ct_first_seen_date == date(2003, 4, 3)

    # Gap > 20y on undated bucket MUST be held (P0-2 / P1-4)
    dec_far = evaluate_quarantined_candidate(
        cand,
        witness_first_seen={"03a510bf6996d837": ("pk00000000000001", date(2026, 1, 15))},
    )
    assert dec_far.recovered is False
    assert dec_far.hold_reason == f"undated_temporal_gap_exceeds_{MAX_TEMPORAL_GAP_YEARS}y"

    # Null first_seen_date held
    dec_null = evaluate_quarantined_candidate(
        cand,
        witness_first_seen={"03a510bf6996d837": ("pk00000000000001", None)},
    )
    assert dec_null.recovered is False
    assert dec_null.hold_reason == "ct_first_seen_date_null"


def test_initial_only_first_name_f_middle_last_recovers_and_true_initial_holds() -> None:
    dylla = _make_candidate(
        witness_key="3965bae9e0784f17",
        lda_id="9219",
        stated_name="H. Frederick Dylla",
        lda_stated_name="mr H FREDERICK DYLLA",
        quarantine_reasons=[BUCKET_INITIAL_MIDDLE],
    )
    assert evaluate_quarantined_candidate(dylla).recovered is True

    dodge = _make_candidate(
        witness_key="496ce7becba744fd",
        lda_id="44926",
        stated_name="R. Stanton Dodge",
        lda_stated_name="mr R STANTON DODGE",
        quarantine_reasons=[BUCKET_INITIAL_MIDDLE, BUCKET_TEMPORAL_GAP],
        temporal_gap_years=7,
    )
    dec_dodge = evaluate_quarantined_candidate(dodge)
    assert dec_dodge.recovered is True
    assert dec_dodge.bucket == BUCKET_INITIAL_MIDDLE

    for stated, lda in (
        ("C. Patti", "C JAMES PATTI"),
        ("C. Webb", "C EDWIN WEBB"),
        ("J. Grossman", "J DAVID GROSSMAN"),
        ("A. Frederick Dylla", "mr H FREDERICK DYLLA"),
        ("H. Frederick Dylla", "mr H FREDERICK SMITH"),
    ):
        cand = _make_candidate(
            stated_name=stated,
            lda_stated_name=lda,
            quarantine_reasons=[BUCKET_INITIAL_MIDDLE],
        )
        assert evaluate_quarantined_candidate(cand).recovered is False


# --- Synthetic unit tests: component-level conflict gate (P0-1) -----------------------------------


def test_component_conflict_gate_rejects_mallino_sr_vs_jr_and_middle_conflicts() -> None:
    # Exact David Mallino Jr. (v1) vs David Lloyd Mallino Sr. (v2) scenario
    v1_accepted = [
        {"witness_key": "64e61e068c3ee4a9", "external_native_id": "lda_lobbyist:51864", "stated_name": "David Mallino Jr."},
        {"witness_key": "6e6691d35c25ac5c", "external_native_id": "lda_lobbyist:51864", "stated_name": "David Mallino"},
        # Middle-name conflict scenario: v1 has John A. Doe, v2 tries to attach John B. Doe via suffix-less/middle-less link
        {"witness_key": "aaaa111111111111", "external_native_id": "lda_lobbyist:9001", "stated_name": "John A. Doe"},
        {"witness_key": "aaaa222222222222", "external_native_id": "lda_lobbyist:9001", "stated_name": "John Doe"},
        # Bridged-v1 scenario: two separate v1 components (Jr. vs Sr.) bridged by a blank-suffix v2 pair!
        {"witness_key": "bbbb111111111111", "external_native_id": "lda_lobbyist:8001", "stated_name": "Pat Vance Jr."},
        {"witness_key": "bbbb222222222222", "external_native_id": "lda_lobbyist:8001", "stated_name": "Pat Vance"},
        {"witness_key": "bbbb333333333333", "external_native_id": "lda_lobbyist:8002", "stated_name": "Pat Vance Sr."},
    ]
    v2_mallino = _make_candidate(
        witness_key="6e6691d35c25ac5c",
        lda_id="54117",
        stated_name="David Mallino",
        lda_stated_name="mr DAVID LLOYD MALLINO sr",
        lda_suffix="sr",
    )
    v2_mid = _make_candidate(
        witness_key="aaaa222222222222",
        lda_id="9002",
        stated_name="John Doe",
        lda_stated_name="JOHN B DOE",
        lda_middle_initial="b",
    )
    v2_bridge = _make_candidate(
        witness_key="bbbb222222222222",
        lda_id="8002",
        stated_name="Pat Vance",
        lda_stated_name="PAT VANCE",
    )
    v2_clean = _make_candidate(
        witness_key="cccc111111111111",
        lda_id="7001",
        stated_name="Jane Clean",
        lda_stated_name="JANE CLEAN",
    )
    candidates = [v2_mallino, v2_mid, v2_bridge, v2_clean]
    status = {r["witness_key"]: ("live", r["witness_key"]) for r in (*v1_accepted, *candidates)}

    admitted, rejected = filter_component_conflicts(v1_accepted, candidates, status)
    assert [c["candidate_id"] for c in admitted] == [v2_clean["candidate_id"]]
    assert rejected == {
        v2_mallino["candidate_id"]: "component_suffix_conflict",
        v2_mid["candidate_id"]: "component_middle_conflict",
        v2_bridge["candidate_id"]: "component_suffix_conflict",
    }

    # Direct call to mint_combined_v2 with unfiltered conflicting candidate MUST refuse!
    dec_by_id = {c["candidate_id"]: evaluate_quarantined_candidate(c) for c in candidates}
    with pytest.raises(ValueError, match="intra-component"):
        mint_combined_v2(v1_accepted, [v2_mallino], dec_by_id, status, "a" * 64)


# --- Synthetic unit tests: multi-anchor merge, merge_since <= as_of, refresh_v1_judgements --------


def test_multi_anchor_merge_emits_1hop_redirect_plans_and_resolves_in_ledger() -> None:
    assert DEFAULT_MERGE_SINCE == date.fromisoformat(S8_REKIND_SINCE)
    assert DEFAULT_MERGE_SINCE < date(2026, 11, 22)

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

    specs, judgements, claims_out, flags, plans, reanchored, comp_aud = mint_combined_v2(
        v1_accepted,
        v2_recovered,
        dec_by_id,
        status,
        "a" * 64,
        withheld=frozenset({(LOBBYIST, "4071")}),
        ledger=ledger,
    )

    assert flags == []
    assert len(judgements) == 4
    assert all(j["grade"] == GRADE_V2 and j["method"] == METHOD_V2 and j["actor"] == RATIFIED_ACTOR_V2 for j in judgements)
    assert len(claims_out) == 8

    # Component audience reflects withheld vs publishable cleanly
    assert comp_aud[(LOBBYIST, "23181")] == PUBLISHABLE
    assert comp_aud[(LOBBYIST, "62862")] == PUBLISHABLE
    assert comp_aud[(LOBBYIST, "4071")] == INTERNAL
    assert comp_aud[(LOBBYIST, "45257")] == INTERNAL

    # refresh_v1_judgements updates active E5 rows and preserves retracted E4 rows
    v1_js = [
        {"left": (SYSTEM, "5ea3bc481247b559"), "right": (LOBBYIST, "23181"), "audience": INTERNAL, "retracted_at": "2026-12-06"},
        {"left": (SYSTEM, "5ea3bc481247b559"), "right": (LOBBYIST, "23181"), "audience": INTERNAL, "retracted_at": None},
        {"left": (SYSTEM, "2dc17074238b69c8"), "right": (LOBBYIST, "45257"), "audience": PUBLISHABLE, "retracted_at": None},
    ]
    refreshed = refresh_v1_judgements(v1_js, comp_aud)
    assert refreshed[0]["audience"] == INTERNAL  # Retracted E4 untouched
    assert refreshed[1]["audience"] == PUBLISHABLE  # Armitage promoted to publishable
    assert refreshed[2]["audience"] == INTERNAL  # Withheld component downgraded to internal

    # Exact 3 1-hop RedirectPlans with since == DEFAULT_MERGE_SINCE
    assert len(plans) == 3
    by_sup = {p.superseded_id: p for p in plans}
    assert by_sup["person:f7e7638c076b4ab1"] == RedirectPlan(
        superseded_id="person:f7e7638c076b4ab1",
        current_id="person:0ebf7c7d46ae849b",
        surviving_anchor=(LOBBYIST, "23181"),
        merged_anchors=((LOBBYIST, "62862"),),
        reason="merged",
        superseded_anchor=(LOBBYIST, "62862"),
        since=DEFAULT_MERGE_SINCE,
        evidence=by_sup["person:f7e7638c076b4ab1"].evidence,
    )
    assert by_sup["person:bbbbbbbbbbbbbbbb"].current_id == "person:aaaaaaaaaaaaaaaa"
    assert by_sup["person:cccccccccccccccc"].current_id == "person:aaaaaaaaaaaaaaaa"
    assert len(reanchored) == 1

    # CRITICAL: ledger.resolve() succeeds with ZERO multi-ID conflicts!
    entity_claims = [
        EntityClaim(s["kind"], s["anchor"], tuple((sys, val) for sys, val, *_ in s["identifiers"]))
        for s in specs
    ]
    resolved, missing = ledger.resolve(entity_claims, recovery_systems=anchor_recovery_systems())
    assert missing == []
    assert resolved[(LOBBYIST, "23181")] == "person:0ebf7c7d46ae849b"
    assert resolved[(LOBBYIST, "62862")] == "person:f7e7638c076b4ab1"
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
            temporal_gap_years=None,
            lda_filing_years=[2010],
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


# --- Live pinned-bundle verification tests --------------------------------------------------------


def test_live_pinned_ct_people_and_witness_v2_recovery_and_merge() -> None:
    require_phase2_bundles(
        "wit-decisions", "wit-quarantine", "wit-ct-manifest", "wit-ct-witnesses", "wit-ct-witness-key-map", "wit-ct-meetings"
    )
    require_ledger_shards()

    pins = load_pins()
    ct_people_path = Path(pins.key[0]) / CT_PEOPLE_REL_PATH
    if not ct_people_path.is_file():
        pytest.skip(f"requires acquired CT people parquet: {ct_people_path}")

    raw_people = ct_people_path.read_bytes()
    assert len(raw_people) == CT_PEOPLE_BYTES
    assert sha256(raw_people).hexdigest() == CT_PEOPLE_SHA256
    people_map = load_ct_people_first_seen(pins, ct_people_path=ct_people_path)
    assert len(people_map) == CT_PEOPLE_ROWS

    ledger = load_ledger()
    landing = recover_quarantined_witnesses(pins, ledger=ledger, ct_people_path=ct_people_path)

    # Exact live counts after P0-1 (Mallino Sr. x2 held) + P0-2 (>20y x3 held)
    assert landing.reconcile["counts"] == dict(EXPECTED_V2)
    assert landing.reconcile["recovered_by_bucket"] == {
        BUCKET_TEMPORAL_GAP: 431,
        BUCKET_UNDATED: 88,
        BUCKET_INITIAL_MIDDLE: 3,
    }
    assert len(landing.recovered) == 522
    assert len(landing.held) == 31
    assert len(landing.judgements) == 522
    assert len(landing.claims) == 1044

    # Verify BOTH father-son false positives are explicitly held!
    held_reasons = {d.candidate_id: d.hold_reason for d in landing.decisions if not d.recovered}
    assert held_reasons["lda_witness:6e6691d35c25ac5c:lda_lobbyist:54117"] == "component_suffix_conflict"
    assert held_reasons["lda_witness:7d622106493b50f2:lda_lobbyist:54117"] == "component_suffix_conflict"
    assert held_reasons["lda_witness:076a60b19ad16756:lda_lobbyist:24964"] == "temporal_gap_exceeds_20y"
    assert held_reasons["lda_witness:47157c9f643d62dc:lda_lobbyist:36342"] == "temporal_gap_exceeds_20y"
    assert held_reasons["lda_witness:d1d113d880e48650:lda_lobbyist:13318"] == "temporal_gap_exceeds_20y"

    # Verify Robert A. Armitage multi-anchor merge RedirectPlan (with since <= as_of = 2026-11-22)
    assert len(landing.redirect_plans) == 1
    armitage = landing.redirect_plans[0]
    assert armitage.superseded_id == "person:f7e7638c076b4ab1"
    assert armitage.current_id == "person:0ebf7c7d46ae849b"
    assert armitage.surviving_anchor == (LOBBYIST, "23181")
    assert armitage.superseded_anchor == (LOBBYIST, "62862")
    assert armitage.merged_anchors == ((LOBBYIST, "62862"),)
    assert armitage.reason == "merged"
    assert armitage.since == DEFAULT_MERGE_SINCE

    # Verify queue rulings (522 minted + 31 held = 553)
    assert sum(v == MINTED_RULING_V2 for v in landing.decided.values()) == 522
    assert sum(v == HELD_RULING_V2 for v in landing.decided.values()) == 31

    # Verify refresh_v1_judgements keeps every v1 active judgement in lockstep with combined component_audience
    v1 = landed_witnesses(pins)
    refreshed = refresh_v1_judgements(v1.judgements, landing.component_audience)
    for j in refreshed:
        if j.get("retracted_at") is None:
            assert j["audience"] == landing.component_audience[j["left"]] == landing.component_audience[j["right"]]

    # CRITICAL: Prove ledger.resolve() succeeds across all 1,464 emitted witness specs (0 crashes!)
    claims = [
        EntityClaim(s["kind"], s["anchor"], tuple((sys, val) for sys, val, *_ in s["identifiers"]))
        for s in landing.specs
    ]
    resolved, missing = ledger.resolve(claims, recovery_systems=anchor_recovery_systems())
    assert len(resolved) == 1364
    assert len(missing) == 100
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
    assert payload["N"] == AUDIT_N_H == 522
    assert payload["N_h"] == AUDIT_N_H == 522
    assert payload["n"] == AUDIT_SAMPLE_SIZE == 50
    assert payload["successes"] == AUDIT_SUCCESSES == 50
    assert payload["errors"] == 0
    assert payload["census"] is False
    assert len(payload["sample"]) == 50
    assert all(row["verdict"] == "SAME" and row["rationale"].strip() for row in payload["sample"])

    ext_files = dict(pins)
    ext_files[AUDIT_PIN_V2] = BundleFile(
        AUDIT_PIN_V2, "WIT-S1", audit_path, AUDIT_SHA256_V2, AUDIT_BYTES_V2, None, payload["audited_at"]
    )
    ext_pins = Pins(ext_files, pins.key)

    res = precision_gate(ext_pins, post_estimate_registry=(*POST_ESTIMATE_AUDIT_REGISTRY, entry))
    assert res["one_sided_lower"] >= 0.992
    assert res["audit_pins"][AUDIT_PIN_V2] == AUDIT_SHA256_V2
