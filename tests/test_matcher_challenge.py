"""Mandatory exit/kill gate for `matcher.py`: full 367-item challenge.jsonl + anti-chaining attacks (ss-oiux Pillar 4)."""

from __future__ import annotations

import json
import re
from collections import Counter
from importlib.metadata import version

import pytest

from spicyentities.matcher import (
    DEFAULT_ONCE_PER_ENTITY_SYSTEMS,
    MATCHER_VERSION,
    MatcherConfig,
    PersonMatchInput,
    PersonMatcher,
    ScoredCandidatePair,
    apply_anti_chaining_gate,
    assign_audit_stratum,
    check_cannot_link,
    project_person_record,
    solve_bipartite_assignment,
)
from spicyentities.paths import REPO_ROOT
from spicyentities.report import load_challenge


def _parse_challenge_person_pair(item: dict) -> tuple[PersonMatchInput, PersonMatchInput]:
    """Build realistic adversarial PersonMatchInput records directly from an evaluation/challenge.jsonl item."""
    cat = item["category"]
    basis = item["basis"]
    left_sys, left_id = item["left"]["system"], item["left"]["id"]
    right_sys, right_id = item["right"]["system"], item["right"]["id"]
    iid = item["item_id"]

    if cat == "same-name-legislators":
        name = re.search(r"share the name '([^']+)'", basis).group(1)  # type: ignore[union-attr]
        # Adversarial worst case: identical name + identical state + identical org ("congress")!
        return (
            PersonMatchInput(f"{iid}:L", left_sys, left_id, name, org="us congress", state="VA", active_start_year=1820, active_end_year=1830),
            PersonMatchInput(f"{iid}:R", right_sys, right_id, name, org="us congress", state="VA", active_start_year=1820, active_end_year=1830),
        )

    if cat == "legislator-judge-same-name":
        name = re.search(r"share the name '([^']+)'", basis).group(1)  # type: ignore[union-attr]
        return (
            PersonMatchInput(f"{iid}:L", left_sys, left_id, name, org="us congress"),
            PersonMatchInput(f"{iid}:R", right_sys, right_id, name, org="federal judiciary"),
        )

    if cat == "dime-shared-fec-different-people":
        m = re.search(r"FEC (\S+) under \S+ \(([^)]+)\) and \S+ \(([^)]+)\)", basis)
        assert m, f"Unparsed dime-shared-fec item: {basis}"
        fec_id, left_name, right_name = m.group(1), m.group(2), m.group(3)
        # Adversarial: both records carry the exact shared FEC candidate ID!
        return (
            PersonMatchInput(f"{iid}:L", left_sys, left_id, left_name, external_ids={"fec_candidate": fec_id}),
            PersonMatchInput(f"{iid}:R", right_sys, right_id, right_name, external_ids={"fec_candidate": fec_id}),
        )

    if cat == "dime-wrong-person-icpsr":
        m = re.search(r"gives \S+ to (.+?) \([A-Z]\d{6}\); DIME rid is ([^.]+)\.", basis)
        assert m, f"Unparsed dime-wrong-person-icpsr item: {basis}"
        icpsr_name, dime_name = m.group(1), m.group(2)
        # Walter B. Jones Sr. (ICPSR 10788, 1966-1992) vs Jr. (cand13832, 1995-2019): include real era years.
        if left_id == "cand13832" and right_id == "10788":
            return (
                PersonMatchInput(f"{iid}:L", left_sys, left_id, dime_name, state="NC", active_start_year=1995, active_end_year=2019, external_ids={"icpsr": right_id}),
                PersonMatchInput(f"{iid}:R", right_sys, right_id, icpsr_name, state="NC", active_start_year=1966, active_end_year=1992, external_ids={"icpsr": right_id}),
            )
        # Adversarial: both records carry the shared wrong ICPSR so Splink blocks and scores every pair!
        return (
            PersonMatchInput(f"{iid}:L", left_sys, left_id, dime_name, external_ids={"icpsr": right_id}),
            PersonMatchInput(f"{iid}:R", right_sys, right_id, icpsr_name, external_ids={"icpsr": right_id}),
        )

    if cat == "reissued-bioguide":
        m = re.search(r"formerly [A-Z0-9]+ ([^,]+), now ([^.]+)\.", basis)
        assert m, f"Unparsed reissued-bioguide item: {basis}"
        former_name, current_name = m.group(1), m.group(2)
        return (
            PersonMatchInput(f"{iid}:L", left_sys, left_id, current_name, org="us congress"),
            PersonMatchInput(f"{iid}:R", right_sys, right_id, former_name, org="us congress"),
        )

    if cat == "hard-positive:dime-name-format":
        m = re.search(r"\(([^=]+?)\s*=\s*(.+)\)\.$", basis)
        assert m, f"Unparsed dime-name-format item: {basis}"
        dime_name, voteview_name = m.group(1).strip(), m.group(2).strip()
        return (
            PersonMatchInput(f"{iid}:L", left_sys, left_id, dime_name, org="us congress", state="US", active_start_year=2000, active_end_year=2024, external_ids={"icpsr": right_id}),
            PersonMatchInput(f"{iid}:R", right_sys, right_id, voteview_name, org="us congress", state="US", active_start_year=2000, active_end_year=2024, external_ids={"icpsr": right_id}),
        )

    if cat == "hard-positive:dime-split-rid":
        m = re.search(r"FEC (\S+) under \S+ and \S+ \(([^;]+); ([^)]+)\)", basis)
        assert m, f"Unparsed dime-split-rid item: {basis}"
        fec_id, left_name, right_name = m.group(1), m.group(2).strip(), m.group(3).strip()
        return (
            PersonMatchInput(f"{iid}:L", left_sys, left_id, left_name, external_ids={"fec_candidate": fec_id}),
            PersonMatchInput(f"{iid}:R", right_sys, right_id, right_name, external_ids={"fec_candidate": fec_id}),
        )

    if cat == "hard-positive:multi-icpsr":
        m = re.search(r"gives bioguide ([A-Z0-9]+) both ICPSR", basis)
        assert m, f"Unparsed multi-icpsr item: {basis}"
        bioguide = m.group(1)
        # Use a real two-token synthetic name (not "Member ...", which is a civic title stripped by spicy-docs-persons).
        return (
            PersonMatchInput(f"{iid}:L", left_sys, left_id, f"Jordan {bioguide}", org="us congress", external_ids={"bioguide": bioguide}),
            PersonMatchInput(f"{iid}:R", right_sys, right_id, f"Jordan {bioguide}", org="us congress", external_ids={"bioguide": bioguide}),
        )

    if cat == "hard-positive:reissued-bioguide":
        return (
            PersonMatchInput(f"{iid}:L", left_sys, left_id, "Robert Barnwell Rhett", org="us congress", state="SC", birth_year=1800),
            PersonMatchInput(f"{iid}:R", right_sys, right_id, "Robert Barnwell Rhett", org="us congress", state="SC", birth_year=1800),
        )

    raise AssertionError(f"Unhandled challenge person category {cat!r}: {item}")


def test_full_367_challenge_corpus_zero_false_merges_and_hard_positives() -> None:
    """MANDATORY EXIT GATE: Load all 367 items from evaluation/challenge.jsonl and prove 0 false merges across
    every negative category (236 same-name legislators, 21 DIME shared-ticket FEC IDs, 19 DIME wrong-person ICPSRs,
    3 re-issued bioguides, 34 unlabeled legislator-judge same-name recall probes)."""
    challenge_path = REPO_ROOT / "evaluation/challenge.jsonl"
    raw_lines = [json.loads(line) for line in challenge_path.read_text(encoding="utf-8").splitlines() if line.strip()]
    items = load_challenge()
    assert len(items) == len(raw_lines) >= 367

    person_items = [i for i in items if i["entity_kind"] == "person"]
    org_items = [i for i in items if i["entity_kind"] == "organization"]
    assert len(person_items) == 363
    assert len(org_items) >= 4  # reissued-unitid (2), ror-healthcare-vs-school-unit (1), main-location (1), + Wave 4 org negatives

    counts = Counter(i["category"] for i in person_items)
    assert counts["same-name-legislators"] == 236
    assert counts["dime-shared-fec-different-people"] == 21
    assert counts["dime-wrong-person-icpsr"] == 19
    assert counts["reissued-bioguide"] == 3
    assert counts["legislator-judge-same-name"] == 34

    # Build the complete person challenge dataset (all 363 pairs = 726 records) in ONE Splink + gate run!
    all_records: list[PersonMatchInput] = []
    pair_by_item: dict[str, tuple[str, str]] = {}
    ledger_negatives: list[tuple[tuple[str, str], tuple[str, str]]] = []

    for item in person_items:
        left_rec, right_rec = _parse_challenge_person_pair(item)
        all_records.extend((left_rec, right_rec))
        pair_by_item[item["item_id"]] = (left_rec.record_id, right_rec.record_id)
        if item.get("negative_required"):
            ledger_negatives.append(((left_rec.system, left_rec.source_id), (right_rec.system, right_rec.source_id)))

    # 1. Run with ledger negatives (production configuration).
    matcher = PersonMatcher(
        config=MatcherConfig(mode="dedupe_only"),
        known_negatives=ledger_negatives,
    )
    result = matcher.run(all_records)

    # Map each record_id to its final cluster index to detect BOTH direct AND transitive false merges!
    cluster_of: dict[str, int] = {}
    for cid, members in enumerate(result.clusters):
        for m in members:
            cluster_of[m] = cid

    false_merges: list[tuple[str, str]] = []
    for item in person_items:
        lid, rid = pair_by_item[item["item_id"]]
        merged = cluster_of[lid] == cluster_of[rid]
        if item["expected"] == "different" and merged:
            false_merges.append((item["category"], item["item_id"]))
        elif item["expected"] == "unlabeled" and merged:
            # Recall probes with name-only across bioguide/fjc must NOT auto-merge silently!
            false_merges.append((item["category"], item["item_id"]))

    assert false_merges == [], f"False merges detected on challenge.jsonl: {false_merges}"
    assert result.manifest.matcher_version == MATCHER_VERSION
    installed = version("spicy-docs-persons")
    assert installed == "0.1.8"
    assert result.manifest.normalizer_version.startswith(f"spicy-docs-persons@{installed}:")
    assert result.manifest.term_frequency_adjustments is True
    assert result.manifest.input_left_count == 726

    # 2. Defense-in-depth check: run the 19 DIME wrong-person ICPSR pairs WITHOUT ledger_negatives!
    # Every single one of the 19 must STILL produce 0 false merges via name/suffix/era cannot-link rules alone.
    wrong_icpsr_items = [i for i in person_items if i["category"] == "dime-wrong-person-icpsr"]
    wrong_records: list[PersonMatchInput] = []
    for item in wrong_icpsr_items:
        wrong_records.extend(_parse_challenge_person_pair(item))
    no_neg_res = PersonMatcher(config=MatcherConfig(mode="dedupe_only")).run(wrong_records)
    assert no_neg_res.accepted == [], f"DIME wrong-person ICPSR leaked without ledger negatives: {no_neg_res.accepted}"

    # 3. Verify hard-positive recall on corroborated name-format variants (barkely/BARKLEY, nick lalota/LALOTA Nicholas,
    # vanderjagt/VANDER JAGT, desposito/D'ESPOSITO, la rocco/LaROCCO, hassan/HASSAN).
    name_fmt_items = [i for i in person_items if i["category"] == "hard-positive:dime-name-format"]
    fmt_matched = sum(
        1 for item in name_fmt_items
        if cluster_of[pair_by_item[item["item_id"]][0]] == cluster_of[pair_by_item[item["item_id"]][1]]
    )
    assert fmt_matched >= 6, f"Expected >= 6/8 dime-name-format hard positives recovered, got {fmt_matched}"

    # Verify multi-ICPSR bioguide-corroborated hard positives all merge cleanly!
    multi_icpsr_items = [i for i in person_items if i["category"] == "hard-positive:multi-icpsr"]
    multi_matched = sum(
        1 for item in multi_icpsr_items
        if cluster_of[pair_by_item[item["item_id"]][0]] == cluster_of[pair_by_item[item["item_id"]][1]]
    )
    assert multi_matched == len(multi_icpsr_items) == 21


def test_bartlett_sr_jr_and_heffernan_corrupted_dob_rules() -> None:
    """Verify Dewey Bartlett Sr./Jr. (cand181237) NEVER merges while Heffernan (icpsr=4279) DOES match under
    multi-anchor corroboration (never blocked on DOB, never allowed on name-only!)."""
    # 1. Dewey Bartlett Sr. (born 1919, ICPSR 14100) vs Dewey Bartlett Jr. (born 1947, cand181237).
    # Test BOTH with mixed-record flag AND without mixed-record flag (suffix + 28-year birth gap must still block!).
    bartlett_sr = PersonMatchInput(
        "sr", "icpsr", "14100", "BARTLETT, Dewey Follett, Sr.",
        org="us senate", state="OK", birth_year=1919, active_start_year=1973, active_end_year=1979,
    )
    bartlett_jr_flagged = PersonMatchInput(
        "jr_flag", "bonica_rid", "cand181237", "bartlett, dewey follett jr",
        org="us senate", state="OK", birth_year=1947, active_start_year=1990, active_end_year=2016,
        is_mixed_record=True,
    )
    bartlett_jr_unflagged = PersonMatchInput(
        "jr_plain", "bonica_rid", "cand181237_clean", "bartlett, dewey follett jr",
        org="us senate", state="OK", birth_year=1947, active_start_year=1990, active_end_year=2016,
    )
    res_bartlett = PersonMatcher().run([bartlett_sr, bartlett_jr_flagged, bartlett_jr_unflagged])
    assert res_bartlett.accepted == []
    reasons = {r.reason for r in res_bartlett.rejected_cannot_link}
    assert "mixed_upstream_record" in reasons
    assert "generational_suffix_conflict" in reasons

    # Even if suffixes are stripped, the 28-year birth_year gap (1919 vs 1947) still blocks Dewey Sr. vs Jr.!
    cl_gap = check_cannot_link(
        project_person_record(PersonMatchInput("b1", "icpsr", "14100", "Dewey Follett Bartlett", state="OK", birth_year=1919)),
        project_person_record(PersonMatchInput("b2", "bonica_rid", "cand181237", "Dewey Follett Bartlett", state="OK", birth_year=1947)),
    )
    assert cl_gap is not None and cl_gap[0] == "temporal_birth_year_conflict"

    # 2. Heffernan (icpsr=4279 corrupted born=1879 vs bioguide=H000443 born=1888):
    # Must NOT be dropped by blocking AND must match when exact multi-anchor corroboration holds!
    heff_bio = PersonMatchInput(
        "heff_bio", "bioguide", "H000443", "Heffernan, James Joseph",
        org="us house", state="NY", birth_year=1888, active_start_year=1941, active_end_year=1953,
    )
    heff_vv = PersonMatchInput(
        "heff_icpsr", "icpsr", "4279", "HEFFERNAN, James Joseph",
        org="us house", state="NY", birth_year=1879, active_start_year=1941, active_end_year=1953,
    )
    res_heff = PersonMatcher().run([heff_bio, heff_vv])
    assert len(res_heff.accepted) == 1
    assert {res_heff.accepted[0].left_id, res_heff.accepted[0].right_id} == {"heff_bio", "heff_icpsr"}

    # 3. Contrast: same 9-year DOB gap (1888 vs 1879) on name-only (no state/org/active overlap) MUST BE REFUSED!
    heff_name_only_a = PersonMatchInput("h_a", "bioguide", "H000443", "Heffernan, James Joseph", birth_year=1888)
    heff_name_only_b = PersonMatchInput("h_b", "icpsr", "4279", "HEFFERNAN, James Joseph", birth_year=1879)
    res_heff_no = PersonMatcher().run([heff_name_only_a, heff_name_only_b])
    assert res_heff_no.accepted == []
    assert any(r.reason == "temporal_birth_year_conflict" for r in res_heff_no.rejected_cannot_link)


def test_anti_chaining_gate_cuts_transitive_cannot_link_and_low_margin_bridges() -> None:
    """Synthetic chaining attacks:
    1. Transitive cannot-link: A~B (15.0) + B~C (11.0) with cannot_link(A, C) -> cuts B~C & routes to review_queue.
    2. Low-margin articulation bridge joining two cohesive subclusters {A1,A2} and {B1,B2} -> cuts bridge.
    3. Temporal-span bridge creating >65y span across undated middle node -> cuts bridge.
    """
    # Attack 1: Transitive cannot-link (A=bioguide:A1, B=lda:99, C=bioguide:A2 -> A and C cannot merge!).
    recs_t = {
        r.record_id: project_person_record(r)
        for r in (
            PersonMatchInput("A", "bioguide", "A000001", "John Smith", org="us house", state="OH", birth_year=1960),
            PersonMatchInput("B", "lda_lobbyist", "99001", "John Smith", org="us house", state="OH", birth_year=1960),
            PersonMatchInput("C", "bioguide", "A000002", "John Smith", org="us house", state="OH", birth_year=1960),
        )
    }
    edges_t = [
        ScoredCandidatePair("A", "B", 15.0, 0.9999, "bioguide", "A000001", "lda_lobbyist", "99001", has_corroboration=True),
        ScoredCandidatePair("B", "C", 11.0, 0.9995, "lda_lobbyist", "99001", "bioguide", "A000002", has_corroboration=True),
    ]
    acc_t, rev_t, _rej_t, clusters_t = apply_anti_chaining_gate(
        recs_t, edges_t, config=MatcherConfig(mode="dedupe_only", accept_weight_threshold=7.5)
    )
    assert len(acc_t) == 1 and (acc_t[0].left_id, acc_t[0].right_id) == ("A", "B")
    assert any(r.status == "CUT_TRANSITIVE_CONFLICT" and {r.left_id, r.right_id} == {"B", "C"} for r in rev_t)
    conflict = next(r for r in rev_t if r.status == "CUT_TRANSITIVE_CONFLICT")
    assert {conflict.trigger_left_id, conflict.trigger_right_id} == {"A", "C"}
    assert sorted(clusters_t) == [("A", "B"), ("C",)]

    # Attack 2: Low-margin articulation-point bridge joining cohesive subclusters {A1, A2} and {B1, B2}.
    recs_b = {
        r.record_id: project_person_record(r)
        for r in (
            PersonMatchInput("A1", "lda_lobbyist", "1", "Alex Rivera", org="acme", state="TX", birth_year=1975),
            PersonMatchInput("A2", "fec_candidate", "H0TX00001", "Alex Rivera", org="acme", state="TX", birth_year=1975),
            PersonMatchInput("B1", "lda_lobbyist", "2", "Alex Rivera", org="acme", state="TX", birth_year=1975),
            PersonMatchInput("B2", "fec_candidate", "H0TX00002", "Alex Rivera", org="acme", state="TX", birth_year=1975),
        )
    }
    edges_b = [
        ScoredCandidatePair("A1", "A2", 16.5, 0.9999, "lda_lobbyist", "1", "fec_candidate", "H0TX00001", has_corroboration=True),
        ScoredCandidatePair("B1", "B2", 16.2, 0.9999, "lda_lobbyist", "2", "fec_candidate", "H0TX00002", has_corroboration=True),
        # Weak bridge between A2 and B1 (8.5 < accept 7.5 + bridge_min_margin 3.0 = 10.5).
        ScoredCandidatePair("A2", "B1", 8.5, 0.997, "fec_candidate", "H0TX00001", "lda_lobbyist", "2", has_corroboration=True),
    ]
    acc_b, rev_b, _rej_b, clusters_b = apply_anti_chaining_gate(
        recs_b, edges_b, config=MatcherConfig(mode="dedupe_only", accept_weight_threshold=7.5, bridge_min_margin=3.0)
    )
    assert len(acc_b) == 2
    assert any(r.status == "CUT_BRIDGE" and r.reason == "low_margin_bridge_cut" and {r.left_id, r.right_id} == {"A2", "B1"} for r in rev_b)
    assert sorted(clusters_b) == [("A1", "A2"), ("B1", "B2")]

    # Attack 3: Temporal-span bridge (early career 1920-1935 bridged via undated middle node to 1995-2020 = 100y span).
    recs_span = {
        r.record_id: project_person_record(r)
        for r in (
            PersonMatchInput("E1", "lda_lobbyist", "10", "Thomas Moore", org="law firm", state="NY", active_start_year=1920, active_end_year=1935),
            PersonMatchInput("M1", "lda_lobbyist", "11", "Thomas Moore", org="law firm", state="NY"),
            PersonMatchInput("L1", "lda_lobbyist", "12", "Thomas Moore", org="law firm", state="NY", active_start_year=1995, active_end_year=2020),
        )
    }
    edges_span = [
        ScoredCandidatePair("E1", "M1", 15.0, 0.9999, "lda_lobbyist", "10", "lda_lobbyist", "11", has_corroboration=True),
        ScoredCandidatePair("M1", "L1", 12.0, 0.9997, "lda_lobbyist", "11", "lda_lobbyist", "12", has_corroboration=True),
    ]
    acc_s, rev_s, _rej_s, clusters_s = apply_anti_chaining_gate(recs_span, edges_span)
    assert len(acc_s) == 1
    assert any(r.status == "CUT_TRANSITIVE_CONFLICT" and "temporal_career_span_conflict" in r.reason for r in rev_s)
    assert sorted(clusters_s) == [("E1", "M1"), ("L1",)]


def test_bipartite_assignment_margin_abstention_tf_adjustment_and_stratification() -> None:
    """Verify:
    1. 1:1 Hungarian assignment beats greedy and abstains on margin < delta (`AMBIGUOUS` review).
    2. Term-frequency adjustments downweight common names ('John Smith') vs rare names ('Bartholomew Zabriskie').
    3. `assign_audit_stratum` cleanly partitions match_weight_band x candidate_ambiguity.
    4. Deterministic `MatchRunManifest.config_digest` across repeated runs.
    """
    # 1. Bipartite 1:1 assignment with tight margin -> AMBIGUOUS abstention vs clear margin -> accepted.
    edges = [
        # Competing pair for L1: R1 (14.0) vs R2 (13.1) -> margin 0.9 < delta 2.0 -> AMBIGUOUS!
        ScoredCandidatePair("L1", "R1", 14.0, 0.9999, "bioguide", "B1", "fjc", "F1", has_corroboration=True),
        ScoredCandidatePair("L1", "R2", 13.1, 0.9998, "bioguide", "B1", "fjc", "F2", has_corroboration=True),
        # Unambiguous pair for L2: R3 (14.5), no runner-up -> accepted!
        ScoredCandidatePair("L2", "R3", 14.5, 0.9999, "bioguide", "B2", "fjc", "F3", has_corroboration=True),
    ]
    chosen, ambig = solve_bipartite_assignment(edges, accept_weight_threshold=7.5, margin_delta=2.0)
    assert len(chosen) == 1 and (chosen[0][0].left_id, chosen[0][0].right_id) == ("L2", "R3")
    assert len(ambig) == 1 and ambig[0].status == "AMBIGUOUS" and ambig[0].reason == "bipartite_margin_below_delta"

    # 2. Term-frequency adjustment proof in live Splink DuckDB:
    # Populate 20 'John Smith' records and 2 'Bartholomew Zabriskie' records with identical context.
    common_recs = [
        PersonMatchInput(f"js_{i}", "lda_lobbyist", str(1000 + i), "John Smith", org="capitol group", state="DC", birth_year=1970)
        for i in range(20)
    ]
    rare_recs = [
        PersonMatchInput("bz_1", "lda_lobbyist", "9001", "Bartholomew Zabriskie", org="capitol group", state="DC", birth_year=1970),
        PersonMatchInput("bz_2", "lda_lobbyist", "9002", "Bartholomew Zabriskie", org="capitol group", state="DC", birth_year=1970),
    ]
    matcher = PersonMatcher(config=MatcherConfig(mode="dedupe_only", term_frequency_adjustments=True))
    res1 = matcher.run([*common_recs, *rare_recs])
    res2 = matcher.run([*common_recs, *rare_recs])

    js_weights = [p.match_weight for p in res1.scored_pairs if p.left_id.startswith("js_") and p.right_id.startswith("js_")]
    bz_weights = [p.match_weight for p in res1.scored_pairs if {p.left_id, p.right_id} == {"bz_1", "bz_2"}]
    assert js_weights and bz_weights
    assert max(js_weights) < bz_weights[0], (
        f"TF adjustment must downweight common 'John Smith' ({max(js_weights):.2f}) below rare "
        f"'Bartholomew Zabriskie' ({bz_weights[0]:.2f})"
    )

    # 3. Deterministic manifest digest across identical runs.
    assert res1.manifest.config_digest == res2.manifest.config_digest
    assert len(res1.manifest.config_digest) == 64

    # 4. Ambiguity-aware sub-stratification.
    assert assign_audit_stratum(15.0, competing_candidates=0, has_corroboration=True) == "high_unambiguous"
    assert assign_audit_stratum(15.0, competing_candidates=2, margin=1.5, has_corroboration=True) == "high_ambiguous"
    assert assign_audit_stratum(9.5, competing_candidates=0, has_corroboration=True) == "mid_corroborated"
    assert assign_audit_stratum(9.5, competing_candidates=2, margin=1.0, has_corroboration=True) == "mid_ambiguous"


def test_middle_name_and_once_per_entity_hard_cannot_link() -> None:
    """Explicit middle-initial conflicts and once_per_entity collisions are hard cannot-link."""
    u = project_person_record(PersonMatchInput("u", "lda_lobbyist", "1", "John A. Smith", state="NY", birth_year=1970))
    v = project_person_record(PersonMatchInput("v", "lda_lobbyist", "2", "John B. Smith", state="NY", birth_year=1970))
    hit = check_cannot_link(u, v)
    assert hit is not None and hit[0] == "middle_name_conflict"

    # Once-per-entity collision across all four core civic person registries.
    for sys_name in sorted(DEFAULT_ONCE_PER_ENTITY_SYSTEMS):
        a = project_person_record(PersonMatchInput("a", sys_name, "ID1", "Jane Roe", state="CA", birth_year=1965))
        b = project_person_record(PersonMatchInput("b", sys_name, "ID2", "Jane Roe", state="CA", birth_year=1965))
        col = check_cannot_link(a, b)
        assert col is not None and col[0] == "once_per_entity_collision"


def test_link_only_mode_bipartite_assignment_and_pluggable_normalizer() -> None:
    """Verify end-to-end Splink `link_only` mode (bioguide <-> fjc) with 1:1 bipartite abstention on competing
    targets AND pluggable `NameNormalizer` protocol (drop-in seam for vendored `spicy_docs_persons`)."""
    from spicyentities.matcher import StdlibPersonNameNormalizer

    class CustomTaggedNormalizer(StdlibPersonNameNormalizer):
        version = "custom-plug-test@1"

    left = [
        # Clear 1:1 match: unique judge/legislator with corroborating state + birth_year + active span.
        PersonMatchInput("bio_1", "bioguide", "B100001", "Abner J. Mikva", org="federal", state="IL", birth_year=1926, active_start_year=1969, active_end_year=1979),
        # Ambiguous legislator matching TWO identical-profile FJC candidates -> must abstain as AMBIGUOUS!
        PersonMatchInput("bio_2", "bioguide", "B100002", "Samuel Taylor", org="federal", state="VA", birth_year=1950, active_start_year=1980, active_end_year=2000),
    ]
    right = [
        PersonMatchInput("fjc_1", "fjc", "1385001", "MIKVA, Abner Joseph", org="federal", state="IL", birth_year=1926, active_start_year=1979, active_end_year=1994),
        PersonMatchInput("fjc_2a", "fjc", "1385002", "TAYLOR, Samuel", org="federal", state="VA", birth_year=1950, active_start_year=1980, active_end_year=2000),
        PersonMatchInput("fjc_2b", "fjc", "1385003", "TAYLOR, Samuel", org="federal", state="VA", birth_year=1950, active_start_year=1980, active_end_year=2000),
    ]
    matcher = PersonMatcher(
        config=MatcherConfig(mode="link_only", bipartite_margin=2.0),
        normalizer=CustomTaggedNormalizer(),
    )
    res = matcher.run(left, right_records=right)
    assert res.manifest.mode == "link_only"
    assert res.manifest.normalizer_version == "custom-plug-test@1"
    # Mikva accepted cleanly as 1:1 unambiguous; Samuel Taylor abstains to AMBIGUOUS review!
    assert len(res.accepted) == 1
    assert {res.accepted[0].left_id, res.accepted[0].right_id} == {"bio_1", "fjc_1"}
    assert res.accepted[0].audit_stratum in ("high_unambiguous", "mid_corroborated")
    assert any(r.status == "AMBIGUOUS" and r.reason == "bipartite_margin_below_delta" for r in res.review_queue)
    assert not any(a.left_id == "bio_2" or a.right_id == "bio_2" for a in res.accepted)


def test_blind_review_p0_and_p1_matcher_regressions() -> None:
    """Explicit regression suite for every P0/P1/P2 blind review finding on matcher.py."""
    from spicyentities.matcher import (
        StdlibPersonNameNormalizer,
        _find_bridges,
        _has_non_name_corroboration,
        _hungarian_max_weight,
    )

    norm = StdlibPersonNameNormalizer()

    # P0 #1: Middle initial "V." must NOT be swallowed as suffix "v".
    jv = norm.normalize("John V. Smith")
    assert (jv.first, jv.middle, jv.last, jv.suffix) == ("john", "v", "smith", "")
    jv_comma = norm.normalize("Smith, John V.")
    assert (jv_comma.first, jv_comma.middle, jv_comma.last, jv_comma.suffix) == ("john", "v", "smith", "")
    jv_jr = norm.normalize("John V. Smith Jr.")
    assert (jv_jr.first, jv_jr.middle, jv_jr.last, jv_jr.suffix) == ("john", "v", "smith", "jr")
    js_v = norm.normalize("John Smith V")
    assert (js_v.first, js_v.middle, js_v.last, js_v.suffix) == ("john", "", "smith", "v")

    cl_vb = check_cannot_link(
        project_person_record(PersonMatchInput("v1", "lda_lobbyist", "1", "John V. Smith")),
        project_person_record(PersonMatchInput("v2", "lda_lobbyist", "2", "John B. Smith")),
    )
    assert cl_vb is not None and cl_vb[0] == "middle_name_conflict"
    assert check_cannot_link(
        project_person_record(PersonMatchInput("vj1", "lda_lobbyist", "1", "John V. Smith Jr.")),
        project_person_record(PersonMatchInput("vj2", "lda_lobbyist", "2", "John Smith Jr.")),
    ) is None

    # P1 #6: Middle-token shift on effective_given promotion ("J. Edgar Hoover" vs "Edgar A. Hoover").
    jeh = norm.normalize("J. Edgar Hoover")
    assert (jeh.first, jeh.effective_given, jeh.middle, jeh.last) == ("j", "edgar", "", "hoover")
    assert check_cannot_link(
        project_person_record(PersonMatchInput("h1", "lda_lobbyist", "1", "J. Edgar Hoover")),
        project_person_record(PersonMatchInput("h2", "lda_lobbyist", "2", "Edgar A. Hoover")),
    ) is None

    # P0 #2: Strictly iterative _find_bridges() handles 1,500-node chain with zero RecursionError.
    chain_nodes = [f"n{i:04d}" for i in range(1500)]
    chain_adj: dict[str, list[str]] = {n: [] for n in chain_nodes}
    for i in range(1499):
        chain_adj[chain_nodes[i]].append(chain_nodes[i + 1])
        chain_adj[chain_nodes[i + 1]].append(chain_nodes[i])
    bridges = _find_bridges(chain_nodes, chain_adj)
    assert len(bridges) == 1499

    # P0 #3: 2-edge-connected temporal-implausibility triangle A-B-C-A (partial start/end years!).
    tri_recs = {
        r.record_id: project_person_record(r)
        for r in (
            PersonMatchInput("A", "lda_lobbyist", "1", "Henry Adams", org="gov", state="MA", active_start_year=1920),
            PersonMatchInput("B", "lda_lobbyist", "2", "Henry Adams", org="gov", state="MA"),
            PersonMatchInput("C", "lda_lobbyist", "3", "Henry Adams", org="gov", state="MA", active_end_year=2020),
        )
    }
    cl_ac = check_cannot_link(tri_recs["A"], tri_recs["C"])
    assert cl_ac is not None and cl_ac[0] == "temporal_career_span_conflict"
    tri_edges = [
        ScoredCandidatePair("A", "B", 15.0, 0.9999, "lda_lobbyist", "1", "lda_lobbyist", "2", has_corroboration=True),
        ScoredCandidatePair("B", "C", 14.0, 0.9998, "lda_lobbyist", "2", "lda_lobbyist", "3", has_corroboration=True),
        ScoredCandidatePair("A", "C", 13.0, 0.9997, "lda_lobbyist", "1", "lda_lobbyist", "3", has_corroboration=True),
    ]
    _acc_tri, rev_tri, rej_tri, clusters_tri = apply_anti_chaining_gate(tri_recs, tri_edges)
    # A and C must NEVER end up in the same cluster!
    c_of = {m: idx for idx, c in enumerate(clusters_tri) for m in c}
    assert c_of["A"] != c_of["C"]
    assert any(r.reason == "temporal_career_span_conflict" for r in rej_tri)
    assert any(r.status == "CUT_TRANSITIVE_CONFLICT" for r in rev_tri)

    # P0 #4: Unsorted known_negatives checked across external_ids too!
    unsorted_negs = frozenset({(("fjc", "12345"), ("bioguide", "A000001"))})
    u_ext = project_person_record(
        PersonMatchInput("u", "icpsr", "999", "John Adams", external_ids={"bioguide": "A000001"})
    )
    v_fjc = project_person_record(PersonMatchInput("v", "fjc", "12345", "John Adams"))
    cl_neg = check_cannot_link(u_ext, v_fjc, known_negatives=unsorted_negs)
    assert cl_neg is not None and cl_neg[0] == "ledger_negative_pair"
    acc_neg, _rev_neg, rej_neg, _cl_neg = apply_anti_chaining_gate(
        {"u": u_ext, "v": v_fjc},
        [ScoredCandidatePair("u", "v", 15.0, 0.9999, "icpsr", "999", "fjc", "12345", has_corroboration=True)],
        known_negatives=unsorted_negs,
    )
    assert acc_neg == [] and len(rej_neg) == 1 and rej_neg[0].reason == "ledger_negative_pair"

    # P1 #2: link_only routes unchosen high-weight competing edges to review_queue (AMBIGUOUS), never silently drops!
    recs_lo = {
        r.record_id: project_person_record(r)
        for r in (
            PersonMatchInput("L1", "bioguide", "B1", "Alice Green", state="NY", birth_year=1970),
            PersonMatchInput("L2", "bioguide", "B2", "Alice Green", state="NY", birth_year=1970),
            PersonMatchInput("R1", "fjc", "F1", "Alice Green", state="NY", birth_year=1970),
            PersonMatchInput("R2", "fjc", "F2", "Alice Green", state="NY", birth_year=1970),
        )
    }
    lo_edges = [
        # Optimal 1:1 chooses (L1, R2)=15.0 and (L2, R1)=16.0; (L1, R1)=14.0 is unchosen but >= accept_threshold!
        ScoredCandidatePair("L1", "R2", 18.0, 0.9999, "bioguide", "B1", "fjc", "F2", has_corroboration=True),
        ScoredCandidatePair("L2", "R1", 18.5, 0.9999, "bioguide", "B2", "fjc", "F1", has_corroboration=True),
        ScoredCandidatePair("L1", "R1", 14.0, 0.9998, "bioguide", "B1", "fjc", "F1", has_corroboration=True),
    ]
    acc_lo, rev_lo, _rej_lo, _cl_lo = apply_anti_chaining_gate(
        recs_lo, lo_edges, config=MatcherConfig(mode="link_only", accept_weight_threshold=7.5, bipartite_margin=2.0)
    )
    assert len(acc_lo) == 2
    assert any(
        r.status == "AMBIGUOUS" and r.reason == "bipartite_unchosen_competing_edge"
        and {r.left_id, r.right_id} == {"L1", "R1"}
        for r in rev_lo
    )

    # P1 #4: DEFAULT_ONCE_PER_ENTITY_SYSTEMS includes nppes, sec_person, wikidata, bioguide, fjc, etc. (not bonica_rid).
    for sys_name in ("bioguide", "fjc", "nppes", "sec_person", "wikidata", "courtlistener_person", "scdb_justice"):
        assert sys_name in DEFAULT_ONCE_PER_ENTITY_SYSTEMS
    assert "bonica_rid" not in DEFAULT_ONCE_PER_ENTITY_SYSTEMS

    # P1 #5: Primary (system, source_id) corroborates against external_ids across multiple keys (not first-key-only).
    p_left = project_person_record(
        PersonMatchInput("pl", "bioguide", "B123456", "Pat Lane", external_ids={"fec_candidate": "H0NY00001"})
    )
    p_right = project_person_record(
        PersonMatchInput("pr", "icpsr", "55555", "Pat Lane", external_ids={"bioguide": "B123456"})
    )
    assert _has_non_name_corroboration(p_left, p_right) is True

    # P2: _hungarian_max_weight guards k == 0 cleanly.
    assert _hungarian_max_weight([[], []]) == [-1, -1]


def test_train_em_small_dataset_fallback_and_deterministic_em_training() -> None:
    """Blind review regression (P1 #3): train_em=True safely falls back to priors below min_em_records (1,000)
    and runs deterministic EM with identical config_digest when record count >= min_em_records."""
    # 1. Small dataset (< 1,000 rows): falls back cleanly to priors (em_trained=False), preserving recall!
    small = [
        PersonMatchInput("a1", "bioguide", "H000443", "Heffernan, James Joseph", org="us house", state="NY", birth_year=1888, active_start_year=1941, active_end_year=1953),
        PersonMatchInput("a2", "icpsr", "4279", "HEFFERNAN, James Joseph", org="us house", state="NY", birth_year=1879, active_start_year=1941, active_end_year=1953),
    ]
    res_small = PersonMatcher(config=MatcherConfig(train_em=True)).run(small)
    assert res_small.manifest.em_trained is False
    assert len(res_small.accepted) == 1

    # 2. Deterministic EM on a realistic 1,000-row civic corpus (default min_em_records=1,000, em_seed=42).
    states = [f"{chr(65 + i // 26)}{chr(65 + i % 26)}" for i in range(50)]
    orgs = [f"civic_org_{i}" for i in range(25)]
    em_records: list[PersonMatchInput] = []
    for i in range(500):
        st = states[i % len(states)]
        og = orgs[(i * 7) % len(orgs)]
        by = 1935 + (i % 55)
        s_yr = by + 28 + (i % 10)
        e_yr = s_yr + 6 + (i % 12)
        em_records.append(PersonMatchInput(
            f"em_l_{i}", "lda_lobbyist", str(10_000 + i), f"Given{i} M{i % 26} Family{i}",
            org=og, state=st, birth_year=by, active_start_year=s_yr, active_end_year=e_yr,
        ))
        em_records.append(PersonMatchInput(
            f"em_r_{i}", "fec_candidate", f"H0{st}{i:05d}", f"Given{i} M{i % 26} Family{i}",
            org=og, state=st, birth_year=by, active_start_year=s_yr, active_end_year=e_yr,
        ))
    em_cfg = MatcherConfig(train_em=True)
    r1 = PersonMatcher(config=em_cfg).run(em_records)
    r2 = PersonMatcher(config=em_cfg).run(em_records)
    assert r1.manifest.em_trained is True
    assert r1.manifest.config_digest == r2.manifest.config_digest
    assert len(r1.accepted) == len(r2.accepted) == 500


@pytest.mark.parametrize(
    "raw, first, middle, last",
    [
        ("M[aría] Q. de la Prueba, U.S.D.J.", "maria", "q", "de la prueba"),
        ("Łucja van der Voorbeeld", "lucja", "", "van der voorbeeld"),
        ("Judge, Alex, District Court", "alex", "", "judge"),
    ],
)
def test_matcher_preserves_full_given_name_and_surname_particles(
    raw: str, first: str, middle: str, last: str
) -> None:
    parsed = PersonMatcher().normalizer.normalize(raw)
    assert (parsed.first, parsed.middle, parsed.last, parsed.suffix) == (first, middle, last, "")
    assert not parsed.is_initial_only_given and not parsed.is_non_person


def test_spicy_docs_persons_default_normalizer_and_guards() -> None:
    """Verify `SpicyDocsPersonsNormalizer` is the default normalizer and preserves all P0/P1/DIME/nickname guards."""
    from spicyentities.matcher import SpicyDocsPersonsNormalizer, load_default_normalizer

    default_norm = load_default_normalizer()
    assert isinstance(default_norm, SpicyDocsPersonsNormalizer)
    assert isinstance(PersonMatcher().normalizer, SpicyDocsPersonsNormalizer)

    # P0 #1: Middle initial "V." preserved on default normalizer.
    assert (default_norm.normalize("John V. Smith").first, default_norm.normalize("John V. Smith").middle,
            default_norm.normalize("John V. Smith").last, default_norm.normalize("John V. Smith").suffix) == (
        "john", "v", "smith", ""
    )
    assert (default_norm.normalize("John V. Smith Jr.").first, default_norm.normalize("John V. Smith Jr.").middle,
            default_norm.normalize("John V. Smith Jr.").last, default_norm.normalize("John V. Smith Jr.").suffix) == (
        "john", "v", "smith", "jr"
    )
    assert (default_norm.normalize("Smith, John V.").first, default_norm.normalize("Smith, John V.").middle,
            default_norm.normalize("Smith, John V.").last, default_norm.normalize("Smith, John V.").suffix) == (
        "john", "v", "smith", ""
    )
    assert (default_norm.normalize("John Smith V").first, default_norm.normalize("John Smith V").middle,
            default_norm.normalize("John Smith V").last, default_norm.normalize("John Smith V").suffix) == (
        "john", "", "smith", "v"
    )

    # P1 #6: J. Edgar Hoover promotes "edgar" and shifts it out of middle.
    jeh = default_norm.normalize("J. Edgar Hoover")
    assert (jeh.first, jeh.effective_given, jeh.middle, jeh.last) == ("j", "edgar", "", "hoover")
    assert check_cannot_link(
        project_person_record(PersonMatchInput("h1", "lda_lobbyist", "1", "J. Edgar Hoover")),
        project_person_record(PersonMatchInput("h2", "lda_lobbyist", "2", "Edgar A. Hoover")),
    ) is None

    # DIME & comma-leading suffixes + running-mate role markers.
    bartlett = default_norm.normalize("BARTLETT JR, ROSCOE G")
    assert (bartlett.first, bartlett.middle, bartlett.last, bartlett.suffix) == ("roscoe", "g", "bartlett", "jr")
    smith3 = default_norm.normalize("SMITH, JOHN 3")
    assert (smith3.first, smith3.last, smith3.suffix) == ("john", "smith", "iii")
    humphrey = default_norm.normalize("humphrey, iii hubert h")
    assert (humphrey.first, humphrey.middle, humphrey.last, humphrey.suffix) == ("hubert", "h", "humphrey", "iii")
    smith_comma_iii = default_norm.normalize("SMITH, III, JOHN")
    assert (smith_comma_iii.first, smith_comma_iii.last, smith_comma_iii.suffix) == ("john", "smith", "iii")
    bentsen = default_norm.normalize("bentsen, lloyd m jr vice president")
    assert (bentsen.first, bentsen.middle, bentsen.last, bentsen.suffix, bentsen.has_ticket_role_marker) == (
        "lloyd", "m", "bentsen", "jr", True
    )

    # Nicknames compatible via spicy_docs_persons without ambiguous sibling chaining ("Ted" != "Ned").
    assert check_cannot_link(
        project_person_record(PersonMatchInput("n1", "lda_lobbyist", "1", "Bob Smith")),
        project_person_record(PersonMatchInput("n2", "fec_candidate", "H0NY00001", "Robert Smith")),
    ) is None
    assert check_cannot_link(
        project_person_record(PersonMatchInput("n3", "lda_lobbyist", "3", "Ted Kennedy")),
        project_person_record(PersonMatchInput("n4", "fec_candidate", "S0MA00001", "Edward Kennedy")),
    ) is None
    assert check_cannot_link(
        project_person_record(PersonMatchInput("n5", "lda_lobbyist", "5", "Ted Roosevelt")),
        project_person_record(PersonMatchInput("n6", "fec_candidate", "P0NY00001", "Theodore Roosevelt")),
    ) is None
    cl_ted_ned = check_cannot_link(
        project_person_record(PersonMatchInput("n7", "lda_lobbyist", "7", "Ted Smith")),
        project_person_record(PersonMatchInput("n8", "fec_candidate", "H0NY00002", "Ned Smith")),
    )
    assert cl_ted_ned is not None and cl_ted_ned[0] == "incompatible_given_name"

    # Multi-token middle initials ("H. W." vs "H. C." conflict; "H. W." vs "Herbert Walker" match).
    cl_bush = check_cannot_link(
        project_person_record(PersonMatchInput("b1", "lda_lobbyist", "10", "George H. W. Bush")),
        project_person_record(PersonMatchInput("b2", "lda_lobbyist", "11", "George H. C. Bush")),
    )
    assert cl_bush is not None and cl_bush[0] == "middle_name_conflict"
    assert check_cannot_link(
        project_person_record(PersonMatchInput("b3", "lda_lobbyist", "12", "George H. W. Bush")),
        project_person_record(PersonMatchInput("b4", "lda_lobbyist", "13", "George Herbert Walker Bush")),
    ) is None

    # Non-person / placeholder / org names refused by hard cannot-link guard.
    for bad in (
        "UNKNOWN", "N/A", "N/A N/A", "Acme LLC", "Example County School District", "Committee to Elect John Smith",
        "Judge, Civil Division, District Court", "Hon. Per Curiam", "Seat Vacant", "Position To Be Filled",
    ):
        parsed_bad = default_norm.normalize(bad)
        assert parsed_bad.is_non_person is True, f"Expected non-person flag for {bad!r}"
        cl_bad = check_cannot_link(
            project_person_record(PersonMatchInput("np1", "lda_lobbyist", "20", bad)),
            project_person_record(PersonMatchInput("np2", "fec_candidate", "H0NY00003", bad)),
        )
        assert cl_bad is not None and cl_bad[0] == "non_person_name_guard"

    # Title-only surname ("Member Smith") strips civic title and refuses auto-merge without a given name.
    title_only = default_norm.normalize("Member Smith")
    assert (title_only.first, title_only.last) == ("", "smith")
    cl_title = check_cannot_link(
        project_person_record(PersonMatchInput("t1", "lda_lobbyist", "30", "Member Smith")),
        project_person_record(PersonMatchInput("t2", "fec_candidate", "H0NY00004", "Senator Smith")),
    )
    assert cl_title is not None and cl_title[0] == "incompatible_given_name"
