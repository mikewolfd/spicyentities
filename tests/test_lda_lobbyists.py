"""Unit, contract, privacy, RedirectPlan, and live-bundle tests for Wave 3B Senate LDA Lobbyists (ss-uwj0)."""

from __future__ import annotations

import json
import os
import tracemalloc
from collections import defaultdict
from datetime import date
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from spicyentities import _seed_data
from spicyentities.acquisitions import lda_lobbyists as mod
from spicyentities.acquisitions.manifest import sha256_bytes
from spicyentities.guards import anchor_recovery_systems, relationship_id, relationship_key
from spicyentities.landing import _sha16 as landing_sha16
from spicyentities.ledger import EntityClaim, Ledger
from spicyentities.rulings import PUBLIC_FEDERAL_RECORDS


def _write_synthetic_raw(
    raw_dir: Path,
    *,
    lobbyist_rows: list[dict],
    filing_rows: list[dict],
) -> None:
    raw_dir.mkdir(parents=True, exist_ok=True)
    lob_schema = pa.schema([
        pa.field("filing_uuid", pa.string()),
        pa.field("lobbyist_id", pa.string()),
        pa.field("first_name", pa.string()),
        pa.field("middle_name", pa.string()),
        pa.field("last_name", pa.string()),
        pa.field("suffix", pa.string()),
        pa.field("nickname", pa.string()),
        pa.field("covered_position", pa.string()),
    ])
    fil_schema = pa.schema([
        pa.field("filing_uuid", pa.string()),
        pa.field("filing_year", pa.int64()),
        pa.field("dt_posted", pa.string()),
        pa.field("registrant_name", pa.string()),
        pa.field("client_name", pa.string()),
    ])
    pq.write_table(
        pa.table({f.name: [r.get(f.name) for r in lobbyist_rows] for f in lob_schema}, schema=lob_schema),
        raw_dir / "lobbying_activity_lobbyists.parquet",
    )
    pq.write_table(
        pa.table({f.name: [r.get(f.name) for r in filing_rows] for f in fil_schema}, schema=fil_schema),
        raw_dir / "lobbying_filings.parquet",
    )


# --- 1. Grammar validation & junk/error name filtering --------------------------------------------


def test_validate_lda_lobbyist_id_uses_refspec_grammar() -> None:
    assert mod.validate_lda_lobbyist_id("3283") == ("3283", None)
    assert mod.validate_lda_lobbyist_id(" 148596 ") == ("148596", None)

    for bad in ("", "   ", None, "0", "0123", "-5", "abc", "12a3"):
        val, err = mod.validate_lda_lobbyist_id(bad)
        assert val is None and err is not None, f"Expected failure for {bad!r}"


def test_classify_junk_lobbyist_name_blocks_errors_and_preserves_real_names() -> None:
    junk_cases = [
        ("N/A", None, "N/A", None),
        ("NA", None, "NA", None),
        ("N A", "/ N /", "A", None),  # P0-1: slash-placeholder N A / N / A
        ("None", None, "None", None),
        ("X", None, "X", None),
        ("Deleted", None, "Lobbyist", None),
        ("Jane", None, "Doe (REGISTERED IN ERROR)", None),
        ("John", None, "Smith (ADDED AS AN ERROR)", None),
        ("NO LOBBYING", None, "NO LOBBYING", None),
        ("Robert", None, "Jones IN ERROR)", None),
        ("SANDLIN  ERROR)", None, "WEBER", None),  # P0-1: unanchored error)
        ("**NOTE**", None, "**CHANGES**", None),  # P0-1: leading-asterisk note marker
        ("*VOLUNTARILY", "DID", "MEMBERS OF", None),  # P0-1: leading-asterisk note marker
        ("Mary", None, "White (NOT AN EMPLOYEE)", None),
        (None, None, "(CONTINUED)", None),  # P0-1: standalone (CONTINUED)
        ("", None, "(CONTINUED)", None),
        ("***CONTINUED***", None, "***CONTINUED***", None),
        ("Vacant", None, "Position", None),
        ("Never", None, "A Lobbyist", None),
    ]
    for fn, mn, ln, suf in junk_cases:
        is_junk, reason = mod.classify_junk_lobbyist_name(fn, mn, ln, suf)
        assert is_junk is True and reason, f"Expected junk for {(fn, mn, ln, suf)!r}"

    real_cases = [
        ("Helen", None, "Blank", None),  # 3283 HELEN BLANK — MUST NEVER match \bblank\b!
        ("Chad", None, "See", None),
        ("Sarah", None, "Smith (FORMERLY SALVAGNO)", None),
        ("Maria", None, "Jones (FORMERLY BONICELLI)", None),
        ("Joe (CONTRACTOR)", None, "Barton", None),
        ("Teddy", None, "Eynon (CONTINUED)", None),  # P0-1: real lobbyist 59902 preserved!
    ]
    for fn, mn, ln, suf in real_cases:
        is_junk, reason = mod.classify_junk_lobbyist_name(fn, mn, ln, suf)
        assert is_junk is False and reason is None, f"False positive junk for {(fn, mn, ln, suf)!r}: {reason}"


# --- 2. Pre-filtered covered_position, self-MoC regex, & federal allowlist ------------------------


def test_self_moc_regex_and_covered_position_allowlist() -> None:
    # Self-MoC positives (including mojibake zero-width space and Senate wording).
    assert mod.is_self_moc_clause("U.S. Senator", "landrieu") is True
    assert mod.is_self_moc_clause("\u00e2\u20ac\u2039U.S. Senator (1997-2015)", "landrieu") is True
    assert mod.is_self_moc_clause("Member, U.S. Senate", "allard") is True
    assert mod.is_self_moc_clause("Former Member of Congress", "schroeder") is True
    assert mod.is_self_moc_clause("U.S. Representative, 4th District of CO", "schroeder") is True

    # Staffer & non-self-MoC exclusions.
    assert mod.is_self_moc_clause("Chief of Staff, Sen. Jane Doe", "smith") is False
    assert mod.is_self_moc_clause("Legislative Director, Congressman John Smith", "jones") is False
    assert mod.is_self_moc_clause("Counsel, Rep. Bob Jones", "adams") is False
    assert mod.is_self_moc_clause("U.S. Senator Bob Dole", "smith") is False
    assert mod.is_self_moc_clause("State Representative", "smith") is False
    assert mod.is_self_moc_clause("Sales Representative", "smith") is False

    # All 6 federal allowlist buckets.
    assert mod.classify_covered_position_bucket("Special Assistant to the President, White House", "doe") == "white_house_eop"
    assert mod.classify_covered_position_bucket("U.S. Senator (1997-2015)", "landrieu") == "former_moc"
    assert mod.classify_covered_position_bucket("Tax Counsel, House Ways and Means Committee", "doe") == "congressional_committee"
    assert mod.classify_covered_position_bucket("Chief of Staff, Office of Sen. Jane Doe", "doe") == "congressional_office"
    assert mod.classify_covered_position_bucket("Deputy Assistant Secretary, Department of Energy", "doe") == "executive_agency"
    assert mod.classify_covered_position_bucket("Law Clerk, U.S. Supreme Court", "doe") == "federal_judiciary"

    # Strict exclusions.
    for excluded in (
        "N/A",
        "None",
        "Not applicable",
        "-",
        "President",
        "Partner",
        "Attorney",
        "VP",
        "See prior report",
        "Ceased lobbying",
        "State Senator, Virginia",
        "Finance Director, DCCC",
        "Government Relations Director",
    ):
        assert mod.classify_covered_position_bucket(excluded, "doe") is None, f"Should exclude {excluded!r}"

    # Target resolution across federal_agencies, house_committee, and org_mention.
    valid_agencies = frozenset({
        "u-s-house-of-representatives",
        "the-white-house-office",
        "energy-department",
    })
    valid_committees = frozenset({"hswm00", "ssfi00"})
    assert mod.resolve_covered_position_target(
        "Tax Counsel, House Ways and Means Committee",
        "congressional_committee",
        valid_agencies=valid_agencies,
        valid_committees=valid_committees,
    ) == ("house_committee", "hswm00", None)
    assert mod.resolve_covered_position_target(
        "Deputy Assistant Secretary, Department of Energy",
        "executive_agency",
        valid_agencies=valid_agencies,
        valid_committees=valid_committees,
    ) == ("federal_agencies", "energy-department", None)
    sys_n, obj_id, mtext = mod.resolve_covered_position_target(
        "U.S. Senator (1997-2015)",
        "former_moc",
        valid_agencies=valid_agencies,
        valid_committees=valid_committees,
    )
    assert sys_n == "org_mention"
    assert obj_id.startswith(f"{mod.MENTION_FAMILY_COVERED_OFFICE}:")
    assert mtext == "United States Senate"


# --- 3. Synthetic end-to-end bundle builder: pre-filter, anti-chaining, guards, MoC, determinism --


def test_synthetic_bundle_end_to_end_rules_and_determinism(tmp_path: Path) -> None:
    raw_dir = tmp_path / "raw"
    out_dir_1 = tmp_path / "out1"
    out_dir_2 = tmp_path / "out2"

    filings: list[dict] = []
    lobs: list[dict] = []
    f_idx = 0

    def add_filing(
        lid: str,
        fn: str,
        ln: str,
        *,
        mn: str | None = None,
        suf: str | None = None,
        cov: str | None = None,
        year: int = 2022,
        reg: str = "Acme Lobbying LLC",
        client: str = "Widgets Corp",
    ) -> None:
        nonlocal f_idx
        f_idx += 1
        uid = f"f-{f_idx:05d}"
        filings.append({
            "filing_uuid": uid,
            "filing_year": year,
            "dt_posted": f"{year}-07-20T12:00:00Z",
            "registrant_name": reg,
            "client_name": client,
        })
        lobs.append({
            "filing_uuid": uid,
            "lobbyist_id": lid,
            "first_name": fn,
            "middle_name": mn,
            "last_name": ln,
            "suffix": suf,
            "nickname": None,
            "covered_position": cov,
        })

    # 1. Junk/error rows + real Helen Blank preserved.
    add_filing("10", "N/A", "N/A")
    add_filing("11", "Jane", "Doe (REGISTERED IN ERROR)")
    add_filing("3283", "Helen", "Blank", reg="NWLC", client="NWLC")

    # 2. Pre-filtered covered_position: modal "N/A" (5 rows) + 1 substantive row -> MUST retain edge!
    for yr in range(2018, 2023):
        add_filing("100", "Alice", "PreFilter", cov="N/A", year=yr, reg="Firm A", client="Client Alpha")
    add_filing(
        "100",
        "Alice",
        "PreFilter",
        cov="Counsel, House Ways and Means Committee",
        year=2023,
        reg="Firm A",
        client="Client Alpha",
    )

    # 3. Corroborated dedupe (shared client -> corrob_high).
    add_filing("200", "Sarah", "ClientMatch", year=2020, reg="Firm One LLC", client="Shared Energy Co")
    add_filing("201", "Sarah", "ClientMatch", year=2022, reg="Firm Two LLP", client="Shared Energy Co")

    # 4. Full-middle-name dedupe (mid_corroborated, no shared client/cov/reg, compatible years).
    add_filing("300", "Daniel", "MidMatch", mn="Alexander", year=2019, reg="Reg North", client="Client North")
    add_filing("301", "Daniel", "MidMatch", mn="Alexander", year=2022, reg="Reg South", client="Client South")

    # 5. Uncorroborated common name -> MUST STAY SPLIT!
    add_filing("400", "John", "Common", year=2020, reg="Reg East", client="Client East")
    add_filing("401", "John", "Common", year=2021, reg="Reg West", client="Client West")

    # 6. Hard middle-name conflict + suffix conflict -> MUST STAY SPLIT even with shared client!
    add_filing("500", "Mark", "Conflict", mn="Alan", year=2020, reg="Reg 1", client="SameClient Inc")
    add_filing("501", "Mark", "Conflict", mn="Robert", year=2021, reg="Reg 2", client="SameClient Inc")
    add_filing("510", "George", "SuffixConf", suf="Sr.", year=2018, reg="Reg 1", client="SameClient Inc")
    add_filing("511", "George", "SuffixConf", suf="Jr.", year=2020, reg="Reg 2", client="SameClient Inc")

    # 7. Anti-chaining transitive middle conflict: A (Alan) ~ B (no middle) ~ C (Robert).
    add_filing("600", "Paul", "ChainTest", mn="Alan", year=2019, reg="Firm X", client="BridgeOne Corp")
    add_filing("601", "Paul", "ChainTest", mn=None, year=2020, reg="Firm Y", client="BridgeOne Corp")
    add_filing("601", "Paul", "ChainTest", mn=None, year=2020, reg="Firm Y", client="BridgeTwo Corp")
    add_filing("602", "Paul", "ChainTest", mn="Robert", year=2021, reg="Firm Z", client="BridgeTwo Corp")

    # 8. Concurrent competing-firm single-client guard (Lauren Flynn pattern -> HELD, not merged!).
    for yr in (2020, 2021, 2022):
        add_filing("700", "Lauren", "FlynnGuard", mn="Page", year=yr, reg="Brownstein Hyatt", client="Fisher Investments")
        add_filing("700", "Lauren", "FlynnGuard", mn="Page", year=yr, reg="Brownstein Hyatt", client=f"BrownClient {yr}")
        add_filing("701", "Lauren", "FlynnGuard", year=yr, reg="KL Gates LLP", client="Fisher Investments")
        add_filing("701", "Lauren", "FlynnGuard", year=yr, reg="KL Gates LLP", client=f"KLClient {yr}")

    # 9. Former MoC 1:1 match, staffer non-match, ambiguous multi-candidate, and father/son sr/jr hold!
    add_filing("800", "Mary", "Landrieu", cov="U.S. Senator (1997-2015)", year=2020, reg="Van Ness", client="Coast Corp")
    add_filing("801", "Staffer", "Landrieu", cov="Chief of Staff, Sen. Mary Landrieu", year=2020, reg="Van Ness", client="Coast Corp")
    add_filing("810", "Robert", "Livingston", cov="Member of Congress", year=2019, reg="Livingston Group", client="Ship Co")
    add_filing("820", "Trent", "Lott", suf="Sr.", cov="U.S. Senator", year=2018, reg="Squire Patton", client="Rail Co")
    add_filing("821", "Trent", "Lott", suf="Jr.", cov="U.S. Senator", year=2018, reg="Squire Patton", client="Rail Co")

    _write_synthetic_raw(raw_dir, lobbyist_rows=lobs, filing_rows=filings)

    bioguides = [
        {"bioguide_id": "L000550", "person_id": "person:bio-landrieu", "canonical_name": "Mary L. Landrieu", "birth_year": 1955, "audience": "publishable", "labels": ["Mary Landrieu"]},
        {"bioguide_id": "L000370", "person_id": "person:bio-liv1", "canonical_name": "Robert Linlithgow Livingston", "birth_year": 1943, "audience": "publishable", "labels": ["Robert Livingston"]},
        {"bioguide_id": "L000371", "person_id": "person:bio-liv2", "canonical_name": "Robert R. Livingston", "birth_year": 1945, "audience": "publishable", "labels": ["Robert Livingston"]},
        {"bioguide_id": "L000447", "person_id": "person:bio-lott", "canonical_name": "Chester Trent Lott", "birth_year": 1941, "audience": "publishable", "labels": ["Trent Lott"]},
    ]
    valid_agencies = frozenset({"u-s-house-of-representatives", "energy-department"})
    valid_committees = frozenset({"hswm00"})

    manifest1 = mod.build_lda_lobbyists_bundle(
        raw_dir,
        out_dir_1,
        bioguide_people=bioguides,
        valid_agencies=valid_agencies,
        valid_committees=valid_committees,
        receipts_path=tmp_path / "RECEIPTS1.json",
        verify_pins=False,
    )
    manifest2 = mod.build_lda_lobbyists_bundle(
        raw_dir,
        out_dir_2,
        bioguide_people=bioguides,
        valid_agencies=valid_agencies,
        valid_committees=valid_committees,
        receipts_path=tmp_path / "RECEIPTS2.json",
        verify_pins=False,
    )

    # Exact deterministic Parquet digests across independent builds.
    digests1 = {o["name"]: o["sha256"] for o in manifest1["outputs"]}
    digests2 = {o["name"]: o["sha256"] for o in manifest2["outputs"]}
    assert digests1 == digests2

    # Check junk vs preserved real name.
    errs = pq.read_table(out_dir_1 / "error_lobbyists.parquet").to_pylist()
    assert {r["left_source_identifier"] for r in errs} == {"10", "11"}
    mems = pq.read_table(out_dir_1 / "lda_lobbyist_memberships.parquet").to_pylist()
    anc_by_lid = {r["source_identifier"]: r["anchor_identifier"] for r in mems}
    assert "3283" in anc_by_lid  # Helen Blank preserved!

    # Check pre-filtered covered_position retained substantive HSWM edge despite modal "N/A".
    edges = pq.read_table(out_dir_1 / "former_official_edges.parquet").to_pylist()
    alice_edges = [e for e in edges if e["subject_identifier"] == "100"]
    assert len(alice_edges) == 1
    assert alice_edges[0]["object_system"] == "house_committee"
    assert alice_edges[0]["object_identifier"] == "hswm00"
    assert alice_edges[0]["asserted_by"] == mod.ASSERTER_COVERED_POSITION
    assert alice_edges[0]["validity_basis"] == "observed_span"
    assert alice_edges[0]["valid_from"] == date(2023, 7, 20)
    assert alice_edges[0]["valid_from"] <= alice_edges[0]["valid_through"]
    expected_rkey = relationship_key("lda_lobbyist", "100", "former_official_of", "house_committee", "hswm00")
    assert alice_edges[0]["relationship_key"] == expected_rkey
    assert alice_edges[0]["relationship_id"] == relationship_id(expected_rkey, mod.ASSERTER_COVERED_POSITION, "2023-07-20")

    # Check corrob_high merged 200~201, midname merged 300~301.
    assert anc_by_lid["200"] == anc_by_lid["201"] == "200"
    assert anc_by_lid["300"] == anc_by_lid["301"] == "300"
    corrob_pairs = {
        (r["left_source_identifier"], r["right_source_identifier"])
        for r in pq.read_table(out_dir_1 / "lda_dedupe_corrob.parquet").to_pylist()
    }
    mid_pairs = {
        (r["left_source_identifier"], r["right_source_identifier"])
        for r in pq.read_table(out_dir_1 / "lda_dedupe_midname.parquet").to_pylist()
    }
    assert ("200", "201") in corrob_pairs
    assert ("300", "301") in mid_pairs

    # Check uncorroborated common name, middle conflict, and suffix conflict stayed SPLIT!
    assert anc_by_lid["400"] != anc_by_lid["401"]
    assert anc_by_lid["500"] != anc_by_lid["501"]
    assert anc_by_lid["510"] != anc_by_lid["511"]
    assert manifest1["counts"]["uncorroborated_name_only_pairs_kept_split"] >= 1

    # Check anti-chaining gate prevented 600 (Alan) and 602 (Robert) from merging into the same cluster!
    assert anc_by_lid["600"] != anc_by_lid["602"]

    # Check concurrent competing-firm single-client guard blocked 700~701 and queued it in held_candidates!
    assert anc_by_lid["700"] != anc_by_lid["701"]
    held = pq.read_table(out_dir_1 / "held_candidates.parquet").to_pylist()
    assert any(
        h["category"] == mod.CATEGORY_DEDUPE_CUT
        and {h["left_source_identifier"], h["right_source_identifier"]} == {"700", "701"}
        for h in held
    )

    # Check Former MoC linking: 800->L000550, 820->L000447; staffer 801 unlinked; 810 & 821 held!
    bio_links = {
        (r["bioguide_id"], r["lda_lobbyist_id"])
        for r in pq.read_table(out_dir_1 / "lda_bioguide_moc.parquet").to_pylist()
    }
    assert ("L000550", "800") in bio_links
    assert ("L000447", "820") in bio_links
    assert all(lid != "801" for _, lid in bio_links)
    assert all(lid != "810" for _, lid in bio_links)
    assert all(lid != "821" for _, lid in bio_links)
    assert any(h["category"] == mod.CATEGORY_MOC_AMBIGUOUS and h["left_source_identifier"] == "810" for h in held)
    assert any(
        h["category"] == mod.CATEGORY_MOC_AMBIGUOUS
        and h["left_source_identifier"] == "L000447"
        and h["right_source_identifier"] == "821"
        for h in held
    )

    # Every org_mention endpoint in former_official_edges must exist in former_official_mentions.
    mentions = pq.read_table(out_dir_1 / "former_official_mentions.parquet").to_pylist()
    mention_ids = {m["mention_identifier"] for m in mentions}
    for e in edges:
        if e["object_system"] == "org_mention":
            assert e["object_identifier"] in mention_ids


# --- 3b. Intermediary-client alias stratum (additive; v1 outputs untouched) ------------------------


def test_intermediary_client_alias_stratum_merges_only_corroborated_pairs(tmp_path: Path) -> None:
    raw_dir = tmp_path / "raw"
    out_dir = tmp_path / "out"
    filings: list[dict] = []
    lobs: list[dict] = []

    def add_filing(lid: str, fn: str, ln: str, *, year: int, reg: str, client: str, cov: str | None = None) -> None:
        uid = f"f-{len(filings) + 1:05d}"
        filings.append({
            "filing_uuid": uid,
            "filing_year": year,
            "dt_posted": f"{year}-07-20T12:00:00Z",
            "registrant_name": reg,
            "client_name": client,
        })
        lobs.append({
            "filing_uuid": uid,
            "lobbyist_id": lid,
            "first_name": fn,
            "middle_name": None,
            "last_name": ln,
            "suffix": None,
            "nickname": None,
            "covered_position": cov,
        })

    # 1. Firm chain: the other side's registrant is the intermediary this side's filing names.
    add_filing("900", "Jason", "Alias", year=2024, reg="Capitol Counsel LLC",
               client="Bridge Street Group, LLC ON BEHALF OF Save Our Standards")
    add_filing("901", "Jason", "Alias", year=2019, reg="Bridge Street Group, LLC", client="Save Our Standards")
    add_filing("901", "Jason", "Alias", year=2024, reg="Bridge Street Group, LLC", client="Save Our Standards")

    # 2. Firm chain through the parenthetical form, which the v1 normalizer deletes outright.
    add_filing("910", "Marla", "Paren", year=2024, reg="Firm P",
               client="Salinas Strategies LLC (ON BEHALF OF Shopping Centers)")
    add_filing("911", "Marla", "Paren", year=2020, reg="Salinas Strategies LLC", client="Shopping Centers")

    # 3. Already corroborated by v1: must never be re-emitted in the alias stratum.
    add_filing("920", "Sarah", "Direct", year=2020, reg="Firm R", client="Shared Energy Co")
    add_filing("921", "Sarah", "Direct", year=2022, reg="Firm S", client="Shared Energy Co")

    # 4. One client shared through an intermediary and nothing else: stays split, counted.
    add_filing("930", "Lauren", "Alone", year=2020, reg="Brownstein Hyatt",
               client="Intermediary LLC ON BEHALF OF Fisher Investments")
    add_filing("931", "Lauren", "Alone", year=2021, reg="KL Gates LLP", client="Fisher Investments")

    # 5. Distinctive covered-position overlap: same boss, differently worded (v1 needs exact clauses).
    add_filing("940", "Dana", "Career", year=2024, reg="Firm Career A",
               client="Intermediary LLC ON BEHALF OF Shared Career Co",
               cov="Legislative Director to Rep Darrell Issa (2009-2010)")
    add_filing("941", "Dana", "Career", year=2019, reg="Firm Career B", client="Shared Career Co",
               cov="Counsel & Legislative Director, Rep. Darrell Issa")

    _write_synthetic_raw(raw_dir, lobbyist_rows=lobs, filing_rows=filings)
    manifest = mod.build_lda_lobbyists_bundle(
        raw_dir, out_dir, receipts_path=tmp_path / "RECEIPTS.json", verify_pins=False
    )

    anc = {
        r["source_identifier"]: r["anchor_identifier"]
        for r in pq.read_table(out_dir / "lda_lobbyist_memberships.parquet").to_pylist()
    }
    alias_rows = pq.read_table(out_dir / "lda_dedupe_alias.parquet").to_pylist()
    alias_pairs = {(r["left_source_identifier"], r["right_source_identifier"]) for r in alias_rows}
    corrob_pairs = {
        (r["left_source_identifier"], r["right_source_identifier"])
        for r in pq.read_table(out_dir / "lda_dedupe_corrob.parquet").to_pylist()
    }
    mid_pairs = {
        (r["left_source_identifier"], r["right_source_identifier"])
        for r in pq.read_table(out_dir / "lda_dedupe_midname.parquet").to_pylist()
    }

    # Only corroborated pairs land, under the alias method and grade.
    assert alias_pairs == {("900", "901"), ("910", "911"), ("940", "941")}
    assert anc["900"] == anc["901"] == "900"
    assert anc["910"] == anc["911"] == "910"
    assert anc["940"] == anc["941"] == "940"
    assert all(r["method_version"] == mod.METHOD_DEDUPE_ALIAS for r in alias_rows)
    assert all(r["evidence_grade"] == "E5" for r in alias_rows)
    assert ("900", "901") not in corrob_pairs and ("900", "901") not in mid_pairs
    assert ("940", "941") not in corrob_pairs and ("940", "941") not in mid_pairs
    assert ("920", "921") in corrob_pairs and ("920", "921") not in alias_pairs

    # A single shared client with no firm chain, second client or career overlap stays split.
    assert anc["930"] != anc["931"]
    assert ("930", "931") not in alias_pairs
    assert manifest["counts"]["dedupe_alias_uncorroborated_kept_split"] >= 1

    # The landing emits the alias judgements under their own method, publicly (no witness taint).
    bundle = mod.load_lda_lobbyists_bundle(tmp_path, verify_receipts=True)
    landing = mod.build_lda_lobbyists_landing(bundle)
    alias_judgements = [j for j in landing.judgements if j["method"] == mod.METHOD_DEDUPE_ALIAS]
    assert {(j["left"][1], j["right"][1]) for j in alias_judgements} == {
        ("900", "901"), ("910", "911"), ("940", "941"),
    }
    assert all(j["grade"] == "E5" and j["audience"] == mod.PUBLIC_AUDIENCE for j in alias_judgements)


def test_client_names_count_one_client_once() -> None:
    # A nested chain names one client behind two intermediaries: only the innermost tail counts.
    nested = "ISG ON BEHALF OF THE WASHINGTON GROUP ON BEHALF OF REAL ESTATE ROUNDTABLE"
    assert mod.client_names_of(nested) == frozenset({"real estate roundtable"})
    # A direct client names itself.
    assert mod.client_names_of("REAL ESTATE ROUNDTABLE") == frozenset({"real estate roundtable"})
    # The intermediary head is a firm, never a client name.
    assert mod.client_heads(nested) == frozenset({"isg"})
    # Exact token equality, not containment: generic two-token firms must not match.
    assert mod.firms_match("public affairs", "public affairs group") is False
    assert mod.firms_match("mr arthur e cameron", "arthur e cameron") is True
    assert mod.firms_match("tripacer strategic consulting l l c", "tripacer strategic consulting llc") is True


def _alias_fixture(tmp_path: Path, rows: list[tuple[str, str, str | None, str | None, str, str]]) -> Path:
    """Write a raw bundle whose rows are (lid, first, middle, last, covered_position, registrant, client)."""
    raw_dir = tmp_path / "raw"
    filings: list[dict] = []
    lobs: list[dict] = []
    for lid, first, middle, last, cov, reg, client in rows:
        uid = f"f-{lid}-{len(filings)}"
        filings.append({
            "filing_uuid": uid, "filing_year": 2022, "dt_posted": "2022-07-20T12:00:00Z",
            "registrant_name": reg, "client_name": client,
        })
        lobs.append({
            "filing_uuid": uid, "lobbyist_id": lid, "first_name": first, "middle_name": middle,
            "last_name": last, "suffix": None, "nickname": None, "covered_position": cov,
        })
    _write_synthetic_raw(raw_dir, lobbyist_rows=lobs, filing_rows=filings)
    return raw_dir


def test_alias_stage_protects_a_v1_edge_and_keeps_unrelated_candidates(tmp_path: Path) -> None:
    # A ~ B is a v1 edge (shared client). B ~ C is an alias-only candidate (same client named through
    # an intermediary, firm chain). A and C conflict on the middle name, so admitting B ~ C would make
    # the gate cut a v1 edge. The stage must refuse B ~ C, keep A ~ B, and keep an unrelated candidate.
    raw_dir = _alias_fixture(tmp_path, [
        ("950", "Paul", "Alan", "Chain", None, "Firm A1", "Shared One"),
        ("951", "Paul", None, "Chain", None, "Capitol Intermediary LLC", "Shared One"),
        ("951", "Paul", None, "Chain", None, "Capitol Intermediary LLC",
         "Alpha Partners ON BEHALF OF Shared Two"),
        ("952", "Paul", "Robert", "Chain", None, "Firm C1",
         "Capitol Intermediary LLC ON BEHALF OF Shared Two"),
        ("960", "Dana", None, "Unrelated", None, "Firm D1", "Beta Partners ON BEHALF OF Shared Three"),
        ("961", "Dana", None, "Unrelated", None, "Beta Partners LLC", "Shared Three"),
    ])
    out_dir = tmp_path / "out"
    mod.build_lda_lobbyists_bundle(raw_dir, out_dir, receipts_path=None, verify_pins=False)

    alias_pairs = {
        (r["left_source_identifier"], r["right_source_identifier"])
        for r in pq.read_table(out_dir / "lda_dedupe_alias.parquet").to_pylist()
    }
    corrob_pairs = {
        (r["left_source_identifier"], r["right_source_identifier"])
        for r in pq.read_table(out_dir / "lda_dedupe_corrob.parquet").to_pylist()
    }
    assert ("950", "951") in corrob_pairs, "the v1 edge must survive"
    assert ("951", "952") not in alias_pairs, "a candidate that would cut a v1 edge must be refused"
    assert ("960", "961") in alias_pairs, "an unrelated candidate must not be refused with it"


def test_alias_stage_skips_clusters_carrying_a_former_moc_link(tmp_path: Path) -> None:
    raw_dir = _alias_fixture(tmp_path, [
        ("970", "Mary", None, "Landrieu", "U.S. Senator (1997-2015)", "Firm M1",
         "Capitol Intermediary LLC ON BEHALF OF Coast Corp"),
        ("971", "Mary", None, "Landrieu", None, "Capitol Intermediary LLC", "Coast Corp"),
    ])
    out_dir = tmp_path / "out"
    manifest = mod.build_lda_lobbyists_bundle(
        raw_dir,
        out_dir,
        bioguide_people=[{
            "bioguide_id": "L000550", "person_id": "person:bio-landrieu", "canonical_name": "Mary L. Landrieu",
            "birth_year": 1955, "audience": "publishable", "labels": ["Mary Landrieu"],
        }],
        receipts_path=None,
        verify_pins=False,
    )
    assert pq.read_table(out_dir / "lda_bioguide_moc.parquet").num_rows == 1, "the MoC link must land first"
    alias_rows = pq.read_table(out_dir / "lda_dedupe_alias.parquet").to_pylist()
    assert alias_rows == [], "a cluster with a former-Member-of-Congress link must not be merged by the alias stage"
    assert manifest["counts"]["dedupe_alias_candidates_excluded"] >= 1


def test_loader_refuses_a_bundle_whose_alias_table_is_missing(tmp_path: Path) -> None:
    raw_dir = _alias_fixture(tmp_path, [
        ("900", "Jason", None, "Alias", None, "Capitol Counsel LLC",
         "Bridge Street Group, LLC ON BEHALF OF Save Our Standards"),
        ("901", "Jason", None, "Alias", None, "Bridge Street Group, LLC", "Save Our Standards"),
    ])
    bundle_dir = tmp_path / "LDA-LOBBYISTS"
    out_dir = bundle_dir / "out"
    mod.build_lda_lobbyists_bundle(
        raw_dir, out_dir, receipts_path=bundle_dir / "RECEIPTS.json", verify_pins=False
    )
    # The merged clusters live in people/memberships, so a missing alias table would land the merges
    # with no alias judgements and no merge-bearing stratum for the precision gate.
    (out_dir / "lda_dedupe_alias.parquet").unlink()
    with pytest.raises(ValueError, match="not available here"):
        mod.load_lda_lobbyists_bundle(bundle_dir, verify_receipts=False)


class _StubPins:
    """The `Pins` surface the loader uses: membership and verified bytes by pin name."""

    def __init__(self, files: dict[str, bytes]) -> None:
        self._files = dict(files)

    def __contains__(self, name: str) -> bool:
        return name in self._files

    def bytes(self, name: str) -> bytes:
        return self._files[name]


def test_loader_refuses_pins_whose_receipts_declare_alias_judgements_without_the_pin(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setitem(mod.LDA_PIN_KEYS, "dedupe_alias", "lda-lobbyists-dedupe-alias")
    raw_dir = _alias_fixture(tmp_path, [
        ("900", "Jason", None, "Alias", None, "Capitol Counsel LLC",
         "Bridge Street Group, LLC ON BEHALF OF Save Our Standards"),
        ("901", "Jason", None, "Alias", None, "Bridge Street Group, LLC", "Save Our Standards"),
    ])
    bundle_dir = tmp_path / "LDA-LOBBYISTS"
    out_dir = bundle_dir / "out"
    mod.build_lda_lobbyists_bundle(
        raw_dir, out_dir, receipts_path=bundle_dir / "RECEIPTS.json", verify_pins=False
    )
    files = {mod.LDA_PIN_KEYS["receipts"]: (bundle_dir / "RECEIPTS.json").read_bytes()}
    for key, fname in mod.OUTPUT_FILENAMES.items():
        pin_key = mod.LDA_PIN_KEYS.get(key)
        if pin_key is not None and key != "dedupe_alias":
            files[pin_key] = (out_dir / fname).read_bytes()
    # A production pin snapshot must include the alias file even though legacy directories may omit it.
    with pytest.raises(KeyError, match="lda-lobbyists-dedupe-alias"):
        mod.load_lda_lobbyists_bundle(_StubPins(files), verify_receipts=True)


def test_landing_retires_an_absorbed_anchor_attached_to_an_existing_spine_entity(tmp_path: Path) -> None:
    # The cluster attaches to a spine entity and absorbs a standalone anchor that already holds an
    # issued ledger ID. The absorbed ID must be retired, not dropped: it would otherwise leave the spine.
    raw_dir = _alias_fixture(tmp_path, [
        ("800", "Spine", None, "Anchor", None, "Firm One", "Shared Client"),
        ("801", "Spine", None, "Anchor", None, "Firm Two", "Shared Client"),
    ])
    bundle_dir = tmp_path / "LDA-LOBBYISTS"
    out_dir = bundle_dir / "out"
    mod.build_lda_lobbyists_bundle(
        raw_dir, out_dir, receipts_path=bundle_dir / "RECEIPTS.json", verify_pins=False
    )
    bundle = mod.load_lda_lobbyists_bundle(bundle_dir, verify_receipts=True)
    ledger = Ledger(
        tmp_path / "entity-ids.jsonl",
        {
            ("person", "lda_lobbyist", "800"): "person:spine800",
            ("person", "lda_lobbyist", "801"): "person:absorbed801",
        },
        "0" * 64,
    )
    spine = [{
        "anchor": ("lda_lobbyist", "800"),
        "person_id": "person:spine800",
        "canonical_name": "Spine Anchor",
        "primary_role": "lobbyist",
        "audience": "publishable",
        "identifiers": [("lda_lobbyist", "800")],
    }]
    landing = mod.build_lda_lobbyists_landing(bundle, existing_spine_entities=spine, ledger=ledger)

    retired = [s for s in landing.retired_specs if s.get("absorbed_ledger_anchor")]
    assert [s["anchor"] for s in retired] == [("lda_lobbyist", "801")]
    assert retired[0]["redirect"][0] == ("lda_lobbyist", "800")
    plans = [p for p in landing.redirect_plans if p.superseded_id == "person:absorbed801"]
    assert plans and plans[0].current_id == "person:spine800"


def test_landing_retires_an_absorbed_anchor_attached_through_a_bioguide_link(tmp_path: Path) -> None:
    raw_dir = _alias_fixture(tmp_path, [
        ("970", "Mary", None, "Landrieu", "U.S. Senator (1997-2015)", "Firm M1", "Shared Coast"),
        ("971", "Mary", None, "Landrieu", None, "Firm M2", "Shared Coast"),
    ])
    bundle_dir = tmp_path / "LDA-LOBBYISTS"
    out_dir = bundle_dir / "out"
    mod.build_lda_lobbyists_bundle(
        raw_dir,
        out_dir,
        bioguide_people=[{
            "bioguide_id": "L000550", "person_id": "person:bio-landrieu", "canonical_name": "Mary L. Landrieu",
            "birth_year": 1955, "audience": "publishable", "labels": ["Mary Landrieu"],
        }],
        receipts_path=bundle_dir / "RECEIPTS.json",
        verify_pins=False,
    )
    bundle = mod.load_lda_lobbyists_bundle(bundle_dir, verify_receipts=True)
    ledger = Ledger(
        tmp_path / "entity-ids.jsonl",
        {("person", "lda_lobbyist", "971"): "person:absorbed971"},
        "0" * 64,
    )
    spine = [{
        "anchor": ("bioguide", "L000550"),
        "person_id": "person:bio-landrieu",
        "canonical_name": "Mary L. Landrieu",
        "primary_role": "former_moc",
        "audience": "publishable",
        "identifiers": [("bioguide", "L000550")],
    }]
    landing = mod.build_lda_lobbyists_landing(bundle, existing_spine_entities=spine, ledger=ledger)

    retired = [s for s in landing.retired_specs if s.get("absorbed_ledger_anchor")]
    assert [s["anchor"] for s in retired] == [("lda_lobbyist", "971")]
    assert retired[0]["redirect"][0] == ("bioguide", "L000550")


def test_spine_attachment_names_the_method_of_the_edge_that_carried_the_lobbyist(tmp_path: Path) -> None:
    # An identifier attached to a surviving spine entity is labelled with the method that put it in
    # the group, per lobbyist id: an alias-edge lobbyist names the alias method, a v1-edge lobbyist
    # names the corroboration method.
    raw_dir = tmp_path / "raw"
    filings: list[dict] = []
    lobs: list[dict] = []

    def add(lid: str, first: str, last: str, *, year: int, reg: str, client: str) -> None:
        uid = f"f-{len(filings) + 1:05d}"
        filings.append({
            "filing_uuid": uid, "filing_year": year, "dt_posted": f"{year}-07-20T12:00:00Z",
            "registrant_name": reg, "client_name": client,
        })
        lobs.append({
            "filing_uuid": uid, "lobbyist_id": lid, "first_name": first, "middle_name": None,
            "last_name": last, "suffix": None, "nickname": None, "covered_position": None,
        })

    # Alias edge: the other side's registrant is the intermediary this side's client names.
    add("900", "Jason", "Alias", year=2024, reg="Capitol Counsel LLC",
        client="Bridge Street Group, LLC ON BEHALF OF Save Our Standards")
    add("901", "Jason", "Alias", year=2019, reg="Bridge Street Group, LLC", client="Save Our Standards")
    add("901", "Jason", "Alias", year=2024, reg="Bridge Street Group, LLC", client="Save Our Standards")
    # v1 edge: the same client named directly by both sides.
    add("920", "Sarah", "Direct", year=2020, reg="Firm R", client="Shared Energy Co")
    add("921", "Sarah", "Direct", year=2022, reg="Firm S", client="Shared Energy Co")

    _write_synthetic_raw(raw_dir, lobbyist_rows=lobs, filing_rows=filings)
    bundle_dir = tmp_path / "LDA-LOBBYISTS"
    mod.build_lda_lobbyists_bundle(
        raw_dir, bundle_dir / "out", receipts_path=bundle_dir / "RECEIPTS.json", verify_pins=False
    )
    bundle = mod.load_lda_lobbyists_bundle(bundle_dir, verify_receipts=True)

    spine = [
        {"anchor": ("lda_lobbyist", "900"), "person_id": "person:alias900",
         "canonical_name": "Jason Alias", "primary_role": "lobbyist", "audience": "publishable",
         "identifiers": [("lda_lobbyist", "900")]},
        {"anchor": ("lda_lobbyist", "920"), "person_id": "person:direct920",
         "canonical_name": "Sarah Direct", "primary_role": "lobbyist", "audience": "publishable",
         "identifiers": [("lda_lobbyist", "920")]},
    ]
    landing = mod.build_lda_lobbyists_landing(bundle, existing_spine_entities=spine)

    methods = {(a["source_identifier"], a["method_version"]) for a in landing.existing_attachments}
    assert ("901", mod.METHOD_DEDUPE_ALIAS) in methods
    assert ("921", mod.METHOD_DEDUPE_CORROB) in methods


def test_loader_refuses_pins_missing_a_required_table(tmp_path: Path) -> None:
    raw_dir = _alias_fixture(tmp_path, [
        ("900", "Jason", None, "Alias", None, "Capitol Counsel LLC",
         "Bridge Street Group, LLC ON BEHALF OF Save Our Standards"),
        ("901", "Jason", None, "Alias", None, "Bridge Street Group, LLC", "Save Our Standards"),
    ])
    bundle_dir = tmp_path / "LDA-LOBBYISTS"
    out_dir = bundle_dir / "out"
    mod.build_lda_lobbyists_bundle(
        raw_dir, out_dir, receipts_path=bundle_dir / "RECEIPTS.json", verify_pins=False
    )
    files = {mod.LDA_PIN_KEYS["receipts"]: (bundle_dir / "RECEIPTS.json").read_bytes()}
    for key, fname in mod.OUTPUT_FILENAMES.items():
        pin_key = mod.LDA_PIN_KEYS.get(key)
        if pin_key is not None and key != "dedupe_corrob":
            files[pin_key] = (out_dir / fname).read_bytes()
    with pytest.raises(KeyError):
        mod.load_lda_lobbyists_bundle(_StubPins(files), verify_receipts=True)


def test_loader_refuses_a_manifest_that_omits_a_declared_table(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.delitem(mod.LDA_PIN_KEYS, "dedupe_alias", raising=False)
    raw_dir = _alias_fixture(tmp_path, [
        ("900", "Jason", None, "Alias", None, "Capitol Counsel LLC",
         "Bridge Street Group, LLC ON BEHALF OF Save Our Standards"),
        ("901", "Jason", None, "Alias", None, "Bridge Street Group, LLC", "Save Our Standards"),
    ])
    bundle_dir = tmp_path / "LDA-LOBBYISTS"
    out_dir = bundle_dir / "out"
    mod.build_lda_lobbyists_bundle(
        raw_dir, out_dir, receipts_path=bundle_dir / "RECEIPTS.json", verify_pins=False
    )
    # RECEIPTS.json declares the alias table, but the manifest does not carry it. The alias table is the
    # only optional one, so this is not "not yet pinned": the declared table is missing.
    manifest = json.loads((bundle_dir / "RECEIPTS.json").read_text())
    manifest["counts"]["dedupe_alias_judgements"] = 0
    files = {mod.LDA_PIN_KEYS["receipts"]: json.dumps(manifest).encode()}
    for key, fname in mod.OUTPUT_FILENAMES.items():
        pin_key = mod.LDA_PIN_KEYS.get(key)
        if pin_key is not None:
            files[pin_key] = (out_dir / fname).read_bytes()
    with pytest.raises(ValueError, match="declared but not loaded"):
        mod.load_lda_lobbyists_bundle(_StubPins(files), verify_receipts=True)


def test_retired_spec_never_overwrites_a_non_active_spine_spec() -> None:
    anchor = ("lda_lobbyist", "900")
    out_specs = [{"kind": "person", "anchor": anchor, "row": {"status": "merged"}, "redirect": (("lda_lobbyist", "1"), "merged", None)}]
    idx = {anchor: 0}
    retired = [{"kind": "person", "anchor": anchor, "row": {"status": "merged"}, "absorbed_ledger_anchor": True}]
    with pytest.raises(ValueError, match="non-active spine spec"):
        _seed_data.apply_lda_retired_specs(out_specs, idx, set(), retired, set())


def test_landing_retires_an_absorbed_anchor_that_already_holds_a_ledger_id(tmp_path: Path) -> None:
    # On a rebuild the prior release's Wave 3B people are not in `out_specs`, so the landing has to
    # retire an absorbed anchor that already holds an issued ID; otherwise that ID leaves the spine.
    raw_dir = _alias_fixture(tmp_path, [
        ("900", "Jason", None, "Alias", None, "Capitol Counsel LLC",
         "Bridge Street Group, LLC ON BEHALF OF Save Our Standards"),
        ("901", "Jason", None, "Alias", None, "Bridge Street Group, LLC", "Save Our Standards"),
    ])
    bundle_dir = tmp_path / "LDA-LOBBYISTS"
    out_dir = bundle_dir / "out"
    mod.build_lda_lobbyists_bundle(
        raw_dir, out_dir, receipts_path=bundle_dir / "RECEIPTS.json", verify_pins=False
    )
    bundle = mod.load_lda_lobbyists_bundle(bundle_dir, verify_receipts=True)
    ledger = Ledger(
        tmp_path / "entity-ids.jsonl",
        {
            ("person", "lda_lobbyist", "900"): "person:aaaaaaaaaaaaaaa1",
            ("person", "lda_lobbyist", "901"): "person:bbbbbbbbbbbbbbb2",
        },
        "0" * 64,
    )
    landing = mod.build_lda_lobbyists_landing(bundle, existing_spine_entities=[], ledger=ledger)

    retired = [s for s in landing.retired_specs if s.get("absorbed_ledger_anchor")]
    assert [s["anchor"] for s in retired] == [("lda_lobbyist", "901")]
    assert retired[0]["redirect"][0] == ("lda_lobbyist", "900")
    assert retired[0]["row"]["status"] == "merged"
    plans = [p for p in landing.redirect_plans if p.superseded_id == "person:bbbbbbbbbbbbbbb2"]
    assert plans and plans[0].current_id == "person:aaaaaaaaaaaaaaa1"
    assert landing.stats["redirects:absorbed_ledger_anchor"] == 1


# --- 4. Multi-anchor RedirectPlans, Ledger.resolve 0-collisions, & wit-quarantine privacy ---------


def test_landing_redirects_ledger_resolve_and_wit_quarantine_privacy(tmp_path: Path) -> None:
    bundle_dir = tmp_path / "LDA-LOBBYISTS"
    raw_dir = bundle_dir / "raw"
    out_dir = bundle_dir / "out"

    filings: list[dict] = []
    lobs: list[dict] = []
    idx = 0

    def add(lid: str, fn: str, ln: str, *, cov: str | None = None, reg: str = "R1", client: str = "C1", yr: int = 2021) -> None:
        nonlocal idx
        idx += 1
        uid = f"u-{idx}"
        filings.append({"filing_uuid": uid, "filing_year": yr, "dt_posted": f"{yr}-06-01T00:00:00Z", "registrant_name": reg, "client_name": client})
        lobs.append({"filing_uuid": uid, "lobbyist_id": lid, "first_name": fn, "middle_name": None, "last_name": ln, "suffix": None, "nickname": None, "covered_position": cov})

    # Case A: Former MoC bioguide <-> existing witness-lobbyist collision (bioguide MUST win!).
    add("62900", "Mary", "Landrieu", cov="U.S. Senator (1997-2015)", reg="Van Ness", client="Energy Co")
    add("120001", "Mary", "Landrieu", cov="U.S. Senator (1997-2015)", reg="Other Firm", client="Energy Co")

    # Case B: Intra-LDA witness <-> witness collision (lowest numeric existing lda_lobbyist MUST win!).
    add("56", "David", "Frulla", reg="Kelley Drye", client="Seafood Assoc")
    add("43340", "David", "Frulla", reg="Brand Law", client="Seafood Assoc")

    # Case C: Internal quarantined witness merges with another LDA ID -> MUST stay internal_evidence_only!
    add("20651", "Carl", "Marrs", reg="Firm Q1", client="Native Corp")
    add("99001", "Carl", "Marrs", reg="Firm Q2", client="Native Corp")

    # Case D: Publishable witness whose LDA ID is in open quarantine -> MUST downgrade to internal_evidence_only!
    add("42196", "Jay", "Vroom", reg="CropLife", client="CropLife")

    # Case E: Standalone public LDA lobbyist (NO ct_witness_appearance) even if ID appears on quarantine row -> MUST publish!
    add("77777", "Public", "Standalone", reg="Public Firm", client="Public Client")
    add("77778", "Public", "Standalone", reg="Public Firm 2", client="Public Client")

    _write_synthetic_raw(raw_dir, lobbyist_rows=lobs, filing_rows=filings)

    bioguides = [
        {"bioguide_id": "L000550", "person_id": "person:bio-L000550", "canonical_name": "Mary L. Landrieu", "birth_year": 1955, "audience": "publishable", "labels": ["Mary Landrieu"]},
    ]
    mod.build_lda_lobbyists_bundle(
        raw_dir,
        out_dir,
        bioguide_people=bioguides,
        receipts_path=bundle_dir / "RECEIPTS.json",
        verify_pins=False,
    )
    bundle = mod.load_lda_lobbyists_bundle(bundle_dir, verify_receipts=True)

    existing_spine_entities = [
        {
            "anchor": ("bioguide", "L000550"),
            "person_id": "person:bio-L000550",
            "canonical_name": "Mary L. Landrieu",
            "primary_role": "legislator",
            "audience": "publishable",
            "identifiers": [("bioguide", "L000550")],
        },
        {
            "anchor": ("lda_lobbyist", "62900"),
            "person_id": "person:wit-62900",
            "canonical_name": "Mary Landrieu",
            "primary_role": "hearing_witness",
            "audience": "publishable",
            "identifiers": [("lda_lobbyist", "62900"), ("ct_witness_appearance", "wit-mary-1")],
        },
        {
            "anchor": ("lda_lobbyist", "56"),
            "person_id": "person:wit-56",
            "canonical_name": "David Frulla",
            "primary_role": "hearing_witness",
            "audience": "publishable",
            "identifiers": [("lda_lobbyist", "56"), ("ct_witness_appearance", "wit-frulla-1")],
        },
        {
            "anchor": ("lda_lobbyist", "43340"),
            "person_id": "person:wit-43340",
            "canonical_name": "David Frulla",
            "primary_role": "hearing_witness",
            "audience": "publishable",
            "identifiers": [("lda_lobbyist", "43340"), ("ct_witness_appearance", "wit-frulla-2")],
        },
        {
            "anchor": ("lda_lobbyist", "20651"),
            "person_id": "person:wit-20651",
            "canonical_name": "Carl Marrs",
            "primary_role": "hearing_witness",
            "audience": "internal_evidence_only",
            "identifiers": [("lda_lobbyist", "20651"), ("ct_witness_appearance", "wit-marrs-1")],
        },
        {
            "anchor": ("lda_lobbyist", "42196"),
            "person_id": "person:wit-42196",
            "canonical_name": "Jay Vroom",
            "primary_role": "hearing_witness",
            "audience": "publishable",
            "identifiers": [("lda_lobbyist", "42196"), ("ct_witness_appearance", "wit-vroom-1")],
        },
    ]

    # Build a synthetic live Ledger matching the 6 existing spine entities.
    ledger = Ledger(
        path=tmp_path / "entity-ids.jsonl",
        by_anchor={
            ("person", ent["anchor"][0], ent["anchor"][1]): ent["person_id"]
            for ent in existing_spine_entities
        },
        head_sha256="0" * 64,
    )

    landing = mod.build_lda_lobbyists_landing(
        bundle,
        existing_spine_entities=existing_spine_entities,
        ledger=ledger,
        open_quarantine_lda_ids=["20651", "42196", "77777"],
    )

    # Check exact 1-hop RedirectPlans.
    plans_by_sup = {p.superseded_id: p for p in landing.redirect_plans}
    assert set(plans_by_sup) == {"person:wit-62900", "person:wit-43340"}
    assert plans_by_sup["person:wit-62900"].current_id == "person:bio-L000550"
    assert plans_by_sup["person:wit-62900"].surviving_anchor == ("bioguide", "L000550")
    assert plans_by_sup["person:wit-43340"].current_id == "person:wit-56"
    assert plans_by_sup["person:wit-43340"].surviving_anchor == ("lda_lobbyist", "56")

    # Retired specs must have status='merged' and identifiers=[].
    assert len(landing.retired_specs) == 2
    for spec in landing.retired_specs:
        assert spec["row"]["status"] == "merged"
        assert spec["identifiers"] == []

    # Verify witness appearance IDs moved onto surviving anchors.
    att_set = {(a["target_anchor"], a["source_system"], a["source_identifier"]) for a in landing.existing_attachments}
    assert (("bioguide", "L000550"), "ct_witness_appearance", "wit-mary-1") in att_set
    assert (("bioguide", "L000550"), "lda_lobbyist", "62900") in att_set
    assert (("bioguide", "L000550"), "lda_lobbyist", "120001") in att_set
    assert (("lda_lobbyist", "56"), "ct_witness_appearance", "wit-frulla-2") in att_set
    assert (("lda_lobbyist", "56"), "lda_lobbyist", "43340") in att_set

    # Privacy check: Jay Vroom (witness touching open quarantine) downgraded to internal_evidence_only;
    # Carl Marrs judgement stays internal_evidence_only; Public Standalone (no ct_witness_appearance) publishes!
    assert landing.entity_audience_overrides[("lda_lobbyist", "42196")] == mod.INTERNAL_AUDIENCE
    marrs_judgements = [
        j for j in landing.judgements
        if ("lda_lobbyist", "20651") in (j["left"], j["right"])
    ]
    assert len(marrs_judgements) == 1 and marrs_judgements[0]["audience"] == mod.INTERNAL_AUDIENCE

    pub_judgements = [
        j for j in landing.judgements
        if ("lda_lobbyist", "77777") in (j["left"], j["right"])
    ]
    assert len(pub_judgements) == 1
    assert pub_judgements[0]["audience"] == mod.PUBLIC_AUDIENCE
    assert pub_judgements[0]["audience_ruling"] == PUBLIC_FEDERAL_RECORDS

    net_new_rows = landing.people_landing.entities.to_pylist()
    assert len(net_new_rows) == 1
    assert net_new_rows[0]["anchor_identifier"] == "77777"
    assert net_new_rows[0]["primary_role"] == "lobbyist"
    assert net_new_rows[0]["audience"] == mod.PUBLIC_AUDIENCE

    # CRITICAL: Simulate `ledger.resolve(...)` over ALL active + retired + net-new claims -> ZERO collisions!
    retired_anchors = {s["anchor"] for s in landing.retired_specs}
    attached_by_target: dict[tuple[str, str], list[tuple[str, str]]] = defaultdict(list)
    for att in landing.existing_attachments:
        attached_by_target[att["target_anchor"]].append((att["source_system"], att["source_identifier"]))

    claims: list[EntityClaim] = []
    for ent in existing_spine_entities:
        anc = ent["anchor"]
        if anc in retired_anchors:
            claims.append(EntityClaim(kind="person", anchor=anc, identifiers=()))
        else:
            combined = sorted(set(ent["identifiers"]) | set(attached_by_target.get(anc, ())))
            claims.append(EntityClaim(kind="person", anchor=anc, identifiers=tuple(combined)))

    nn_ids = defaultdict(list)
    for r in landing.people_landing.identifiers.to_pylist():
        nn_ids[(r["anchor_system"], r["anchor_identifier"])].append((r["source_system"], r["source_identifier"]))
    for r in net_new_rows:
        anc = (r["anchor_system"], r["anchor_identifier"])
        claims.append(EntityClaim(kind="person", anchor=anc, identifiers=tuple(sorted(set(nn_ids[anc])))))

    resolved, missing = ledger.resolve(claims, recovery_systems=anchor_recovery_systems())
    assert len(resolved) == len(existing_spine_entities)
    assert len(missing) == 1 and missing[0].anchor == ("lda_lobbyist", "77777")

    # Verify L1 claims_bulk covers EVERY clean admitted lda_lobbyist identifier
    # AND claim_id matches `landing._sha16` bit-for-bit (P0-3)!
    assert landing.claims_bulk.num_rows == bundle.memberships.num_rows
    mem_src = bundle.source_name_by_table["memberships"]
    for row in landing.claims_bulk.to_pylist():
        expected_cid = f"clm-{landing_sha16(mem_src, row['locator'], row['source_system'], row['raw_value'], None, None, None)}"
        assert row["claim_id"] == expected_cid


# --- 4b. Explicit regression tests for P0-1, P0-2, P0-3, P1-4, P1-5, and P2 -----------------------


def test_p0_2_and_p1_5_dot_boundary_ustr_senate_dpc_and_state_guards() -> None:
    valid_agencies = frozenset({
        "u-s-house-of-representatives",
        "trade-representative-office-of-united-states",
        "state-department",
        "defense-department",
        "health-and-human-services-department",
        "the-white-house-office",
    })
    valid_committees = frozenset({"hswm00", "ssfi00"})

    # P0-2: literal-dot abbreviations (`Rep.`, `Sen.`, `Cong.`, `Dept.`, `Comm.`) must route cleanly!
    assert mod.resolve_covered_position_target(
        "Chief of Staff, Rep. John Smith",
        "congressional_office",
        valid_agencies=valid_agencies,
        valid_committees=valid_committees,
    ) == ("federal_agencies", "u-s-house-of-representatives", None)
    assert mod.resolve_covered_position_target(
        "Intern, Cong. Morella",
        "congressional_office",
        valid_agencies=valid_agencies,
        valid_committees=valid_committees,
    ) == ("federal_agencies", "u-s-house-of-representatives", None)
    sys_s, _id_s, mtext_s = mod.resolve_covered_position_target(
        "Legislative Assistant, Sen. Jane Doe",
        "congressional_office",
        valid_agencies=valid_agencies,
        valid_committees=valid_committees,
    )
    assert sys_s == "org_mention" and mtext_s == "United States Senate"
    assert mod.resolve_covered_position_target(
        "Senior Advisor, State Dept.",
        "executive_agency",
        valid_agencies=valid_agencies,
        valid_committees=valid_committees,
    ) == ("federal_agencies", "state-department", None)
    assert mod.resolve_covered_position_target(
        "Deputy Assistant Secretary, Defense Dept.",
        "executive_agency",
        valid_agencies=valid_agencies,
        valid_committees=valid_committees,
    ) == ("federal_agencies", "defense-department", None)
    assert mod.classify_covered_position_bucket("Counsel, House Ways and Means Comm.", "doe") == "congressional_committee"
    assert mod.classify_covered_position_bucket("Staff Assistant to Rep.", "doe") == "congressional_office"

    # P1-5: Abbreviated USTR `Trade Rep.` / `Trade Rep` routes to USTR (white_house_eop) before CONG_OFFICE_RE.
    for ustr_raw in (
        "Domestic Policy, US Trade Rep. 1985-89",
        "ASST US TRADE REP",
        "U.S. Trade Rep., Asst. U.S. Trade Rep.",
        "Legislative Director (Fred Upton R-MI), Asst US Trade Rep",
    ):
        bucket = mod.classify_covered_position_bucket(ustr_raw, "doe")
        assert bucket == "white_house_eop", f"Expected white_house_eop for {ustr_raw!r}, got {bucket!r}"
        assert mod.resolve_covered_position_target(
            ustr_raw,
            bucket,
            valid_agencies=valid_agencies,
            valid_committees=valid_committees,
        ) == ("federal_agencies", "trade-representative-office-of-united-states", None)

    # P1-5: `Senate DPC` / `SDPC` must route to congressional_office (NOT white_house_eop!).
    assert mod.classify_covered_position_bucket(
        "PS Rep. Mink; DPA, Senate DPC; LA, LD, Senator Akaka", "hampe"
    ) == "congressional_office"
    assert mod.classify_covered_position_bucket(
        "Senate DPC, Policy Advisor (2002-2007)", "hickey"
    ) == "congressional_office"
    assert mod.classify_covered_position_bucket(
        "WH Sr. Pol. Advisor/Special Assistant, DPC 19-20", "doe"
    ) == "white_house_eop"

    # P1-5: State-level titles & state departments must NEVER bypass STATE_LOCAL_ONLY_RE!
    for state_only in (
        "State Senator Smith",
        "Chief of Staff, State Senator John Smith",
        "Office of State Rep. Jane Doe",
        "State Department of Health",
        "State Dept. of Transportation",
        "State Representative John Doe",
    ):
        assert mod.classify_covered_position_bucket(state_only, "doe") is None, f"Should exclude {state_only!r}"

    # Federal U.S. State Department must still classify & resolve cleanly!
    assert mod.classify_covered_position_bucket("Senior Advisor, US State Dept.", "doe") == "executive_agency"
    assert mod.classify_covered_position_bucket("Legislative Management Officer, State Department", "doe") == "executive_agency"


def test_p0_1_continued_merges_and_p1_4_concat_tables_schema_parity(tmp_path: Path) -> None:
    raw_dir = tmp_path / "raw"
    out_dir = tmp_path / "out"
    _write_synthetic_raw(
        raw_dir,
        lobbyist_rows=[
            {"filing_uuid": "f1", "lobbyist_id": "1969", "first_name": "TEDDY", "middle_name": None, "last_name": "EYNON", "suffix": None, "nickname": None, "covered_position": "N/A"},
            {"filing_uuid": "f2", "lobbyist_id": "59902", "first_name": "TEDDY", "middle_name": None, "last_name": "EYNON (CONTINUED)", "suffix": None, "nickname": None, "covered_position": "Deputy Chief of Staff, Rep. Shadegg"},
        ],
        filing_rows=[
            {"filing_uuid": "f1", "filing_year": 2010, "dt_posted": "2010-07-20T00:00:00Z", "registrant_name": "Davidson & Co", "client_name": "Banner Health"},
            {"filing_uuid": "f2", "filing_year": 2012, "dt_posted": "2012-07-20T00:00:00Z", "registrant_name": "Greenberg Traurig", "client_name": "Banner Health"},
        ],
    )
    mod.build_lda_lobbyists_bundle(
        raw_dir,
        out_dir,
        valid_agencies=frozenset({"u-s-house-of-representatives"}),
        receipts_path=tmp_path / "RECEIPTS.json",
        verify_pins=False,
    )
    bundle = mod.load_lda_lobbyists_bundle(tmp_path, verify_receipts=True)
    # 59902 TEDDY EYNON (CONTINUED) merges into cluster 1969 with clean canonical name 'TEDDY EYNON'!
    assert bundle.error_lobbyists.num_rows == 0
    assert bundle.people.num_rows == 1
    assert bundle.people.to_pylist()[0]["anchor_identifier"] == "1969"
    assert bundle.people.to_pylist()[0]["canonical_name"] == "TEDDY EYNON"

    # P0-2 check on Rep. Shadegg -> federal_agencies:u-s-house-of-representatives (NOT org_mention Congress!)
    landing = mod.build_lda_lobbyists_landing(bundle)
    edges = landing.relationships_bulk.to_pylist()
    assert len(edges) == 1
    assert edges[0]["object_system"] == "federal_agencies"
    assert edges[0]["object_identifier"] == "u-s-house-of-representatives"

    # P1-4: `pa.concat_tables([seed_rels, landing.relationships_bulk])` succeeds directly without re-casting!
    seed_rel_schema = pa.schema([
        pa.field("relationship_id", pa.string(), nullable=False),
        pa.field("relationship_key", pa.string(), nullable=False),
        pa.field("relationship_type", pa.string(), nullable=False),
        pa.field("subject_kind", pa.string(), nullable=False),
        pa.field("subject_system", pa.string(), nullable=False),
        pa.field("subject_identifier", pa.string(), nullable=False),
        pa.field("object_kind", pa.string(), nullable=False),
        pa.field("object_system", pa.string(), nullable=False),
        pa.field("object_identifier", pa.string(), nullable=False),
        pa.field("valid_from", pa.date32(), nullable=False),
        pa.field("valid_through", pa.date32(), nullable=True),
        pa.field("validity_basis", pa.string(), nullable=False),
        pa.field("first_observed_on", pa.date32(), nullable=True),
        pa.field("last_observed_on", pa.date32(), nullable=True),
        pa.field("observation_count", pa.int64(), nullable=False),
        pa.field("role_detail", pa.string(), nullable=True),
        pa.field("asserted_by", pa.string(), nullable=False),
        pa.field("method_version", pa.string(), nullable=False),
        pa.field("evidence_locator", pa.string(), nullable=False),
        pa.field("assertion_basis", pa.string(), nullable=False),
        pa.field("audience", pa.string(), nullable=False),
        pa.field("source_sha256", pa.string(), nullable=False),
    ])
    seed_rels = pa.Table.from_pylist(
        [{
            "relationship_id": "rel-0000000000000001",
            "relationship_key": "lda_lobbyist:1|lobbies_for|sam:123456789012",
            "relationship_type": "lobbies_for",
            "subject_kind": "person",
            "subject_system": "lda_lobbyist",
            "subject_identifier": "1",
            "object_kind": "organization",
            "object_system": "sam",
            "object_identifier": "123456789012",
            "valid_from": date(2020, 1, 1),
            "valid_through": None,
            "validity_basis": "observed_span",
            "first_observed_on": date(2020, 1, 1),
            "last_observed_on": None,
            "observation_count": 1,
            "role_detail": None,
            "asserted_by": "lda:filing",
            "method_version": "rl-extract@2",
            "evidence_locator": "spicy-regs:lobbying_filings@sha256:0#1",
            "assertion_basis": "publisher_stated",
            "audience": "internal_evidence_only",
            "source_sha256": "0" * 64,
        }],
        schema=seed_rel_schema,
    )
    combined = pa.concat_tables([seed_rels, landing.relationships_bulk])
    assert combined.num_rows == 2


# --- 5. Audit registry entries & validator contract -----------------------------------------------


def test_audit_registry_entries_and_validator_contract() -> None:
    entries = mod.audit_registry_entries()
    assert len(entries) == 4
    by_stratum = {e.stratum: e for e in entries}
    assert set(by_stratum) == {mod.STRATUM_CORROB, mod.STRATUM_MIDNAME, mod.STRATUM_BIO_MOC, mod.STRATUM_ALIAS}
    for entry in entries:
        assert entry.validator is not None
        assert entry.census is (entry.stratum == mod.STRATUM_ALIAS)
        assert entry.expected_sha256 is not None and len(entry.expected_sha256) == 64

        good_payload = json.dumps({
            "stratum": entry.stratum,
            "N_h": entry.N_h,
            "n": entry.n,
            "successes": entry.successes,
            "census": entry.census,
        }).encode("utf-8")
        entry.validator(good_payload)

        bad_payload = json.dumps({
            "stratum": entry.stratum,
            "N_h": entry.N_h,
            "n": entry.n,
            "successes": entry.successes - 1,
            "census": entry.census,
        }).encode("utf-8")
        with pytest.raises(ValueError):
            entry.validator(bad_payload)


# --- 6. Live LDA-LOBBYISTS bundle verification (runs when SPICYENTITIES_BUNDLES_ROOT is set) ------


def test_live_lda_lobbyists_bundle_audits_and_lean_memory() -> None:
    bundles_root = os.environ.get("SPICYENTITIES_BUNDLES_ROOT")
    if not bundles_root:
        pytest.skip("SPICYENTITIES_BUNDLES_ROOT not set")
    bundle_dir = Path(bundles_root) / mod.BUNDLE_NAME
    if not (bundle_dir / "RECEIPTS.json").is_file():
        pytest.skip(f"Live bundle not present at {bundle_dir}")

    bundle = mod.load_lda_lobbyists_bundle(bundle_dir, verify_receipts=True)
    assert bundle.memberships.num_rows >= 88_000
    assert bundle.people.num_rows >= 75_000
    assert bundle.error_lobbyists.num_rows >= 150
    assert bundle.former_official_edges.num_rows >= 15_000

    # Verify all 3 digest-pinned blind-audit JSON files pass `audit_registry_entries()` verbatim!
    audit_dir = bundle_dir / "audit"
    entries_by_pin = {e.evidence_pin: e for e in mod.audit_registry_entries()}
    pin_to_file = {
        mod.AUDIT_PIN_CORROB: audit_dir / mod.AUDIT_FILENAMES["corrob_high"],
        mod.AUDIT_PIN_MIDNAME: audit_dir / mod.AUDIT_FILENAMES["full_mid"],
        mod.AUDIT_PIN_BIO_MOC: audit_dir / mod.AUDIT_FILENAMES["bio_moc"],
    }
    for pin_key, audit_path in pin_to_file.items():
        assert audit_path.is_file(), f"Missing blind audit file: {audit_path}"
        body = audit_path.read_bytes()
        entry = entries_by_pin[pin_key]
        assert sha256_bytes(body) == entry.expected_sha256, f"Audit SHA-256 mismatch for {audit_path.name}"
        assert entry.validator is not None
        entry.validator(body)

    # Verify live `build_lda_lobbyists_landing` stays lean (< 50 MiB Python tracemalloc peak).
    tracemalloc.start()
    landing = mod.build_lda_lobbyists_landing(bundle)
    _cur, peak = tracemalloc.get_traced_memory()
    tracemalloc.stop()
    peak_mib = peak / (1024 * 1024)
    assert peak_mib < 50.0, f"build_lda_lobbyists_landing tracemalloc peak {peak_mib:.2f} MiB exceeded 50 MiB!"
    assert landing.people_landing.entities.num_rows == bundle.people.num_rows
    assert landing.claims_bulk.num_rows == bundle.memberships.num_rows


def test_j0_8_resolve_covered_position_direct_congressional_institution_and_catchalls() -> None:
    """J0-8: Direct congressional_institution binding for Senate & Congress when valid anchors are
    supplied, preserving org_mention fallback by default and keeping catch-all committees unpromoted."""
    valid_agencies = frozenset({"u-s-house-of-representatives", "energy-department"})
    valid_committees = frozenset({"hswm00"})
    valid_insts = frozenset({"us-senate", "us-congress"})

    # 1) Direct binding when valid_congressional_institutions includes us-senate / us-congress
    assert mod.resolve_covered_position_target(
        "U.S. Senator (1997-2015)",
        "former_moc",
        valid_agencies=valid_agencies,
        valid_committees=valid_committees,
        valid_congressional_institutions=valid_insts,
    ) == ("congressional_institution", "us-senate", None)
    assert mod.resolve_covered_position_target(
        "Former Member of Congress",
        "former_moc",
        valid_agencies=valid_agencies,
        valid_committees=valid_committees,
        valid_congressional_institutions=valid_insts,
    ) == ("congressional_institution", "us-congress", None)

    # 2) Backward compatibility: omitting valid_congressional_institutions keeps org_mention!
    sys_n, obj_id, mtext = mod.resolve_covered_position_target(
        "U.S. Senator (1997-2015)",
        "former_moc",
        valid_agencies=valid_agencies,
        valid_committees=valid_committees,
    )
    assert sys_n == "org_mention"
    assert obj_id.startswith(f"{mod.MENTION_FAMILY_COVERED_OFFICE}:")
    assert mtext == "United States Senate"

    # 3) Planted negative: catch-all committee wording NEVER binds to congressional_institution!
    for catchall_text in (
        "Staff Director, Senate Committee",
        "Counsel, House Committee",
        "Clerk, Congressional Committee",
    ):
        csys, _cid, cmtext = mod.resolve_covered_position_target(
            catchall_text,
            "congressional_committee",
            valid_agencies=valid_agencies,
            valid_committees=valid_committees,
            valid_congressional_institutions=valid_insts,
        )
        assert csys == "org_mention"
        assert cmtext in {
            "United States Senate Committee",
            "United States House Committee",
            "United States Congressional Committee",
        }
