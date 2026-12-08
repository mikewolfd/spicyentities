"""Unit, anti-homonym, fail-closed loader/landing, and live-bundle tests for Stream 2A (`witness_links_v2.py`)."""

from __future__ import annotations

import datetime as dt
import json
import os
import tracemalloc
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from refspec.spicyentities import KeyErrorDiagnostic

from spicyentities.acquisitions import witness_links_v2 as mod
from spicyentities.acquisitions.ct_official_witnesses import CatalogReference
from spicyentities.acquisitions.manifest import BUNDLES_ROOT_ENV, atomic_write_json, sha256_file
from spicyentities.bundles import BundleFile, Pins


def _write_parquet(path: Path, rows: list[dict[str, Any]], schema: pa.Schema) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    if rows:
        cols = {f.name: pa.array([r.get(f.name) for r in rows], type=f.type) for f in schema}
        tbl = pa.table(cols, schema=schema)
    else:
        tbl = pa.table([pa.array([], type=f.type) for f in schema], schema=schema)
    pq.write_table(tbl, path)


_WITNESSES_SCHEMA = pa.schema([
    pa.field("witness_key", pa.string()),
    pa.field("occasion", pa.string()),
    pa.field("event_id", pa.int64()),
    pa.field("package_id", pa.string()),
    pa.field("name", pa.string()),
    pa.field("rank", pa.string()),
    pa.field("position", pa.string()),
    pa.field("organization", pa.string()),
    pa.field("on_behalf_of", pa.string()),
    pa.field("location", pa.string()),
    pa.field("witness_type", pa.string()),
    pa.field("bioguide_id", pa.string()),
    pa.field("superseded_by", pa.string()),
    pa.field("matched_bioguide_id", pa.string()),
    pa.field("match_basis", pa.string()),
    pa.field("person_key", pa.string()),
    pa.field("last_listed_on", pa.date32()),
])

_PEOPLE_SCHEMA = pa.schema([
    pa.field("person_key", pa.string()),
    pa.field("name", pa.string()),
    pa.field("name_variants", pa.list_(pa.string())),
    pa.field("first_seen_date", pa.date32()),
    pa.field("last_seen_date", pa.date32()),
])

_MEETINGS_SCHEMA = pa.schema([
    pa.field("event_id", pa.int64()),
    pa.field("meeting_date", pa.date32()),
    pa.field("congress", pa.int16()),
])

_WIT_ORGS_SCHEMA = pa.schema([
    pa.field("witness_key", pa.string()),
    pa.field("field", pa.string()),
    pa.field("org_id", pa.string()),
])

_ORGS_SCHEMA = pa.schema([
    pa.field("org_id", pa.string()),
    pa.field("display_name", pa.string()),
    pa.field("kind", pa.string()),
])

_ORG_IDS_SCHEMA = pa.schema([
    pa.field("org_id", pa.string()),
    pa.field("scheme", pa.string()),
    pa.field("value", pa.string()),
])


def _make_pins_from_bundle_dir(bundle_dir: Path, *, exclude: set[str] | None = None) -> Pins:
    skip = exclude or set()
    files: dict[str, BundleFile] = {}

    def _add(pin_key: str, path: Path) -> None:
        if pin_key in skip or not path.is_file():
            return
        files[pin_key] = BundleFile(
            name=pin_key,
            bundle=mod.BUNDLE_NAME,
            path=path,
            sha256=sha256_file(path),
            byte_size=path.stat().st_size,
            source_url=None,
            fetched_at="2026-12-08T17:00:00Z",
        )

    _add(mod.WL2_PIN_KEYS["receipts"], bundle_dir / "RECEIPTS.json")
    for k, fname in mod.OUTPUT_FILENAMES.items():
        _add(mod.WL2_PIN_KEYS[k], bundle_dir / "out" / fname)
    for ak, afname in mod.AUDIT_FILENAMES.items():
        _add(mod.WL2_AUDIT_PIN_KEYS[ak], bundle_dir / "audit" / afname)
    return Pins(files, key=("test", "wl2"))


def _synthetic_catalog_ref() -> CatalogReference:
    return CatalogReference(
        active_publishable_bioguides={
            "W000790": ("person:bio-warnock", "Raphael G. Warnock"),
            "D000401": ("person:bio-dole", "Robert Joseph Dole"),
            "K000351": ("person:bio-john-kyl-sr", "John Henry Kyl"),
            "B000755": ("person:bio-brady", "Kevin Brady"),
        },
        active_fjc_judges=[],
        existing_witness_keys=frozenset({"0000000000000091"}),
        held_quarantine_witness_keys=frozenset({"0000000000000092"}),
        fr_agency_to_se_org={
            "134": "org:dod",
            "105": "org:army",
            "268": "org:doj",
            "476": "org:state",
            "145": "org:epa",
        },
        wikidata_to_se_org={},
        se_org_parent={
            "org:army": "org:dod",
        },
        se_org_name={
            "org:dod": "Defense Department",
            "org:army": "Army Department",
            "org:doj": "Justice Department",
            "org:state": "State Department",
            "org:epa": "Environmental Protection Agency",
            "org:ssa": "Social Security Administration",
            "org:dot": "Transportation Department",
        },
        se_org_kind={
            "org:dod": "federal_agency",
            "org:army": "federal_agency",
            "org:doj": "federal_agency",
            "org:state": "federal_agency",
            "org:epa": "federal_agency",
            "org:ssa": "federal_agency",
            "org:dot": "federal_agency",
        },
        se_org_slug_to_id={
            "defense-department": "org:dod",
            "army-department": "org:army",
            "justice-department": "org:doj",
            "state-department": "org:state",
            "environmental-protection-agency": "org:epa",
            "social-security-administration": "org:ssa",
            "transportation-department": "org:dot",
        },
        se_org_name_variants={
            "defense department": {"org:dod"},
            "department of defense": {"org:dod"},
            "army department": {"org:army"},
            "department of the army": {"org:army"},
            "justice department": {"org:doj"},
            "department of justice": {"org:doj"},
            "state department": {"org:state"},
            "department of state": {"org:state"},
            "environmental protection agency": {"org:epa"},
        },
    )


def _synthetic_context() -> mod.WitnessLinksV2Context:
    import spicy_docs_persons as sdp
    from spicyentities.acquisitions.ct_official_witnesses import NominationRecord

    cat_ref = _synthetic_catalog_ref()

    bt_warnock = mod.BioguideTarget(
        person_id="person:bio-warnock",
        bioguide_id="W000790",
        primary_role="legislator",
        canonical_name="Raphael G. Warnock",
        normalized=sdp.normalize_person_name("Raphael G. Warnock"),
        nickname=None,
        birth_year=1969,
        death_year=None,
        first_term_start=2021,
        latest_term_end=2029,
        states=frozenset({"GA"}),
        chambers=frozenset({"sen"}),
    )
    bt_dole = mod.BioguideTarget(
        person_id="person:bio-dole",
        bioguide_id="D000401",
        primary_role="legislator",
        canonical_name="Robert Joseph Dole",
        normalized=sdp.normalize_person_name("Robert Joseph Dole"),
        nickname="bob",
        birth_year=1923,
        death_year=2021,
        first_term_start=1961,
        latest_term_end=1996,
        states=frozenset({"KS"}),
        chambers=frozenset({"rep", "sen"}),
    )
    bt_kyl_sr = mod.BioguideTarget(
        person_id="person:bio-john-kyl-sr",
        bioguide_id="K000351",
        primary_role="legislator",
        canonical_name="John Henry Kyl",
        normalized=sdp.normalize_person_name("John Henry Kyl"),
        nickname=None,
        birth_year=1919,
        death_year=2002,
        first_term_start=1959,
        latest_term_end=1973,
        states=frozenset({"IA"}),
        chambers=frozenset({"rep"}),
    )

    nom_rec = NominationRecord(
        nomination_id="117-pn-361",
        sort_key=(117, 361, 0),
        raw_name="Christine Elizabeth Wormuth",
        clean_name="Christine Elizabeth Wormuth",
        normalized=sdp.normalize_person_name("Christine Elizabeth Wormuth"),
        state="Virginia",
        org_raw="Department of Defense",
        se_org_id="org:dod",
        nom_year=2021,
        description="Christine Elizabeth Wormuth, of Virginia, to be Secretary of the Army.",
    )
    nt_wormuth = mod.NomineeTarget(
        person_id="person:nom-wormuth",
        anchor_nomination_id="117-pn-361",
        primary_role="executive_official",
        canonical_name="Christine Elizabeth Wormuth",
        records=[nom_rec],
        middle_initials={"e"},
        all_norms=[nom_rec.normalized],
    )

    cl_sontchi = mod.CourtListenerTarget(
        person_id="person:cl-sontchi",
        cl_person_id="8740",
        primary_role="non_article_iii_judge",
        canonical_name="Christopher Sontchi",
        normalized=sdp.normalize_person_name("Christopher Sontchi"),
        birth_year=1967,
        death_year=None,
        min_start_year=2006,
        judicial_bucket="bankruptcy",
        qualifying_courts="deb",
    )

    lda_acme = mod.LdaPersonTarget(
        person_id="person:lda-smith",
        anchor_lda_id="12345",
        primary_role="lobbyist",
        canonical_name="Alice M. Vance",
        last_names={"vance"},
        given_names={"alice"},
        nicknames=set(),
        middles={"marie"},
        middle_initials={"m"},
        suffixes=set(),
        registrant_orgs={"acorn biotech council", "california grand casino"},
        client_orgs={"beacon credit union"},
        covered_se_orgs={"org:epa"},
        min_filing_year=2014,
        max_filing_year=2024,
    )

    fec_kaine = mod.FecPersonTarget(
        person_id="person:fec-kaine",
        anchor_fec_id="S2VA00142",
        primary_role="legislator",
        canonical_name="Tim Kaine",
        bioguide_id="K000384",
        birth_year=1958,
        death_year=None,
        p1_first_term_start=2013,
        p1_latest_term_end=2031,
        given_names={"tim", "timothy"},
        last_names={"kaine"},
        middles={"michael"},
        full_middles={"michael"},
        middle_initials={"m"},
        suffixes=set(),
        states={"VA"},
        parties={"DEM"},
        cycles={2012, 2018, 2024},
        min_cycle=2012,
        max_cycle=2024,
    )
    fec_brady = mod.FecPersonTarget(
        person_id="person:bio-brady",
        anchor_fec_id="H6TX08100",
        primary_role="legislator",
        canonical_name="Kevin Brady",
        bioguide_id="B000755",
        birth_year=1955,
        death_year=None,
        p1_first_term_start=1997,
        p1_latest_term_end=2023,
        given_names={"kevin"},
        last_names={"brady"},
        middles={"patrick"},
        full_middles={"patrick"},
        middle_initials={"p"},
        suffixes=set(),
        states={"TX"},
        parties={"REP"},
        cycles={1996, 2020},
        min_cycle=1996,
        max_cycle=2020,
    )
    fec_leavitt = mod.FecPersonTarget(
        person_id="person:fec-leavitt-md",
        anchor_fec_id="H0UT03111",
        primary_role="federal_candidate",
        canonical_name="Michael David Leavitt",
        bioguide_id=None,
        birth_year=None,
        death_year=None,
        p1_first_term_start=None,
        p1_latest_term_end=None,
        given_names={"michael"},
        last_names={"leavitt"},
        middles={"david"},
        full_middles={"david"},
        middle_initials={"d"},
        suffixes=set(),
        states={"UT"},
        parties={"REP"},
        cycles={2010},
        min_cycle=2010,
        max_cycle=2010,
    )
    fec_hill = mod.FecPersonTarget(
        person_id="person:fec-hill",
        anchor_fec_id="H2MD05486",
        primary_role="federal_candidate",
        canonical_name="David Hill",
        bioguide_id=None,
        birth_year=None,
        death_year=None,
        p1_first_term_start=None,
        p1_latest_term_end=None,
        given_names={"david"},
        last_names={"hill"},
        middles=set(),
        full_middles=set(),
        middle_initials=set(),
        suffixes=set(),
        states={"MD"},
        parties={"REP"},
        cycles={2012},
        min_cycle=2012,
        max_cycle=2012,
    )
    fec_mark_j = mod.FecPersonTarget(
        person_id="person:fec-mark-j",
        anchor_fec_id="H2NC08144",
        primary_role="federal_candidate",
        canonical_name="Mark Andrew Johnson",
        bioguide_id=None,
        birth_year=None,
        death_year=None,
        p1_first_term_start=None,
        p1_latest_term_end=None,
        given_names={"mark"},
        last_names={"johnson"},
        middles={"andrew"},
        full_middles={"andrew"},
        middle_initials={"a"},
        suffixes=set(),
        states={"NC"},
        parties={"LIB"},
        cycles={2002},
        min_cycle=2002,
        max_cycle=2002,
    )

    lda_by_gl: dict[tuple[str, str], list[mod.LdaPersonTarget]] = {}
    for g in mod._given_blocking_keys("alice"):
        lda_by_gl[(g, "vance")] = [lda_acme]

    fec_by_gl: dict[tuple[str, str], list[mod.FecPersonTarget]] = {}
    for ft in (fec_kaine, fec_brady, fec_leavitt, fec_hill, fec_mark_j):
        for g in ft.given_names:
            for gk in mod._given_blocking_keys(g):
                for last in ft.last_names:
                    fec_by_gl.setdefault((gk, last), []).append(ft)

    return mod.WitnessLinksV2Context(
        catalog_ref=cat_ref,
        quarantined_person_ids=frozenset({"person:quarantined-target"}),
        bioguide_targets={"W000790": bt_warnock, "D000401": bt_dole, "K000351": bt_kyl_sr},
        bioguide_by_last={"warnock": [bt_warnock], "dole": [bt_dole], "kyl": [bt_kyl_sr]},
        nominee_targets_by_last={"wormuth": [nt_wormuth]},
        cl_targets_by_fl={("christopher", "sontchi"): [cl_sontchi]},
        lda_targets_by_gl=lda_by_gl,
        fec_targets_by_gl=fec_by_gl,
        spine_fl_middles={("michael", "leavitt"): {"o"}, ("mike", "leavitt"): {"o"}},
        canary_work_domains_by_wk={},
        input_receipts=[],
    )


# --- Unit tests: validators, cleaners, state/office/judicial/LDA anti-collision rules -------------


def test_validators_credentials_and_state_extraction_guards() -> None:
    assert mod.validate_courtlistener_person_id("8740") == "8740"
    assert mod.validate_lda_lobbyist_id("12345") == "12345"
    with pytest.raises(KeyErrorDiagnostic):
        mod.validate_courtlistener_person_id("not-a-number")
    with pytest.raises(ValueError, match="Unsupported"):
        mod.validate_target_identifier("unknown_sys", "1")

    assert mod.strip_trailing_credentials("Annette Parker Ed. D.") == "Annette Parker"
    assert mod.strip_trailing_credentials("John A. Smith, M.D., Ph.D.") == "John A. Smith"
    assert mod.strip_trailing_credentials("Jane Doe, USAF (Ret.)") == "Jane Doe"

    # Strict Washington / DC / Kansas City / West Virginia state extraction guards.
    assert "WA" not in mod.extract_states_from_text("Washington, DC")
    assert "WA" not in mod.extract_states_from_text("George Washington University, Washington, D.C.")
    assert "WA" not in mod.extract_states_from_text("Washington Post")
    assert mod.extract_states_from_text("Governor of the State of Washington") == {"WA"}
    assert mod.extract_states_from_text("Kansas City, Missouri") == {"MO"}
    assert mod.extract_states_from_text("Charleston, West Virginia") == {"WV"}
    assert mod.extract_states_from_text("Former Congresswoman for CA-36") == {"CA"}
    assert mod.extract_states_from_text("U.S. Senator (R-FL)") == {"FL"}


def test_cue_detectors_and_lda_anti_collision_blocklists() -> None:
    # Former MoC cue accepts federal Members and excludes staffers / state legislators.
    assert mod.is_former_moc_cue("Former U.S. Senator from Kansas", None)
    assert mod.is_former_moc_cue("United States Representative (IL-11)", None)
    assert not mod.is_former_moc_cue("Chief of Staff to Senator Smith", None)
    assert not mod.is_former_moc_cue("State Senator", "Texas Senate")
    assert not mod.is_former_moc_cue("Legislative Director", "Office of Rep. Jane Doe")

    # Nominee agency inference blocks state offices and strips accompanied-by clauses.
    cat_ref = _synthetic_catalog_ref()
    assert mod.infer_federal_office_se_org("Secretary of the Army", None, None, catalog_ref=cat_ref)[0] == "org:army"
    assert mod.infer_federal_office_se_org("77th and 85th United States Attorney General", None, None, catalog_ref=cat_ref)[0] == "org:doj"
    assert mod.infer_federal_office_se_org("Attorney General", "State of Texas", None, catalog_ref=cat_ref)[0] is None
    assert mod.infer_federal_office_se_org("Ohio Secretary of State", None, None, catalog_ref=cat_ref)[0] is None
    assert mod.infer_federal_office_se_org("Director, Widget Board; accompanied by Secretary of Defense", None, None, catalog_ref=cat_ref)[0] is None

    # Federal judicial cue includes bankruptcy / veterans / tax / Sentencing Commission and excludes state courts.
    assert mod.is_wl2_federal_judicial_cue(None, "U.S. Bankruptcy Judge", "District of Delaware")[0]
    assert mod.is_wl2_federal_judicial_cue(None, "Nominee", "U.S. Court of Appeals for Veterans' Claims")[0]
    assert mod.is_wl2_federal_judicial_cue("government", "Chair", "U.S. Sentencing Commission")[0]
    assert not mod.is_wl2_federal_judicial_cue("judicial", "Chief Justice", "Supreme Court of Texas")[0]
    assert not mod.is_wl2_federal_judicial_cue(None, "Judge", "California Superior Court")[0]

    # LDA org anti-collision blocklists: NO california ~ california grand casino, NO credit union pairs, NO bare DoD!
    assert mod.witness_org_candidates_for_lda("California", None, None) == []
    assert mod.match_lda_org_strings(["california"], {"california grand casino"}, role_tag="registrant") is None
    assert mod.match_lda_org_strings(["acme credit union"], {"beacon credit union"}, role_tag="client") is None
    assert mod.match_lda_org_strings(["department of defense"], {"department of defense contractors"}, role_tag="registrant") is None
    hit = mod.match_lda_org_strings(["veterans of foreign wars"], {"veterans of foreign wars of the united states"}, role_tag="registrant")
    assert hit is not None and hit[0] == "contain_registrant"
    hit_tok = mod.match_lda_org_strings(
        ["securities industry association"],
        {"securities industry and financial markets association"},
        role_tag="registrant",
    )
    assert hit_tok is not None and hit_tok[0] == "tok_registrant"


# --- End-to-end synthetic 6-stratum waterfall, anti-homonym guards, loader & landing tests --------


def _write_synthetic_ct_raw(raw_dir: Path, *, inject_pk_collision: bool = False) -> None:
    _write_parquet(
        raw_dir / "meetings.parquet",
        [
            {"event_id": 1, "meeting_date": dt.date(2022, 5, 10), "congress": 117},
            {"event_id": 2, "meeting_date": dt.date(2007, 4, 15), "congress": 110},
            {"event_id": 3, "meeting_date": dt.date(2020, 6, 1), "congress": 116},
            {"event_id": 4, "meeting_date": dt.date(2014, 3, 26), "congress": 113},
        ],
        _MEETINGS_SCHEMA,
    )
    _write_parquet(
        raw_dir / "people.parquet",
        [
            {"person_key": "1111111111111111", "name": "Raphael Warnock", "name_variants": [], "first_seen_date": dt.date(2022, 5, 10), "last_seen_date": dt.date(2022, 5, 10)},
            {"person_key": "2222222222222222", "name": "Bob Dole", "name_variants": [], "first_seen_date": dt.date(2007, 4, 15), "last_seen_date": dt.date(2007, 4, 15)},
            {"person_key": "3333333333333333", "name": "Christine Wormuth", "name_variants": [], "first_seen_date": dt.date(2022, 5, 10), "last_seen_date": dt.date(2022, 5, 10)},
            {"person_key": "4444444444444444", "name": "Christopher Sontchi", "name_variants": [], "first_seen_date": dt.date(2014, 3, 26), "last_seen_date": dt.date(2014, 3, 26)},
            {"person_key": "5555555555555555", "name": "Alice Vance", "name_variants": ["Alice M. Vance"], "first_seen_date": dt.date(2022, 5, 10), "last_seen_date": dt.date(2022, 5, 10)},
            {"person_key": "6666666666666666", "name": "Timothy M. Kaine", "name_variants": [], "first_seen_date": dt.date(2007, 4, 15), "last_seen_date": dt.date(2007, 4, 15)},
            {"person_key": "7777777777777777", "name": "Blocked Homonym", "name_variants": [], "first_seen_date": dt.date(2020, 6, 1), "last_seen_date": dt.date(2020, 6, 1)},
        ],
        _PEOPLE_SCHEMA,
    )
    _write_parquet(
        raw_dir / "organizations.parquet",
        [
            {"org_id": "ct-ga", "display_name": "State of Georgia", "kind": "state_local_government"},
            {"org_id": "ct-epa", "display_name": "Environmental Protection Agency", "kind": "government"},
            {"org_id": "ct-police", "display_name": "Montgomery County Police Department", "kind": "state_local_government"},
        ],
        _ORGS_SCHEMA,
    )
    _write_parquet(
        raw_dir / "organization_ids.parquet",
        [{"org_id": "ct-epa", "scheme": "fr_agency", "value": "145"}],
        _ORG_IDS_SCHEMA,
    )

    witnesses: list[dict[str, Any]] = [
        # Stratum 1: bioguide_recovery (state_local_government sitting Senator)
        {
            "witness_key": "a000000000000001", "occasion": "meeting:1", "event_id": 1, "package_id": None,
            "name": "Raphael Warnock", "rank": None, "position": "United States Senator", "organization": "State of Georgia",
            "on_behalf_of": None, "location": "Washington, DC", "witness_type": "member_appearance",
            "bioguide_id": None, "superseded_by": None, "matched_bioguide_id": "W000790", "match_basis": "name_state",
            "person_key": "1111111111111111", "last_listed_on": dt.date(2022, 5, 10),
        },
        # Stratum 2: former_moc (Bob Dole nickname -> Robert Joseph Dole)
        {
            "witness_key": "a000000000000002", "occasion": "meeting:2", "event_id": 2, "package_id": None,
            "name": "Bob Dole", "rank": None, "position": "Former U.S. Senator from Kansas", "organization": None,
            "on_behalf_of": None, "location": None, "witness_type": None,
            "bioguide_id": None, "superseded_by": None, "matched_bioguide_id": None, "match_basis": None,
            "person_key": "2222222222222222", "last_listed_on": dt.date(2007, 4, 15),
        },
        # Stratum 3: nominee_position (ct_org_id IS NULL, office in position -> Army -> parent DoD)
        {
            "witness_key": "a000000000000003", "occasion": "meeting:1", "event_id": 1, "package_id": None,
            "name": "Christine Wormuth", "rank": None, "position": "Secretary of the Army", "organization": None,
            "on_behalf_of": None, "location": None, "witness_type": None,
            "bioguide_id": None, "superseded_by": None, "matched_bioguide_id": None, "match_basis": None,
            "person_key": "3333333333333333", "last_listed_on": dt.date(2022, 5, 10),
        },
        # Stratum 4: courtlistener (non-Article-III federal bankruptcy judge)
        {
            "witness_key": "a000000000000004", "occasion": "meeting:4", "event_id": 4, "package_id": None,
            "name": "Christopher Sontchi", "rank": None, "position": None,
            "organization": "U.S. Bankruptcy Court for the District of Delaware",
            "on_behalf_of": None, "location": None, "witness_type": None,
            "bioguide_id": None, "superseded_by": None, "matched_bioguide_id": None, "match_basis": None,
            "person_key": "4444444444444444", "last_listed_on": dt.date(2014, 3, 26),
        },
        # Stratum 5a: lda via exact_registrant
        {
            "witness_key": "a000000000000005", "occasion": "meeting:1", "event_id": 1, "package_id": None,
            "name": "Alice Vance", "rank": None, "position": "Vice President", "organization": "Acorn Biotech Council",
            "on_behalf_of": None, "location": None, "witness_type": "Non-Governmental",
            "bioguide_id": None, "superseded_by": None, "matched_bioguide_id": None, "match_basis": None,
            "person_key": "5555555555555555", "last_listed_on": dt.date(2022, 5, 10),
        },
        # Stratum 5b: lda via covered_agency_exact (bridged CT EPA -> LDA covered EPA)
        {
            "witness_key": "a000000000000006", "occasion": "meeting:4", "event_id": 4, "package_id": None,
            "name": "Alice M. Vance", "rank": None, "position": "Senior Advisor",
            "organization": "Environmental Protection Agency",
            "on_behalf_of": None, "location": None, "witness_type": "Government - Federal",
            "bioguide_id": None, "superseded_by": None, "matched_bioguide_id": None, "match_basis": None,
            "person_key": "5555555555555555", "last_listed_on": dt.date(2014, 3, 26),
        },
        # Stratum 6: fec_candidate (Gov. Tim Kaine in 2007 before Senate term 2013-2031 -> S2VA00142!)
        {
            "witness_key": "a000000000000007", "occasion": "meeting:2", "event_id": 2, "package_id": None,
            "name": "Timothy M. Kaine", "rank": None, "position": "Governor of the Commonwealth of Virginia",
            "organization": None, "on_behalf_of": None, "location": None, "witness_type": None,
            "bioguide_id": None, "superseded_by": None, "matched_bioguide_id": None, "match_basis": None,
            "person_key": "6666666666666666", "last_listed_on": dt.date(2007, 4, 15),
        },
        # --- HARD EXCLUSION & ANTI-HOMONYM GUARD REGRESSIONS (MUST ALL BE REJECTED!) ---
        # G1. John Kyl (undated U.S. Senator) vs father John Henry Kyl (IA Rep 1959-1973) -> BLOCKED by chamber & undated guard!
        {
            "witness_key": "e000000000000001", "occasion": "undated", "event_id": None, "package_id": None,
            "name": "John Kyl", "rank": None, "position": "U.S. Senator", "organization": "United States Senate",
            "on_behalf_of": None, "location": None, "witness_type": None,
            "bioguide_id": None, "superseded_by": None, "matched_bioguide_id": None, "match_basis": None,
            "person_key": "7777777777777777", "last_listed_on": None,
        },
        # G2. LDA California geo-substring trap ("California" vs "California Grand Casino") -> BLOCKED!
        {
            "witness_key": "e000000000000002", "occasion": "meeting:1", "event_id": 1, "package_id": None,
            "name": "Alice Vance", "rank": None, "position": "Analyst", "organization": "California",
            "on_behalf_of": None, "location": None, "witness_type": None,
            "bioguide_id": None, "superseded_by": None, "matched_bioguide_id": None, "match_basis": None,
            "person_key": "5555555555555555", "last_listed_on": dt.date(2022, 5, 10),
        },
        # G3. FEC sitting-legislator term guard (TX non-member Kevin Brady during Rep. Kevin Brady's term 1997-2023) -> BLOCKED!
        {
            "witness_key": "e000000000000003", "occasion": "meeting:3", "event_id": 3, "package_id": None,
            "name": "Kevin Brady", "rank": None, "position": "Insurance Commissioner", "organization": "State of Texas",
            "on_behalf_of": None, "location": None, "witness_type": "Government - State",
            "bioguide_id": None, "superseded_by": None, "matched_bioguide_id": None, "match_basis": None,
            "person_key": "7777777777777777", "last_listed_on": dt.date(2020, 6, 1),
        },
        # G4. FEC spine_fl_middles homonym guard (Former UT Gov. Mike [O.] Leavitt vs Michael David Leavitt) -> BLOCKED!
        {
            "witness_key": "e000000000000004", "occasion": "meeting:2", "event_id": 2, "package_id": None,
            "name": "Mike Leavitt", "rank": None, "position": "Governor", "organization": "State of Utah",
            "on_behalf_of": None, "location": None, "witness_type": None,
            "bioguide_id": None, "superseded_by": None, "matched_bioguide_id": None, "match_basis": None,
            "person_key": "7777777777777777", "last_listed_on": dt.date(2007, 4, 15),
        },
        # G5. FEC non-political police detective (David Hill, MD) -> BLOCKED!
        {
            "witness_key": "e000000000000005", "occasion": "meeting:2", "event_id": 2, "package_id": None,
            "name": "David Hill", "rank": None, "position": "Detective",
            "organization": "Montgomery County Police Department, Rockville, MD",
            "on_behalf_of": None, "location": None, "witness_type": "Government - Local",
            "bioguide_id": None, "superseded_by": None, "matched_bioguide_id": None, "match_basis": None,
            "person_key": "7777777777777777", "last_listed_on": dt.date(2007, 4, 15),
        },
        # G6. FEC common-surname 18y-gap minor-party homonym (Mark Johnson NC 2020 vs Mark Andrew Johnson LIB 2002) -> BLOCKED!
        {
            "witness_key": "e000000000000006", "occasion": "meeting:3", "event_id": 3, "package_id": None,
            "name": "Mark Johnson", "rank": None, "position": "Governor",
            "organization": "State of North Carolina",
            "on_behalf_of": None, "location": None, "witness_type": "Government - State",
            "bioguide_id": None, "superseded_by": None, "matched_bioguide_id": None, "match_basis": None,
            "person_key": "7777777777777777", "last_listed_on": dt.date(2020, 6, 1),
        },
        # G7. Already in seed-v34 (0000000000000091), held quarantine (0000000000000092), record_material, superseded!
        {
            "witness_key": "0000000000000091", "occasion": "meeting:1", "event_id": 1, "package_id": None,
            "name": "Raphael Warnock", "rank": None, "position": "U.S. Senator", "organization": "State of Georgia",
            "on_behalf_of": None, "location": None, "witness_type": "member_appearance",
            "bioguide_id": "W000790", "superseded_by": None, "matched_bioguide_id": "W000790", "match_basis": "name_state",
            "person_key": "1111111111111111", "last_listed_on": dt.date(2022, 5, 10),
        },
        {
            "witness_key": "0000000000000092", "occasion": "meeting:1", "event_id": 1, "package_id": None,
            "name": "Alice Vance", "rank": None, "position": "VP", "organization": "Acorn Biotech Council",
            "on_behalf_of": None, "location": None, "witness_type": None,
            "bioguide_id": None, "superseded_by": None, "matched_bioguide_id": None, "match_basis": None,
            "person_key": "5555555555555555", "last_listed_on": dt.date(2022, 5, 10),
        },
        {
            "witness_key": "e000000000000007", "occasion": "meeting:1", "event_id": 1, "package_id": None,
            "name": "Raphael Warnock", "rank": None, "position": "U.S. Senator", "organization": None,
            "on_behalf_of": None, "location": None, "witness_type": "record_material",
            "bioguide_id": "W000790", "superseded_by": None, "matched_bioguide_id": "W000790", "match_basis": "name_state",
            "person_key": None, "last_listed_on": dt.date(2022, 5, 10),
        },
        {
            "witness_key": "e000000000000008", "occasion": "meeting:1", "event_id": 1, "package_id": None,
            "name": "Raphael Warnock", "rank": None, "position": "U.S. Senator", "organization": None,
            "on_behalf_of": None, "location": None, "witness_type": "member_appearance",
            "bioguide_id": "W000790", "superseded_by": "a000000000000001", "matched_bioguide_id": "W000790", "match_basis": "name_state",
            "person_key": "1111111111111111", "last_listed_on": dt.date(2022, 5, 10),
        },
    ]

    if inject_pk_collision:
        witnesses.append({
            "witness_key": "1111111111111111",  # Collides with CT person_key!
            "occasion": "meeting:1", "event_id": 1, "package_id": None,
            "name": "Raphael Warnock", "rank": None, "position": "U.S. Senator", "organization": None,
            "on_behalf_of": None, "location": None, "witness_type": "member_appearance",
            "bioguide_id": "W000790", "superseded_by": None, "matched_bioguide_id": "W000790", "match_basis": "name_state",
            "person_key": "1111111111111111", "last_listed_on": dt.date(2022, 5, 10),
        })

    _write_parquet(raw_dir / "witnesses.parquet", witnesses, _WITNESSES_SCHEMA)
    _write_parquet(
        raw_dir / "witness_organizations.parquet",
        [
            {"witness_key": "a000000000000001", "field": "organization", "org_id": "ct-ga"},
            {"witness_key": "a000000000000006", "field": "organization", "org_id": "ct-epa"},
            {"witness_key": "e000000000000005", "field": "organization", "org_id": "ct-police"},
        ],
        _WIT_ORGS_SCHEMA,
    )


def test_synthetic_end_to_end_waterfall_guards_loader_and_landing(tmp_path: Path) -> None:
    raw_dir = tmp_path / "raw"
    bundle_dir = tmp_path / "WITNESS-LINKS-V2"
    _write_synthetic_ct_raw(raw_dir)

    summary = mod.build_witness_links_v2_bundle(
        raw_dir,
        bundle_dir / "out",
        context=_synthetic_context(),
        receipts_path=bundle_dir / "RECEIPTS.json",
        generated_at="2026-12-08T17:00:00Z",
    )
    counts = summary["counts"]
    assert counts["stratum:bioguide_recovery:rows"] == 1
    assert counts["stratum:former_moc:rows"] == 1
    assert counts["stratum:nominee_position:rows"] == 1
    assert counts["stratum:courtlistener:rows"] == 1
    assert counts["stratum:lda:rows"] == 2
    assert counts["stratum:fec_candidate:rows"] == 1
    assert counts["total:links"] == 7
    assert counts["total:new_ledger_ids"] == 0
    assert counts["2A-2:former_moc:blocked_chamber_mismatch"] == 1
    assert counts["2A-6:fec:blocked_sitting_legislator"] == 1
    assert counts["2A-6:fec:blocked_spine_middle_homonym"] == 1
    assert counts["2A-6:fec:blocked_common_surname_gap"] == 1

    # Write synthetic audit JSONs and refresh RECEIPTS.json to test full fail-closed Pins + Path loader.
    audit_dir = bundle_dir / "audit"
    audit_dir.mkdir(parents=True, exist_ok=True)
    for k in mod.STRATUM_ORDER:
        stratum = mod.STRATUM_TABLE_META[k][3]
        akey = mod.STRATUM_TABLE_META[k][4]
        n_rows = counts[f"stratum:{k}:rows"]
        atomic_write_json(
            audit_dir / mod.AUDIT_FILENAMES[akey],
            {"stratum": stratum, "N_h": n_rows, "n": n_rows, "successes": n_rows, "errors": 0, "census": True},
        )
    mod.refresh_receipts_with_audits(bundle_dir)

    # 1. Clean Path & Pins loads succeed; empty Pins returns None.
    bundle = mod.load_witness_links_v2_bundle(bundle_dir, verify_receipts=True)
    assert bundle is not None
    pins_bundle = mod.load_witness_links_v2_bundle(_make_pins_from_bundle_dir(bundle_dir), verify_receipts=True)
    assert pins_bundle is not None
    assert mod.load_witness_links_v2_bundle(Pins({}, key=("test", "empty")), verify_receipts=True) is None

    # 2. Partial Pins (missing data OR audit OR receipts) MUST raise ValueError!
    for omit_key in (
        mod.WL2_PIN_KEYS["receipts"],
        mod.WL2_PIN_KEYS["lda"],
        mod.WL2_AUDIT_PIN_KEYS["fec_candidate_audit"],
    ):
        with pytest.raises(ValueError, match="incomplete"):
            mod.load_witness_links_v2_bundle(
                _make_pins_from_bundle_dir(bundle_dir, exclude={omit_key}),
                verify_receipts=True,
            )

    # 3. Missing output key, missing audit key, None/bool bytes, and tampered bytes all fail closed!
    rpath = bundle_dir / "RECEIPTS.json"
    orig_r = rpath.read_text(encoding="utf-8")

    bad_missing_out = json.loads(orig_r)
    bad_missing_out["outputs"] = [e for e in bad_missing_out["outputs"] if e["name"] != "lda"]
    rpath.write_text(json.dumps(bad_missing_out), encoding="utf-8")
    with pytest.raises(ValueError, match="missing required output key 'lda'"):
        mod.load_witness_links_v2_bundle(bundle_dir, verify_receipts=True)
    with pytest.raises(ValueError, match="missing required output key 'lda'"):
        mod.load_witness_links_v2_bundle(_make_pins_from_bundle_dir(bundle_dir), verify_receipts=True)

    bad_missing_aud = json.loads(orig_r)
    bad_missing_aud["audits"] = [e for e in bad_missing_aud["audits"] if e["name"] != "lda_audit"]
    rpath.write_text(json.dumps(bad_missing_aud), encoding="utf-8")
    with pytest.raises(ValueError, match="missing required audit key 'lda_audit'"):
        mod.load_witness_links_v2_bundle(_make_pins_from_bundle_dir(bundle_dir), verify_receipts=True)

    for bad_bytes_val in (None, True, False):
        bad_b = json.loads(orig_r)
        bad_b["outputs"][0]["bytes"] = bad_bytes_val
        rpath.write_text(json.dumps(bad_b), encoding="utf-8")
        with pytest.raises(ValueError, match="disagrees with RECEIPTS.json"):
            mod.load_witness_links_v2_bundle(_make_pins_from_bundle_dir(bundle_dir), verify_receipts=True)

    rpath.write_text(orig_r, encoding="utf-8")

    # Tampered Parquet bytes fail closed.
    pq_file = bundle_dir / "out" / mod.OUTPUT_FILENAMES["lda"]
    orig_pq = pq_file.read_bytes()
    pq_file.write_bytes(orig_pq + b"\x00")
    with pytest.raises(ValueError, match="digest verification failed"):
        mod.load_witness_links_v2_bundle(bundle_dir, verify_receipts=True)
    pq_file.write_bytes(orig_pq)

    # 4. Landing API: +0 ledger IDs, source_sha256 binding, privacy walls, reserved keys, tracemalloc < 50 MiB.
    live_spine = [
        {"anchor": ("bioguide", "W000790"), "status": "active", "primary_role": "legislator", "audience": "publishable", "identifiers": [("bioguide", "W000790")]},
        {"anchor": ("bioguide", "D000401"), "status": "active", "primary_role": "legislator", "audience": "publishable", "identifiers": [("bioguide", "D000401")]},
        {"anchor": ("senate_nomination", "117-pn-361"), "status": "active", "primary_role": "executive_official", "audience": "publishable", "identifiers": [("senate_nomination", "117-pn-361")]},
        {"anchor": ("courtlistener_person", "8740"), "status": "active", "primary_role": "non_article_iii_judge", "audience": "publishable", "identifiers": [("courtlistener_person", "8740")]},
        {"anchor": ("lda_lobbyist", "12345"), "status": "active", "primary_role": "lobbyist", "audience": "publishable", "identifiers": [("lda_lobbyist", "12345")]},
        {"anchor": ("bioguide", "K000384"), "status": "active", "primary_role": "legislator", "audience": "publishable", "identifiers": [("bioguide", "K000384"), ("fec_candidate", "S2VA00142")]},
    ]
    tracemalloc.start()
    landing = mod.build_witness_links_v2_landing(
        bundle,
        existing_spine_entities=live_spine,
        reserved_witness_keys={"a000000000000006"},
    )
    _cur, peak = tracemalloc.get_traced_memory()
    tracemalloc.stop()
    assert peak < 50 * 1024 * 1024
    assert landing.new_person_specs == ()
    assert landing.stats["total:new_ledger_ids"] == 0
    assert landing.stats["lda:skipped_reserved_witness_key"] == 1
    assert len(landing.ct_identifiers) == 6
    assert len(landing.ct_judgements) == 6
    assert landing.claims.num_rows == 6
    assert len(set(landing.claims["claim_id"].to_pylist())) == 6
    assert all(j["left"] < j["right"] and j["actor"] == mod.ACTOR and j["audience"] == mod.PUBLIC_AUDIENCE for j in landing.ct_judgements)
    # Verify FEC link resolves holder to bioguide anchor K000384 while judgement targets fec_candidate:S2VA00142!
    by_wk_id = {r["source_identifier"]: r for r in landing.ct_identifiers}
    assert by_wk_id["a000000000000007"]["target_anchor"] == ("bioguide", "K000384")
    assert by_wk_id["a000000000000007"]["source_sha256"] == bundle.source_sha_by_table["fec_candidate"]

    # Non-publishable / sec_insider / missing / quarantined targets MUST fail closed (0 rows emitted)!
    blocked = mod.build_witness_links_v2_landing(
        bundle,
        existing_spine_entities=[
            {"anchor": ("bioguide", "W000790"), "status": "active", "primary_role": "legislator", "audience": "internal_evidence_only", "identifiers": [("bioguide", "W000790")]},
            {"anchor": ("bioguide", "D000401"), "status": "retired", "primary_role": "legislator", "audience": "publishable", "identifiers": [("bioguide", "D000401")]},
            {"anchor": ("lda_lobbyist", "12345"), "status": "active", "primary_role": "sec_insider", "audience": "publishable", "identifiers": [("lda_lobbyist", "12345"), ("sec_person", "0001")]},
            {"anchor": ("courtlistener_person", "8740"), "status": "active", "primary_role": "non_article_iii_judge", "audience": "publishable", "has_quarantined_identifier": True, "identifiers": [("courtlistener_person", "8740")]},
        ],
    )
    assert len(blocked.ct_identifiers) == 0
    assert len(blocked.ct_judgements) == 0
    assert blocked.claims.num_rows == 0


def test_guard_no_person_key_as_witness_key_refuses_collision(tmp_path: Path) -> None:
    raw_dir = tmp_path / "raw"
    _write_synthetic_ct_raw(raw_dir, inject_pk_collision=True)
    with pytest.raises(ValueError, match="guard:no-person-key-as-witness-key"):
        mod.build_witness_links_v2_bundle(
            raw_dir,
            tmp_path / "out",
            context=_synthetic_context(),
        )


def test_audit_registry_entries_all_six_strata_and_validators() -> None:
    entries = mod.audit_registry_entries()
    assert len(entries) == 6
    by_stratum = {e.stratum: e for e in entries}
    assert set(by_stratum) == {
        mod.STRATUM_BIOGUIDE_RECOVERY,
        mod.STRATUM_FORMER_MOC,
        mod.STRATUM_NOMINEE_POSITION,
        mod.STRATUM_COURTLISTENER,
        mod.STRATUM_LDA,
        mod.STRATUM_FEC_CANDIDATE,
    }
    for entry in entries:
        assert entry.validator is not None
        assert entry.N_h >= 1 and entry.n >= 1 and entry.successes == entry.n
        valid_doc = json.dumps({
            "stratum": entry.stratum,
            "N_h": entry.N_h,
            "n": entry.n,
            "successes": entry.successes,
            "errors": 0,
            "census": entry.census,
        }).encode("utf-8")
        entry.validator(valid_doc)
        bad_doc = json.dumps({
            "stratum": entry.stratum,
            "N_h": entry.N_h,
            "n": entry.n,
            "successes": entry.successes - 1,
            "errors": 1,
            "census": entry.census,
        }).encode("utf-8")
        with pytest.raises(ValueError, match="disagrees with registry"):
            entry.validator(bad_doc)


def test_round1_blind_review_p0_p1_p2_regression_guards(tmp_path: Path) -> None:
    """Regression suite covering every P0/P1/P2 false-merge and guard hole from Round 1 blind review."""
    import spicy_docs_persons as sdp
    from spicyentities.acquisitions.ct_official_witnesses import NominationRecord

    cat_ref = _synthetic_catalog_ref()

    # P1-1: Municipal departments must NEVER infer federal Cabinet slugs.
    assert mod.infer_federal_office_se_org(
        "Commissioner", "New York City Department of Transportation", None, catalog_ref=cat_ref
    )[0] is None
    assert mod.infer_federal_office_se_org(
        "Director", "City of Chicago Department of Transportation", None, catalog_ref=cat_ref
    )[0] is None
    assert mod.infer_federal_office_se_org(
        "Commissioner", "County Department of Transportation", None, catalog_ref=cat_ref
    )[0] is None

    # P0-2a & P0-2b: Generic trade-association / bare AFL-CIO pairs and 2-token national-vs-state / cross-state guards.
    assert mod.match_lda_org_strings(
        ["american medical association"], {"medical association of georgia"}, role_tag="registrant"
    ) is None
    assert mod.match_lda_org_strings(
        ["afl cio"], {"union label and service dept afl cio"}, role_tag="client"
    ) is None
    # Exact AFL-CIO HQ match is still preserved!
    exact_afl = mod.match_lda_org_strings(["afl cio"], {"afl cio"}, role_tag="registrant")
    assert exact_afl is not None and exact_afl[0] == "exact_registrant"
    assert mod.match_lda_org_strings(
        ["american widget council"], {"georgia widget council"}, role_tag="registrant"
    ) is None
    assert mod.match_lda_org_strings(
        ["texas widget council"], {"georgia widget council"}, role_tag="registrant"
    ) is None

    # Quoted-nickname extractor sanity (handles quotes, TeX quotes, unclosed TeX quotes, preserves O'Shea).
    assert mod.extract_quoted_nicknames('Joseph R. "Beau" Biden') == {"beau"}
    assert mod.extract_quoted_nicknames("Robert ``Bob'' A. Taft") == {"bob"}
    assert mod.extract_quoted_nicknames("C.L. ``Butch Otter") == {"butch"}
    assert mod.extract_quoted_nicknames("Matthew O'Shea") == set()

    # End-to-end synthetic check of ALL P0-1, P0-2, P0-3, and P1-2 cases + positive controls!
    raw_dir = tmp_path / "r1_raw"
    _write_parquet(
        raw_dir / "meetings.parquet",
        [
            {"event_id": 10, "meeting_date": dt.date(2023, 5, 1), "congress": 118},
            {"event_id": 11, "meeting_date": dt.date(2012, 6, 1), "congress": 112},
            {"event_id": 12, "meeting_date": dt.date(2005, 4, 1), "congress": 109},
            {"event_id": 13, "meeting_date": dt.date(1999, 3, 1), "congress": 106},
            {"event_id": 14, "meeting_date": dt.date(2020, 9, 1), "congress": 116},
            {"event_id": 15, "meeting_date": dt.date(2013, 2, 26), "congress": 113},
            {"event_id": 16, "meeting_date": dt.date(2007, 5, 1), "congress": 110},
        ],
        _MEETINGS_SCHEMA,
    )
    _write_parquet(raw_dir / "people.parquet", [], _PEOPLE_SCHEMA)
    _write_parquet(raw_dir / "organizations.parquet", [], _ORGS_SCHEMA)
    _write_parquet(raw_dir / "organization_ids.parquet", [], _ORG_IDS_SCHEMA)
    _write_parquet(raw_dir / "witness_organizations.parquet", [], _WIT_ORGS_SCHEMA)

    _write_parquet(
        raw_dir / "witnesses.parquet",
        [
            # P0-3: SSA OIG Deputy AIG Jeffrey Brown vs SSAB nominee Jeffrey Robert Brown -> BLOCKED!
            {
                "witness_key": "f000000000000001", "occasion": "meeting:10", "event_id": 10, "package_id": None,
                "name": "Jeffrey Brown", "rank": None, "position": "Deputy Assistant Inspector General",
                "organization": "Office of the Inspector General, Social Security Administration",
                "on_behalf_of": None, "location": None, "witness_type": None,
                "bioguide_id": None, "superseded_by": None, "matched_bioguide_id": None, "match_basis": None,
                "person_key": None, "last_listed_on": dt.date(2023, 5, 1),
            },
            # P0-2: Dr. Donald J. Palmisano (AMA) vs Donald Jerome Palmisano Jr. (Medical Assoc of GA) -> BLOCKED!
            {
                "witness_key": "f000000000000002", "occasion": "meeting:12", "event_id": 12, "package_id": None,
                "name": "Donald J. Palmisano", "rank": None, "position": "President",
                "organization": "American Medical Association",
                "on_behalf_of": None, "location": None, "witness_type": None,
                "bioguide_id": None, "superseded_by": None, "matched_bioguide_id": None, "match_basis": None,
                "person_key": None, "last_listed_on": dt.date(2005, 4, 1),
            },
            # P0-2: AFGE Local Steward Jimmy F. Sims Jr. (comma-split AFL-CIO) -> BLOCKED!
            {
                "witness_key": "f000000000000003", "occasion": "meeting:11", "event_id": 11, "package_id": None,
                "name": "Jimmy F. Sims Jr.", "rank": None, "position": "AFGE Local 1738 Steward",
                "organization": "American Federation of Government Employees, AFL-CIO",
                "on_behalf_of": None, "location": None, "witness_type": None,
                "bioguide_id": None, "superseded_by": None, "matched_bioguide_id": None, "match_basis": None,
                "person_key": None, "last_listed_on": dt.date(2012, 6, 1),
            },
            # P0-1a: Beau Biden (DE AG) vs Joseph R. Biden Jr. -> BLOCKED!
            {
                "witness_key": "f000000000000004", "occasion": "meeting:11", "event_id": 11, "package_id": None,
                "name": 'Joseph R. "Beau" Biden', "rank": None, "position": "Attorney General",
                "organization": "State of Delaware",
                "on_behalf_of": None, "location": None, "witness_type": None,
                "bioguide_id": None, "superseded_by": None, "matched_bioguide_id": None, "match_basis": None,
                "person_key": None, "last_listed_on": dt.date(2012, 6, 1),
            },
            # P0-1b: Gov. Thomas Kean Sr. (2005) vs Thomas H. Kean Jr. (b. 1968) -> BLOCKED!
            {
                "witness_key": "f000000000000005", "occasion": "meeting:12", "event_id": 12, "package_id": None,
                "name": "Thomas Kean", "rank": None, "position": "Former Governor of New Jersey",
                "organization": None,
                "on_behalf_of": None, "location": None, "witness_type": None,
                "bioguide_id": None, "superseded_by": None, "matched_bioguide_id": None, "match_basis": None,
                "person_key": None, "last_listed_on": dt.date(2005, 4, 1),
            },
            # P0-1b: Gov. Bob Taft (1999) vs Sen. Robert Taft Jr. (1980, gap=19) -> BLOCKED!
            {
                "witness_key": "f000000000000006", "occasion": "meeting:13", "event_id": 13, "package_id": None,
                "name": "Robert ``Bob'' A. Taft", "rank": None, "position": "Governor of Ohio",
                "organization": None,
                "on_behalf_of": None, "location": None, "witness_type": None,
                "bioguide_id": None, "superseded_by": None, "matched_bioguide_id": None, "match_basis": None,
                "person_key": None, "last_listed_on": dt.date(1999, 3, 1),
            },
            # P0-1b/c: Undated Floyd Davidson Spence Jr. vs deceased Rep. Floyd Spence -> BLOCKED!
            {
                "witness_key": "f000000000000007", "occasion": "pkg:1", "event_id": None, "package_id": None,
                "name": "Floyd Davidson Spence Jr.", "rank": None, "position": "Owner & Instructor",
                "organization": "Lake Murray Fitness Cycle, LLC, South Carolina",
                "on_behalf_of": None, "location": None, "witness_type": None,
                "bioguide_id": None, "superseded_by": None, "matched_bioguide_id": None, "match_basis": None,
                "person_key": None, "last_listed_on": None,
            },
            # P0-1d: Alderman Matthew O'Shea (2020) vs Matthew C. O'Shea (2004-2006, gap=14) -> BLOCKED!
            {
                "witness_key": "f000000000000008", "occasion": "meeting:14", "event_id": 14, "package_id": None,
                "name": "Matthew O'Shea", "rank": None, "position": "Alderman, 19th Ward",
                "organization": "City of Chicago, Illinois",
                "on_behalf_of": None, "location": None, "witness_type": None,
                "bioguide_id": None, "superseded_by": None, "matched_bioguide_id": None, "match_basis": None,
                "person_key": None, "last_listed_on": dt.date(2020, 9, 1),
            },
            # P1-2: Staffer / on-behalf-of political office leak -> BLOCKED!
            {
                "witness_key": "f000000000000009", "occasion": "meeting:15", "event_id": 15, "package_id": None,
                "name": "Jane Roe", "rank": None,
                "position": "Special Assistant to the Governor of Idaho, testifying on behalf of Hon. C.L. Otter",
                "organization": "Office of the Governor, Idaho",
                "on_behalf_of": "Governor of Idaho", "location": None, "witness_type": None,
                "bioguide_id": None, "superseded_by": None, "matched_bioguide_id": None, "match_basis": None,
                "person_key": None, "last_listed_on": dt.date(2013, 2, 26),
            },
            # Positive control 1: C.L. "Butch" Otter (Governor of Idaho, 2013) -> MATCHES H0ID01139!
            {
                "witness_key": "f000000000000010", "occasion": "meeting:15", "event_id": 15, "package_id": None,
                "name": "C.L. ``Butch'' Otter", "rank": None, "position": "Governor",
                "organization": "State of Idaho",
                "on_behalf_of": None, "location": None, "witness_type": None,
                "bioguide_id": None, "superseded_by": None, "matched_bioguide_id": None, "match_basis": None,
                "person_key": None, "last_listed_on": dt.date(2013, 2, 26),
            },
            # Positive control 2: H.E. "Bud" Cummins III (former U.S. Attorney, AR, 2007) -> MATCHES H6AR02179!
            {
                "witness_key": "f000000000000011", "occasion": "meeting:16", "event_id": 16, "package_id": None,
                "name": "H.E. ``Bud'' Cummins III", "rank": None, "position": "former U.S. Attorney",
                "organization": "Little Rock, Arkansas",
                "on_behalf_of": None, "location": None, "witness_type": None,
                "bioguide_id": None, "superseded_by": None, "matched_bioguide_id": None, "match_basis": None,
                "person_key": None, "last_listed_on": dt.date(2007, 5, 1),
            },
        ],
        _WITNESSES_SCHEMA,
    )

    nr_brown = NominationRecord(
        nomination_id="109-pn-2193",
        sort_key=(109, 2193, 0),
        raw_name="Jeffrey Robert Brown",
        clean_name="Jeffrey Robert Brown",
        normalized=sdp.normalize_person_name("Jeffrey Robert Brown"),
        state="Illinois",
        org_raw="Social Security Administration",
        se_org_id="org:ssa",
        nom_year=2006,
        description="Jeffrey Robert Brown, of Illinois, to be a Member of the Social Security Advisory Board.",
    )
    nt_brown = mod.NomineeTarget(
        person_id="person:nom-brown",
        anchor_nomination_id="109-pn-7",
        primary_role="executive_official",
        canonical_name="Jeffrey Robert Brown",
        records=[nr_brown],
        middle_initials={"r"},
        all_norms=[nr_brown.normalized],
    )
    lt_palm = mod.LdaPersonTarget(
        person_id="person:lda-palm",
        anchor_lda_id="50612",
        primary_role="lobbyist",
        canonical_name="DONALD JEROME PALMISANO jr",
        last_names={"palmisano"},
        given_names={"donald"},
        nicknames=set(),
        middles={"jerome"},
        middle_initials={"j"},
        suffixes={"jr"},
        registrant_orgs={"medical association of georgia"},
        client_orgs=set(),
        covered_se_orgs=set(),
        min_filing_year=2009,
        max_filing_year=2024,
    )
    lt_sims = mod.LdaPersonTarget(
        person_id="person:lda-sims",
        anchor_lda_id="22786",
        primary_role="lobbyist",
        canonical_name="JAMES SIMS",
        last_names={"sims"},
        given_names={"james"},
        nicknames=set(),
        middles=set(),
        middle_initials=set(),
        suffixes=set(),
        registrant_orgs=set(),
        client_orgs={"union label and service dept afl cio"},
        covered_se_orgs=set(),
        min_filing_year=1999,
        max_filing_year=2000,
    )
    ft_biden = mod.FecPersonTarget(
        person_id="person:bio-biden",
        anchor_fec_id="P80000722",
        primary_role="legislator",
        canonical_name="Joseph R. Biden Jr.",
        bioguide_id="B000444",
        birth_year=1942,
        death_year=None,
        p1_first_term_start=1973,
        p1_latest_term_end=2009,
        given_names={"joseph"},
        last_names={"biden"},
        middles={"r"},
        full_middles=set(),
        middle_initials={"r"},
        suffixes={"jr"},
        states={"DE"},
        parties={"DEM"},
        cycles={1980, 2008, 2020},
        min_cycle=1980,
        max_cycle=2020,
        nicknames={"joseph", "joe"},
    )
    ft_kean = mod.FecPersonTarget(
        person_id="person:bio-kean-jr",
        anchor_fec_id="H0NJ07089",
        primary_role="legislator",
        canonical_name="Thomas H. Kean, Jr.",
        bioguide_id="K000398",
        birth_year=1968,
        death_year=None,
        p1_first_term_start=2023,
        p1_latest_term_end=2027,
        given_names={"thomas"},
        last_names={"kean"},
        middles={"h"},
        full_middles=set(),
        middle_initials={"h"},
        suffixes={"jr"},
        states={"NJ"},
        parties={"REP"},
        cycles={2000, 2022, 2024},
        min_cycle=2000,
        max_cycle=2024,
        nicknames={"thomas", "tom"},
    )
    ft_taft = mod.FecPersonTarget(
        person_id="person:fec-taft-jr",
        anchor_fec_id="S6OH00072",
        primary_role="federal_candidate",
        canonical_name="Robert Taft Jr.",
        bioguide_id=None,
        birth_year=1917,
        death_year=1993,
        p1_first_term_start=None,
        p1_latest_term_end=None,
        given_names={"robert"},
        last_names={"taft"},
        middles=set(),
        full_middles=set(),
        middle_initials=set(),
        suffixes={"jr"},
        states={"OH"},
        parties={"REP"},
        cycles={1980},
        min_cycle=1980,
        max_cycle=1980,
        nicknames={"robert"},
    )
    ft_spence = mod.FecPersonTarget(
        person_id="person:bio-spence",
        anchor_fec_id="H6SC02043",
        primary_role="legislator",
        canonical_name="Floyd Spence",
        bioguide_id="S000718",
        birth_year=1928,
        death_year=2001,
        p1_first_term_start=1971,
        p1_latest_term_end=2001,
        given_names={"floyd"},
        last_names={"spence"},
        middles={"davidson"},
        full_middles={"davidson"},
        middle_initials={"d"},
        suffixes=set(),
        states={"SC"},
        parties={"REP"},
        cycles={1980, 2000, 2002},
        min_cycle=1980,
        max_cycle=2002,
        nicknames={"floyd", "davidson"},
    )
    ft_oshea = mod.FecPersonTarget(
        person_id="person:fec-oshea",
        anchor_fec_id="S4IL00289",
        primary_role="federal_candidate",
        canonical_name="Matthew C. O'Shea",
        bioguide_id=None,
        birth_year=None,
        death_year=None,
        p1_first_term_start=None,
        p1_latest_term_end=None,
        given_names={"matthew"},
        last_names={"oshea"},
        middles={"c"},
        full_middles=set(),
        middle_initials={"c"},
        suffixes=set(),
        states={"IL"},
        parties={"REP"},
        cycles={2004, 2006},
        min_cycle=2004,
        max_cycle=2006,
        nicknames={"matthew"},
    )
    ft_roe = mod.FecPersonTarget(
        person_id="person:fec-roe",
        anchor_fec_id="H2ID01001",
        primary_role="federal_candidate",
        canonical_name="Jane Roe",
        bioguide_id=None,
        birth_year=None,
        death_year=None,
        p1_first_term_start=None,
        p1_latest_term_end=None,
        given_names={"jane"},
        last_names={"roe"},
        middles=set(),
        full_middles=set(),
        middle_initials=set(),
        suffixes=set(),
        states={"ID"},
        parties={"REP"},
        cycles={2012},
        min_cycle=2012,
        max_cycle=2012,
        nicknames={"jane"},
    )
    ft_otter = mod.FecPersonTarget(
        person_id="person:bio-otter",
        anchor_fec_id="H0ID01139",
        primary_role="legislator",
        canonical_name="C.L. Otter",
        bioguide_id="O000166",
        birth_year=1942,
        death_year=None,
        p1_first_term_start=2001,
        p1_latest_term_end=2007,
        given_names={"clement", "butch"},
        last_names={"otter"},
        middles={"leroy"},
        full_middles={"leroy"},
        middle_initials={"l"},
        suffixes=set(),
        states={"ID"},
        parties={"REP"},
        cycles={2000, 2006, 2010},
        min_cycle=2000,
        max_cycle=2010,
        nicknames={"clement", "butch"},
    )
    ft_cummins = mod.FecPersonTarget(
        person_id="person:fec-cummins",
        anchor_fec_id="H6AR02179",
        primary_role="federal_candidate",
        canonical_name="H. E. Bud Cummins",
        bioguide_id=None,
        birth_year=None,
        death_year=None,
        p1_first_term_start=None,
        p1_latest_term_end=None,
        given_names={"bud"},
        last_names={"cummins"},
        middles=set(),
        full_middles=set(),
        middle_initials=set(),
        suffixes=set(),
        states={"AR"},
        parties={"REP"},
        cycles={1996, 2000},
        min_cycle=1996,
        max_cycle=2000,
        nicknames={"bud"},
    )

    r1_ctx = mod.WitnessLinksV2Context(
        catalog_ref=cat_ref,
        quarantined_person_ids=frozenset(),
        bioguide_targets={},
        bioguide_by_last={},
        nominee_targets_by_last={"brown": [nt_brown]},
        cl_targets_by_fl={},
        lda_targets_by_gl={
            ("donald", "palmisano"): [lt_palm],
            ("james", "sims"): [lt_sims],
            ("jimmy", "sims"): [lt_sims],
        },
        fec_targets_by_gl={
            ("joseph", "biden"): [ft_biden],
            ("thomas", "kean"): [ft_kean],
            ("robert", "taft"): [ft_taft],
            ("floyd", "spence"): [ft_spence],
            ("matthew", "oshea"): [ft_oshea],
            ("jane", "roe"): [ft_roe],
            ("butch", "otter"): [ft_otter],
            ("c", "otter"): [ft_otter],
            ("bud", "cummins"): [ft_cummins],
            ("h", "cummins"): [ft_cummins],
        },
        spine_fl_middles={},
        canary_work_domains_by_wk={},
        input_receipts={},
    )
    out_dir = tmp_path / "r1_out"
    summary = mod.build_witness_links_v2_bundle(
        raw_dir,
        out_dir,
        context=r1_ctx,
        receipts_path=tmp_path / "RECEIPTS.json",
        generated_at="2026-12-08T17:35:00Z",
    )
    counts = summary["counts"]
    assert counts["stratum:nominee_position:rows"] == 0
    assert counts["stratum:lda:rows"] == 0
    assert counts["stratum:fec_candidate:rows"] == 2
    assert counts["2A-6:fec:blocked_quoted_nickname_mismatch"] == 1
    assert counts["2A-6:fec:blocked_undated_deceased"] == 1
    assert counts["2A-6:fec:blocked_one_sided_gen_suffix"] == 1
    assert counts["2A-6:fec:blocked_local_blank_middle_gap"] == 1
    fec_wks = set(pq.read_table(out_dir / mod.OUTPUT_FILENAMES["fec_candidate"])["witness_key"].to_pylist())
    assert fec_wks == {"f000000000000010", "f000000000000011"}


# --- Live WITNESS-LINKS-V2 bundle & pinned blind-audit verification (when BUNDLES_ROOT is set) ----


def _live_wl2_dir() -> Path | None:
    root = os.environ.get(BUNDLES_ROOT_ENV)
    if not root:
        return None
    candidate = Path(root).expanduser().resolve() / mod.BUNDLE_NAME
    return candidate if (candidate / "RECEIPTS.json").is_file() else None


def test_live_witness_links_v2_bundle_receipts_audits_and_invariants() -> None:
    bundle_dir = _live_wl2_dir()
    if bundle_dir is None:
        pytest.skip(f"{BUNDLES_ROOT_ENV}/{mod.BUNDLE_NAME} not present")

    bundle = mod.load_witness_links_v2_bundle(bundle_dir, verify_receipts=True)
    assert bundle is not None

    # 1. Exact frame parity with AUDIT_PINNED_META and strict disjointness across all 6 strata.
    all_wks: set[str] = set()
    for key in mod.STRATUM_ORDER:
        akey = mod.STRATUM_TABLE_META[key][4]
        tbl = bundle.table_by_key(key)
        assert tbl.num_rows == mod.AUDIT_PINNED_META[akey]["N_h"]
        wks = tbl["witness_key"].to_pylist()
        assert len(wks) == len(set(wks)), f"duplicate witness_key inside {key}"
        wk_set = set(wks)
        assert not (all_wks & wk_set), f"overlap between {key} and higher-priority stratum"
        all_wks |= wk_set

    # 2. Zero person_key collisions against live CT people.parquet when sibling CT-OFFICIALS is present,
    #    and zero recurrence of any Round 1 blind-review false merge witness_keys.
    r1_false_merge_wks = {
        "c919a4f8a83f4dcf", "4466149147de53c3", "30476a32d1f5c44f", "af4357b8bc7ceb30",
        "c5431f59d10965d6", "b35432609d0d4393", "d4aa9ececf380a22",
        "f3e70cbf07d48b13", "45057e2c64c31627", "c1df584c22bf3bb6", "4fca1c7abfa6fedd",
        "920d9c22a54c9842", "fc1a9a26dad70fac",
    }
    assert not (all_wks & r1_false_merge_wks), f"Round 1 false merge leaked: {all_wks & r1_false_merge_wks}"
    ct_people_path = bundle_dir.parent / "CT-OFFICIALS" / "raw" / "people.parquet"
    if ct_people_path.is_file():
        ct_pks = set(pq.read_table(ct_people_path, columns=["person_key"])["person_key"].to_pylist())
        assert not (all_wks & ct_pks)

    # 3. Default fail-closed landing emits +0 ledger IDs, 0 dup claims/judgements, tracemalloc < 50 MiB.
    tracemalloc.start()
    landing = mod.build_witness_links_v2_landing(bundle)
    _cur, peak = tracemalloc.get_traced_memory()
    tracemalloc.stop()
    assert peak < 50 * 1024 * 1024
    assert landing.new_person_specs == ()
    assert len(landing.ct_identifiers) == len(all_wks)
    assert len(landing.ct_judgements) == len(all_wks)
    assert landing.claims.num_rows == len(all_wks)
    assert all(j["audience"] == mod.INTERNAL_AUDIENCE for j in landing.ct_judgements)

    # 4. All 6 pinned blind-audit JSON files match exact digests, validators, seeded samples, and 100% unique notes!
    entries = {e.stratum: e for e in mod.audit_registry_entries()}
    samples = mod.draw_blind_audit_samples(bundle)
    for key in mod.STRATUM_ORDER:
        stratum = mod.STRATUM_TABLE_META[key][3]
        akey = mod.STRATUM_TABLE_META[key][4]
        entry = entries[stratum]
        apath = bundle_dir / "audit" / mod.AUDIT_FILENAMES[akey]
        assert apath.is_file()
        raw = apath.read_bytes()
        assert entry.expected_sha256 is not None and len(entry.expected_sha256) == 64
        assert sha256_file(apath) == entry.expected_sha256
        assert entry.validator is not None
        entry.validator(raw)
        payload = json.loads(raw)
        assert payload["errors"] == 0
        assert [r["witness_key"] for r in payload["samples"]] == [r["witness_key"] for r in samples[key]]
        assert all(r["verdict"] == "SAME" for r in payload["samples"])
        notes = [r["note"] for r in payload["samples"]]
        assert len(set(notes)) == len(notes), f"duplicate audit note detected in {akey}"

    # 5. Receipts manifest records link_only=True and new_ledger_ids=0.
    receipts = json.loads((bundle_dir / "RECEIPTS.json").read_text(encoding="utf-8"))
    assert receipts["link_only"] is True
    assert receipts["new_ledger_ids"] == 0
