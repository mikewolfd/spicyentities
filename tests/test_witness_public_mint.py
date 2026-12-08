"""Unit, hygiene/PII, Louvain/Leiden clustering, admissions, BulkRows, and fail-closed receipt tests
for Wave 2B Corroborated Public Witness Mint (``acquisitions/witness_public_mint.py``).
"""

from __future__ import annotations

import json
import os
import re
import tracemalloc
from datetime import date
from hashlib import sha256
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from spicyentities.acquisitions import witness_public_mint as mod
from spicyentities.acquisitions.manifest import atomic_write_json, sha256_bytes
from spicyentities.bundles import BundleFile, Pins


def _live_bundle_dir() -> Path | None:
    bundles_root = os.environ.get("SPICYENTITIES_BUNDLES_ROOT")
    if not bundles_root:
        return None
    candidate = Path(bundles_root) / mod.BUNDLE_NAME
    return candidate if (candidate / "RECEIPTS.json").is_file() else None


# --- Synthetic CT Release Fixture Helpers ---------------------------------------------------------


def _wk(n: int) -> str:
    return f"{n:016x}"


def _pk(n: int) -> str:
    return f"{0x9000_0000_0000_0000 + n:016x}"


def _write_synthetic_ct_raw(
    raw_dir: Path,
    *,
    witnesses: list[dict[str, Any]],
    meetings: list[dict[str, Any]] = (),
    people: list[dict[str, Any]] | None = None,
    witness_orgs: list[dict[str, Any]] = (),
    orgs: list[dict[str, Any]] = (),
    org_ids: list[dict[str, Any]] = (),
) -> Path:
    raw_dir.mkdir(parents=True, exist_ok=True)

    w_schema = pa.schema([
        pa.field("witness_key", pa.string()),
        pa.field("person_key", pa.string()),
        pa.field("name", pa.string()),
        pa.field("rank", pa.string()),
        pa.field("credentials", pa.string()),
        pa.field("position", pa.string()),
        pa.field("organization", pa.string()),
        pa.field("on_behalf_of", pa.string()),
        pa.field("location", pa.string()),
        pa.field("witness_type", pa.string()),
        pa.field("bioguide_id", pa.string()),
        pa.field("matched_bioguide_id", pa.string()),
        pa.field("superseded_by", pa.string()),
        pa.field("event_id", pa.int64()),
        pa.field("package_id", pa.string()),
        pa.field("occasion", pa.string()),
        pa.field("last_listed_on", pa.date32()),
    ])
    pq.write_table(
        pa.table({f.name: pa.array([r.get(f.name) for r in witnesses], type=f.type) for f in w_schema}, schema=w_schema),
        raw_dir / "witnesses.parquet",
    )

    m_schema = pa.schema([
        pa.field("event_id", pa.int64()),
        pa.field("meeting_date", pa.date32()),
        pa.field("congress", pa.int64()),
    ])
    pq.write_table(
        pa.table({f.name: pa.array([r.get(f.name) for r in meetings], type=f.type) for f in m_schema}, schema=m_schema),
        raw_dir / "meetings.parquet",
    )

    if people is None:
        pks = sorted({r["person_key"] for r in witnesses if r.get("person_key")})
        people = [{"person_key": p, "first_seen_date": None, "last_seen_date": None} for p in pks]
    p_schema = pa.schema([
        pa.field("person_key", pa.string()),
        pa.field("first_seen_date", pa.date32()),
        pa.field("last_seen_date", pa.date32()),
    ])
    pq.write_table(
        pa.table({f.name: pa.array([r.get(f.name) for r in people], type=f.type) for f in p_schema}, schema=p_schema),
        raw_dir / "people.parquet",
    )

    wo_schema = pa.schema([
        pa.field("witness_key", pa.string()),
        pa.field("field", pa.string()),
        pa.field("org_id", pa.string()),
    ])
    pq.write_table(
        pa.table({f.name: pa.array([r.get(f.name) for r in witness_orgs], type=f.type) for f in wo_schema}, schema=wo_schema),
        raw_dir / "witness_organizations.parquet",
    )

    o_schema = pa.schema([
        pa.field("org_id", pa.string()),
        pa.field("display_name", pa.string()),
        pa.field("kind", pa.string()),
    ])
    pq.write_table(
        pa.table({f.name: pa.array([r.get(f.name) for r in orgs], type=f.type) for f in o_schema}, schema=o_schema),
        raw_dir / "organizations.parquet",
    )

    oid_schema = pa.schema([
        pa.field("org_id", pa.string()),
        pa.field("scheme", pa.string()),
        pa.field("value", pa.string()),
    ])
    pq.write_table(
        pa.table({f.name: pa.array([r.get(f.name) for r in org_ids], type=f.type) for f in oid_schema}, schema=oid_schema),
        raw_dir / "organization_ids.parquet",
    )
    return raw_dir


def _wrow(
    idx: int,
    name: str,
    *,
    pk_idx: int | None = None,
    rank: str | None = None,
    position: str | None = None,
    organization: str | None = None,
    on_behalf_of: str | None = None,
    location: str | None = None,
    witness_type: str | None = None,
    bioguide_id: str | None = None,
    superseded_by: str | None = None,
    event_id: int | None = None,
    package_id: str | None = None,
) -> dict[str, Any]:
    return {
        "witness_key": _wk(idx),
        "person_key": _pk(idx if pk_idx is None else pk_idx) if pk_idx != -1 else None,
        "name": name,
        "rank": rank,
        "credentials": None,
        "position": position,
        "organization": organization,
        "on_behalf_of": on_behalf_of,
        "location": location,
        "witness_type": witness_type,
        "bioguide_id": bioguide_id,
        "matched_bioguide_id": None,
        "superseded_by": superseded_by,
        "event_id": event_id if event_id is not None else 1000 + idx,
        "package_id": package_id or f"CHRG-116hhrg{idx:05d}",
        "occasion": f"occ-{idx}",
        "last_listed_on": date(2020, 6, 1),
    }


def _write_synthetic_signals(path: Path, rows: list[dict[str, Any]]) -> Path:
    schema = pa.schema([
        pa.field("audience", pa.string()),
        pa.field("body_sha", pa.string()),
        pa.field("witness_key", pa.string()),
        pa.field("kind", pa.string()),
        pa.field("work_email_domains", pa.list_(pa.string())),
        pa.field("email_hmacs", pa.list_(pa.string())),
        pa.field("phone_hmacs", pa.list_(pa.string())),
        pa.field("address_hmacs", pa.list_(pa.string())),
        pa.field("orcids", pa.list_(pa.string())),
        pa.field("bar_admissions", pa.list_(pa.string())),
    ])
    pq.write_table(
        pa.table({f.name: pa.array([r.get(f.name) for r in rows], type=f.type) for f in schema}, schema=schema),
        path,
    )
    return path


# --- 1. Hygiene, Trailing Credentials & Zero-PII Name Cleaning Tests ------------------------------


def test_clean_witness_name_preserves_real_people_and_strips_credentials() -> None:
    """Protect `LaVerne Council`, rescue `Annette Parker Ed. D.`, and strip military/professional suffixes."""
    lc = mod.clean_witness_name("LaVerne Council")
    assert lc.display_name == "LaVerne Council"
    assert lc.normalized is not None and (lc.normalized.effective_given, lc.normalized.last) == ("laverne", "council")

    ap = mod.clean_witness_name("Annette Parker Ed. D.")
    assert ap.display_name == "Annette Parker"
    assert ap.normalized is not None and (ap.normalized.effective_given, ap.normalized.last) == ("annette", "parker")

    assert mod.clean_witness_name("Philip K. Russell USA Retired").display_name == "Philip K. Russell"
    assert mod.clean_witness_name("Maxwell S. Colon ( USA, Ret.)").display_name == "Maxwell S. Colon"
    assert mod.clean_witness_name("Beth McCoy, Esquire").display_name == "Beth McCoy"
    assert mod.clean_witness_name("YN1 Lauren Price").display_name == "Lauren Price"
    assert mod.clean_witness_name("Air Force Lieutenant General Thomas P. Stafford").display_name == "Thomas P. Stafford"
    assert mod.clean_witness_name("Colleen McNicholas, OB/GYN").display_name == "Colleen McNicholas"
    assert mod.clean_witness_name("Fred Tombar").display_name == "Fred Tombar"
    assert mod.clean_witness_name("Susa Bodine").display_name == "Susa Bodine"


def test_clean_witness_name_quarantines_dirty_multi_person_doc_and_pii_strings() -> None:
    """Multi-person names, doc headings, org names, and embedded emails/URLs/phones must NEVER mint."""
    dirty_cases = (
        "",
        "Michaele and Mr. Tareq Salahi",
        "TJ Glauthier and Dr. Jared Cohon",
        "U.S. Green Building Council",
        "National Veterans Council",
        "Council of Economic Advisers",
        "Timothy W. Manning to be Deputy Administrator for National Preparedness",
        "U.S. Department of Veterans Affairs: Bradley G. Mayes",
        "Longworth House Office Building. Member offices are requested to notify Will Rodriguez (Will.Rodriguez @mail.house.gov) by 4:30 p.m.",
        "Full Statement of the Hon. Gary Moore can be found at: http://docs.house.gov/meetings/GO/test.pdf The Hon. Jermaine Reed",
        "dated September 9 Articles",
        "Members of the 114th Congress",
        "AB 706 Fact Sheet",
        "Tyler Lybert; Accompanied by Ashleigh Nowakowski",
        "J. Smith",
        "Jane Doe 555-867-5309",
    )
    for raw in dirty_cases:
        res = mod.clean_witness_name(raw)
        assert res.display_name is None and res.normalized is None, f"Should have excluded dirty name: {raw!r} -> {res}"


def test_extract_witness_state_guards_washington_dc_and_george_washington() -> None:
    """NEVER map Washington, DC or George Washington University to WA."""
    assert mod.extract_witness_state("Washington, DC", None, None) == "DC"
    assert mod.extract_witness_state(None, "George Washington University", None) is None
    assert mod.extract_witness_state(None, "The Washington Post", None) is None
    assert mod.extract_witness_state("Seattle, Washington", None, None) == "WA"
    assert mod.extract_witness_state(None, "State of Washington Department of Ecology", None) == "WA"
    assert mod.extract_witness_state("Austin, TX", None, None) == "TX"


# --- 2. End-to-End Option A vs Option B, Admissions Schema, Exclusions & REF-085 ------------------


def test_build_option_a_vs_option_b_exclusions_admissions_and_zero_pii(tmp_path: Path) -> None:
    """Verify Option A (Tier 2C + Tier 2D), Option B (Tier 2E), admissions schema, REF-085,
    PII redaction in held rows, Stream 2A exclusion, and zero internal signal leaks.
    """
    raw_dir = _write_synthetic_ct_raw(
        tmp_path / "raw",
        witnesses=[
            # 1: Tier 2C single-appearance public official (LaVerne Council, government, witness_type=None!)
            _wrow(1, "LaVerne Council", position="CIO", organization="U.S. Department of Veterans Affairs", event_id=2001),
            # 2 & 3: Tier 2D repeat non-official witness (`Annette Parker Ed. D.` + `Annette Parker`, DIFFERENT CT person_keys!)
            _wrow(2, "Annette Parker Ed. D.", pk_idx=201, position="Executive Director", organization="AMTEC", event_id=2002),
            _wrow(3, "Annette Parker", pk_idx=202, position="Executive Director", organization="AMTEC", event_id=2003),
            # 4: Tier 2D bio-corroborated single-appearance witness (via internal_dedupe_signals.parquet)
            _wrow(4, "Elena Vance", position="Senior Fellow", organization="Civic Policy Lab", event_id=2004),
            # 5: Tier 2E 1-hearing institutional witness (deferred in Option A, admitted in Option B!)
            _wrow(5, "Marcus Sterling", position="Professor", organization="Midwest Research University", event_id=2005),
            # 6: 1-hearing bare witness (deferred in BOTH Option A and Option B)
            _wrow(6, "Clara Oswald", position="Citizen", organization=None, event_id=2006),
            # 7: Superseded row (MUST BE EXCLUDED)
            _wrow(7, "Superseded Official", organization="EPA", superseded_by=_wk(1), event_id=2007),
            # 8: record_material (MUST BE EXCLUDED)
            _wrow(8, "Statement Official", organization="EPA", witness_type="record_material", event_id=2008),
            # 9: Dirty PII name (MUST BE HELD with redacted email!)
            _wrow(9, "Notify Bob Jones (bob.jones@example.com) 555-123-4567", organization="EPA", event_id=2009),
            # 10: Excluded via Stream 2A WITNESS-LINKS-V2
            _wrow(10, "Linked Official", organization="EPA", event_id=2010),
        ],
        meetings=[
            {"event_id": 2001, "meeting_date": date(2016, 4, 12), "congress": 114},
            {"event_id": 2002, "meeting_date": date(2014, 5, 10), "congress": 113},
            {"event_id": 2003, "meeting_date": date(2017, 7, 19), "congress": 115},
            {"event_id": 2004, "meeting_date": date(2021, 3, 4), "congress": 117},
            {"event_id": 2005, "meeting_date": date(2019, 9, 11), "congress": 116},
            {"event_id": 2006, "meeting_date": date(2020, 2, 2), "congress": 116},
        ],
        witness_orgs=[
            {"witness_key": _wk(1), "field": "organization", "org_id": "org_va"},
            {"witness_key": _wk(2), "field": "organization", "org_id": "org_amtec"},
            {"witness_key": _wk(3), "field": "organization", "org_id": "org_amtec"},
            {"witness_key": _wk(5), "field": "organization", "org_id": "org_univ"},
            {"witness_key": _wk(9), "field": "organization", "org_id": "org_epa"},
            {"witness_key": _wk(10), "field": "organization", "org_id": "org_epa"},
        ],
        orgs=[
            {"org_id": "org_va", "display_name": "U.S. Department of Veterans Affairs", "kind": "government"},
            {"org_id": "org_amtec", "display_name": "AMTEC", "kind": "nonprofit_advocacy"},
            {"org_id": "org_univ", "display_name": "Midwest Research University", "kind": "research_or_university"},
            {"org_id": "org_epa", "display_name": "Environmental Protection Agency", "kind": "federal_agency"},
        ],
    )

    sig_path = _write_synthetic_signals(
        tmp_path / "internal_dedupe_signals.parquet",
        [
            {
                "audience": "internal_evidence_only",
                "body_sha": "a" * 64,
                "witness_key": _wk(4),
                "kind": "bio",
                "work_email_domains": ["secret-canary-domain.org"],
                "email_hmacs": ["deadbeef" * 8],
                "phone_hmacs": [],
                "address_hmacs": [],
                "orcids": [],
                "bar_admissions": [],
            }
        ],
    )

    # Synthetic Stream 2A WITNESS-LINKS-V2 directory excluding _wk(10).
    wl2_dir = tmp_path / "WITNESS-LINKS-V2"
    (wl2_dir / "out").mkdir(parents=True)
    pq.write_table(pa.table({"witness_key": [_wk(10)]}), wl2_dir / "out" / "wl2_lda_links.parquet")
    atomic_write_json(wl2_dir / "RECEIPTS.json", {"bundle": "WITNESS-LINKS-V2"})

    # Build Option A (default include_1h_institutional=False).
    bdir_a = tmp_path / "WPM-A"
    mod.build_witness_public_mint_bundle(
        raw_dir,
        bdir_a / "out",
        witness_links_v2_dir=wl2_dir,
        dedupe_signals_path=sig_path,
        receipts_path=bdir_a / "RECEIPTS.json",
        verify_pins=False,
    )
    bundle_a = mod.load_witness_public_mint_bundle(bdir_a, verify_receipts=True)
    assert bundle_a is not None

    ppl_a = {r["anchor_identifier"]: r for r in bundle_a.people.to_pylist()}
    assert set(ppl_a) == {_wk(1), _wk(2), _wk(4)}
    assert ppl_a[_wk(1)]["canonical_name"] == "LaVerne Council"
    assert ppl_a[_wk(1)]["admission_tier"] == mod.TIER_2C_PUBLIC_OFFICIAL
    assert ppl_a[_wk(1)]["primary_role"] == "hearing_witness"
    assert ppl_a[_wk(1)]["audience"] == "publishable"

    assert ppl_a[_wk(2)]["canonical_name"] == "Annette Parker"
    assert ppl_a[_wk(2)]["admission_tier"] == mod.TIER_2D_REPEAT_WITNESS
    assert ppl_a[_wk(2)]["cluster_size"] == 2
    assert ppl_a[_wk(2)]["distinct_hearing_count"] == 2

    assert ppl_a[_wk(4)]["canonical_name"] == "Elena Vance"
    assert ppl_a[_wk(4)]["admission_tier"] == mod.TIER_2D_BIO_CORROBORATED

    # Admissions table matches exact 13-column schema, 1:1 with minted anchors, strictly internal_evidence_only!
    assert bundle_a.admissions.schema.names == mod.WITNESS_PUBLIC_MINT_ADMISSIONS_SCHEMA.names
    adm_rows = bundle_a.admissions.to_pylist()
    assert {r["anchor_witness_key"] for r in adm_rows} == {_wk(1), _wk(2), _wk(4)}
    assert all(r["audience"] == "internal_evidence_only" for r in adm_rows)
    assert all(r["ruling"] == mod.WITNESS_PUBLICATION_V3 for r in adm_rows)
    assert all(r["method_version"] == mod.METHOD_MINT for r in adm_rows)
    assert all(len(r["source_sha256"]) == 64 for r in adm_rows)

    # Dedupe links: exact 1 spanning-tree edge (_wk(2) < _wk(3)) under Tier 2D repeat-dedupe!
    links_a = bundle_a.dedupe_links.to_pylist()
    assert len(links_a) == 1
    assert links_a[0]["left_source_identifier"] == _wk(2)
    assert links_a[0]["right_source_identifier"] == _wk(3)
    assert links_a[0]["method_version"] == mod.METHOD_REPEAT_DEDUPE

    # Held row for _wk(9) MUST redact email & phone PII!
    held_a = bundle_a.held_candidates.to_pylist()
    assert len(held_a) == 1 and held_a[0]["left_source_identifier"] == _wk(9)
    assert "@" not in held_a[0]["detail"] and "555-123-4567" not in held_a[0]["detail"]
    assert "[REDACTED:" in held_a[0]["detail"]

    # Zero internal dedupe signal leak anywhere in public tables!
    for tbl in (bundle_a.people, bundle_a.memberships, bundle_a.dedupe_links, bundle_a.admissions):
        blob = json.dumps(tbl.to_pylist(), default=str)
        assert "secret-canary-domain.org" not in blob
        assert "deadbeef" not in blob

    # Option B (`include_1h_institutional=True`) additionally admits _wk(5) (`Marcus Sterling`) while still deferring bare _wk(6)!
    bdir_b = tmp_path / "WPM-B"
    mod.build_witness_public_mint_bundle(
        raw_dir,
        bdir_b / "out",
        witness_links_v2_dir=wl2_dir,
        dedupe_signals_path=sig_path,
        include_1h_institutional=True,
        receipts_path=bdir_b / "RECEIPTS.json",
        verify_pins=False,
    )
    bundle_b = mod.load_witness_public_mint_bundle(bdir_b, verify_receipts=True)
    assert bundle_b is not None
    ppl_b = {r["anchor_identifier"]: r for r in bundle_b.people.to_pylist()}
    assert set(ppl_b) == {_wk(1), _wk(2), _wk(4), _wk(5)}
    assert ppl_b[_wk(5)]["admission_tier"] == mod.TIER_2E_INSTITUTIONAL_1H
    assert _wk(6) not in ppl_b


def test_ref085_person_key_as_witness_key_fails_closed(tmp_path: Path) -> None:
    """If a witness_key collides with any CT person_key, builder MUST raise ValueError (REF-085)."""
    bad_key = _pk(77)
    raw_dir = _write_synthetic_ct_raw(
        tmp_path / "raw",
        witnesses=[
            {
                **_wrow(1, "Ada Lovelace", organization="EPA", event_id=3001),
                "witness_key": bad_key,
                "person_key": bad_key,
            }
        ],
    )
    with pytest.raises(ValueError, match="no-person-key-as-witness-key"):
        mod.build_witness_public_mint_bundle(raw_dir, tmp_path / "out", verify_pins=False)


# --- 3. Intra-Witness Conflict, Temporal Gap (20y) & Mega-Org Guards ------------------------------


def test_intra_witness_guards_block_father_son_gap_middle_conflict_and_mega_org_homonyms(tmp_path: Path) -> None:
    """Verify:
    - 26-year gap (1999 vs 2025) does NOT merge (MAX_TEMPORAL_GAP_YEARS = 20).
    - Jr. vs Sr. does NOT merge.
    - John A. vs John B. does NOT merge.
    - Two unrelated `John Smith`s at `U.S. Army` without shared middle/role do NOT merge,
      while two `David Walker`s sharing Air Force + `Deputy Assistant Secretary for Science` DO merge!
    - Shared CT `person_key` across incompatible orgs (`David Walker` Air Force vs Georgetown) NEVER merges!
    """
    raw_dir = _write_synthetic_ct_raw(
        tmp_path / "raw",
        witnesses=[
            # 1 & 2: 26-year gap (1999 vs 2025) at same org -> MUST NOT merge!
            _wrow(1, "James Williams", organization="EPA", event_id=4001),
            _wrow(2, "James Williams", organization="EPA", event_id=4002),
            # 3 & 4: Jr vs Sr at same org -> MUST NOT merge!
            _wrow(3, "David Mallino Sr.", organization="Laborers Union", event_id=4003),
            _wrow(4, "David Mallino Jr.", organization="Laborers Union", event_id=4004),
            # 5 & 6: Middle initial conflict at same org -> MUST NOT merge!
            _wrow(5, "John A. Carter", organization="EPA", event_id=4005),
            _wrow(6, "John B. Carter", organization="EPA", event_id=4006),
            # 7 & 8: Mega-org (`U.S. Army`) homonyms without shared middle or sub-unit role -> MUST NOT merge!
            _wrow(7, "John Smith", rank="Captain", position="Platoon Leader", organization="U.S. Army", event_id=4007),
            _wrow(8, "John Smith", rank="Private", position="Infantryman", organization="U.S. Army", event_id=4008),
            # 9 & 10: Mega-org (`U.S. Air Force`) WITH shared distinctive role tokens -> MUST merge!
            _wrow(9, "David Walker", pk_idx=900, position="Deputy Assistant Secretary for Science and Technology", organization="U.S. Air Force", event_id=4009),
            _wrow(10, "David Walker", pk_idx=900, position="Deputy Assistant Secretary for Science and Engineering", organization="Department of the Air Force", event_id=4010),
            # 11: Different person mistakenly given SAME CT person_key=900 at Georgetown -> MUST NOT merge with 9 & 10!
            _wrow(11, "David A. Walker", pk_idx=900, position="Professor", organization="Georgetown University", event_id=4011),
        ],
        meetings=[
            {"event_id": 4001, "meeting_date": date(1999, 5, 1), "congress": 106},
            {"event_id": 4002, "meeting_date": date(2025, 5, 1), "congress": 119},
            {"event_id": 4003, "meeting_date": date(2010, 5, 1), "congress": 111},
            {"event_id": 4004, "meeting_date": date(2012, 5, 1), "congress": 112},
            {"event_id": 4005, "meeting_date": date(2015, 5, 1), "congress": 114},
            {"event_id": 4006, "meeting_date": date(2016, 5, 1), "congress": 114},
            {"event_id": 4007, "meeting_date": date(2015, 5, 1), "congress": 114},
            {"event_id": 4008, "meeting_date": date(2016, 5, 1), "congress": 114},
            {"event_id": 4009, "meeting_date": date(2014, 5, 1), "congress": 113},
            {"event_id": 4010, "meeting_date": date(2015, 5, 1), "congress": 114},
            {"event_id": 4011, "meeting_date": date(2015, 6, 1), "congress": 114},
        ],
        witness_orgs=[
            {"witness_key": _wk(1), "field": "organization", "org_id": "o_epa"},
            {"witness_key": _wk(2), "field": "organization", "org_id": "o_epa"},
            {"witness_key": _wk(3), "field": "organization", "org_id": "o_lu"},
            {"witness_key": _wk(4), "field": "organization", "org_id": "o_lu"},
            {"witness_key": _wk(5), "field": "organization", "org_id": "o_epa"},
            {"witness_key": _wk(6), "field": "organization", "org_id": "o_epa"},
            {"witness_key": _wk(7), "field": "organization", "org_id": "o_army"},
            {"witness_key": _wk(8), "field": "organization", "org_id": "o_army"},
            {"witness_key": _wk(9), "field": "organization", "org_id": "o_af"},
            {"witness_key": _wk(10), "field": "organization", "org_id": "o_af"},
            {"witness_key": _wk(11), "field": "organization", "org_id": "o_gt"},
        ],
        orgs=[
            {"org_id": "o_epa", "display_name": "Environmental Protection Agency", "kind": "federal_agency"},
            {"org_id": "o_lu", "display_name": "Laborers Union", "kind": "labor_union"},
            {"org_id": "o_army", "display_name": "U.S. Army", "kind": "government"},
            {"org_id": "o_af", "display_name": "U.S. Air Force", "kind": "government"},
            {"org_id": "o_gt", "display_name": "Georgetown University", "kind": "research_or_university"},
        ],
    )

    bdir = tmp_path / "WPM"
    mod.build_witness_public_mint_bundle(raw_dir, bdir / "out", receipts_path=bdir / "RECEIPTS.json", verify_pins=False)
    bundle = mod.load_witness_public_mint_bundle(bdir, verify_receipts=True)
    assert bundle is not None

    links = {(r["left_source_identifier"], r["right_source_identifier"]) for r in bundle.dedupe_links.to_pylist()}
    assert links == {(_wk(9), _wk(10))}
    assert bundle.dedupe_links.to_pylist()[0]["method_version"] == mod.METHOD_OFFICIAL_DEDUPE
    # _wk(11) (Georgetown 1h non-official) was NOT merged into David Walker (Air Force) and stayed deferred!
    admitted_ids = set(bundle.memberships["source_identifier"].to_pylist())
    assert _wk(11) not in admitted_ids


# --- 4. Reserved Witness Keys Re-Anchoring, MST Hub Partitioning & Admissions Sync ----------------


def test_reserved_witness_keys_reanchor_split_mst_hub_and_sync_admissions(tmp_path: Path) -> None:
    """Mirror of `fec_candidates` P1-2: when `reserved_witness_keys` hits (a) an anchor or (b) a
    degree-2 MST hub, `build_witness_public_mint_landing` MUST re-anchor/sub-partition surviving
    unreserved IDs, synchronize `result.admissions`, preserve primary `valid_from` (0 NULLs),
    and emit ZERO 0-judgement multi-ID entities.
    """
    # 3-node chain cluster A -- B -- C via org_1 (A-B) and org_2 (B-C) where B switches orgs with full middle name!
    # Wait: use bio signals to wire exact A-B and B-C without direct A-C edge!
    raw_dir = _write_synthetic_ct_raw(
        tmp_path / "raw",
        witnesses=[
            _wrow(1, "Carmen Delgado", position="Director", organization="Pacific Energy Bureau", event_id=5001),
            _wrow(2, "Carmen Delgado", position="Director", organization="Federal Grid Commission", event_id=5002),
            _wrow(3, "Carmen Delgado", position="Director", organization="Western Water Authority", event_id=5003),
        ],
        meetings=[
            {"event_id": 5001, "meeting_date": date(2016, 1, 15), "congress": 114},
            {"event_id": 5002, "meeting_date": date(2018, 3, 20), "congress": 115},
            {"event_id": 5003, "meeting_date": date(2020, 6, 10), "congress": 116},
        ],
        witness_orgs=[
            {"witness_key": _wk(1), "field": "organization", "org_id": "o1"},
            {"witness_key": _wk(2), "field": "organization", "org_id": "o2"},
            {"witness_key": _wk(3), "field": "organization", "org_id": "o3"},
        ],
        orgs=[
            {"org_id": "o1", "display_name": "Pacific Energy Bureau", "kind": "federal_agency"},
            {"org_id": "o2", "display_name": "Federal Grid Commission", "kind": "federal_agency"},
            {"org_id": "o3", "display_name": "Western Water Authority", "kind": "federal_agency"},
        ],
    )
    sig_path = _write_synthetic_signals(
        tmp_path / "signals.parquet",
        [
            {"audience": "internal_evidence_only", "body_sha": "1" * 64, "witness_key": _wk(1), "kind": "bio",
             "work_email_domains": [], "email_hmacs": ["hmac_ab"], "phone_hmacs": [], "address_hmacs": [], "orcids": [], "bar_admissions": []},
            {"audience": "internal_evidence_only", "body_sha": "2" * 64, "witness_key": _wk(2), "kind": "bio",
             "work_email_domains": [], "email_hmacs": ["hmac_ab", "hmac_bc"], "phone_hmacs": [], "address_hmacs": [], "orcids": [], "bar_admissions": []},
            {"audience": "internal_evidence_only", "body_sha": "3" * 64, "witness_key": _wk(3), "kind": "bio",
             "work_email_domains": [], "email_hmacs": ["hmac_bc"], "phone_hmacs": [], "address_hmacs": [], "orcids": [], "bar_admissions": []},
        ],
    )
    bdir = tmp_path / "WPM"
    mod.build_witness_public_mint_bundle(
        raw_dir,
        bdir / "out",
        dedupe_signals_path=sig_path,
        receipts_path=bdir / "RECEIPTS.json",
        verify_pins=False,
    )
    bundle = mod.load_witness_public_mint_bundle(bdir, verify_receipts=True)
    assert bundle is not None and bundle.people.num_rows == 1 and bundle.dedupe_links.num_rows == 2

    # Baseline (no reserved): 1 entity anchored at _wk(1), 0 NULL valid_from, 1 admissions row.
    land_0 = mod.build_witness_public_mint_landing(bundle)
    assert land_0.people_landing.entities.num_rows == 1
    assert land_0.people_landing.identifiers["valid_from"].null_count == 0
    assert land_0.admissions["anchor_witness_key"].to_pylist() == [_wk(1)]
    assert land_0.claims_bulk.num_rows == 3
    assert len(land_0.judgements) == 2

    # Case A: Anchor _wk(1) reserved -> surviving {_wk(2), _wk(3)} stay connected, re-anchored on _wk(2)!
    land_a = mod.build_witness_public_mint_landing(bundle, reserved_witness_keys={_wk(1)})
    assert land_a.people_landing.entities.num_rows == 1
    assert land_a.people_landing.entities["anchor_identifier"].to_pylist() == [_wk(2)]
    assert set(land_a.people_landing.identifiers["source_identifier"].to_pylist()) == {_wk(2), _wk(3)}
    assert land_a.people_landing.identifiers["valid_from"].null_count == 0
    assert land_a.admissions["anchor_witness_key"].to_pylist() == [_wk(2)]
    assert land_a.admissions["appearance_count"].to_pylist() == [2]
    assert land_a.claims_bulk.num_rows == 2
    assert len(land_a.judgements) == 1
    assert {land_a.judgements[0]["left"][1], land_a.judgements[0]["right"][1]} == {_wk(2), _wk(3)}

    # Case B: Degree-2 MST hub _wk(2) reserved -> {_wk(1), _wk(3)} split into TWO singleton entities + 2 admissions rows!
    land_b = mod.build_witness_public_mint_landing(bundle, reserved_witness_keys={_wk(2)})
    assert land_b.people_landing.entities.num_rows == 2
    assert set(land_b.people_landing.entities["anchor_identifier"].to_pylist()) == {_wk(1), _wk(3)}
    assert set(land_b.people_landing.identifiers["source_identifier"].to_pylist()) == {_wk(1), _wk(3)}
    assert land_b.people_landing.identifiers["valid_from"].null_count == 0
    assert set(land_b.admissions["anchor_witness_key"].to_pylist()) == {_wk(1), _wk(3)}
    assert land_b.admissions["appearance_count"].to_pylist() == [1, 1]
    assert land_b.claims_bulk.num_rows == 2
    assert len(land_b.judgements) == 0

    # Case C: All 3 reserved -> 0 entities, 0 admissions, 0 judgements!
    land_c = mod.build_witness_public_mint_landing(bundle, reserved_witness_keys={_wk(1), _wk(2), _wk(3)})
    assert land_c.people_landing.entities.num_rows == 0
    assert land_c.admissions.num_rows == 0
    assert len(land_c.judgements) == 0


def test_reserved_witness_keys_drops_stale_tier2d_repeat_singleton_and_recomputes_basis(tmp_path: Path) -> None:
    """P1-1 regression: when `reserved_witness_keys` splits a `tier_2d_repeat_witness` cluster,
    any surviving 1-hearing non-official non-bio singleton MUST be dropped (never admitted with stale
    `repeat_hearings:N`), while surviving >=2-hearing sub-clusters MUST recompute `repeat_hearings:K`.
    """
    # 4-appearance non-official repeat witness chain across 4 distinct hearings:
    # _wk(1) -- _wk(2) -- _wk(3) -- _wk(4) (all via org_a/org_b/org_c bridged by distinct hearings).
    raw_dir = _write_synthetic_ct_raw(
        tmp_path / "raw",
        witnesses=[
            _wrow(1, "Elena Morales", position="Fellow", organization="Civic Policy Lab", event_id=7001),
            _wrow(2, "Elena Morales", position="Fellow", organization="Civic Policy Lab", event_id=7002),
            _wrow(3, "Elena Morales", position="Director", organization="Civic Policy Lab", event_id=7003),
            _wrow(4, "Elena Morales", position="Director", organization="Civic Policy Lab", event_id=7004),
        ],
        meetings=[
            {"event_id": 7001, "meeting_date": date(2016, 2, 10), "congress": 114},
            {"event_id": 7002, "meeting_date": date(2017, 5, 14), "congress": 115},
            {"event_id": 7003, "meeting_date": date(2018, 9, 22), "congress": 115},
            {"event_id": 7004, "meeting_date": date(2020, 3, 18), "congress": 116},
        ],
        witness_orgs=[
            {"witness_key": _wk(1), "field": "organization", "org_id": "o_civic"},
            {"witness_key": _wk(2), "field": "organization", "org_id": "o_civic"},
            {"witness_key": _wk(3), "field": "organization", "org_id": "o_civic"},
            {"witness_key": _wk(4), "field": "organization", "org_id": "o_civic"},
        ],
        orgs=[{"org_id": "o_civic", "display_name": "Civic Policy Lab", "kind": "nonprofit"}],
    )
    bdir = tmp_path / "WPM"
    mod.build_witness_public_mint_bundle(raw_dir, bdir / "out", receipts_path=bdir / "RECEIPTS.json", verify_pins=False)
    bundle = mod.load_witness_public_mint_bundle(bdir, verify_receipts=True)
    assert bundle is not None and bundle.people.num_rows == 1
    assert bundle.people["admission_tier"].to_pylist() == [mod.TIER_2D_REPEAT_WITNESS]
    assert bundle.people["admission_basis"].to_pylist() == ["repeat_hearings:4"]

    # Find the degree-2 MST hub that connects a singleton leaf to a 2-node branch (or reserve 2 nodes so
    # 1 singleton survives in one scenario and a 2-hearing subcluster survives in another).
    edges = [
        (r["left_source_identifier"], r["right_source_identifier"]) for r in bundle.dedupe_links.to_pylist()
    ]
    assert len(edges) == 3
    deg: dict[str, int] = {_wk(i): 0 for i in (1, 2, 3, 4)}
    for u, v in edges:
        deg[u] += 1
        deg[v] += 1
    hubs = sorted(w for w, d in deg.items() if d >= 2)
    assert hubs

    # Case 1: Reserve 3 of the 4 nodes -> single surviving non-official leaf MUST be dropped (0 admitted)!
    land_drop = mod.build_witness_public_mint_landing(bundle, reserved_witness_keys={_wk(1), _wk(2), _wk(3)})
    assert land_drop.people_landing.entities.num_rows == 0
    assert land_drop.admissions.num_rows == 0
    assert land_drop.stats["net_new_people:dropped_sub_repeat_singleton"] == 1

    # Case 2: Reserve one leaf (_wk(4)) and check if reserving a hub splits into singleton + 2-node branch
    # OR reserve 2 nodes leaving one connected pair -> surviving 2-hearing subcluster MUST recompute `repeat_hearings:2`!
    connected_pair = edges[0]
    other_two = {_wk(1), _wk(2), _wk(3), _wk(4)} - set(connected_pair)
    land_pair = mod.build_witness_public_mint_landing(bundle, reserved_witness_keys=other_two)
    assert land_pair.people_landing.entities.num_rows == 1
    assert land_pair.admissions.num_rows == 1
    assert land_pair.admissions["admission_tier"].to_pylist() == [mod.TIER_2D_REPEAT_WITNESS]
    assert land_pair.admissions["admission_basis"].to_pylist() == ["repeat_hearings:2"]
    assert land_pair.admissions["distinct_hearing_count"].to_pylist() == [2]
    assert len(land_pair.judgements) == 1

    # Case 3: If the MST is a path (a-b-c-d), reserving b leaves {a} (dropped!) + {c, d} (recomputed repeat_hearings:2!).
    adj: dict[str, set[str]] = {_wk(i): set() for i in (1, 2, 3, 4)}
    for u, v in edges:
        adj[u].add(v)
        adj[v].add(u)
    path_hub = next((w for w in hubs if any(deg[nb] == 1 for nb in adj[w]) and any(deg[nb] >= 2 for nb in adj[w])), None)
    if path_hub is not None:
        land_split = mod.build_witness_public_mint_landing(bundle, reserved_witness_keys={path_hub})
        assert land_split.people_landing.entities.num_rows == 1
        assert land_split.admissions.num_rows == 1
        assert land_split.admissions["admission_basis"].to_pylist() == ["repeat_hearings:2"]
        assert land_split.stats["net_new_people:dropped_sub_repeat_singleton"] == 1


def test_p0_mega_org_inverted_ct_names_and_2token_overlap_and_shifted_org_guards(tmp_path: Path) -> None:
    """Round-1 blind-review P0-1, P0-2, P0-3, and P1-2 regressions:
    - P0-1: Zero dead entries in `MEGA_ORG_STRINGS`; all 15 Cabinet depts + 6 military branches
      (including inverted CT `Health and Human Services Department` / `Veterans Affairs Department`)
      block `Commander Jonathan White` (USPHS/HHS) <-> `Dr. Jon White` (ONC/HHS) false merge.
    - P0-2: `GENERIC_TOKEN_PAIRS` + 2-token `ct_org_kind` guard block `William Smith` (NIHB) <->
      `William Smith` (IHS); bare `of Nevada` normalizes into `GENERIC_ORGS`.
    - P0-3: Non-person orgs (`Gold Star Wives of America`, `Independent Community Bankers of America`,
      `CarriageOaks Partners`, `Port of New Orleans`, `Bread for the World`, `Homes For Our Troops`,
      `Commercial Space Transportation`), single-token `Corrigan-Curay`, `Bryan Hubbell Memorandum`,
      and shifted-column `position="Inc."` / `<bullet>` rows are quarantined cleanly, while
      `INVITED - Ms. Maureen Wylie` cleans to `Maureen Wylie`.
    - P1-2: Embedded mid-roles (`Bob Principal Americas Cyber Leader Sydow`, `Hilda Gay of Somerset Legg`),
      duplicated surnames (`Thomas S. Blanton Blanton`, `Jainey Jainey Bavishi`, `Edward R. Reese, Jr. Jr`),
      asterisks (`Alejandro Moreno*`), unpaired quotes (`Michael "Mac McCurry`), expanded prefixes & creds
      (`Deputy Chief`, `Chairman`, `Attorney General`, `First Class`, `Special Agent`, `MPP`, `MA`, `PT, DPT`,
      `PE, PLS`, `REHS`, `R. Ph.`, `MHSA`, `PWLF`, `CCM`), while protecting `Fiona Ma`, `Chi Chi Wu`, `Hassan Hassan`.
    """
    # P0-1: Zero dead entries in MEGA_ORG_STRINGS & all 3 canonical forms covered.
    for entry in mod.MEGA_ORG_STRINGS:
        assert mod.normalize_witness_org(entry) == entry, f"Dead MEGA_ORG_STRINGS entry: {entry!r}"
    for form in (
        "U.S. Department of Health and Human Services",
        "Department of Health and Human Services",
        "Health and Human Services Department",
        "Veterans Affairs Department",
        "U.S. Space Force",
        "Space Force Department",
    ):
        assert mod.normalize_witness_org(form) in mod.MEGA_ORG_STRINGS

    # P0-2: Bare "of Nevada" -> GENERIC_ORGS; NIHB/IHS blocked from 2-token overlap.
    assert mod.normalize_witness_org("of Nevada") in mod.GENERIC_ORGS
    assert mod._distinctive_org_tokens(mod.normalize_witness_org("National Indian Health Board")) == frozenset()
    assert mod._distinctive_org_tokens(mod.normalize_witness_org("Indian Health Service")) == frozenset()
    assert frozenset({"california", "university"}) in mod.GENERIC_TOKEN_PAIRS
    assert frozenset({"new", "york"}) in mod.GENERIC_TOKEN_PAIRS

    # P0-3 + P1-2 name hygiene & cleaning assertions.
    for bad in (
        "Gold Star Wives of America",
        "Independent Community Bankers of America",
        "CarriageOaks Partners",
        "Port of New Orleans",
        "Bread for the World",
        "Homes For Our Troops",
        "Commercial Space Transportation",
        "Corrigan-Curay",
        "Bryan Hubbell Memorandum",
        "Gerald CEO Archipelago Putnam",
        "Bill CEO McQueary Henry",
        "Bob Principal Americas Cyber Leader Sydow",
        "Juan Carlos Senior Advisor Zarate",
        "Hilda Gay of Somerset Legg",
        "Mark of Canton Rey",
    ):
        assert mod.clean_witness_name(bad).display_name is None, f"Failed to quarantine {bad!r}"

    for raw_name, expected_name in (
        ("INVITED - Ms. Maureen Wylie", "Maureen Wylie"),
        ("Alejandro Moreno (Invited)*", "Alejandro Moreno"),
        ('Michael "Mac McCurry', "Michael McCurry"),
        ('Withelma "T" Ortiz Walker Pettigrew', "Withelma Ortiz Walker Pettigrew"),
        ("Thomas S. Blanton Blanton", "Thomas S. Blanton"),
        ("Denis McDonough McDonough", "Denis McDonough"),
        ("Jainey Jainey Bavishi", "Jainey Bavishi"),
        ("Edward R. Reese, Jr. Jr", "Edward R. Reese, Jr."),
        ("Chi Chi Wu", "Chi Chi Wu"),
        ("Hassan Hassan", "Hassan Hassan"),
        ("Fiona Ma", "Fiona Ma"),
        ("Abigail Echo-Hawk MA", "Abigail Echo-Hawk"),
        ("Sandra Norby, PT, DPT", "Sandra Norby"),
        ("Robert F. Scott PE, PLS", "Robert F. Scott"),
        ("Jane Doe MPP", "Jane Doe"),
        ("John Doe REHS", "John Doe"),
        ("Mary Smith R. Ph.", "Mary Smith"),
        ("Paul Brown MHSA", "Paul Brown"),
        ("Sam Lee PWLF", "Sam Lee"),
        ("Dennis Milsten, CCM", "Dennis Milsten"),
        ("Deputy Chief Jane Roe", "Jane Roe"),
        ("Chairman Robert Smith", "Robert Smith"),
        ("Attorney General Merrick Garland", "Merrick Garland"),
        ("First Class Michael Horwath", "Michael Horwath"),
        ("Special Agent Terry Bohan", "Terry Bohan"),
    ):
        got = mod.clean_witness_name(raw_name)
        assert got.display_name == expected_name, f"{raw_name!r} -> {got.display_name!r} != {expected_name!r}"

    # End-to-end synthetic bundle check for P0-1, P0-2, P0-3, and P1-2 canonical selection!
    raw_dir = _write_synthetic_ct_raw(
        tmp_path / "raw_p0",
        witnesses=[
            # P0-1: Two distinct HHS witnesses (Jonathan White USPHS vs Jon White ONC) -> MUST NOT MERGE!
            _wrow(1, "Jonathan White", rank="Commander", position=None,
                  organization="United States Public Health Service Commissioned Corps, U.S. Department of Health and Human Services", event_id=8001),
            _wrow(2, "Jon White", position="Deputy National Coordinator for Health Information Technology",
                  organization="Office of the National Coordinator, U.S. Department of Health and Human Services, Washington, DC", event_id=8002),
            # P0-2: Two distinct William Smiths (NIHB vs IHS) -> MUST NOT MERGE!
            _wrow(3, "William Smith", position="Chairman and Alaska Area Representative",
                  organization="National Indian Health Board", event_id=8003),
            _wrow(4, "William Smith", position="Deputy Director",
                  organization="Indian Health Service", event_id=8004),
            # P0-2: Two-token org overlap across different ct_org_kind (nonprofit vs government) without middle/role -> MUST NOT MERGE!
            _wrow(5, "Karen Miller", position="Policy Analyst", organization="Appalachian Forestry Alliance", event_id=8005),
            _wrow(6, "Karen Miller", position="Regional Officer", organization="Appalachian Forestry Bureau", event_id=8006),
            # P0-3: Shifted-column org rows (`Inc.` and `<bullet>`) -> MUST BE QUARANTINED!
            _wrow(7, "Gold Star Wives of America", position="Inc.", organization="Kathryn A. Witt", event_id=8007),
            _wrow(8, "Commercial Space Transportation", position="Federal Aviation Administration <bullet>Heather Krause",
                  organization="Director, GAO", event_id=8008),
            # P0-3: INVITED - Ms. Maureen Wylie -> cleaned to Maureen Wylie!
            _wrow(9, "INVITED - Ms. Maureen Wylie", position="Chief", organization="NOAA", event_id=8009),
            # P1-2: Bob Sydow clean rows + corrupted mid-role splice -> clean "Bob Sydow" minted, splice quarantined!
            _wrow(10, "Bob Sydow", position="Principal", organization="Ernst & Young LLP", event_id=8010),
            _wrow(11, "Bob Principal Americas Cyber Leader Sydow", position=None, organization="Ernst & Young LLP", event_id=8011),
            _wrow(12, "Bob Sydow", position="Principal", organization="Ernst & Young LLP", event_id=8012),
        ],
        meetings=[{"event_id": 8000 + i, "meeting_date": date(2016 + (i % 5), 4, 10), "congress": 115} for i in range(1, 13)],
        witness_orgs=[
            {"witness_key": _wk(1), "field": "organization", "org_id": "o_hhs"},
            {"witness_key": _wk(2), "field": "organization", "org_id": "o_hhs"},
            {"witness_key": _wk(3), "field": "organization", "org_id": "o_nihb"},
            {"witness_key": _wk(4), "field": "organization", "org_id": "o_ihs"},
            {"witness_key": _wk(5), "field": "organization", "org_id": "o_br_np"},
            {"witness_key": _wk(6), "field": "organization", "org_id": "o_br_gov"},
            {"witness_key": _wk(7), "field": "organization", "org_id": "o_gsw"},
            {"witness_key": _wk(8), "field": "organization", "org_id": "o_faa"},
            {"witness_key": _wk(9), "field": "organization", "org_id": "o_noaa"},
            {"witness_key": _wk(10), "field": "organization", "org_id": "o_ey"},
            {"witness_key": _wk(11), "field": "organization", "org_id": "o_ey"},
            {"witness_key": _wk(12), "field": "organization", "org_id": "o_ey"},
        ],
        orgs=[
            {"org_id": "o_hhs", "display_name": "Health and Human Services Department", "kind": "government"},
            {"org_id": "o_nihb", "display_name": "National Indian Health Board", "kind": None},
            {"org_id": "o_ihs", "display_name": "Indian Health Service", "kind": "government"},
            {"org_id": "o_br_np", "display_name": "Appalachian Forestry Alliance", "kind": "nonprofit"},
            {"org_id": "o_br_gov", "display_name": "Appalachian Forestry Bureau", "kind": "government"},
            {"org_id": "o_gsw", "display_name": "Gold Star Wives of America", "kind": "nonprofit"},
            {"org_id": "o_faa", "display_name": "Federal Aviation Administration", "kind": "government"},
            {"org_id": "o_noaa", "display_name": "National Oceanic and Atmospheric Administration", "kind": "government"},
            {"org_id": "o_ey", "display_name": "Ernst & Young LLP", "kind": "private"},
        ],
    )
    bdir = tmp_path / "WPM_P0"
    mod.build_witness_public_mint_bundle(raw_dir, bdir / "out", receipts_path=bdir / "RECEIPTS.json", verify_pins=False)
    bundle = mod.load_witness_public_mint_bundle(bdir, verify_receipts=True)
    assert bundle is not None

    links = {(r["left_source_identifier"], r["right_source_identifier"]) for r in bundle.dedupe_links.to_pylist()}
    # ONLY Bob Sydow (_wk(10) <-> _wk(12)) should merge! Zero false merges on Jonathan/Jon White, William Smith, or Karen Miller!
    assert links == {(_wk(10), _wk(12))}
    canon_names = set(bundle.people["canonical_name"].to_pylist())
    assert "Maureen Wylie" in canon_names
    assert "Bob Sydow" in canon_names
    assert "Bob Principal Americas Cyber Leader Sydow" not in canon_names
    assert "Gold Star Wives of America" not in canon_names
    assert "Commercial Space Transportation" not in canon_names
    held_ids = set(bundle.held_candidates["left_source_identifier"].to_pylist())
    assert {_wk(7), _wk(8), _wk(11)}.issubset(held_ids)


# --- 5. Fail-Closed Bundle Loader & Receipt Verification Tests ------------------------------------


def test_fail_closed_loader_pins_partial_missing_keys_bad_bytes_and_tamper(tmp_path: Path) -> None:
    """Verify `load_witness_public_mint_bundle` returns None on empty Pins and fails closed on
    partial pins, missing receipt keys, None/bool `bytes`, and SHA-256 mismatch.
    """
    assert mod.load_witness_public_mint_bundle(Pins({}, key=("test", "empty"))) is None

    raw_dir = _write_synthetic_ct_raw(
        tmp_path / "raw",
        witnesses=[_wrow(1, "LaVerne Council", organization="VA", event_id=6001)],
        meetings=[{"event_id": 6001, "meeting_date": date(2016, 4, 12), "congress": 114}],
        witness_orgs=[{"witness_key": _wk(1), "field": "organization", "org_id": "o_va"}],
        orgs=[{"org_id": "o_va", "display_name": "U.S. Department of Veterans Affairs", "kind": "government"}],
    )
    bdir = tmp_path / "WPM"
    mod.build_witness_public_mint_bundle(raw_dir, bdir / "out", receipts_path=bdir / "RECEIPTS.json", verify_pins=False)

    # Materialize minimal valid audit JSONs and refresh receipts.
    audit_dir = bdir / "audit"
    audit_dir.mkdir(parents=True, exist_ok=True)
    for akey, stratum in (
        ("official_dedupe_audit", mod.STRATUM_OFFICIAL_DEDUPE),
        ("repeat_dedupe_audit", mod.STRATUM_REPEAT_DEDUPE),
    ):
        atomic_write_json(
            audit_dir / mod.AUDIT_FILENAMES[akey],
            {"stratum": stratum, "N_h": 1, "n": 1, "successes": 1, "errors": 0, "census": True, "samples": []},
        )
    mod.refresh_receipts_with_audits(bdir)

    def _build_pins() -> dict[str, BundleFile]:
        files: dict[str, Path] = {
            mod.WPM_PIN_KEYS["receipts"]: bdir / "RECEIPTS.json",
            **{mod.WPM_PIN_KEYS[k]: bdir / "out" / fname for k, fname in mod.OUTPUT_FILENAMES.items()},
            **{mod.WPM_AUDIT_PIN_KEYS[k]: bdir / "audit" / fname for k, fname in mod.AUDIT_FILENAMES.items()},
        }
        out: dict[str, BundleFile] = {}
        for pkey, fpath in files.items():
            raw = fpath.read_bytes()
            out[pkey] = BundleFile(
                name=pkey,
                bundle=mod.BUNDLE_NAME,
                path=fpath,
                sha256=sha256_bytes(raw),
                byte_size=len(raw),
                source_url=None,
                fetched_at="2026-12-08T12:00:00Z",
            )
        return out

    full_pins = _build_pins()
    loaded = mod.load_witness_public_mint_bundle(Pins(full_pins, key=("test", str(bdir))), verify_receipts=True)
    assert loaded is not None and loaded.people.num_rows == 1 and loaded.admissions.num_rows == 1

    # Partial pins (drop admissions or drop one audit pin) -> ValueError!
    partial = dict(full_pins)
    partial.pop(mod.WPM_PIN_KEYS["admissions"])
    with pytest.raises(ValueError, match="incomplete"):
        mod.load_witness_public_mint_bundle(Pins(partial, key=("test", "partial")))

    partial_aud = dict(full_pins)
    partial_aud.pop(mod.WPM_AUDIT_PIN_KEYS["repeat_dedupe_audit"])
    with pytest.raises(ValueError, match="incomplete"):
        mod.load_witness_public_mint_bundle(Pins(partial_aud, key=("test", "partial_aud")))

    # Receipt bytes None or bool -> ValueError!
    assert mod._receipt_bytes_match({"bytes": None}, 10) is False
    assert mod._receipt_bytes_match({"bytes": True}, 1) is False
    assert mod._receipt_bytes_match({"bytes": 10}, 10) is True

    receipts_orig = json.loads((bdir / "RECEIPTS.json").read_text(encoding="utf-8"))
    # Tamper bytes to None in RECEIPTS.json.
    bad_none = json.loads(json.dumps(receipts_orig))
    bad_none["outputs"][0]["bytes"] = None
    atomic_write_json(bdir / "RECEIPTS.json", bad_none)
    with pytest.raises(ValueError):
        mod.load_witness_public_mint_bundle(bdir, verify_receipts=True)

    # Missing required output key (`admissions`) in RECEIPTS.json -> ValueError!
    bad_miss = json.loads(json.dumps(receipts_orig))
    bad_miss["outputs"] = [e for e in bad_miss["outputs"] if e["name"] != "admissions"]
    atomic_write_json(bdir / "RECEIPTS.json", bad_miss)
    with pytest.raises(ValueError, match="missing required output key"):
        mod.load_witness_public_mint_bundle(bdir, verify_receipts=True)

    # Restore valid receipts, then tamper a Parquet file byte -> ValueError!
    atomic_write_json(bdir / "RECEIPTS.json", receipts_orig)
    (bdir / "out" / mod.OUTPUT_FILENAMES["admissions"]).write_bytes(b"corrupted")
    with pytest.raises(ValueError):
        mod.load_witness_public_mint_bundle(bdir, verify_receipts=True)


# --- 6. Live Materialized Bundle Contract, Zero-PII, Audit & RAM Verification ---------------------


def test_live_bundle_receipts_audits_admissions_zero_pii_and_tracemalloc() -> None:
    """When `SPICYENTITIES_BUNDLES_ROOT` points to a materialized `WITNESS-PUBLIC-MINT` bundle,
    verify receipts, admissions 1:1 parity, zero digits/PII, audit digests, and `tracemalloc < 50 MiB`.
    """
    live_dir = _live_bundle_dir()
    if live_dir is None:
        pytest.skip("SPICYENTITIES_BUNDLES_ROOT not set or WITNESS-PUBLIC-MINT bundle not materialized")

    bundle = mod.load_witness_public_mint_bundle(live_dir, verify_receipts=True)
    assert bundle is not None
    assert bundle.people.num_rows >= 20_000
    assert bundle.admissions.num_rows == bundle.people.num_rows
    assert bundle.memberships["valid_from"].null_count == 0

    # Admissions 1:1 parity & internal_evidence_only invariant.
    assert set(bundle.admissions["anchor_witness_key"].to_pylist()) == set(
        bundle.people["anchor_identifier"].to_pylist()
    )
    assert set(bundle.admissions["audience"].to_pylist()) == {mod.INTERNAL_AUDIENCE}
    assert set(bundle.admissions["ruling"].to_pylist()) == {mod.WITNESS_PUBLICATION_V3}

    # Strict `left < right` on every dedupe judgement pair.
    for li, ri in zip(
        bundle.dedupe_links["left_source_identifier"].to_pylist(),
        bundle.dedupe_links["right_source_identifier"].to_pylist(),
        strict=True,
    ):
        assert li < ri, f"Pair order violation: {li} >= {ri}"

    # Zero digits or PII across ALL emitted canonical names & aliases; verify unified repeat careers & zero dirty leaks.
    digit_re = re.compile(r"\d")
    all_names: set[str] = set()
    for cn, aliases in zip(
        bundle.people["canonical_name"].to_pylist(),
        bundle.people["aliases"].to_pylist(),
        strict=True,
    ):
        all_names.add(cn)
        assert not digit_re.search(cn), f"Digit leaked in canonical_name: {cn!r}"
        mod.assert_no_emitted_pii(cn, context="live_canonical")
        for al in aliases or ():
            all_names.add(al)
            assert not digit_re.search(al), f"Digit leaked in alias: {al!r}"
            mod.assert_no_emitted_pii(al, context="live_alias")
    assert "Gene L. Dodaro" in all_names
    assert "Anthony S. Fauci" in all_names
    assert "Max Stier" in all_names
    for forbidden_name in (
        "Pending Nominations",
        "Congressional Research Service",
        "Gold Star Wives of America",
        "Independent Community Bankers of America",
        "CarriageOaks Partners",
        "Port of New Orleans",
        "Bread for the World",
        "Homes For Our Troops",
        "Commercial Space Transportation",
        "Corrigan-Curay",
        "Bryan Hubbell Memorandum",
        "Bob Principal Americas Cyber Leader Sydow",
    ):
        assert forbidden_name not in all_names, f"Forbidden non-person/corrupted name leaked: {forbidden_name!r}"
    # Verify zero asterisks, zero broken quotes, and zero duplicated trailing surnames in live canonical names!
    for cn in bundle.people["canonical_name"].to_pylist():
        assert "*" not in cn and '"' not in cn, f"Corrupted punctuation in live canonical_name: {cn!r}"
        toks = cn.split()
        assert len(toks) >= 2, f"Single-token live canonical_name: {cn!r}"
        if len(toks) >= 3:
            t_last = re.sub(r"[^a-z]", "", toks[-1].lower())
            t_prev = re.sub(r"[^a-z]", "", toks[-2].lower())
            assert not (t_last and t_last == t_prev), f"Duplicated trailing token in live canonical_name: {cn!r}"

    # Verify Round-1 P0-1 and P0-2 confirmed false merges are ABSENT from live dedupe_links!
    live_link_pairs = {
        (li, ri)
        for li, ri in zip(
            bundle.dedupe_links["left_source_identifier"].to_pylist(),
            bundle.dedupe_links["right_source_identifier"].to_pylist(),
            strict=True,
        )
    }
    assert ("2b73c3e364c71aa5", "c5b9cf821a2c5154") not in live_link_pairs  # Jonathan White USPHS vs Jon White ONC
    assert ("01164ed752763caa", "726713d0e1a57547") not in live_link_pairs  # William Smith NIHB vs IHS

    # If sibling WITNESS-LINKS-V2 is present, assert zero witness_key overlap.
    wl2_dir = live_dir.parent / "WITNESS-LINKS-V2"
    if (wl2_dir / "out").is_dir():
        wl2_keys = mod.load_witness_links_v2_keys(wl2_dir)
        wpm_keys = set(bundle.memberships["source_identifier"].to_pylist())
        assert not (wpm_keys & wl2_keys), f"Unexpected overlap with WITNESS-LINKS-V2: {len(wpm_keys & wl2_keys)}"

    # Pinned audit JSONs match SHA-256 and pass make_json_audit_validator.
    entries = mod.audit_registry_entries()
    assert len(entries) == 2
    for entry in entries:
        fname = (
            mod.AUDIT_FILENAMES["official_dedupe_audit"]
            if entry.stratum == mod.STRATUM_OFFICIAL_DEDUPE
            else mod.AUDIT_FILENAMES["repeat_dedupe_audit"]
        )
        raw = (live_dir / "audit" / fname).read_bytes()
        assert sha256(raw).hexdigest() == entry.expected_sha256
        assert entry.validator is not None
        entry.validator(raw)

    # Deterministic blind-audit sampler (75 Tier 2C + 100 Tier 2D).
    s1 = mod.draw_blind_audit_samples(bundle)
    s2 = mod.draw_blind_audit_samples(bundle)
    assert s1 == s2
    assert len(s1["official_dedupe_audit"]) == mod.AUDIT_OFFICIAL_DEDUPE_N
    assert len(s1["repeat_dedupe_audit"]) == mod.AUDIT_REPEAT_DEDUPE_N

    # `build_witness_public_mint_landing` stays well below 50 MiB tracemalloc peak!
    tracemalloc.start()
    try:
        landing = mod.build_witness_public_mint_landing(bundle)
        _cur, peak = tracemalloc.get_traced_memory()
    finally:
        tracemalloc.stop()
    peak_mib = peak / (1024 * 1024)
    assert landing.people_landing.entities.num_rows == bundle.people.num_rows
    assert landing.people_landing.identifiers["valid_from"].null_count == 0
    assert landing.admissions.num_rows == bundle.people.num_rows
    assert peak_mib < 50.0, f"tracemalloc peak {peak_mib:.2f} MiB exceeded 50 MiB ceiling"


def test_build_witness_public_mint_landing_clamps_post_as_of_valid_from(tmp_path: Path) -> None:
    """When `as_of` is supplied (e.g. seed catalog `2026-11-22`), hearings dated after `as_of`
    clamp linked identifier & label `valid_from` to `as_of` (preserving 0 NULLs and passing
    `guard:one-primary-anchor` / `guard:canonical-label-agrees`) while keeping verbatim upstream
    `valid_from` in L1 `claims_bulk`."""
    raw_dir = tmp_path / "raw"
    out_dir = tmp_path / "WPM" / "out"
    receipts = tmp_path / "WPM" / "RECEIPTS.json"
    _write_synthetic_ct_raw(
        raw_dir,
        witnesses=[
            {
                "witness_key": _wk(701), "person_key": _pk(701),
                "name": "Erica Khalili", "witness_type": "Government - Federal",
                "organization": "Nuclear Regulatory Commission", "position": "Commissioner",
                "occasion": "meeting:900701", "event_id": 900701, "package_id": None,
                "superseded_by": None,
            },
            {
                "witness_key": _wk(702), "person_key": _pk(701),
                "name": "Erica Khalili", "witness_type": "Government - Federal",
                "organization": "Nuclear Regulatory Commission", "position": "Commissioner",
                "occasion": "meeting:900702", "event_id": 900702, "package_id": None,
                "superseded_by": None,
            },
        ],
        meetings=[
            {"event_id": 900701, "meeting_date": date(2026, 12, 1), "congress": 119},
            {"event_id": 900702, "meeting_date": date(2026, 12, 2), "congress": 119},
        ],
        orgs=[
            {"org_id": "o1", "display_name": "Nuclear Regulatory Commission", "kind": "federal_agency"},
        ],
        witness_orgs=[
            {"witness_key": _wk(701), "field": "organization", "org_id": "o1"},
            {"witness_key": _wk(702), "field": "organization", "org_id": "o1"},
        ],
    )
    mod.build_witness_public_mint_bundle(raw_dir, out_dir, receipts_path=receipts, verify_pins=False)
    bundle = mod.load_witness_public_mint_bundle(tmp_path / "WPM", verify_receipts=True)
    assert bundle is not None

    cutoff = date(2026, 11, 22)
    landing = mod.build_witness_public_mint_landing(bundle, as_of=cutoff)
    assert landing.people_landing.entities.num_rows == 1
    assert landing.people_landing.identifiers["valid_from"].null_count == 0
    assert all(d <= cutoff for d in landing.people_landing.identifiers["valid_from"].to_pylist())
    assert all(d <= cutoff for d in landing.people_landing.labels["valid_from"].to_pylist() if d is not None)
    # L1 claims preserve exact upstream hearing dates verbatim.
    assert sorted(landing.claims_bulk["valid_from"].to_pylist()) == [date(2026, 12, 1), date(2026, 12, 2)]
