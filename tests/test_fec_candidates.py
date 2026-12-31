"""Unit, privacy/PII canary, clustering, spine-alignment, BulkRows, and fail-closed receipt tests for
Wave 4A-1 Public FEC Candidates (``acquisitions/fec_candidates.py``, ticket ``ss-si6u``).
"""

from __future__ import annotations

import json
import os
import re
from hashlib import sha256
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from spicyentities.acquisitions import fec_candidates as mod
from spicyentities.acquisitions.manifest import atomic_write_json, sha256_bytes
from spicyentities.bundles import BundleFile, Pins


def _live_bundle_dir() -> Path | None:
    bundles_root = os.environ.get("SPICYENTITIES_BUNDLES_ROOT")
    if not bundles_root:
        return None
    candidate = Path(bundles_root) / mod.BUNDLE_NAME
    return candidate if (candidate / "RECEIPTS.json").is_file() else None


# --- Helpers for synthetic 16-column FEC Parquet & synthetic spine fixtures -----------------------


def _write_synthetic_fec_parquet(path: Path, rows: list[dict[str, Any]]) -> Path:
    """Write a synthetic 16-column FEC Parquet (11 safe + 5 forbidden PII columns)."""
    schema = pa.schema([
        pa.field("candidate_id", pa.string()),
        pa.field("cycle", pa.int64()),
        pa.field("name", pa.string()),
        pa.field("party", pa.string()),
        pa.field("election_year", pa.int64()),
        pa.field("office_state", pa.string()),
        pa.field("office", pa.string()),
        pa.field("office_district", pa.string()),
        pa.field("incumbent_challenger_status", pa.string()),
        pa.field("status", pa.string()),
        pa.field("principal_committee_id", pa.string()),
        # Forbidden 5 PII columns:
        pa.field("street_1", pa.string()),
        pa.field("street_2", pa.string()),
        pa.field("city", pa.string()),
        pa.field("state", pa.string()),
        pa.field("zip", pa.string()),
    ])
    cols = {f.name: [r.get(f.name) for r in rows] for f in schema}
    path.parent.mkdir(parents=True, exist_ok=True)
    pq.write_table(pa.table(cols, schema=schema), path)
    return path


def _fec_row(
    cid: str,
    name: str | None,
    *,
    cycle: int = 2024,
    party: str | None = "DEM",
    office: str = "H",
    office_state: str | None = "CA",
    office_district: str | None = "12",
    ics: str | None = "C",
    status: str | None = "C",
    pcc: str | None = None,
    street_1: str = "CANARY_STREET_1_9999_SECRET_RD",
    street_2: str = "CANARY_APT_777_PRIVATE",
    city: str = "CANARY_CITY_NOWHEREVILLE",
    state: str = "ZZ",
    zip_code: str = "99999-8888",
) -> dict[str, Any]:
    return {
        "candidate_id": cid,
        "cycle": cycle,
        "name": name,
        "party": party,
        "election_year": cycle,
        "office_state": office_state,
        "office": office,
        "office_district": office_district,
        "incumbent_challenger_status": ics,
        "status": status,
        "principal_committee_id": pcc,
        "street_1": street_1,
        "street_2": street_2,
        "city": city,
        "state": state,
        "zip": zip_code,
    }


def _write_synthetic_spine(
    spine_dir: Path,
    *,
    people_rows: list[dict[str, Any]],
    ident_rows: list[dict[str, Any]],
    judgement_rows: list[dict[str, Any]] = (),
    p1_rows: list[dict[str, Any]] | None = None,
) -> tuple[Path, Path | None]:
    """Write a minimal read-only ``linked/`` spine directory (+ optional P1 ``people.parquet``)."""
    linked = spine_dir / "linked"
    linked.mkdir(parents=True, exist_ok=True)
    p_schema = pa.schema([
        pa.field("person_id", pa.string()),
        pa.field("canonical_name", pa.string()),
        pa.field("birth_year", pa.int64()),
        pa.field("primary_role", pa.string()),
        pa.field("status", pa.string()),
        pa.field("audience", pa.string()),
    ])
    pq.write_table(
        pa.table(
            {
                f.name: [r.get(f.name, "active" if f.name == "status" else None) for r in people_rows]
                for f in p_schema
            },
            schema=p_schema,
        ),
        linked / "people.parquet",
    )
    i_schema = pa.schema([
        pa.field("entity_kind", pa.string()),
        pa.field("person_id", pa.string()),
        pa.field("source_system", pa.string()),
        pa.field("source_identifier", pa.string()),
        pa.field("is_primary", pa.bool_()),
    ])
    pq.write_table(
        pa.table(
            {
                f.name: [r.get(f.name, "person" if f.name == "entity_kind" else None) for r in ident_rows]
                for f in i_schema
            },
            schema=i_schema,
        ),
        linked / "entity-identifiers.parquet",
    )
    j_schema = pa.schema([
        pa.field("entity_kind", pa.string()),
        pa.field("judgement", pa.string()),
        pa.field("left_source_system", pa.string()),
        pa.field("left_source_identifier", pa.string()),
        pa.field("right_source_system", pa.string()),
        pa.field("right_source_identifier", pa.string()),
        pa.field("retracted_at", pa.string()),
    ])
    pq.write_table(
        pa.table({f.name: [r.get(f.name) for r in judgement_rows] for f in j_schema}, schema=j_schema),
        linked / "entity-judgements.parquet",
    )

    p1_path: Path | None = None
    if p1_rows is not None:
        p1_path = spine_dir / "p1_people.parquet"
        p1_schema = pa.schema([
            pa.field("source_identifier", pa.string()),
            pa.field("birth_date", pa.string()),
            pa.field("death_date", pa.string()),
        ])
        pq.write_table(
            pa.table({f.name: [r.get(f.name) for r in p1_rows] for f in p1_schema}, schema=p1_schema),
            p1_path,
        )
    return linked, p1_path


def _make_pins_from_bundle_dir(bundle_dir: Path, *, exclude: set[str] = frozenset()) -> Pins:
    """Build an in-memory ``Pins`` instance pointing to files inside ``bundle_dir``."""
    entries: dict[str, BundleFile] = {}
    file_map = {
        mod.FEC_PIN_KEYS["receipts"]: bundle_dir / "RECEIPTS.json",
        **{mod.FEC_PIN_KEYS[k]: bundle_dir / "out" / fname for k, fname in mod.OUTPUT_FILENAMES.items()},
        **{
            mod.FEC_AUDIT_PIN_KEYS[k]: bundle_dir / "audit" / fname
            for k, fname in mod.AUDIT_FILENAMES.items()
            if (bundle_dir / "audit" / fname).is_file()
        },
    }
    for key, fpath in file_map.items():
        if key in exclude or not fpath.is_file():
            continue
        raw = fpath.read_bytes()
        entries[key] = BundleFile(
            name=key,
            bundle=mod.BUNDLE_NAME,
            path=fpath,
            sha256=sha256_bytes(raw),
            byte_size=len(raw),
            source_url=None,
            fetched_at="2026-12-08T12:00:00Z",
        )
    return Pins(entries, key=("test", str(bundle_dir)))


# --- 1. Grammar Validation & Hard 11-Column PII Allowlist -----------------------------------------


def test_validate_fec_candidate_and_committee_ids() -> None:
    assert mod.validate_fec_candidate_id("H0AK00014") == ("H0AK00014", None)
    assert mod.validate_fec_candidate_id(" s4sc00240 ") == ("S4SC00240", None)
    assert mod.validate_fec_candidate_id("P40012155") == ("P40012155", None)
    for bad in (None, "", "   ", "C00540302", "X0AK00014", "H0AK0001", "H0AK000149"):
        val, err = mod.validate_fec_candidate_id(bad)
        assert val is None and err is not None, f"Expected failure for {bad!r}"

    assert mod.validate_fec_committee_id("C00540302") == "C00540302"
    assert mod.validate_fec_committee_id(" c00703975 ") == "C00703975"
    for bad_c in (None, "", "H0AK00014", "C12345", "C123456789"):
        assert mod.validate_fec_committee_id(bad_c) is None


def test_hard_11_column_pii_allowlist_and_zero_canary_bytes_in_outputs(tmp_path: Path) -> None:
    """Adversarial canary PII strings in street_1/street_2/city/state/zip MUST NEVER appear anywhere
    in read_fec_safe_table() OR anywhere in the entire materialized bundle directory!
    """
    canaries = [
        "CANARY_STREET1_4242_SHADOW_LN",
        "CANARY_STREET2_SUITE_9001",
        "CANARY_CITY_SECRETBURG",
        "CANARY_STATE_QX",
        "CANARY_ZIP_86753-0909",
    ]
    raw_parquet = _write_synthetic_fec_parquet(
        tmp_path / "raw" / "fec_candidate_history.parquet",
        [
            _fec_row(
                "H4CA12001",
                "ALVAREZ, MARIA ELENA",
                cycle=2024,
                party="DEM",
                office="H",
                office_state="CA",
                office_district="12",
                pcc="C00900001",
                street_1=canaries[0],
                street_2=canaries[1],
                city=canaries[2],
                state=canaries[3],
                zip_code=canaries[4],
            ),
            _fec_row(
                "S4CA00099",
                "ALVAREZ, MARIA ELENA",
                cycle=2024,
                party="DEM",
                office="S",
                office_state="CA",
                office_district="00",
                pcc="C00900001",
                street_1=canaries[0],
                street_2=canaries[1],
                city=canaries[2],
                state=canaries[3],
                zip_code=canaries[4],
            ),
            # Also include a quarantined row carrying canary address columns.
            _fec_row(
                "P40099999",
                "DEEZ NUTS FOR PRESIDENT",
                cycle=2024,
                party="IND",
                office="P",
                office_state="US",
                office_district="00",
                street_1=canaries[0],
                street_2=canaries[1],
                city=canaries[2],
                state=canaries[3],
                zip_code=canaries[4],
            ),
        ],
    )

    # 1. PyArrow safe reader returns ONLY the exact 11 allowlisted columns.
    safe_tbl = mod.read_fec_safe_table(raw_parquet)
    assert tuple(safe_tbl.column_names) == mod.FEC_SAFE_COLUMNS
    assert set(safe_tbl.column_names).isdisjoint(mod.FEC_FORBIDDEN_PII_COLUMNS)

    # 2. Materialize full bundle and scan EVERY output file (Parquet decoded text + raw file bytes + RECEIPTS.json).
    bundle_dir = tmp_path / "FEC-CANDIDATES"
    mod.build_fec_candidates_bundle(
        raw_parquet,
        bundle_dir / "out",
        receipts_path=bundle_dir / "RECEIPTS.json",
        verify_pin=False,
        generated_at="2026-12-08T12:00:00Z",
    )

    for fpath in sorted(bundle_dir.rglob("*")):
        if not fpath.is_file():
            continue
        raw_bytes = fpath.read_bytes()
        for canary in canaries:
            assert canary.encode("utf-8") not in raw_bytes, f"Canary {canary!r} leaked in raw bytes of {fpath}"
        if fpath.suffix == ".parquet":
            tbl = pq.read_table(fpath)
            assert set(tbl.column_names).isdisjoint(mod.FEC_FORBIDDEN_PII_COLUMNS)
            dump = json.dumps(tbl.to_pylist(), default=str)
            for canary in canaries:
                assert canary not in dump, f"Canary {canary!r} leaked in decoded rows of {fpath}"


# --- 2. Hard Embedded-PII Scrubber & Quarantine Classifier ----------------------------------------


def test_embedded_pii_scrubber_strips_phones_ids_emails_addresses_dobs_zips() -> None:
    cases = [
        ("CARTER, JAMES 555-867-5309", "James Carter", "phone"),
        ("CARTER, JAMES (202) 555-0199", "James Carter", "phone"),
        ("RUSSELL, CLINE 372867130504006 MR", "Cline Russell", "long_numeric_id"),
        ("DOE, JANE jane.doe@example.org", "Jane Doe", "email"),
        ("HITSON 255 KINDER AVE, ALICE", "Alice Hitson", "street_address"),
        ("SMITH, ROBERT PO BOX 4412", "Robert Smith", "po_box"),
        ("TAYLOR, MARCUS 12/01/1985", "Marcus Taylor", "dob_or_date"),
        ("TAYLOR, MARCUS 1985 MALE", "Marcus Taylor", "birth_year"),
        ("WALKER, ELENA 90210-1234", "Elena Walker", "zip9"),
        ("WALKER, ELENA 90210", "Elena Walker", "long_numeric_id"),
        ("GOMEZ, LUIS H2LA02263", "Luis Gomez", "embedded_fec_id"),
        ("MILLER, ANNA 123-45-6789", "Anna Miller", "ssn"),
    ]
    for raw_name, expected_display, expected_tag in cases:
        sc = mod.pre_normalize_fec_name(raw_name)
        assert sc.display_name == expected_display, f"{raw_name!r} -> got {sc.display_name!r}, expected {expected_display!r}"
        assert expected_tag in sc.pii_tags, f"{raw_name!r} missing expected tag {expected_tag!r}: {sc.pii_tags}"
        mod.assert_no_emitted_pii(sc.display_name, context=raw_name)

    # assert_no_emitted_pii MUST reject any string containing phone, email, address, DOB, ZIP, or digits.
    for bad_emitted in (
        "Jane Doe 555-867-5309",
        "Jane jane@example.com Doe",
        "John 123 Main St Smith",
        "John PO BOX 44 Smith",
        "John 1985 Smith",
        "John 90210 Smith",
        "John 12/01/1985 Smith",
    ):
        with pytest.raises(ValueError, match="PII"):
            mod.assert_no_emitted_pii(bad_emitted, context="unit_test")


def test_corrupted_surname_pii_and_non_candidate_junk_are_quarantined_and_redacted(tmp_path: Path) -> None:
    raw_parquet = _write_synthetic_fec_parquet(
        tmp_path / "raw.parquet",
        [
            _fec_row("P40013393", "375 ROB ROY DR, DAVID J SR SR", office="P", office_state="US"),
            _fec_row("H6AZ08210", None, office="H", office_state="AZ"),
            _fec_row("P60000338", "FORD, GERALD R (NOT A CANDIDATE)", office="P", office_state="US"),
            _fec_row("H0VA10152", "ABDALLAH, UNIT89487", office="H", office_state="VA"),
            _fec_row("P60009999", "DEEZ NUTS", office="P", office_state="US"),
            _fec_row("P60019676", "VAUGHT, RONALD &ANGELA L. HONORABLE", office="P", office_state="US"),
            _fec_row("P60019411", "AL? N?R?, M?RZ? &#7716;USAYN PROPHET", office="P", office_state="US"),
            _fec_row("H2FL19060", "NEFF, MR", office="H", office_state="FL"),
            _fec_row("H4CA12002", "NGUYEN, LINDA 415-555-0144", office="H", office_state="CA"),
        ],
    )
    bundle_dir = tmp_path / "FEC-CANDIDATES"
    manifest = mod.build_fec_candidates_bundle(
        raw_parquet,
        bundle_dir / "out",
        receipts_path=bundle_dir / "RECEIPTS.json",
        verify_pin=False,
    )
    assert manifest["counts"]["net_new_federal_candidates"] == 1
    assert manifest["counts"]["held_candidates_total"] == 8

    people = pq.read_table(bundle_dir / "out" / "fec_candidate_people.parquet").to_pylist()
    assert len(people) == 1
    assert people[0]["anchor_identifier"] == "H4CA12002"
    assert people[0]["canonical_name"] == "Linda Nguyen"

    held = pq.read_table(bundle_dir / "out" / "held_candidates.parquet").to_pylist()
    by_id = {r["left_source_identifier"]: r for r in held}
    assert by_id["P40013393"]["category"] == mod.CATEGORY_PII_HELD
    assert "375 ROB ROY DR" not in by_id["P40013393"]["detail"]
    assert "[REDACTED:street_address]" in by_id["P40013393"]["detail"]
    assert by_id["H0VA10152"]["category"] == mod.CATEGORY_PII_HELD
    assert "UNIT89487" not in by_id["H0VA10152"]["detail"]
    assert by_id["P60000338"]["category"] == mod.CATEGORY_NON_CANDIDATE
    assert by_id["H6AZ08210"]["category"] == mod.CATEGORY_NON_CANDIDATE
    assert by_id["P60009999"]["category"] == mod.CATEGORY_NON_CANDIDATE
    assert by_id["P60019676"]["category"] == mod.CATEGORY_NON_CANDIDATE

    # Phone number must NEVER appear anywhere in emitted files.
    for fpath in (bundle_dir / "out").glob("*.parquet"):
        dump = json.dumps(pq.read_table(fpath).to_pylist(), default=str)
        assert "415-555-0144" not in dump
        assert "375 ROB ROY DR" not in dump


# --- 3. 2-Comma Pre-Normalizer & `spicy_docs_persons` Edge Cases ----------------------------------


@pytest.mark.parametrize("raw", [
    "EXAMPLE, MAJOR Q. JR.",
    "EXAMPLE, MAJOR. Q. JR.",
    'EXAMPLE, "MAJOR" Q. JR.',
    "EXAMPLE, (MAC) MAJOR Q. JR.",
])
def test_fec_recovers_given_name_before_initials(raw: str) -> None:
    candidate = mod.pre_normalize_fec_name(raw)
    assert candidate.display_name == "Major Q. Example Jr."
    assert candidate.normalized is not None
    assert candidate.normalized.first == "major"
    assert candidate.normalized.effective_given == "major"
    assert candidate.normalized.middle == "q"
    assert candidate.normalized.suffix == "jr"


@pytest.mark.parametrize("raw", ["EXAMPLE, EDD JR.", "EXAMPLE, EDD, JR."])
def test_fec_keeps_suffix_out_of_recovered_middle_name(raw: str) -> None:
    candidate = mod.pre_normalize_fec_name(raw)
    assert candidate.display_name == "Edd Example Jr."
    name = candidate.normalized
    assert name is not None
    assert (name.first, name.middle, name.suffix) == ("edd", "", "jr")
    assert name.given_tokens == ("edd",)


def test_fec_distinguishes_given_name_from_rank_after_comma() -> None:
    abbreviated = mod.pre_normalize_fec_name("EXAMPLE, MAJ. Q. JR.")
    assert abbreviated.display_name == "Q. Example Jr."
    assert abbreviated.normalized is not None and abbreviated.normalized.is_initial_only_given

    ranked = mod.pre_normalize_fec_name("EXAMPLE, MAJOR ARIA Q.")
    assert ranked.display_name == "Aria Q. Example"
    assert mod.pre_normalize_fec_name("EXAMPLE COUNTY SCHOOL DISTRICT, MAJOR Q.").normalized is None


def test_fec_two_comma_and_name_prenormalization() -> None:
    # 2-comma "LAST, SUFFIX, FIRST"
    biden = mod.pre_normalize_fec_name("BIDEN, JR., JOSEPH R.")
    assert biden.display_name == "Joseph R. Biden Jr."
    assert biden.normalized is not None
    assert biden.normalized.first == "joseph"
    assert biden.normalized.middle == "r"
    assert biden.normalized.last == "biden"
    assert biden.normalized.suffix == "jr"

    # Double comma "LAST,, FIRST"
    brink = mod.pre_normalize_fec_name("BRINK,, BRIDGET")
    assert brink.display_name == "Bridget Brink"
    assert brink.normalized is not None and brink.normalized.last == "brink"

    # Dot-glued suffix & leading suffix after comma
    saide = mod.pre_normalize_fec_name("SAIDE.JR., AHMAD")
    assert saide.display_name == "Ahmad Saide Jr."
    garcia = mod.pre_normalize_fec_name("GARCIA, JR. JOE S")
    assert garcia.display_name == "Joe S. Garcia Jr."

    # Middle initial "V." MUST stay middle initial (not Roman numeral suffix "V")
    beliles = mod.pre_normalize_fec_name("BELILES, RICHARD V.")
    assert beliles.normalized is not None
    assert beliles.normalized.middle == "v"
    assert beliles.normalized.suffix == ""
    assert beliles.display_name == "Richard V. Beliles"

    # First initial "V" before middle name
    schweizer = mod.pre_normalize_fec_name("SCHWEIZER, V GENE")
    assert schweizer.normalized is not None
    assert schweizer.normalized.last == "schweizer"
    assert schweizer.normalized.effective_given == "gene"

    # Leading title/credential after comma & credentials stripped
    bouey = mod.pre_normalize_fec_name("BOUEY, MS. MARY ANNE")
    assert bouey.display_name == "Mary Anne Bouey"
    doc = mod.pre_normalize_fec_name("PAUL, RAND M.D.")
    assert doc.display_name == "Rand Paul"
    cred2 = mod.pre_normalize_fec_name("SMITH, PH.D., JANE ESQ.")
    assert cred2.display_name == "Jane Smith"

    # Real given-name collisions with titles/credentials preserved (not stripped as Juris Doctor!)
    hayworth = mod.pre_normalize_fec_name("HAYWORTH, JD")
    assert hayworth.display_name == "J. D. Hayworth"
    assert hayworth.normalized is not None and hayworth.normalized.last == "hayworth"
    owens = mod.pre_normalize_fec_name("OWENS, MAJOR R.")
    assert owens.normalized is not None and owens.normalized.first == "major"

    # Multi-word surnames preserved via `surname_first=True`
    cm = mod.pre_normalize_fec_name("CORTEZ MASTO, CATHERINE")
    assert cm.normalized is not None
    assert cm.normalized.last == "cortez masto"
    assert cm.display_name == "Catherine Cortez Masto"

    # Parenthetical nickname & joint presidential ticket & VP marker
    edgar = mod.pre_normalize_fec_name("EDGAR, BOB (ROBERT W EDGAR)")
    assert edgar.normalized is not None and edgar.normalized.last == "edgar"
    ticket = mod.pre_normalize_fec_name("OBAMA, BARACK / JOSEPH R. BIDEN")
    assert ticket.is_joint_ticket is True
    assert ticket.display_name == "Barack Obama"
    vp = mod.pre_normalize_fec_name("HARRIS, KAMALA (VP)")
    assert vp.has_vp_marker is True
    assert vp.display_name == "Kamala Harris"


# --- 4. Shared-PCC Safety, Hard Cannot-Link Gates & Anti-Chaining ---------------------------------


def test_shared_pcc_merges_compatible_and_blocks_different_surname_tickets(tmp_path: Path) -> None:
    raw_parquet = _write_synthetic_fec_parquet(
        tmp_path / "raw.parquet",
        [
            # Running mates sharing PCC C00703975 -> MUST NOT MERGE
            _fec_row("P80000722", "BIDEN, JOSEPH R JR", cycle=2020, party="DEM", office="P", office_state="US", pcc="C00703975"),
            _fec_row("P00009423", "HARRIS, KAMALA D (VP)", cycle=2020, party="DEM", office="P", office_state="US", pcc="C00703975"),
            # Unrelated people sharing PCC C00888888 -> MUST NOT MERGE
            _fec_row("H2TX01001", "ALPHA, ALICE", cycle=2022, party="REP", office="H", office_state="TX", office_district="01", pcc="C00888888"),
            _fec_row("H2TX01002", "OMEGA, ROBERT", cycle=2022, party="REP", office="H", office_state="TX", office_district="01", pcc="C00888888"),
            # Same person with nickname + shared PCC C00777777 -> MUST MERGE
            _fec_row("H0NC04001", "CHEN, TIM", cycle=2020, party="DEM", office="H", office_state="NC", office_district="04", pcc="C00777777"),
            _fec_row("S2NC00001", "CHEN, TIMOTHY E", cycle=2022, party="DEM", office="S", office_state="NC", office_district="00", pcc="C00777777"),
            # Same person with hyphenated/maiden surname shift + shared PCC C00666666 -> MUST MERGE
            _fec_row("H0GA05001", "JOHNSON, SARAH", cycle=2020, party="DEM", office="H", office_state="GA", office_district="05", pcc="C00666666"),
            _fec_row("H2GA05002", "LEMONS-JOHNSON, SARAH", cycle=2022, party="DEM", office="H", office_state="GA", office_district="05", pcc="C00666666"),
        ],
    )
    bundle_dir = tmp_path / "FEC-CANDIDATES"
    mod.build_fec_candidates_bundle(
        raw_parquet,
        bundle_dir / "out",
        receipts_path=bundle_dir / "RECEIPTS.json",
        verify_pin=False,
    )
    links = pq.read_table(bundle_dir / "out" / "fec_candidate_dedupe_links.parquet").to_pylist()
    merged_pairs = {(r["left_source_identifier"], r["right_source_identifier"]): r["match_tier"] for r in links}

    assert merged_pairs[("H0NC04001", "S2NC00001")] == "shared_pcc"
    assert merged_pairs[("H0GA05001", "H2GA05002")] == "shared_pcc"
    assert ("P00009423", "P80000722") not in merged_pairs
    assert ("H2TX01001", "H2TX01002") not in merged_pairs


def test_hard_cannot_link_gates_block_false_merges_and_quarantine_reissued_id(tmp_path: Path) -> None:
    raw_parquet = _write_synthetic_fec_parquet(
        tmp_path / "raw.parquet",
        [
            # 1. Generational suffix conflict (Jr vs Sr) -> BLOCK
            _fec_row("H0NC01001", "WALTERS, JAMES B SR", cycle=2000, party="REP", office="H", office_state="NC", office_district="01"),
            _fec_row("H2NC01002", "WALTERS, JAMES B JR", cycle=2002, party="REP", office="H", office_state="NC", office_district="01"),
            # 2. Father/son suffix asymmetry without PCC (blank vs Jr) -> BLOCK
            _fec_row("H0PA14001", "MOORHEAD, WILLIAM S", cycle=1980, party="DEM", office="H", office_state="PA", office_district="14"),
            _fec_row("H2PA14002", "MOORHEAD, WILLIAM S JR", cycle=1982, party="DEM", office="H", office_state="PA", office_district="14"),
            # 3. Middle-name conflict (C vs J) -> BLOCK
            _fec_row("H0NH01001", "THOMPSON, ROBERT C", cycle=2010, party="REP", office="H", office_state="NH", office_district="01"),
            _fec_row("S2NH00002", "THOMPSON, ROBERT J", cycle=2012, party="REP", office="S", office_state="NH", office_district="00"),
            # 4. F. Middle Last first-initial mismatch ("G. Michael Lee" vs "Mike Lee") -> BLOCK
            _fec_row("S0UT00165", "LEE, MIKE", cycle=2010, party="REP", office="S", office_state="UT", office_district="00"),
            _fec_row("H2UT01151", "LEE, G MICHAEL", cycle=2012, party="REP", office="H", office_state="UT", office_district="01"),
            # 5. Same-race opponent (opposing party same cycle/district) -> BLOCK
            _fec_row("H4OH05001", "PARKER, DAVID", cycle=2024, party="DEM", office="H", office_state="OH", office_district="05"),
            _fec_row("H4OH05002", "PARKER, DAVID", cycle=2024, party="REP", office="H", office_state="OH", office_district="05"),
            # 6. Cross-state bare name (CA vs TX, no PCC, no full middle) -> BLOCK
            _fec_row("H4CA01001", "SMITH, JOHN", cycle=2024, party="DEM", office="H", office_state="CA", office_district="01"),
            _fec_row("H4TX01002", "SMITH, JOHN", cycle=2024, party="DEM", office="H", office_state="TX", office_district="01"),
            # 7. Corroborated cross-office presidential + House (exact rare full middle + same party) -> MERGE
            _fec_row("H2CA15094", "SWALWELL, ERIC MICHAEL", cycle=2020, party="DEM", office="H", office_state="CA", office_district="15"),
            _fec_row("P00011312", "SWALWELL, ERIC MICHAEL", cycle=2020, party="DEM", office="P", office_state="US", office_district="00"),
            # 8. Re-issued mixed-person candidate_id across cycles -> QUARANTINE
            _fec_row("S2WY00018", "HANSEN, CLIFFORD P", cycle=1980, party="REP", office="S", office_state="WY", office_district="00"),
            _fec_row("S2WY00018", "SHARRATT, BRYAN EDWARDS", cycle=2002, party="DEM", office="S", office_state="WY", office_district="00"),
            # Background distinct candidates so Splink full_name_key TF adjustment behaves realistically.
            *[
                _fec_row(f"H4AK01{idx:03d}", f"FILLER{chr(65 + idx % 26)}{chr(65 + idx // 26)}, PERSON{chr(65 + idx % 26)}", cycle=2024, party="IND", office="H", office_state="AK", office_district="01")
                for idx in range(1, 65)
            ],
        ],
    )
    bundle_dir = tmp_path / "FEC-CANDIDATES"
    mod.build_fec_candidates_bundle(
        raw_parquet,
        bundle_dir / "out",
        receipts_path=bundle_dir / "RECEIPTS.json",
        verify_pin=False,
    )
    links = pq.read_table(bundle_dir / "out" / "fec_candidate_dedupe_links.parquet").to_pylist()
    merged = {(r["left_source_identifier"], r["right_source_identifier"]): r["match_tier"] for r in links}

    # Only the genuine corroborated cross-office pair merges!
    assert merged == {("H2CA15094", "P00011312"): "cross_office_splink"}

    # Re-issued mixed ID is quarantined, not emitted as a person.
    held = pq.read_table(bundle_dir / "out" / "held_candidates.parquet").to_pylist()
    assert any(r["left_source_identifier"] == "S2WY00018" and r["category"] == mod.CATEGORY_REISSUED_MIXED for r in held)
    mems = pq.read_table(bundle_dir / "out" / "fec_candidate_memberships.parquet")["source_identifier"].to_pylist()
    assert "S2WY00018" not in mems


def test_challenge_jsonl_negatives_and_anti_chaining_transitive_cut(tmp_path: Path) -> None:
    # Write a synthetic challenge.jsonl blocking a pair that would otherwise merge on same state/name/party.
    challenge_path = tmp_path / "challenge.jsonl"
    challenge_path.write_text(
        json.dumps({
            "entity_kind": "person",
            "category": "same-name-candidates",
            "expected": "different",
            "left": {"system": "fec_candidate", "id": "H0VA02001"},
            "right": {"system": "fec_candidate", "id": "S2VA00002"},
        })
        + "\n",
        encoding="utf-8",
    )

    raw_parquet = _write_synthetic_fec_parquet(
        tmp_path / "raw.parquet",
        [
            # Blocked by challenge.jsonl negative:
            _fec_row("H0VA02001", "PENDLETON, ARTHUR WAYNE", cycle=2020, party="REP", office="H", office_state="VA", office_district="02"),
            _fec_row("S2VA00002", "PENDLETON, ARTHUR WAYNE", cycle=2022, party="REP", office="S", office_state="VA", office_district="00"),
            # Transitive middle-name conflict chain:
            # A ("Bryan Lamont Sgt Arrington") -- B ("Bryan Lamont Arrington") -- C ("Bryan Lamont Lord Arrington")
            # A and C have conflicting middle tokens, while B matches both! Anti-chaining gate MUST cut the chain!
            _fec_row("H6UT02481", "ARRINGTON, BRYAN LAMONT SGT", cycle=2016, party="REP", office="H", office_state="UT", office_district="02", pcc="C00600001"),
            _fec_row("H6UT02499", "ARRINGTON, BRYAN LAMONT", cycle=2018, party="REP", office="H", office_state="UT", office_district="02", pcc="C00600001"),
            _fec_row("P40014557", "ARRINGTON, BRYAN LAMONT LORD", cycle=2020, party="REP", office="P", office_state="US", office_district="00"),
        ],
    )
    bundle_dir = tmp_path / "FEC-CANDIDATES"
    mod.build_fec_candidates_bundle(
        raw_parquet,
        bundle_dir / "out",
        receipts_path=bundle_dir / "RECEIPTS.json",
        challenge_path=challenge_path,
        verify_pin=False,
    )
    mems = pq.read_table(bundle_dir / "out" / "fec_candidate_memberships.parquet").to_pylist()
    anchor_by_id = {r["source_identifier"]: r["anchor_identifier"] for r in mems}

    # Challenge negative kept split:
    assert anchor_by_id["H0VA02001"] != anchor_by_id["S2VA00002"]
    # Transitive conflict chain cut: A and C MUST NOT share a cluster!
    assert anchor_by_id["H6UT02481"] != anchor_by_id["P40014557"]


# --- 5. Spine Alignment, Distinct-Spine Split & Privacy Wall --------------------------------------


def test_spine_alignment_links_existing_splits_distinct_and_enforces_privacy_wall(tmp_path: Path) -> None:
    linked_dir, p1_path = _write_synthetic_spine(
        tmp_path / "spine",
        people_rows=[
            # 1. Publishable legislator Tim Scott (active)
            {"person_id": "person:timscott", "canonical_name": "Tim Scott", "birth_year": 1965, "primary_role": "legislator", "audience": "publishable"},
            # 2 & 3. Two distinct same-name legislators (father & son) -> NEVER merge!
            {"person_id": "person:jones_sr", "canonical_name": "Walter B. Jones", "birth_year": 1913, "primary_role": "legislator", "audience": "publishable"},
            {"person_id": "person:jones_jr", "canonical_name": "Walter B. Jones Jr.", "birth_year": 1943, "primary_role": "legislator", "audience": "publishable"},
            # 4. Deceased legislator (died 1978) -> NEVER merge with son's 1982 campaign even on shared PCC!
            {"person_id": "person:metcalfe_sr", "canonical_name": "Ralph H. Metcalfe", "birth_year": 1910, "primary_role": "legislator", "audience": "publishable"},
            # 5. Internal/SEC insider privacy wall -> NEVER link!
            {"person_id": "person:sec_insider", "canonical_name": "Elena Vance", "birth_year": 1970, "primary_role": "sec_insider", "audience": "internal_evidence_only"},
        ],
        ident_rows=[
            {"person_id": "person:timscott", "source_system": "bioguide", "source_identifier": "S001184", "is_primary": True},
            {"person_id": "person:timscott", "source_system": "fec_candidate", "source_identifier": "S4SC00240", "is_primary": False},
            {"person_id": "person:jones_sr", "source_system": "bioguide", "source_identifier": "J000256", "is_primary": True},
            {"person_id": "person:jones_sr", "source_system": "fec_candidate", "source_identifier": "H6NC01025", "is_primary": False},
            {"person_id": "person:jones_jr", "source_system": "bioguide", "source_identifier": "J000255", "is_primary": True},
            {"person_id": "person:jones_jr", "source_system": "fec_candidate", "source_identifier": "H2NC01081", "is_primary": False},
            {"person_id": "person:metcalfe_sr", "source_system": "bioguide", "source_identifier": "M000675", "is_primary": True},
            {"person_id": "person:metcalfe_sr", "source_system": "fec_candidate", "source_identifier": "H6IL01043", "is_primary": False},
            {"person_id": "person:sec_insider", "source_system": "sec_person", "source_identifier": "0001234567", "is_primary": True},
            {"person_id": "person:sec_insider", "source_system": "fec_candidate", "source_identifier": "H0NY01001", "is_primary": False},
        ],
        p1_rows=[
            {"source_identifier": "M000675", "birth_date": "1910-05-29", "death_date": "1978-10-10"},
        ],
    )

    raw_parquet = _write_synthetic_fec_parquet(
        tmp_path / "raw.parquet",
        [
            # Tim Scott existing Senate + new Presidential sharing PCC -> MUST link to bioguide:S001184
            _fec_row("S4SC00240", "SCOTT, TIMOTHY E", cycle=2022, party="REP", office="S", office_state="SC", office_district="00", pcc="C00540302"),
            _fec_row("P40012155", "SCOTT, TIMOTHY E.", cycle=2024, party="REP", office="P", office_state="US", office_district="00", pcc="C00540302"),
            # Distinct spine entities sharing state/name/party -> MUST stay split, neither re-minted
            _fec_row("H6NC01025", "JONES, WALTER B", cycle=1992, party="DEM", office="H", office_state="NC", office_district="01"),
            _fec_row("H2NC01081", "JONES, WALTER B JR", cycle=1992, party="DEM", office="H", office_state="NC", office_district="01"),
            # Deceased father (1978) vs son sharing PCC in 1982 -> MUST NOT link onto deceased spine entity!
            _fec_row("H6IL01043", "METCALFE, RALPH H", cycle=1980, party="DEM", office="H", office_state="IL", office_district="01", pcc="C00122432"),
            _fec_row("H0IL01038", "METCALFE, RALPH JR", cycle=1982, party="DEM", office="H", office_state="IL", office_district="01", pcc="C00122432"),
            # SEC insider privacy wall -> MUST NOT link H2NY01002 onto person:sec_insider!
            _fec_row("H0NY01001", "VANCE, ELENA", cycle=2020, party="DEM", office="H", office_state="NY", office_district="01", pcc="C00991122"),
            _fec_row("H2NY01002", "VANCE, ELENA", cycle=2022, party="DEM", office="H", office_state="NY", office_district="01", pcc="C00991122"),
            # Net-new candidate cluster -> minted cleanly
            _fec_row("H4OR01001", "SOLOMON, NADIA", cycle=2024, party="DEM", office="H", office_state="OR", office_district="01", pcc="C00811111"),
            _fec_row("S4OR00001", "SOLOMON, NADIA R", cycle=2024, party="DEM", office="S", office_state="OR", office_district="00", pcc="C00811111"),
        ],
    )

    bundle_dir = tmp_path / "FEC-CANDIDATES"
    manifest = mod.build_fec_candidates_bundle(
        raw_parquet,
        bundle_dir / "out",
        receipts_path=bundle_dir / "RECEIPTS.json",
        spine_dir=linked_dir,
        p1_people_parquet=p1_path,
        verify_pin=False,
    )

    spine_links = pq.read_table(bundle_dir / "out" / "fec_candidate_spine_links.parquet").to_pylist()
    assert len(spine_links) == 1
    assert spine_links[0]["target_anchor_system"] == "bioguide"
    assert spine_links[0]["target_anchor_identifier"] == "S001184"
    assert spine_links[0]["new_fec_candidate_id"] == "P40012155"

    # Existing spine IDs (S4SC00240, H6NC01025, H2NC01081, H6IL01043, H0NY01001) and newly linked P40012155
    # MUST NOT be minted as net-new people!
    mems = set(pq.read_table(bundle_dir / "out" / "fec_candidate_memberships.parquet")["source_identifier"].to_pylist())
    assert mems.isdisjoint({"S4SC00240", "P40012155", "H6NC01025", "H2NC01081", "H6IL01043", "H0NY01001"})
    # Net-new entities minted cleanly (Ralph Metcalfe Jr., Elena Vance H2NY01002, and Nadia Solomon cluster)
    assert {"H0IL01038", "H2NY01002", "H4OR01001", "S4OR00001"} == mems
    assert manifest["counts"]["net_new_federal_candidates"] == 3


# --- 6. BulkRows Landing, L1 Claims & Fail-Closed Receipt Verification ----------------------------


def test_bulk_landing_binds_source_sha256_and_enforces_reserved_ids(tmp_path: Path) -> None:
    linked_dir, _ = _write_synthetic_spine(
        tmp_path / "spine",
        people_rows=[
            {"person_id": "person:timscott", "canonical_name": "Tim Scott", "birth_year": 1965, "primary_role": "legislator", "audience": "publishable"},
        ],
        ident_rows=[
            {"person_id": "person:timscott", "source_system": "bioguide", "source_identifier": "S001184", "is_primary": True},
            {"person_id": "person:timscott", "source_system": "fec_candidate", "source_identifier": "S4SC00240", "is_primary": False},
        ],
    )
    raw_parquet = _write_synthetic_fec_parquet(
        tmp_path / "raw.parquet",
        [
            _fec_row("S4SC00240", "SCOTT, TIMOTHY E", cycle=2022, party="REP", office="S", office_state="SC", office_district="00", pcc="C00540302"),
            _fec_row("P40012155", "SCOTT, TIMOTHY E.", cycle=2024, party="REP", office="P", office_state="US", office_district="00", pcc="C00540302"),
            _fec_row("H4OR01001", "SOLOMON, NADIA", cycle=2022, party="DEM", office="H", office_state="OR", office_district="01", pcc="C00811111"),
            _fec_row("S4OR00001", "SOLOMON, NADIA R", cycle=2024, party="DEM", office="S", office_state="OR", office_district="00", pcc="C00811111"),
            _fec_row("H6AZ08210", None, cycle=2024, party="IND", office="H", office_state="AZ", office_district="08"),
        ],
    )
    bundle_dir = tmp_path / "FEC-CANDIDATES"
    mod.build_fec_candidates_bundle(
        raw_parquet,
        bundle_dir / "out",
        receipts_path=bundle_dir / "RECEIPTS.json",
        spine_dir=linked_dir,
        verify_pin=False,
    )

    bundle = mod.load_fec_candidates_bundle(bundle_dir, verify_receipts=True)
    assert bundle is not None

    landing = mod.build_fec_candidates_landing(
        bundle,
        existing_spine_entities=[
            {
                "anchor": ("bioguide", "S001184"),
                "primary_role": "legislator",
                "audience": "publishable",
                "identifiers": [("bioguide", "S001184"), ("fec_candidate", "S4SC00240")],
            }
        ],
        reserved_fec_ids={"S4SC00240"},
    )

    pl = landing.people_landing
    assert pl.entities.num_rows == 1
    assert pl.identifiers.num_rows == 2
    assert len(pl.queue) == 0
    assert pl.entities["audience"].to_pylist() == [mod.PUBLIC_AUDIENCE]
    assert pl.entities["primary_role"].to_pylist() == [mod.FEDERAL_CANDIDATE_PRIMARY_ROLE]
    # Alternate scrubbed name variant emitted in entity_labels!
    label_texts = set(pl.labels["label"].to_pylist())
    assert "Nadia R. Solomon" in label_texts and "Nadia Solomon" in label_texts

    # Clean source_sha256 binding on L1 claims_bulk, spine_claims, spine_attachments, judgements, held_queue
    # AND primary identifier valid_from parity with claims_bulk (P2-1)!
    assert landing.claims_bulk.num_rows == 2
    assert set(landing.claims_bulk["source_sha256"].to_pylist()) == {bundle.source_sha_by_table["memberships"]}
    id_vf = {
        r["source_identifier"]: r["valid_from"]
        for r in pl.identifiers.to_pylist()
    }
    clm_vf = {
        r["source_identifier"]: r["valid_from"]
        for r in landing.claims_bulk.to_pylist()
    }
    assert id_vf == clm_vf and all(v is not None for v in id_vf.values())
    assert len(landing.spine_attachments) == 1
    assert landing.spine_attachments[0]["source_sha256"] == bundle.source_sha_by_table["spine_links"]
    assert len(landing.spine_claims) == 1
    assert landing.spine_claims[0]["source_sha256"] == bundle.source_sha_by_table["spine_links"]
    assert len(landing.judgements) == 2
    j_shas = {j["method"]: j["source_sha256"] for j in landing.judgements}
    assert j_shas[mod.METHOD_SPINE_LINK] == bundle.source_sha_by_table["spine_links"]
    assert j_shas[mod.METHOD_DEDUPE] == bundle.source_sha_by_table["dedupe_links"]
    assert len(landing.held_queue) == 1
    assert landing.held_queue[0]["source_sha256"] == bundle.source_sha_by_table["held_candidates"]

    # Privacy wall also enforced inside build_fec_candidates_landing if live spine entity is internal/sec_insider!
    blocked_landing = mod.build_fec_candidates_landing(
        bundle,
        existing_spine_entities=[
            {
                "anchor": ("bioguide", "S001184"),
                "primary_role": "sec_insider",
                "audience": "internal_evidence_only",
                "identifiers": [("bioguide", "S001184"), ("fec_candidate", "S4SC00240")],
            }
        ],
    )
    assert len(blocked_landing.spine_attachments) == 0
    assert blocked_landing.stats["spine_links:blocked_privacy_wall"] == 1


def test_receipt_strict_loader_fail_closed_on_missing_keys_tampering_and_partial_pins(tmp_path: Path) -> None:
    raw_parquet = _write_synthetic_fec_parquet(
        tmp_path / "raw.parquet",
        [_fec_row("H4OR01001", "SOLOMON, NADIA", cycle=2024, party="DEM", office="H", office_state="OR", office_district="01")],
    )
    bundle_dir = tmp_path / "FEC-CANDIDATES"
    mod.build_fec_candidates_bundle(
        raw_parquet,
        bundle_dir / "out",
        receipts_path=bundle_dir / "RECEIPTS.json",
        verify_pin=False,
    )

    # Write synthetic audit JSONs and refresh receipts so we can test full Pins contract too.
    audit_dir = bundle_dir / "audit"
    audit_dir.mkdir(parents=True, exist_ok=True)
    atomic_write_json(
        audit_dir / mod.AUDIT_FILENAMES["dedupe_audit"],
        {"stratum": mod.STRATUM_DEDUPE, "N_h": 1, "n": 1, "successes": 1, "errors": 0, "census": True},
    )
    atomic_write_json(
        audit_dir / mod.AUDIT_FILENAMES["spine_link_audit"],
        {"stratum": mod.STRATUM_SPINE_LINK, "N_h": 1, "n": 1, "successes": 1, "errors": 0, "census": True},
    )
    mod.refresh_receipts_with_audits(bundle_dir)

    # 1. Clean Pins load succeeds; absent Pins returns None.
    full_pins = _make_pins_from_bundle_dir(bundle_dir)
    loaded = mod.load_fec_candidates_bundle(full_pins, verify_receipts=True)
    assert loaded is not None and loaded.people.num_rows == 1
    empty_pins = Pins({}, key=("test", "empty"))
    assert mod.load_fec_candidates_bundle(empty_pins, verify_receipts=True) is None

    # 2. Partial Pins (missing audit pin OR missing data pin) MUST raise ValueError!
    partial_no_audit = _make_pins_from_bundle_dir(bundle_dir, exclude={mod.FEC_AUDIT_PIN_KEYS["dedupe_audit"]})
    with pytest.raises(ValueError, match="incomplete"):
        mod.load_fec_candidates_bundle(partial_no_audit, verify_receipts=True)
    partial_no_people = _make_pins_from_bundle_dir(bundle_dir, exclude={mod.FEC_PIN_KEYS["people"]})
    with pytest.raises(ValueError, match="incomplete"):
        mod.load_fec_candidates_bundle(partial_no_people, verify_receipts=True)

    # 3. Missing required output key in RECEIPTS.json -> MUST fail closed (ValueError)!
    receipts_path = bundle_dir / "RECEIPTS.json"
    orig_receipts = receipts_path.read_text(encoding="utf-8")
    tampered = json.loads(orig_receipts)
    tampered["outputs"] = [o for o in tampered["outputs"] if o["name"] != "held_candidates"]
    receipts_path.write_text(json.dumps(tampered), encoding="utf-8")
    with pytest.raises(ValueError, match="missing required output key 'held_candidates'"):
        mod.load_fec_candidates_bundle(bundle_dir, verify_receipts=True)
    # Also fails on Pins!
    with pytest.raises(ValueError, match="missing required output key 'held_candidates'"):
        mod.load_fec_candidates_bundle(_make_pins_from_bundle_dir(bundle_dir), verify_receipts=True)

    # 4. Tampered Parquet digest -> MUST fail closed!
    receipts_path.write_text(orig_receipts, encoding="utf-8")
    people_file = bundle_dir / "out" / mod.OUTPUT_FILENAMES["people"]
    orig_people_bytes = people_file.read_bytes()
    people_file.write_bytes(orig_people_bytes + b"\x00")
    with pytest.raises(ValueError, match="digest verification failed"):
        mod.load_fec_candidates_bundle(bundle_dir, verify_receipts=True)
    people_file.write_bytes(orig_people_bytes)

    # 5. Tampered audit JSON -> MUST fail closed (both Path and Pins)!
    dedupe_audit_file = audit_dir / mod.AUDIT_FILENAMES["dedupe_audit"]
    orig_audit_bytes = dedupe_audit_file.read_bytes()
    dedupe_audit_file.write_bytes(orig_audit_bytes + b" ")
    with pytest.raises(ValueError, match="digest verification failed"):
        mod.load_fec_candidates_bundle(bundle_dir, verify_receipts=True)
    # In Pins mode, even if Pins points to tampered audit file bytes, RECEIPTS.json disagrees -> ValueError!
    with pytest.raises(ValueError, match="disagrees with RECEIPTS.json"):
        mod.load_fec_candidates_bundle(_make_pins_from_bundle_dir(bundle_dir), verify_receipts=True)
    dedupe_audit_file.write_bytes(orig_audit_bytes)

    # 6. Missing audit key in RECEIPTS.json['audits'] on Pins -> MUST fail closed!
    tampered_aud = json.loads(orig_receipts)
    tampered_aud["audits"] = [a for a in tampered_aud["audits"] if a["name"] != "spine_link_audit"]
    receipts_path.write_text(json.dumps(tampered_aud), encoding="utf-8")
    with pytest.raises(ValueError, match="missing required audit key 'spine_link_audit'"):
        mod.load_fec_candidates_bundle(_make_pins_from_bundle_dir(bundle_dir), verify_receipts=True)

    # 7. Null `bytes` in RECEIPTS.json -> MUST raise ValueError (never TypeError)!
    tampered_null_bytes = json.loads(orig_receipts)
    tampered_null_bytes["outputs"][0]["bytes"] = None
    receipts_path.write_text(json.dumps(tampered_null_bytes), encoding="utf-8")
    with pytest.raises(ValueError, match="disagrees with RECEIPTS.json"):
        mod.load_fec_candidates_bundle(_make_pins_from_bundle_dir(bundle_dir), verify_receipts=True)
    receipts_path.write_text(orig_receipts, encoding="utf-8")


def test_audit_registry_entries_and_validator() -> None:
    entries = mod.audit_registry_entries()
    assert len(entries) == 2
    by_stratum = {e.stratum: e for e in entries}
    assert mod.STRATUM_DEDUPE in by_stratum
    assert mod.STRATUM_SPINE_LINK in by_stratum

    dedupe_entry = by_stratum[mod.STRATUM_DEDUPE]
    assert dedupe_entry.n == 100
    assert dedupe_entry.successes == 100
    assert dedupe_entry.N_h == 2730
    assert dedupe_entry.census is False
    assert dedupe_entry.validator is not None

    valid_json = json.dumps({
        "stratum": mod.STRATUM_DEDUPE,
        "N_h": 2730,
        "n": 100,
        "successes": 100,
        "errors": 0,
        "census": False,
    }).encode("utf-8")
    dedupe_entry.validator(valid_json)

    tampered_json = json.dumps({
        "stratum": mod.STRATUM_DEDUPE,
        "N_h": 2730,
        "n": 100,
        "successes": 99,
        "errors": 1,
        "census": False,
    }).encode("utf-8")
    with pytest.raises(ValueError, match="disagrees with registry"):
        dedupe_entry.validator(tampered_json)


# --- 7. Round 1 Blind-Review Regression Tests (P0-1, P0-2, P0-3, P1-1, P1-2, P2-2) ----------------


def test_regression_p0_1_shared_pcc_blocks_middle_as_surname_and_dormant_hijack(tmp_path: Path) -> None:
    """P0-1: John Dennis McQuaid (1980-84, hijacked PCC in 2022) MUST NOT merge with John Dennis (2010-26)."""
    raw_parquet = _write_synthetic_fec_parquet(
        tmp_path / "raw.parquet",
        [
            _fec_row("H0CA05016", "MCQUAID, JOHN DENNIS", cycle=1980, party="REP", office="H", office_state="CA", office_district="05", pcc="C00114280"),
            _fec_row("H0CA05016", "MCQUAID, JOHN DENNIS", cycle=1982, party="REP", office="H", office_state="CA", office_district="06", pcc="C00150037"),
            _fec_row("H0CA05016", "MCQUAID, JOHN DENNIS", cycle=2022, party="REP", office="H", office_state="CA", office_district="06", pcc="C00766493"),
            _fec_row("H2CA12174", "DENNIS, JOHN MR.", cycle=2022, party="REP", office="H", office_state="CA", office_district="11", pcc="C00766493"),
            _fec_row("H0CA08069", "DENNIS, JOHN", cycle=2010, party="REP", office="H", office_state="CA", office_district="08", pcc="C00465914"),
        ],
    )
    bundle_dir = tmp_path / "FEC-CANDIDATES"
    mod.build_fec_candidates_bundle(
        raw_parquet,
        bundle_dir / "out",
        receipts_path=bundle_dir / "RECEIPTS.json",
        verify_pin=False,
    )
    links = pq.read_table(bundle_dir / "out" / "fec_candidate_dedupe_links.parquet").to_pylist()
    merged = {(r["left_source_identifier"], r["right_source_identifier"]) for r in links}
    assert not any("H0CA05016" in pair for pair in merged), f"H0CA05016 falsely merged: {merged}"


def test_regression_p0_2_same_state_cross_office_common_surname_12y_gap_blocked(tmp_path: Path) -> None:
    """P0-2: Brian Sullivan (2012 WA-01 DEM) MUST NOT merge with Brian Joseph Sullivan (2000 WA-S DEM)
    when surname is common (sfreq > 50) and gap is 12y without middle-initial match.
    """
    rows = [
        _fec_row("H2WA01211", "SULLIVAN, BRIAN", cycle=2012, party="DEM", office="H", office_state="WA", office_district="01"),
        _fec_row("S0WA00134", "SULLIVAN, BRIAN JOSEPH", cycle=2000, party="DEM", office="S", office_state="WA", office_district="00"),
        # Populate 55 distinct Sullivan candidates across other states to reflect live corpus sfreq > 50.
        *[
            _fec_row(f"H4TX01{i:03d}", f"SULLIVAN, CANDIDATE{chr(65 + i % 26)}{chr(65 + i // 26)}", cycle=2024, party="IND", office="H", office_state="TX", office_district="01")
            for i in range(1, 56)
        ],
    ]
    raw_parquet = _write_synthetic_fec_parquet(tmp_path / "raw.parquet", rows)
    bundle_dir = tmp_path / "FEC-CANDIDATES"
    mod.build_fec_candidates_bundle(
        raw_parquet,
        bundle_dir / "out",
        receipts_path=bundle_dir / "RECEIPTS.json",
        verify_pin=False,
    )
    links = pq.read_table(bundle_dir / "out" / "fec_candidate_dedupe_links.parquet").to_pylist()
    merged = {(r["left_source_identifier"], r["right_source_identifier"]) for r in links}
    assert ("H2WA01211", "S0WA00134") not in merged


def test_regression_p0_3_intra_id_reissued_conflicts_quarantined_and_nicknames_preserved(tmp_path: Path) -> None:
    """P0-3: Structured per-row detector quarantines re-issued IDs (H6NC05117, H2WV01037, H6LA07081,
    H2CA46073, H2IN07047) while preserving genuine single-person nickname/married-name shifts.
    """
    raw_parquet = _write_synthetic_fec_parquet(
        tmp_path / "raw.parquet",
        [
            # Re-issued different people (previously missed via "mark"[:3] == "margaret"[:3]):
            _fec_row("H6NC05117", "GLENN, MARK DULANEY", cycle=2006, party="DEM", office="H", office_state="NC", office_district="05"),
            _fec_row("H6NC05117", "CURRAN, PATRICIA MARGARET", cycle=2016, party="REP", office="H", office_state="NC", office_district="05", pcc="C00574590"),
            # Suffix conflict Jr vs III on same ID:
            _fec_row("H2WV01037", "GAINER, GLEN B JR", cycle=1982, party="DEM", office="H", office_state="WV", office_district="01", pcc="C00153056"),
            _fec_row("H2WV01037", "GAINER, GLEN III", cycle=2014, party="DEM", office="H", office_state="WV", office_district="01", pcc="C00551663"),
            # Given conflict + party conflict + 28y gap:
            _fec_row("H6LA07081", "BELL, PHILIP H", cycle=1986, party="DEM", office="H", office_state="LA", office_district="07", pcc="C00203026"),
            _fec_row("H6LA07081", "BELL, ROBERT (BOB) CAPT", cycle=2014, party="REP", office="H", office_state="LA", office_district="06", pcc="C00553693"),
            # Surname + middle + party conflict:
            _fec_row("H2CA46073", "NEWHOUSE, RICHARD G", cycle=1992, party="LIB", office="H", office_state="CA", office_district="46"),
            _fec_row("H2CA46073", "OWENS, RICHARD B.", cycle=2002, party="REP", office="H", office_state="CA", office_district="39"),
            # Suffix conflict Sr vs Jr on same ID:
            _fec_row("H2IN07047", "RILEY, JOHN WILLIAM SR", cycle=1992, party="DEM", office="H", office_state="IN", office_district="07", pcc="C00266262"),
            _fec_row("H2IN07047", "RILEY, JOHN WM JR", cycle=1996, party="DEM", office="H", office_state="IN", office_district="07", pcc="C00266262"),
            # Genuine single-person parenthetical nickname (Jay Nixon) -> MUST BE PRESERVED:
            _fec_row("S8MO00012", "NIXON, JAY", cycle=1988, party="DEM", office="S", office_state="MO", office_district="00", pcc="C00218222"),
            _fec_row("S8MO00012", "NIXON, JEREMIAH W (JAY)", cycle=1998, party="DEM", office="S", office_state="MO", office_district="00", pcc="C00326520"),
            # Genuine single-person married-name change sharing PCC -> MUST BE PRESERVED:
            _fec_row("H2FL24037", "OLIVO, CHRISTINE ALEXANDRIA", cycle=2020, party="DEM", office="H", office_state="FL", office_district="24", pcc="C00691832"),
            _fec_row("H2FL24037", "SANON-JULES, CHRISTINE ALEXANDRIA", cycle=2026, party="DEM", office="H", office_state="FL", office_district="24", pcc="C00691832"),
        ],
    )
    bundle_dir = tmp_path / "FEC-CANDIDATES"
    mod.build_fec_candidates_bundle(
        raw_parquet,
        bundle_dir / "out",
        receipts_path=bundle_dir / "RECEIPTS.json",
        verify_pin=False,
    )
    held = pq.read_table(bundle_dir / "out" / "held_candidates.parquet").to_pylist()
    held_reissued = {r["left_source_identifier"] for r in held if r["category"] == mod.CATEGORY_REISSUED_MIXED}
    assert {"H6NC05117", "H2WV01037", "H6LA07081", "H2CA46073", "H2IN07047"} <= held_reissued

    people_ids = set(pq.read_table(bundle_dir / "out" / "fec_candidate_people.parquet")["anchor_identifier"].to_pylist())
    assert {"S8MO00012", "H2FL24037"} <= people_ids


def test_regression_p1_1_and_p2_2_junk_ranks_encoding_mac_and_dup_tokens() -> None:
    """P1-1 + P2-2: Comma-inverted jokes/profanity/single-letter surnames quarantined; inline military ranks
    stripped; encoding '?' mapped accurately; non-Scottish Mac* unmangled; consecutive duplicate tokens collapsed.
    """
    for junk in (
        "FAKE, THIS IS",
        "PRESIDENT, HIPHOP FOR",
        "PRYCE, DICTATOR QUINCI",
        "NUTS, SUCK MY",
        "NUTS, CEEDEEZ",
        "PLEASE, BITCH",
        "SUCK, PONZI SCHEMES",
        "PREZ, YODA FOR",
        "STARWARS, YODA",
        "GRYFFINDOR, HAIRY PAWTER OF",
        "BILLIONAIRE, SHELBY PIKACHU",
        "KNOWLES, BEYONC? GISELLE",
        "MANDELA, BARACK OBAMA",
        "COBAIN, KURT DONALD",
        "X, MALCOLM",
        "B, B B",
        "T, DON J",
        "GARRET, SAMMY NO MIDDLE NAME",
    ):
        sc = mod.pre_normalize_fec_name(junk)
        assert sc.normalized is None and sc.display_name is None, f"Expected quarantine for {junk!r}, got {sc.display_name!r}"

    # Inline military ranks & chained credentials stripped cleanly without breaking surname "Captain" or real "Mandela Barnes"
    assert mod.pre_normalize_fec_name("MASTRIANO, DOUGLAS COL").display_name == "Douglas Mastriano"
    assert mod.pre_normalize_fec_name("WEAVER, JOHN GLEN LT COL").display_name == "John Glen Weaver"
    assert mod.pre_normalize_fec_name("CAPTAIN, MICHAEL T. SGT").display_name == "Michael T. Captain"
    assert mod.pre_normalize_fec_name("SALAS, ANDREW E. BRIG GEN").display_name == "Andrew E. Salas"
    assert mod.pre_normalize_fec_name("BARNES, MANDELA").display_name == "Mandela Barnes"

    # Encoding '?' accuracy (P2-2)
    assert mod.pre_normalize_fec_name("MU?OZ, HEATHER DR.").display_name == "Heather Munoz"
    assert mod.pre_normalize_fec_name("D?AMICO, SAMUEL NICHOLAS MR").display_name == "Samuel Nicholas D'Amico"
    assert mod.pre_normalize_fec_name("TREVI?O, AARON DAVID").display_name == "Aaron David Trevino"
    assert mod.pre_normalize_fec_name("BOLA?OS SCOW, ADAM").display_name == "Adam Bolanos Scow"

    # Mac* title-casing (P2-2)
    assert mod.pre_normalize_fec_name("MACIEJEWSKI, JAN").display_name == "Jan Maciejewski"
    assert mod.pre_normalize_fec_name("MACKLIN, THOMAS").display_name == "Thomas Macklin"
    assert mod.pre_normalize_fec_name("MACARENO, LUIS").display_name == "Luis Macareno"
    assert mod.pre_normalize_fec_name("MACDONALD, IAN").display_name == "Ian MacDonald"
    assert mod.pre_normalize_fec_name("MACNAUGHTON, GLENN").display_name == "Glenn MacNaughton"

    # Consecutive duplicate tokens collapsed on 3+ tokens, while preserving 2-word reduplicated names (P2-2)
    assert mod.pre_normalize_fec_name("WELDAY, PAUL F F").display_name == "Paul F. Welday"
    assert mod.pre_normalize_fec_name("HOOPER, ALEXANDER HOOPER").display_name == "Alexander Hooper"
    assert mod.pre_normalize_fec_name("TUIKA, TUIKA").display_name == "Tuika Tuika"


def test_regression_p1_2_reserved_fec_ids_reanchor_and_split_mst_hub_cleanly(tmp_path: Path) -> None:
    """P1-2: When reserved_fec_ids overlaps (a) a cluster anchor or (b) a degree-2 MST hub,
    build_fec_candidates_landing MUST re-anchor / sub-partition surviving unreserved IDs so ZERO unreserved
    IDs are silently dropped and ZERO multi-ID entities are emitted with 0 positive judgements.
    """
    # Construct a 3-node chain cluster A -- B -- C where B is a degree-2 MST hub (A-B shares PCC1, B-C shares PCC2).
    raw_parquet = _write_synthetic_fec_parquet(
        tmp_path / "raw.parquet",
        [
            _fec_row("H0OR01001", "DELGADO, CARMEN", cycle=2020, party="DEM", office="H", office_state="OR", office_district="01", pcc="C00910001"),
            _fec_row("H2OR01002", "DELGADO, CARMEN", cycle=2022, party="DEM", office="H", office_state="OR", office_district="01", pcc="C00910001"),
            _fec_row("H2OR01002", "DELGADO, CARMEN", cycle=2024, party="DEM", office="H", office_state="OR", office_district="01", pcc="C00910002"),
            _fec_row("S4OR00003", "DELGADO, CARMEN", cycle=2024, party="DEM", office="S", office_state="OR", office_district="00", pcc="C00910002"),
        ],
    )
    bundle_dir = tmp_path / "FEC-CANDIDATES"
    mod.build_fec_candidates_bundle(
        raw_parquet,
        bundle_dir / "out",
        receipts_path=bundle_dir / "RECEIPTS.json",
        verify_pin=False,
    )
    bundle = mod.load_fec_candidates_bundle(bundle_dir, verify_receipts=True)
    assert bundle is not None and bundle.people.num_rows == 1 and bundle.dedupe_links.num_rows == 2

    # Case A: Anchor H0OR01001 is reserved -> remaining {H2OR01002, S4OR00003} stay connected via (H2OR01002, S4OR00003),
    # re-anchored on H2OR01002 with 1 entity, 2 identifiers, 2 claims, and 1 positive judgement!
    land_a = mod.build_fec_candidates_landing(bundle, reserved_fec_ids={"H0OR01001"})
    assert land_a.people_landing.entities.num_rows == 1
    assert land_a.people_landing.entities["anchor_identifier"].to_pylist() == ["H2OR01002"]
    assert set(land_a.people_landing.identifiers["source_identifier"].to_pylist()) == {"H2OR01002", "S4OR00003"}
    assert land_a.claims_bulk.num_rows == 2
    assert len(land_a.judgements) == 1
    assert {land_a.judgements[0]["left"][1], land_a.judgements[0]["right"][1]} == {"H2OR01002", "S4OR00003"}
    assert len(land_a.people_landing.queue) == 0

    # Case B: Degree-2 MST hub H2OR01002 is reserved -> remaining {H0OR01001, S4OR00003} have NO direct surviving edge,
    # so they partition cleanly into TWO singleton entities (ZERO dropped IDs, ZERO 0-judgement multi-ID entities)!
    land_b = mod.build_fec_candidates_landing(bundle, reserved_fec_ids={"H2OR01002"})
    assert land_b.people_landing.entities.num_rows == 2
    assert set(land_b.people_landing.entities["anchor_identifier"].to_pylist()) == {"H0OR01001", "S4OR00003"}
    assert set(land_b.people_landing.identifiers["source_identifier"].to_pylist()) == {"H0OR01001", "S4OR00003"}
    assert land_b.claims_bulk.num_rows == 2
    assert len(land_b.judgements) == 0
    assert len(land_b.people_landing.queue) == 0


# --- 8. Live Materialized Bundle Contract & Zero-PII Verification ---------------------------------


def test_live_bundle_receipts_audits_determinism_and_zero_pii() -> None:
    live_bundle_dir = _live_bundle_dir()
    if live_bundle_dir is None:
        pytest.skip("SPICYENTITIES_BUNDLES_ROOT not set or FEC-CANDIDATES bundle not materialized")
    bundle = mod.load_fec_candidates_bundle(live_bundle_dir, verify_receipts=True)
    assert bundle is not None
    assert bundle.people.num_rows == 49_078
    assert bundle.memberships.num_rows == 51_808
    assert bundle.dedupe_links.num_rows == 2_730
    assert bundle.spine_links.num_rows == 37

    # Zero digits or PII patterns in ANY emitted canonical_name or alias across all 49,078 people.
    digit_re = re.compile(r"\d")
    for cn, aliases in zip(
        bundle.people["canonical_name"].to_pylist(),
        bundle.people["aliases"].to_pylist(),
        strict=True,
    ):
        assert not digit_re.search(cn), f"Digit leaked in canonical_name: {cn!r}"
        mod.assert_no_emitted_pii(cn, context="live_canonical")
        for al in aliases or ():
            assert not digit_re.search(al), f"Digit leaked in alias: {al!r}"
            mod.assert_no_emitted_pii(al, context="live_alias")

    # Pinned audit JSONs match exact SHA-256 and pass make_json_audit_validator.
    for entry in mod.audit_registry_entries():
        fname = (
            mod.AUDIT_FILENAMES["dedupe_audit"]
            if entry.stratum == mod.STRATUM_DEDUPE
            else mod.AUDIT_FILENAMES["spine_link_audit"]
        )
        raw = (live_bundle_dir / "audit" / fname).read_bytes()
        assert sha256(raw).hexdigest() == entry.expected_sha256
        assert entry.validator is not None
        entry.validator(raw)

    # Blind-audit sampler is deterministic and meets 30/40/30 + 37-census quotas.
    s1 = mod.draw_blind_audit_samples(bundle)
    s2 = mod.draw_blind_audit_samples(bundle)
    assert s1 == s2
    assert len(s1["dedupe_audit"]) == 100
    assert len(s1["spine_link_audit"]) == 37


def test_wave4_shared_module_wiring_stays_in_sync() -> None:
    """Verify rulings, precision registry, bundle pins, guards, and acquisitions registry match fec_candidates."""
    from spicyentities import bundles, guards, precision, rulings
    from spicyentities.acquisitions.registry import REGISTRY

    assert "fec_candidates" in REGISTRY
    spec = REGISTRY["fec_candidates"]
    expected_pins = (*mod.FEC_PIN_KEYS.values(), *mod.FEC_AUDIT_PIN_KEYS.values())
    assert set(spec.pinned_bundle_keys) == set(expected_pins)
    for pin_key in expected_pins:
        assert pin_key in bundles.BUNDLE_FILES
    for audit_pin in mod.FEC_AUDIT_PIN_KEYS.values():
        assert bundles.OWNER_FILES.get(audit_pin) == "owner_adjudication_file"

    assert rulings.PUBLIC_FEDERAL_CANDIDATES == mod.PUBLIC_FEDERAL_CANDIDATES
    assert mod.PUBLIC_FEDERAL_CANDIDATES in rulings.AUDIENCE_RULINGS
    for ruling_id, (disp, text) in mod.FEC_RULING_SPECS.items():
        assert ruling_id in rulings.RULINGS
        assert rulings.RULINGS[ruling_id].disposition == disp
        assert rulings.RULINGS[ruling_id].text == text
    for cat, ruling_id in mod.FEC_CATEGORY_RULINGS.items():
        assert rulings.CATEGORY_RULINGS.get(cat) == ruling_id

    assert "fec_candidate" in guards.RECOVERY_OVERRIDES
    assert "fec_candidate" in guards.anchor_recovery_systems()
    assert "fec_candidate" not in guards.once_per_entity_systems()

    by_stratum = {e.stratum: e for e in precision.POST_ESTIMATE_AUDIT_REGISTRY}
    for entry in mod.audit_registry_entries():
        reg_entry = by_stratum[entry.stratum]
        assert reg_entry.evidence_pin == entry.evidence_pin
        assert reg_entry.N_h == entry.N_h
        assert reg_entry.n == entry.n
        assert reg_entry.successes == entry.successes
        assert reg_entry.census == entry.census
        assert reg_entry.expected_sha256 == entry.expected_sha256
