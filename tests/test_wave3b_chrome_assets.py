"""Unit and planted-PII negative-control tests for Wave 3B Chrome Asset connectors:
FAA ReleasableAircraft, FCC Form 323 / 323-E Broadcast Ownership, and NRC Operating Reactors.
"""

from __future__ import annotations

import hashlib
import io
import stat
import struct
import zipfile
from datetime import date
from pathlib import Path
from typing import Any

import openpyxl
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from spicyentities import guards, schema_contract
from spicyentities.connector_engine import _validate_connector_output_duckdb
from spicyentities.connector_spec import (
    ConnectorContext,
    ConnectorInputPin,
    ConnectorOutput,
    validate_connector_registration,
)
from spicyentities.connectors._wave3b_zip import (
    _BoundedBinaryReader,
    open_zip_member_bounded_text,
    read_zip_member_bounded,
    validate_xlsx_zip_bytes,
    validate_zip_archive,
)
from spicyentities.connectors.faa_aircraft import (
    FaaAircraftConnector,
    iter_faa_master_records,
    normalize_faa_n_number,
)
from spicyentities.connectors.fcc_broadcast_323 import (
    FccBroadcast323Connector,
    normalize_fcc_facility_id,
)
from spicyentities.connectors.nrc_reactors import (
    NrcReactorsConnector,
    normalize_nrc_docket,
    split_nrc_co_licensees,
)


def _pin_file(path: Path, system: str) -> ConnectorInputPin:
    digest = hashlib.sha256(path.read_bytes()).hexdigest()
    return ConnectorInputPin(
        system=system,
        provenance="retained",
        path=path,
        sha256=digest,
        observed_at="2026-12-25T00:00:00Z",
        scope="unit-test",
    )


def _output_contains_text(out: ConnectorOutput, needle: str) -> bool:
    needle_l = needle.lower()
    for tbl in (
        out.entity_obs,
        out.id_claim,
        out.rel_claim,
        out.label_claim,
        out.judgement_or_queue,
    ):
        for row in tbl.to_pylist():
            for val in row.values():
                if val is not None and needle_l in str(val).lower():
                    return True
    return False


def _write_minimal_base_orgs(
    base_dir: Path,
    orgs: list[tuple[str, str, str, str, str]],
) -> dict[str, Path]:
    """Write minimal linked/organizations & linked/entity-identifiers Parquets.

    ``orgs`` tuples: ``(org_id, canonical_name, state, source_system, source_identifier)``.
    """
    base_dir.mkdir(parents=True, exist_ok=True)
    orgs_path = base_dir / "organizations.parquet"
    ids_path = base_dir / "entity-identifiers.parquet"
    pq.write_table(
        pa.table(
            {
                "org_id": [o[0] for o in orgs],
                "canonical_name": [o[1] for o in orgs],
                "state": [o[2] for o in orgs],
                "status": ["active"] * len(orgs),
                "audience": ["publishable"] * len(orgs),
            }
        ),
        orgs_path,
    )
    pq.write_table(
        pa.table(
            {
                "entity_kind": ["organization"] * len(orgs),
                "org_id": [o[0] for o in orgs],
                "person_id": pa.array([None] * len(orgs), type=pa.string()),
                "source_system": [o[3] for o in orgs],
                "source_identifier": [o[4] for o in orgs],
                "is_primary": [True] * len(orgs),
                "audience": ["publishable"] * len(orgs),
                "valid_from": pa.array([None] * len(orgs), type=pa.date32()),
                "valid_through": pa.array([None] * len(orgs), type=pa.date32()),
            }
        ),
        ids_path,
    )
    return {
        "linked/organizations": orgs_path,
        "linked/entity-identifiers": ids_path,
    }


def _make_faa_zip(path: Path, master_rows: list[list[str]], *, include_refused: bool = True) -> Path:
    headers = [
        "N-NUMBER",
        "SERIAL NUMBER",
        "MFR MDL CODE",
        "ENG MFR MDL",
        "YEAR MFR",
        "TYPE REGISTRANT",
        "NAME",
        "STREET",
        "STREET2",
        "CITY",
        "STATE",
        "ZIP CODE",
        "REGION",
        "COUNTY",
        "COUNTRY",
        "LAST ACTION DATE",
        "CERT ISSUE DATE",
        "CERTIFICATION",
        "TYPE AIRCRAFT",
        "TYPE ENGINE",
        "STATUS CODE",
        "MODE S CODE",
        "FRACT OWNER",
        "AIR WORTH DATE",
        "OTHER NAMES(1)",
        "OTHER NAMES(2)",
        "OTHER NAMES(3)",
        "OTHER NAMES(4)",
        "OTHER NAMES(5)",
        "EXPIRATION DATE",
        "UNIQUE ID",
        "KIT MFR",
        "KIT MODEL",
        "MODE S CODE HEX",
        "",
    ]
    buf = io.StringIO()
    buf.write(",".join(headers) + "\n")
    for r in master_rows:
        padded = r + [""] * (len(headers) - len(r))
        buf.write(",".join(padded) + "\n")
    with zipfile.ZipFile(path, "w") as zf:
        zf.writestr("MASTER.txt", "\ufeff" + buf.getvalue())
        if include_refused:
            zf.writestr("DEREG.txt", "N-NUMBER,NAME,STREET\n99999,PRIVATE DEREG PERSON,99 SECRET DEREG LN\n")
            zf.writestr("RESERVED.txt", "N-NUMBER,REGISTRANT\n88888,PRIVATE RESERVED PERSON\n")
            zf.writestr("DEALER.txt", "CERTIFICATE-NUMBER,NAME\nD1234,PRIVATE DEALER\n")
    return path


def _make_fcc_323_xlsx_bytes(
    rows: list[list[Any]],
    *,
    swap_demo_into_col5: bool = False,
) -> bytes:
    wb = openpyxl.Workbook()
    ws1 = wb.active
    ws1.title = "Tables 1 and 2"
    banner = [None] * 10 + ["Table 1"] + [None] * 5
    headers = [
        "Call Sign (as of December 2024)",
        "10/1/2023 Call Sign (if different)",
        "FCC ID",
        "City",
        "State",
        "Female" if swap_demo_into_col5 else "Metro \n1-100",
        "Metro 101+",
        "Outside Metro",
        "Licensee (as of December 2024)",
        "10/1/2023 Licensee",
        "Female",
        "Male",
        "Hispanic",
        "Non-Hispanic",
        "Black or African American",
        "RaceSentinelHeader",
    ]
    ws1.append(banner)
    ws1.append(headers)
    for r in rows:
        ws1.append(r)

    # Duplicate station rows on second sheet (mirrors live Tables 3 and 4) to verify dedup.
    ws2 = wb.create_sheet("Tables 3 and 4")
    ws2.append(banner)
    ws2.append(headers)
    for r in rows:
        ws2.append(r)

    bio = io.BytesIO()
    wb.save(bio)
    return bio.getvalue()


# ---------------------------------------------------------------------------
# 1. FAA ReleasableAircraft Tests
# ---------------------------------------------------------------------------


def test_faa_registration_and_strict_allowlist_and_zero_pii_leak(tmp_path: Path) -> None:
    conn = FaaAircraftConnector()
    assert validate_connector_registration(conn) == []
    assert "faa_n_number" in guards.NON_MERGE_KEY_SYSTEMS

    assert normalize_faa_n_number("10009") == "N10009"
    assert normalize_faa_n_number("N102DH") == "N102DH"
    assert normalize_faa_n_number("00000") is None
    assert normalize_faa_n_number("N123IO") is None  # I/O disallowed by 14 CFR 47.15

    base_tables = _write_minimal_base_orgs(
        tmp_path / "base",
        [
            ("org:acme000000000001", "ACME AVIATION CORP", "IL", "sam", "ACMEUEI00001"),
            ("org:llc0000000000002", "NINE AT LLC", "TN", "sec", "0001234567"),
            ("org:fed0000000000003", "Department of Agriculture", "DC", "federal_agencies", "agriculture-department"),
        ],
    )

    def _row(n: str, tr: str, name: str, street: str, street2: str, city: str, st: str, other1: str, cert: str = "20200115", exp: str = "20290131", uid: str = "UID1") -> list[str]:
        r = [""] * 34
        r[0] = n
        r[5] = tr
        r[6] = name
        r[7] = street
        r[8] = street2
        r[9] = city
        r[10] = st
        r[14] = "US"
        r[16] = cert
        r[24] = other1
        r[29] = exp
        r[30] = uid
        return r

    master_rows = [
        # Admitted ('3','5','7','8') with planted STREET / STREET2 / OTHER NAMES PII sentinels!
        _row("10009", "3", "ACME AVIATION CORP", "742 EVERGREEN PLANTED ST", "APT 999 SECRET", "CHICAGO", "IL", "COOWNER_SENTINEL_3", uid="U3"),
        _row("1006G", "5", "U.S. Department of Agriculture", "1400 SECRET GOV ST", "SUITE B", "WASHINGTON", "DC", "COOWNER_SENTINEL_5", uid="U5"),
        _row("10000", "7", "NINE AT LLC", "511 PRIVATE LLC AVE", "FLOOR 2", "NASHVILLE", "TN", "COOWNER_SENTINEL_7", uid="U7"),
        _row("102DH", "8", "FOREIGN AERO HOLDINGS INC", "2926 NONCITIZEN DR", "BLDG 4", "VERO BEACH", "FL", "COOWNER_SENTINEL_8", uid="U8"),
        # Dropped non-corporate types ('1','2','4','9','') with planted individual PII!
        _row("100", "1", "JANE PRIVATE INDIVIDUAL", "111 HOME INDIV LN", "BOX 1", "KETCHUM", "OK", "INDIV_OTHER_1", uid="U1"),
        _row("100SL", "2", "GORDON PARTNERSHIP", "222 HOME PARTNER RD", "", "RACINE", "WI", "PARTNER_OTHER_2", uid="U2"),
        _row("1000M", "4", "RAYMOND COOWNER", "333 HOME COOWN AVE", "", "LAS VEGAS", "NM", "COOWN_OTHER_4", uid="U4"),
        _row("15MV", "9", "NONCITIZEN COOWNERS", "444 HOME NONCIT WAY", "", "SUNNYVALE", "CA", "NONCIT_OTHER_9", uid="U9"),
        _row("100FC", "", "BLANK REGISTRANT", "555 BLANK ST", "", "", "", "BLANK_OTHER", uid="U0"),
    ]
    zip_path = _make_faa_zip(tmp_path / "ReleasableAircraft.zip", master_rows)

    stats: dict[str, int] = {}
    admitted = list(iter_faa_master_records(zip_path, stats=stats))
    assert len(admitted) == 4
    assert stats["admitted_rows"] == 4
    assert stats["dropped_individual"] == 1
    assert stats["dropped_partnership"] == 1
    assert stats["dropped_co_owned"] == 1
    assert stats["dropped_non_citizen_co_owned"] == 1
    assert stats["dropped_blank"] == 1
    for rec in admitted:
        assert "STREET" not in rec
        assert "STREET2" not in rec
        assert "OTHER NAMES(1)" not in rec

    pin = _pin_file(zip_path, "faa_releasable_aircraft")
    ctx = ConnectorContext(
        as_of=date(2026, 12, 25),
        base_tables=base_tables,
        scratch_dir=tmp_path / "scratch",
        input_pins={"faa_releasable_aircraft": pin},
    )
    out = conn.extract(ctx)
    _validate_connector_output_duckdb(
        conn, out, allowed_source_shas=frozenset({pin.sha256}), allow_tier2_mint=True
    )

    # Zero entities minted (never mint individuals or aircraft); 3 corroborated id_claims (all is_primary=False).
    assert out.entity_obs.num_rows == 0
    assert out.rel_claim.num_rows == 0
    assert out.id_claim.num_rows == 3
    claims = out.id_claim.to_pylist()
    assert all(c["source_system"] == "faa_n_number" and c["is_primary"] is False for c in claims)
    assert {(c["anchor_system"], c["source_identifier"]) for c in claims} == {
        ("sam", "N10009"),
        ("federal_agencies", "N1006G"),
        ("sec", "N10000"),
    }
    # 1 uncorroborated admitted corporate registrant ('8') held in review_queue.
    assert out.judgement_or_queue.num_rows == 1

    # Planted-PII negative control: ZERO leaks of individuals, DEREG/RESERVED/DEALER, STREET, STREET2, or OTHER NAMES!
    for forbidden in (
        "JANE PRIVATE INDIVIDUAL",
        "GORDON PARTNERSHIP",
        "RAYMOND COOWNER",
        "NONCITIZEN COOWNERS",
        "BLANK REGISTRANT",
        "742 EVERGREEN PLANTED ST",
        "APT 999 SECRET",
        "1400 SECRET GOV ST",
        "511 PRIVATE LLC AVE",
        "2926 NONCITIZEN DR",
        "COOWNER_SENTINEL_3",
        "COOWNER_SENTINEL_5",
        "COOWNER_SENTINEL_7",
        "COOWNER_SENTINEL_8",
        "PRIVATE DEREG PERSON",
        "PRIVATE RESERVED PERSON",
        "PRIVATE DEALER",
    ):
        assert not _output_contains_text(out, forbidden), f"PII sentinel leaked: {forbidden!r}"


@pytest.mark.parametrize("bad_name", ["DEREG.txt", "RESERVED.txt", "DEALER.txt"])
def test_faa_refuses_dereg_reserved_dealer_and_symlink_and_remote_uri(
    tmp_path: Path, bad_name: str
) -> None:
    conn = FaaAircraftConnector()
    bad_file = tmp_path / bad_name
    bad_file.write_text("N-NUMBER,NAME\n100,TEST\n", encoding="utf-8")

    with pytest.raises(ValueError, match="refuses"):
        list(iter_faa_master_records(bad_file))

    pin = _pin_file(bad_file, "faa_releasable_aircraft")
    ctx = ConnectorContext(
        as_of=date(2026, 12, 25),
        base_tables={},
        scratch_dir=tmp_path / "scratch",
        input_pins={"faa_releasable_aircraft": pin},
    )
    with pytest.raises(ValueError, match="refuses"):
        conn.extract(ctx)

    # Symlink refusal
    real_master = tmp_path / "MASTER.txt"
    real_master.write_text("N-NUMBER,TYPE REGISTRANT,NAME\n10009,3,ACME CORP\n", encoding="utf-8")
    sym = tmp_path / "sym_master.txt"
    sym.symlink_to(real_master)
    with pytest.raises(ValueError, match="symlink"):
        list(iter_faa_master_records(sym))

    # Remote URI refusal
    with pytest.raises(ValueError, match="remote URI"):
        list(iter_faa_master_records("https://registry.faa.gov/ReleasableAircraft.zip"))


# ---------------------------------------------------------------------------
# 2. FCC Form 323 & 323-E Broadcast Ownership Tests
# ---------------------------------------------------------------------------


def test_fcc_323_strict_10_col_strip_and_cancelled_exclusion(tmp_path: Path) -> None:
    conn = FccBroadcast323Connector()
    assert validate_connector_registration(conn) == []
    assert "fcc_facility_id" in guards.NON_MERGE_KEY_SYSTEMS
    assert "broadcast_licensee_of" in guards.RELATIONSHIP_TYPES
    assert "broadcast_licensee_of" in schema_contract.load_schema_contract()["predicates"]
    assert normalize_fcc_facility_id(2.0) == "2"
    assert normalize_fcc_facility_id("0") is None

    base_tables = _write_minimal_base_orgs(
        tmp_path / "base",
        [
            ("org:fcc0000000000001", "BEST BROADCASTING INC.", "MO", "fcc_frn", "0001234567"),
        ],
    )

    rows = [
        # Active corroborated station (same licensee in 2023 & 2024) + planted demographic values!
        ["KFMZ", "", 2, "BROOKFIELD", "MO", 0, 0, 1, "BEST BROADCASTING INC.", "BEST BROADCASTING INC.", "DEMO_FEMALE_LEAK", "DEMO_MALE_LEAK", "DEMO_HISPANIC_LEAK", 1, "DEMO_BLACK_LEAK", "DEMO_RACE_LEAK"],
        # Active station with ownership transfer (prior 10/1/2023 licensee differs)
        ["WPDX", "WOLD", 3, "MORGANTOWN", "WV", 0, 1, 0, "AJG CORPORATION", "LEGACY RADIO LLC", 1, 0, 1, 0, 1, 0],
        # LICENSE CANCELLED row -> MUST be dropped!
        ["DDKOMI-CD", "KOMI-CD", 87, "WOODWARD", "OK", 1, 0, 0, "LICENSE CANCELLED  D/B/A KOMI-DTV", "OMNI BROADCASTING COMPANY", 1, 0, 0, 1, 0, 0],
    ]
    zpath = tmp_path / "323-spreadsheets.zip"
    with zipfile.ZipFile(zpath, "w") as zf:
        zf.writestr("323 Spreadsheets/AM Commercial.xlsx", _make_fcc_323_xlsx_bytes(rows))

    # Also test a 323-E workbook with a demographic header planted inside col 5 (must be ignored!).
    zpath_e = tmp_path / "323-e-spreadsheets.zip"
    with zipfile.ZipFile(zpath_e, "w") as zf:
        zf.writestr(
            "323-E Spreadsheets/FM Noncommercial.xlsx",
            _make_fcc_323_xlsx_bytes(
                [["WGTI", "", 173, "WINFALL", "NC", "SWAPPED_FEMALE_SENTINEL", 0, 1, "EDUCATIONAL MEDIA FOUNDATION", "EDUCATIONAL MEDIA FOUNDATION", 1, 1, 0, 1, 0, 0]],
                swap_demo_into_col5=True,
            ),
        )

    pin_c = _pin_file(zpath, "fcc_323_commercial")
    pin_e = _pin_file(zpath_e, "fcc_323e_noncommercial")
    ctx = ConnectorContext(
        as_of=date(2026, 12, 25),
        base_tables=base_tables,
        scratch_dir=tmp_path / "scratch",
        input_pins={"fcc_323_commercial": pin_c, "fcc_323e_noncommercial": pin_e},
    )
    out = conn.extract(ctx)
    _validate_connector_output_duckdb(
        conn, out, allowed_source_shas=frozenset({pin_c.sha256, pin_e.sha256}), allow_tier2_mint=True
    )

    rels = out.rel_claim.to_pylist()
    # Expect 3 non-self-loop edges: fac 3 current (AJG), fac 3 prior (LEGACY), fac 173 (EMF).
    # Fac 2's single-licensee ownership is carried via id_claim below (avoiding a projected self-loop).
    # Fac 87 (LICENSE CANCELLED) MUST be absent!
    assert len(rels) == 3
    assert all(r["relationship_type"] == "broadcast_licensee_of" for r in rels)
    assert all(r["object_system"] == "fcc_facility_id" for r in rels)
    assert "87" not in {r["object_identifier"] for r in rels}
    assert {"3", "173"} == {r["object_identifier"] for r in rels}

    # Corroborated licensee BEST BROADCASTING INC. attaches fcc_facility_id '2' as is_primary=False!
    assert out.id_claim.num_rows == 1
    idc = out.id_claim.to_pylist()[0]
    assert idc["anchor_system"] == "fcc_frn"
    assert idc["source_system"] == "fcc_facility_id"
    assert idc["source_identifier"] == "2"
    assert idc["is_primary"] is False

    # Zero demographic leaks!
    for forbidden in (
        "DEMO_FEMALE_LEAK",
        "DEMO_MALE_LEAK",
        "DEMO_HISPANIC_LEAK",
        "DEMO_BLACK_LEAK",
        "DEMO_RACE_LEAK",
        "SWAPPED_FEMALE_SENTINEL",
        "LICENSE CANCELLED",
        "KOMI-DTV",
    ):
        assert not _output_contains_text(out, forbidden), f"Demographic/cancelled leak: {forbidden!r}"

    # Symlink & remote URI refusal
    sym = tmp_path / "sym_323.zip"
    sym.symlink_to(zpath)
    with pytest.raises(ValueError, match="symlink"):
        conn.extract(
            ConnectorContext(
                as_of=date(2026, 12, 25),
                base_tables={},
                scratch_dir=tmp_path / "scratch",
                input_pins={"fcc_323_commercial": _pin_file(sym, "fcc_323_commercial")},
            )
        )
    with pytest.raises(ValueError, match="remote URI"):
        conn.extract(
            ConnectorContext(
                as_of=date(2026, 12, 25),
                base_tables={},
                scratch_dir=tmp_path / "scratch",
                input_pins={
                    "fcc_323_commercial": ConnectorInputPin(
                        system="fcc_323_commercial",
                        provenance="retained",
                        path=Path("s3://bucket/323-spreadsheets.zip"),
                        sha256="a" * 64,
                        observed_at="2026-12-25T00:00:00Z",
                        scope="test",
                    )
                },
            )
        )


# ---------------------------------------------------------------------------
# 3. NRC Operating Reactors Tests
# ---------------------------------------------------------------------------


def test_nrc_apostrophe_normalization_colicensee_split_and_history_refusal(tmp_path: Path) -> None:
    conn = NrcReactorsConnector()
    assert validate_connector_registration(conn) == []
    assert "nrc_docket" in guards.NON_MERGE_KEY_SYSTEMS
    assert "nuclear_licensee_of" in guards.RELATIONSHIP_TYPES
    assert "nuclear_licensee_of" in schema_contract.load_schema_contract()["predicates"]

    # Apostrophe & sentinel tests
    assert normalize_nrc_docket("0'5000529") == "05000529"
    assert normalize_nrc_docket("05000313") == "05000313"
    assert normalize_nrc_docket("05200025") == "05200025"
    assert normalize_nrc_docket("05000000") is None
    assert normalize_nrc_docket("05200000") is None

    # Co-licensee split & safe non-split tests
    assert split_nrc_co_licensees(
        "Energy Harbor Nuclear Generation LLC and Energy Harbor Nuclear Corp."
    ) == [
        ("Energy Harbor Nuclear Generation LLC", None),
        ("Energy Harbor Nuclear Corp.", None),
    ]
    assert split_nrc_co_licensees(
        "Calvert Cliffs Nuclear Power Plant, LLC – Owner<br> Constellation Energy Generation, LLC – Operator"
    ) == [
        ("Calvert Cliffs Nuclear Power Plant, LLC", "owner"),
        ("Constellation Energy Generation, LLC", "operator"),
    ]
    assert split_nrc_co_licensees("Pacific Gas and Electric Co.") == [
        ("Pacific Gas and Electric Co.", None)
    ]
    assert split_nrc_co_licensees("Florida Power and Light Co.") == [
        ("Florida Power and Light Co.", None)
    ]

    # Hard refusal of licensing-history.xlsx by filename AND by Modified By staff PII column!
    bad_hist = tmp_path / "commercial-nuclear-power-plant-licensing-history.xlsx"
    wb_bad = openpyxl.Workbook()
    ws_bad = wb_bad.active
    ws_bad.append(["Year", "CP", "OL", "Modified By"])
    ws_bad.append([2022, 0, 93, "Meyer, Matthew"])
    wb_bad.save(bad_hist)
    with pytest.raises(ValueError, match="refuses"):
        conn.extract(
            ConnectorContext(
                as_of=date(2026, 12, 25),
                base_tables={},
                scratch_dir=tmp_path / "scratch",
                input_pins={"nrc_operating_reactors": _pin_file(bad_hist, "nrc_operating_reactors")},
            )
        )

    innocuous_bad = tmp_path / "reactors_with_staff_pii.xlsx"
    wb_bad.save(innocuous_bad)
    with pytest.raises(ValueError, match="staff PII"):
        conn.extract(
            ConnectorContext(
                as_of=date(2026, 12, 25),
                base_tables={},
                scratch_dir=tmp_path / "scratch",
                input_pins={"nrc_operating_reactors": _pin_file(innocuous_bad, "nrc_operating_reactors")},
            )
        )

    # Full extraction test on reactors-operating.xlsx fixture with apostrophe + co-licensee + <br>
    base_tables = _write_minimal_base_orgs(
        tmp_path / "base",
        [
            ("org:aps0000000000001", "Arizona Public Service Company", "AZ", "sec", "0000007286"),
        ],
    )
    good_xlsx = tmp_path / "reactors-operating.xlsx"
    wb = openpyxl.Workbook()
    ws = wb.active
    ws.title = "query (1)"
    ws.append([
        "Year of Update",
        "Plant Name, Unit Number",
        "Docket Number",
        "License Number",
        "Location",
        "Parent Company Utility Name",
        "Licensee",
        "Operating License Issued",
        "Operating License Expires",
    ])
    ws.append([
        "2022",
        "Palo Verde Nuclear Generating Station, Unit 2",
        "0'5000529",
        "NPF-51",
        "Wintersburg, AZ (50 MI W of Phoenix, AZ)",
        "Arizona Public Service Company",
        "Arizona Public Service Company",
        date(1986, 4, 24),
        date(2046, 4, 24),
    ])
    ws.append([
        "2022",
        "Beaver Valley Power Station, Unit 1",
        "05000334",
        "DPR-66",
        "Shippingport, PA (17 MI W of McCandless, PA)",
        "Energy Harbor Corp.",
        "Energy Harbor Nuclear Generation LLC and Energy Harbor Nuclear Corp.",
        date(1976, 7, 2),
        date(2036, 1, 29),
    ])
    ws.append([
        "2022",
        "Calvert Cliffs Nuclear Power Plant, Unit 1",
        "05000317",
        "DPR-53",
        "Lusby, MD (40 MI S of Annapolis, MD)",
        "Constellation Energy Corporation",
        "Calvert Cliffs Nuclear Power Plant, LLC – Owner<br> Constellation Energy Generation, LLC – Operator",
        date(1974, 7, 31),
        date(2034, 7, 31),
    ])
    wb.save(good_xlsx)

    pin = _pin_file(good_xlsx, "nrc_operating_reactors")
    out = conn.extract(
        ConnectorContext(
            as_of=date(2026, 12, 25),
            base_tables=base_tables,
            scratch_dir=tmp_path / "scratch",
            input_pins={"nrc_operating_reactors": pin},
        )
    )
    _validate_connector_output_duckdb(
        conn, out, allowed_source_shas=frozenset({pin.sha256}), allow_tier2_mint=True
    )

    rels = out.rel_claim.to_pylist()
    # 2 (Beaver Valley co-licensees) + 2 (Calvert Cliffs owner+operator) = 4 non-self-loop edges!
    # Single-licensee Palo Verde (05000529) is carried via id_claim below (avoiding a projected self-loop).
    assert len(rels) == 4
    assert all(r["relationship_type"] == "nuclear_licensee_of" for r in rels)
    assert all(r["object_system"] == "nrc_docket" for r in rels)
    assert {"05000334", "05000317"} == {r["object_identifier"] for r in rels}

    # Corroborated Palo Verde licensee gets non-primary nrc_docket id_claim with repaired '05000529'!
    assert out.id_claim.num_rows == 1
    idc = out.id_claim.to_pylist()[0]
    assert idc["anchor_system"] == "sec"
    assert idc["source_system"] == "nrc_docket"
    assert idc["source_identifier"] == "05000529"
    assert idc["is_primary"] is False


# ---------------------------------------------------------------------------
# 4. Round-2 Hardening Regressions (ZIP/XLSX bombs, traversal, headers, b_redir, years)
# ---------------------------------------------------------------------------


def test_wave3b_zip_defeats_backslash_non_first_traversal_symlink_and_spoofed_bomb(
    tmp_path: Path,
) -> None:
    # 1. Backslash traversal
    z_bs = tmp_path / "backslash.zip"
    with zipfile.ZipFile(z_bs, "w") as zf:
        zf.writestr("MASTER.txt", "N-NUMBER,TYPE REGISTRANT,NAME\n10009,3,ACME CORP\n")
        zf.writestr("..\\evil.txt", "pwned")
    with pytest.raises(ValueError, match="backslash"):
        list(iter_faa_master_records(z_bs))

    # 2. Non-first-entry parent traversal (MASTER.txt is first; MUST NOT break early!)
    z_trav = tmp_path / "non_first_trav.zip"
    with zipfile.ZipFile(z_trav, "w") as zf:
        zf.writestr("MASTER.txt", "N-NUMBER,TYPE REGISTRANT,NAME\n10009,3,ACME CORP\n")
        zf.writestr("../escape.txt", "pwned")
    with pytest.raises(ValueError, match="parent-traversal"):
        list(iter_faa_master_records(z_trav))

    # 3. Symbolic-link entry inside ZIP
    z_sym = tmp_path / "zip_symlink.zip"
    with zipfile.ZipFile(z_sym, "w") as zf:
        zi = zipfile.ZipInfo("MASTER.txt")
        zi.external_attr = (stat.S_IFLNK | 0o777) << 16
        zf.writestr(zi, "/etc/passwd")
    with pytest.raises(ValueError, match="symbolic-link"):
        with zipfile.ZipFile(z_sym, "r") as zf:
            validate_zip_archive(zf, label="test_sym")

    # 4. Declared & spoofed-header ZIP decompression bomb checks:
    #    (a) Declared member size exceeding cap is rejected before decompressing a byte;
    #    (b) On-disk spoofed header fails closed (BadZipFile/ValueError);
    #    (c) Live streaming byte counter rejects actual output > max_bytes even when info.file_size lies!
    z_bomb = tmp_path / "spoofed_bomb.zip"
    payload = b"A" * 200_000
    with zipfile.ZipFile(z_bomb, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        zf.writestr("payload.txt", payload)
    with zipfile.ZipFile(z_bomb, "r") as zf:
        with pytest.raises(ValueError, match="exceeds"):
            validate_zip_archive(zf, label="test_declared_cap", max_member_bytes=1024)
        with pytest.raises(ValueError, match="exceeds"):
            read_zip_member_bounded(zf, "payload.txt", label="test_declared_cap", max_bytes=1024)

    raw_zip = bytearray(z_bomb.read_bytes())
    real_sz_le = struct.pack("<I", len(payload))
    spoof_sz_le = struct.pack("<I", 500)
    assert raw_zip.count(real_sz_le) >= 2
    z_bomb.write_bytes(bytes(raw_zip).replace(real_sz_le, spoof_sz_le))
    with zipfile.ZipFile(z_bomb, "r") as zf:
        info = zf.getinfo("payload.txt")
        assert info.file_size == 500
        with pytest.raises((ValueError, zipfile.BadZipFile)):
            read_zip_member_bounded(zf, info, label="test_bomb", max_bytes=1024)

    # Live streaming byte counter directly defeats a spoofed stream outputting > max_bytes:
    with pytest.raises(ValueError, match="exceeded byte cap"):
        _BoundedBinaryReader(io.BytesIO(b"A" * 5_000), max_bytes=1024, label="stream_bomb").read()

    class _SpoofedZipFile:
        def __init__(self, fake_info: zipfile.ZipInfo, stream_bytes: bytes) -> None:
            self._info = fake_info
            self._stream_bytes = stream_bytes

        def getinfo(self, _name: str) -> zipfile.ZipInfo:
            return self._info

        def open(self, _info: Any, _mode: str = "r") -> io.BytesIO:
            return io.BytesIO(self._stream_bytes)

    spoof_info = zipfile.ZipInfo("bomb.csv")
    spoof_info.file_size = 100
    fake_zf: Any = _SpoofedZipFile(spoof_info, b"B" * 5_000)
    with pytest.raises(ValueError, match="actual decompressed bytes exceed cap"):
        read_zip_member_bounded(fake_zf, spoof_info, label="spoof_live", max_bytes=1024)
    with pytest.raises(ValueError, match="exceeded byte cap"):
        with open_zip_member_bounded_text(fake_zf, spoof_info, label="spoof_live_txt", max_bytes=1024) as txt:
            txt.read()

    # 5. XLSX ZIP container with traversal entry is refused BEFORE openpyxl loads it!
    bad_xlsx = tmp_path / "bad_reactors.xlsx"
    with zipfile.ZipFile(bad_xlsx, "w") as zf:
        zf.writestr("xl/workbook.xml", "<workbook/>")
        zf.writestr("xl/..\\../evil.xml", "<evil/>")
    with pytest.raises(ValueError, match="backslash"):
        validate_xlsx_zip_bytes(bad_xlsx.read_bytes(), label="bad_xlsx")
    with pytest.raises(ValueError, match="backslash"):
        NrcReactorsConnector().extract(
            ConnectorContext(
                as_of=date(2026, 12, 25),
                base_tables={},
                scratch_dir=tmp_path / "scratch",
                input_pins={"nrc_operating_reactors": _pin_file(bad_xlsx, "nrc_operating_reactors")},
            )
        )


def test_faa_parent_dir_named_dealer_is_allowed_and_b_redir_labels_corroborate(
    tmp_path: Path,
) -> None:
    # NIT 2: parent directory containing 'dealer' or 'dereg' MUST NOT falsely reject ReleasableAircraft.zip!
    nested_dir = tmp_path / "dealer_workspace" / "dereg_staging"
    nested_dir.mkdir(parents=True)
    row = [""] * 34
    row[0] = "10009"
    row[5] = "3"
    row[6] = "LEGACY ALIAS AERO CORP"
    row[10] = "IL"
    row[14] = "US"
    row[16] = "20200115"
    row[29] = "20290131"
    row[30] = "U9"
    zip_path = _make_faa_zip(nested_dir / "ReleasableAircraft.zip", [row], include_refused=False)

    # NIT 3: b_labels row attaches to superseded org_id that redirects via b_redir to active org_id!
    base_tables = _write_minimal_base_orgs(
        tmp_path / "base",
        [("org:active0001", "CANONICAL AEROSPACE INC", "IL", "sam", "ACTIVEUEI001")],
    )
    redir_path = tmp_path / "base" / "entity-redirects.parquet"
    labels_path = tmp_path / "base" / "entity-labels.parquet"
    pq.write_table(
        pa.table({"superseded_id": ["org:old0001"], "current_id": ["org:active0001"]}),
        redir_path,
    )
    pq.write_table(
        pa.table(
            {
                "entity_kind": ["organization"],
                "entity_id": ["org:old0001"],
                "label_kind": ["alias"],
                "label": ["LEGACY ALIAS AERO CORP"],
            }
        ),
        labels_path,
    )
    base_tables["linked/entity-redirects"] = redir_path
    base_tables["linked/entity-labels"] = labels_path

    pin = _pin_file(zip_path, "faa_releasable_aircraft")
    out = FaaAircraftConnector().extract(
        ConnectorContext(
            as_of=date(2026, 12, 25),
            base_tables=base_tables,
            scratch_dir=tmp_path / "scratch",
            input_pins={"faa_releasable_aircraft": pin},
        )
    )
    assert out.id_claim.num_rows == 1
    idc = out.id_claim.to_pylist()[0]
    assert idc["anchor_system"] == "sam"
    assert idc["anchor_identifier"] == "ACTIVEUEI001"
    assert idc["source_identifier"] == "N10009"


def test_fcc_unprefixed_call_sign_if_different_not_shadowed_and_nrc_4digit_year_guard(
    tmp_path: Path,
) -> None:
    # WARNING 5: unprefixed "Call Sign (If Different)" MUST map to call_sign_prior, not shadow call_sign_current!
    wb = openpyxl.Workbook()
    ws = wb.active
    ws.title = "Tables 1 and 2"
    ws.append([None] * 8)
    ws.append([
        "Call Sign (If Different)",
        "Call Sign",
        "FCC ID",
        "City",
        "State",
        "Licensee",
        "Prior Licensee",
        "Female",
    ])
    ws.append(["KOLD", "KNEW", 42, "AUSTIN", "TX", "TEXAS RADIO CORP", "TEXAS RADIO CORP", "LEAK_DEMO"])
    bio = io.BytesIO()
    wb.save(bio)

    zpath = tmp_path / "323-spreadsheets.zip"
    with zipfile.ZipFile(zpath, "w") as zf:
        zf.writestr("AM.xlsx", bio.getvalue())

    pin = _pin_file(zpath, "fcc_323_commercial")
    out = FccBroadcast323Connector().extract(
        ConnectorContext(
            as_of=date(2026, 12, 25),
            base_tables={},
            scratch_dir=tmp_path / "scratch",
            input_pins={"fcc_323_commercial": pin},
        )
    )
    rels = out.rel_claim.to_pylist()
    assert len(rels) == 1
    assert "call_sign=KNEW" in (rels[0]["role_detail"] or "")
    assert not _output_contains_text(out, "LEAK_DEMO")

    # NIT 1: NRC strict 4-digit year guard rejects "202299" / "999" and falls back cleanly to as_of!
    nrc_xlsx = tmp_path / "reactors-operating.xlsx"
    wb_n = openpyxl.Workbook()
    ws_n = wb_n.active
    ws_n.append(["Year of Update", "Plant Name, Unit Number", "Docket Number", "License Number", "Location", "Licensee", "Operating License Issued", "Operating License Expires"])
    ws_n.append(["202299", "Unit Bad Year 1", "05000444", "NPF-99", "Austin, TX", "BAD YEAR NUCLEAR LLC", None, None])
    ws_n.append(["999", "Unit Bad Year 2", "05000445", "NPF-98", "Austin, TX", "SHORT YEAR NUCLEAR LLC", None, None])
    wb_n.save(nrc_xlsx)
    as_of = date(2026, 12, 25)
    out_n = NrcReactorsConnector().extract(
        ConnectorContext(
            as_of=as_of,
            base_tables={},
            scratch_dir=tmp_path / "scratch_nrc",
            input_pins={"nrc_operating_reactors": _pin_file(nrc_xlsx, "nrc_operating_reactors")},
        )
    )
    assert out_n.rel_claim.num_rows == 2
    assert all(r["valid_from"] == as_of for r in out_n.rel_claim.to_pylist())
