"""Tests for Wave 4A statutory-agent & mail-drop stoplist and DuckDB dynamic >20 fanout brake."""

from __future__ import annotations

import json
from pathlib import Path

import pyarrow.parquet as pq
import pytest

from spicyentities.statutory_agent_stoplist import (
    FANOUT_THRESHOLD,
    SEED_STATUTORY_AGENT_ADDRESSES,
    SEED_STATUTORY_AGENT_NAMES,
    STOPLIST_SCHEMA,
    StoplistLookup,
    is_mail_drop_or_po_box,
    load_stoplist_parquet,
    matches_seed_agent_address,
    matches_seed_agent_name,
    mine_statutory_agent_stoplist_duckdb,
    normalize_agent_name,
    normalize_building_address_key,
    normalize_building_street,
    write_stoplist_parquet,
)


def test_usps_building_normalization_and_po_box_mail_drop_parity() -> None:
    # Suite/floor stripping + USPS suffix/directional canonicalization
    assert normalize_building_address_key(
        "1209 Orange Street, Suite 400", "Wilmington", "DE"
    ) == ("1209 ORANGE ST | WILMINGTON | DE", False)
    assert normalize_building_address_key(
        "251 Little Falls Drive, Floor 2", "Wilmington", "US-DE"
    ) == ("251 LITTLE FALLS DR | WILMINGTON | DE", False)
    assert normalize_building_address_key("8 The Green, Ste A", "Dover", "DE") == (
        "8 THE GREEN | DOVER | DE",
        False,
    )
    assert normalize_building_address_key(
        "30 North Gould Street, Suite R", "Sheridan", "WY"
    ) == ("30 N GOULD ST | SHERIDAN | WY", False)
    assert normalize_building_address_key(
        "67 Burnside Avenue", "East Hartford", "CT"
    ) == ("67 BURNSIDE AVE | EAST HARTFORD | CT", False)

    # Mail-drops & PO boxes ALWAYS flagged
    for raw in (
        "P.O. Box 1234",
        "PO Box 55",
        "30 N Gould St PMB 4112",
        "100 Main St CMRA 44",
        "Private Mail Box 99",
    ):
        assert is_mail_drop_or_po_box(raw) is True, raw
        _, is_drop = normalize_building_street(raw)
        assert is_drop is True, raw

    # Residential street names like "45 Box Elder Rd" MUST NOT false-positive!
    assert is_mail_drop_or_po_box("45 Box Elder Road") is False
    assert normalize_building_address_key("45 Box Elder Road", "Hartford", "CT") == (
        "45 BOX ELDER RD | HARTFORD | CT",
        False,
    )


def test_seed_statutory_agent_names_and_addresses() -> None:
    assert len(SEED_STATUTORY_AGENT_NAMES) >= 40
    assert len(SEED_STATUTORY_AGENT_ADDRESSES) >= 20

    for brand in (
        "C.T. Corporation System",
        "CT Corp",
        "Corporation Service Company",
        "Registered Agents Inc.",
        "Northwest Registered Agent Service LLC",
        "InCorp Services, Inc.",
        "Cogency Global Inc.",
        "Harvard Business Services, Inc.",
        "LegalZoom.com, Inc.",
        "National Registered Agents, Inc.",
        "NRAI",
        "Prentice Hall Corporation System",
        "Paracorp Incorporated",
        "Wolters Kluwer",
        "ZenBusiness Inc.",
        "Incfile.com LLC",
        "Bizee",
        "Secretary of State",
    ):
        assert matches_seed_agent_name(brand) is True, brand

    assert matches_seed_agent_name("Nutmeg Precision Manufacturing LLC") is False
    assert matches_seed_agent_name("Acme Aerospace Holdings Inc") is False

    for street, city, st in (
        ("1209 Orange St, Suite 100", "Wilmington", "DE"),
        ("251 Little Falls Dr, Ste 200", "Wilmington", "DE"),
        ("8 The Green, Suite B", "Dover", "DE"),
        ("30 N. Gould St., Ste R", "Sheridan", "WY"),
        ("67 Burnside Ave", "East Hartford", "CT"),
        ("P.O. Box 90210", "Hartford", "CT"),
    ):
        assert matches_seed_agent_address(street, city, st) is True, (street, city, st)

    assert matches_seed_agent_address("120 Charter Oak Ave", "Hartford", "CT") is False


def test_dynamic_high_fanout_brake_in_duckdb_and_parquet_roundtrip(
    tmp_path: Path,
) -> None:
    # Build 21 charters at an unseeded local RA mill (> FANOUT_THRESHOLD=20)
    # and exactly 20 charters at a normal shared office park (= 20, NOT flagged!)
    rows: list[dict[str, object]] = []
    for i in range(1, FANOUT_THRESHOLD + 2):
        rows.append(
            {
                "state_charter_id": f"US-CT|{i:07d}",
                "jurisdiction": "US-CT",
                "registered_agent_name_norm": "CHARTER OAK FILING MILL LLC",
                "registered_agent_address_norm": "500 CUSTOM MILL ST | HARTFORD | CT",
                "principal_address_norm": f"500 Custom Mill Street, Suite {i} | Hartford | CT",
                "mailing_address_norm": None,
            }
        )
    for j in range(1, FANOUT_THRESHOLD + 1):
        rows.append(
            {
                "state_charter_id": f"US-NY|{j:07d}",
                "jurisdiction": "US-NY",
                "registered_agent_name_norm": "TWENTY TENANT OFFICE CO",
                "registered_agent_address_norm": "700 NORMAL OFFICE PKWY | ALBANY | NY",
                "principal_address_norm": None,
                "mailing_address_norm": None,
            }
        )
    # Plus 1 PO Box mail-drop row (automatically flagged even at fanout=1!)
    rows.append(
        {
            "state_charter_id": "US-CO|202400001",
            "jurisdiction": "US-CO",
            "registered_agent_name_norm": "CT CORPORATION SYSTEM",
            "registered_agent_address_norm": "PO BOX 777 | DENVER | CO",
            "principal_address_norm": None,
            "mailing_address_norm": None,
        }
    )

    stoplist = mine_statutory_agent_stoplist_duckdb(
        rows, fanout_threshold=FANOUT_THRESHOLD
    )
    # >20 fanout tripped for both agent name AND building address
    assert stoplist.is_statutory_agent_name("Charter Oak Filing Mill LLC") is True
    assert (
        stoplist.is_statutory_agent_address(
            "500 Custom Mill St, Ste 99", "Hartford", "CT"
        )
        is True
    )
    assert (
        stoplist.is_forbidden_blocking_key("agent_name", "CHARTER OAK FILING MILL LLC")
        is True
    )
    assert (
        stoplist.is_forbidden_blocking_key(
            "address", "500 CUSTOM MILL ST | HARTFORD | CT"
        )
        is True
    )
    assert (
        stoplist.is_forbidden_merge_basis(
            shared_agent_name="Charter Oak Filing Mill LLC"
        )
        is True
    )
    assert (
        stoplist.is_forbidden_merge_basis(
            shared_street="500 Custom Mill St",
            shared_city="Hartford",
            shared_state="CT",
        )
        is True
    )

    # Exactly 20 (not > 20) does NOT trip the dynamic brake
    assert stoplist.is_statutory_agent_name("Twenty Tenant Office Co") is False
    assert (
        stoplist.is_statutory_agent_address("700 Normal Office Pkwy", "Albany", "NY")
        is False
    )
    assert (
        stoplist.is_forbidden_merge_basis(
            shared_agent_name="Twenty Tenant Office Co",
            shared_street="700 Normal Office Pkwy",
            shared_city="Albany",
            shared_state="NY",
        )
        is False
    )

    # PO Box automatically flagged even with fanout = 1
    assert (
        stoplist.is_statutory_agent_address(normalized_key="PO BOX 777 | DENVER | CO")
        is True
    )

    # Glob-safe Parquet roundtrip (directory name contains glob metacharacters!)
    out_path = tmp_path / "stoplist[4a]?v1" / "state_statutory_agent_stoplist.parquet"
    write_stoplist_parquet(stoplist, out_path)
    raw_tbl = pq.read_table(out_path)
    assert raw_tbl.schema == STOPLIST_SCHEMA

    reloaded = load_stoplist_parquet(out_path)
    assert reloaded.is_statutory_agent_name("Charter Oak Filing Mill LLC") is True
    assert (
        reloaded.is_statutory_agent_address("500 Custom Mill Street", "Hartford", "CT")
        is True
    )
    assert reloaded.is_statutory_agent_name("CT Corp") is True
    assert (
        reloaded.is_statutory_agent_address("1209 Orange St", "Wilmington", "DE")
        is True
    )
    assert reloaded.is_statutory_agent_name("Twenty Tenant Office Co") is False

    by_key = {(e.entry_kind, e.normalized_key): e for e in reloaded.entries}
    mill_entry = by_key[("address", "500 CUSTOM MILL ST | HARTFORD | CT")]
    assert mill_entry.distinct_charter_count == 21
    assert mill_entry.jurisdictions == ("US-CT",)
    assert mill_entry.source_basis == "dynamic_fanout_gt_20"

    # Seed-only default lookup + merge_with
    seed_only = StoplistLookup.default_seed_only()
    assert seed_only.is_statutory_agent_name("LegalZoom") is True
    assert seed_only.is_statutory_agent_name("Charter Oak Filing Mill LLC") is False
    merged = seed_only.merge_with(reloaded)
    assert merged.is_statutory_agent_name("Charter Oak Filing Mill LLC") is True
    assert (
        normalize_agent_name("C.T. Corp. System, Inc.", strip_legal_suffixes=True)
        == "CT CORP SYSTEM"
    )
    assert json.loads(raw_tbl.to_pylist()[0]["jurisdictions"]) is not None

    with pytest.raises(ValueError, match="Unsupported stoplist kind"):
        reloaded.is_forbidden_blocking_key("ein", "123456789")


def test_p1_4_dynamic_fanout_combines_legal_suffix_variants_and_coalesces_raw_norm(
    tmp_path: Path,
) -> None:
    """15 'SPLIT MILL LLC' + 10 'SPLIT MILL INC' = 25 > 20 must trip the dynamic brake for all suffix variants."""
    rows: list[dict[str, object]] = []
    for i in range(1, 16):
        rows.append(
            {
                "state_charter_id": f"US-CT|100{i:04d}",
                "jurisdiction": "US-CT",
                "registered_agent_name_raw": "Split Mill LLC",
                "registered_agent_name_norm": None,
                "registered_agent_address_norm": None,
            }
        )
    for j in range(1, 11):
        rows.append(
            {
                "state_charter_id": f"US-CT|200{j:04d}",
                "jurisdiction": "US-CT",
                "registered_agent_name_raw": None,
                "registered_agent_name_norm": "SPLIT MILL INC",
                "registered_agent_address_norm": None,
            }
        )

    mined = mine_statutory_agent_stoplist_duckdb(
        rows, fanout_threshold=FANOUT_THRESHOLD
    )
    for variant in (
        "Split Mill",
        "Split Mill LLC",
        "Split Mill Inc.",
        "SPLIT MILL CORP",
    ):
        assert mined.is_statutory_agent_name(variant) is True, variant

    by_key = {(e.entry_kind, e.normalized_key): e for e in mined.entries}
    entry = by_key[("agent_name", "SPLIT MILL")]
    assert entry.distinct_charter_count == 25
    assert entry.source_basis == "dynamic_fanout_gt_20"

    p = tmp_path / "split_stoplist.parquet"
    write_stoplist_parquet(mined, p)
    reloaded = load_stoplist_parquet(p)
    for variant in ("Split Mill", "Split Mill LLC", "Split Mill Inc"):
        assert reloaded.is_statutory_agent_name(variant) is True, variant
