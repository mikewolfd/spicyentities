"""Unit & engine validation tests for Wave 3D USAC E-Rate connector (connectors/usac_erate.py)."""

from __future__ import annotations

import json
from datetime import date
from hashlib import sha256
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from spicyentities import connector_engine
from spicyentities.connector_spec import (
    ConnectorContext,
    ConnectorInputPin,
    ConnectorSpec,
)
from spicyentities.connectors.usac_erate import UsacErateConnector
from tests.test_connector_cisa_gov import (
    _assert_no_open_held_collision,
    _patch_stream_3d_registries,
)

AS_OF = date(2026, 12, 23)


def _write_pin(
    path: Path, table: pa.Table, system: str, *, source_url: str | None = None
) -> ConnectorInputPin:
    path.parent.mkdir(parents=True, exist_ok=True)
    pq.write_table(table, path)
    return ConnectorInputPin(
        system=system,
        provenance="catalog",
        path=path,
        sha256=sha256(path.read_bytes()).hexdigest(),
        observed_at="2026-12-23T12:00:00Z",
        scope=f"test:{system}",
        source_url=source_url,
    )


def _write_base_orgs(base_dir: Path) -> dict[str, Path]:
    base_dir.mkdir(parents=True, exist_ok=True)
    orgs_p = base_dir / "organizations.parquet"
    ids_p = base_dir / "entity-identifiers.parquet"
    sam_ref_p = base_dir / "sam-entities-ref.parquet"
    pq.write_table(
        pa.Table.from_pylist(
            [
                {
                    "org_id": "org:sam0000000000001",
                    "canonical_name": "Regional Fiber Networks LLC",
                    "org_kind": "sam_entity",
                    "parent_org_id": None,
                    "state": "CO",
                    "country": "US",
                    "status": "active",
                    "audience": "publishable",
                },
                {
                    "org_id": "org:sam0000000000002",
                    "canonical_name": "Unverified Name State Org LLC",
                    "org_kind": "sam_entity",
                    "parent_org_id": None,
                    "state": "VA",
                    "country": "US",
                    "status": "active",
                    "audience": "publishable",
                },
                {
                    "org_id": "org:sam0000000000003",
                    "canonical_name": "Cross Org Target Telecom LLC",
                    "org_kind": "sam_entity",
                    "parent_org_id": None,
                    "state": "CO",
                    "country": "US",
                    "status": "active",
                    "audience": "publishable",
                },
                {
                    "org_id": "org:ambig00000000001",
                    "canonical_name": "Shared School District",
                    "org_kind": "ipeds_institution",
                    "parent_org_id": None,
                    "state": "TX",
                    "country": "US",
                    "status": "active",
                    "audience": "publishable",
                },
                {
                    "org_id": "org:ambig00000000002",
                    "canonical_name": "Shared School District",
                    "org_kind": "sam_entity",
                    "parent_org_id": None,
                    "state": "TX",
                    "country": "US",
                    "status": "active",
                    "audience": "publishable",
                },
            ]
        ),
        orgs_p,
    )
    pq.write_table(
        pa.Table.from_pylist(
            [
                {
                    "entity_kind": "organization",
                    "source_system": "sam",
                    "source_identifier": "YLQMY5SGNE55",
                    "person_id": None,
                    "org_id": "org:sam0000000000001",
                    "is_primary": True,
                    "valid_from": None,
                    "valid_through": None,
                    "audience": "publishable",
                },
                {
                    "entity_kind": "organization",
                    "source_system": "sam",
                    "source_identifier": "ZZZ999888777",
                    "person_id": None,
                    "org_id": "org:sam0000000000002",
                    "is_primary": True,
                    "valid_from": None,
                    "valid_through": None,
                    "audience": "publishable",
                },
                {
                    "entity_kind": "organization",
                    "source_system": "sam",
                    "source_identifier": "AAA111222333",
                    "person_id": None,
                    "org_id": "org:sam0000000000003",
                    "is_primary": True,
                    "valid_from": None,
                    "valid_through": None,
                    "audience": "publishable",
                },
                # Finding 6: existing fcc_frn 0003332221 is already attached to org:ambig00000000001 (NOT org:sam0000000000003!).
                {
                    "entity_kind": "organization",
                    "source_system": "fcc_frn",
                    "source_identifier": "0003332221",
                    "person_id": None,
                    "org_id": "org:ambig00000000001",
                    "is_primary": False,
                    "valid_from": None,
                    "valid_through": None,
                    "audience": "publishable",
                },
                {
                    "entity_kind": "organization",
                    "source_system": "ipeds_unitid",
                    "source_identifier": "123456",
                    "person_id": None,
                    "org_id": "org:ambig00000000001",
                    "is_primary": True,
                    "valid_from": None,
                    "valid_through": None,
                    "audience": "publishable",
                },
                {
                    "entity_kind": "organization",
                    "source_system": "sam",
                    "source_identifier": "XPZTY4KVJL51",
                    "person_id": None,
                    "org_id": "org:ambig00000000002",
                    "is_primary": True,
                    "valid_from": None,
                    "valid_through": None,
                    "audience": "publishable",
                },
            ]
        ),
        ids_p,
    )
    # Verified base SAM address table: YLQMY5SGNE55 is Denver 80202; ZZZ999888777 is Richmond 23219 (NOT Arlington!).
    pq.write_table(
        pa.Table.from_pylist(
            [
                {"uei": "YLQMY5SGNE55", "city": "Denver", "zip5": "80202"},
                {"uei": "ZZZ999888777", "city": "Richmond", "zip5": "23219"},
                {"uei": "AAA111222333", "city": "Denver", "zip5": "80202"},
            ]
        ),
        sam_ref_p,
    )
    return {
        "linked/organizations": orgs_p,
        "linked/entity-identifiers": ids_p,
        "source/sam-entities-ref": sam_ref_p,
    }


def test_usac_erate_leading_zero_text_frn_corroboration_and_duckdb_validator(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _patch_stream_3d_registries(monkeypatch)
    conn = UsacErateConnector()
    assert isinstance(conn, ConnectorSpec)

    data_dir = tmp_path / "usac[erate]?v1"
    prov_pin = _write_pin(
        data_dir / "usac_erate_service_providers.parquet",
        pa.Table.from_pylist(
            [
                {
                    "spin": "143001197",
                    "service_provider_name": "Regional Fiber Networks LLC",
                    "dba_name": None,
                    "fcc_frn": "0001234567",
                    "frn_status": "exact_10_digit",
                    "city": "Denver",
                    "state": "CO",
                    "zip5": "80202",
                    "status_raw": "Active",
                    "source_locator_json": "{}",
                },
                {
                    "spin": "143009999",
                    "service_provider_name": "Unlinked Telecom Carrier Inc",
                    "dba_name": "Unlinked Fiber",
                    "fcc_frn": "987654",  # zero-padded to 0000987654 with raw_frn preserved in locator!
                    "frn_status": "zero_padded",
                    "city": "Austin",
                    "state": "TX",
                    "zip5": "78701",
                    "status_raw": "Active",
                    "source_locator_json": "{}",
                },
                {
                    "spin": "143000000",
                    "service_provider_name": "Zero Sentinel Provider",
                    "dba_name": None,
                    "fcc_frn": "0000000000",  # rejected!
                    "frn_status": "all_zero_rejected",
                    "city": "Miami",
                    "state": "FL",
                    "zip5": "33101",
                    "status_raw": "Active",
                    "source_locator_json": "{}",
                },
                # Finding 6: upstream invalid_integer_type status (with null fcc_frn) -> MUST land in usac-frn-invalid-held!
                {
                    "spin": "143000001",
                    "service_provider_name": "Coerced Int Provider",
                    "dba_name": None,
                    "fcc_frn": None,
                    "frn_status": "invalid_integer_type",
                    "city": "Miami",
                    "state": "FL",
                    "zip5": "33101",
                    "status_raw": "Active",
                    "source_locator_json": json.dumps({"raw_frn": "12345"}),
                },
                # Finding 6: fcc_frn 0003332221 already belongs to org:ambig00000000001, NOT org:sam0000000000003!
                # Even though name/state/city/zip match AAA111222333, MUST stay held (no cross-org positive judgement or mint)!
                {
                    "spin": "143006666",
                    "service_provider_name": "Cross Org Target Telecom LLC",
                    "dba_name": None,
                    "fcc_frn": "0003332221",
                    "frn_status": "exact_10_digit",
                    "city": "Denver",
                    "state": "CO",
                    "zip5": "80202",
                    "status_raw": "Active",
                    "source_locator_json": "{}",
                },
                # Finding 6: name+state matches ZZZ999888777 (Richmond 23219), but USAC city/zip is Arlington 22201 -> MUST hold, NOT auto-link!
                {
                    "spin": "143008888",
                    "service_provider_name": "Unverified Name State Org LLC",
                    "dba_name": None,
                    "fcc_frn": "0005554443",
                    "frn_status": "exact_10_digit",
                    "city": "Arlington",
                    "state": "VA",
                    "zip5": "22201",
                    "status_raw": "Active",
                    "source_locator_json": "{}",
                },
                # Finding 6: conflicting org names on duplicate FRN 0007776665 -> MUST hold, neither minted nor merged!
                {
                    "spin": "143007771",
                    "service_provider_name": "Alpha Conflict Telecom LLC",
                    "dba_name": None,
                    "fcc_frn": "0007776665",
                    "frn_status": "exact_10_digit",
                    "city": "Boise",
                    "state": "ID",
                    "zip5": "83702",
                    "status_raw": "Active",
                    "source_locator_json": "{}",
                },
                {
                    "spin": "143007772",
                    "service_provider_name": "Beta Conflict Networks Inc",
                    "dba_name": None,
                    "fcc_frn": "0007776665",
                    "frn_status": "exact_10_digit",
                    "city": "Boise",
                    "state": "ID",
                    "zip5": "83702",
                    "status_raw": "Active",
                    "source_locator_json": "{}",
                },
            ]
        ),
        "fcc_frn",
        source_url="https://opendata.usac.org/resource/x5px-esft.json",
    )
    ben_pin = _write_pin(
        data_dir / "usac_erate_billed_entities.parquet",
        pa.Table.from_pylist(
            [
                {
                    "ben": "120001",
                    "billed_entity_name": "Shared School District",
                    "entity_type": "School District",
                    "fcc_frn": "0018432109",
                    "frn_status": "exact_10_digit",
                    "city": "Austin",
                    "state": "TX",
                    "zip5": "78701",
                    "status_raw": "Active",
                    "source_locator_json": "{}",
                }
            ]
        ),
        "fcc_frn",
        source_url="https://opendata.usac.org/resource/7i5i-83qf.json",
    )

    out = conn.extract(
        ConnectorContext(
            as_of=AS_OF,
            base_tables=_write_base_orgs(tmp_path / "base"),
            scratch_dir=tmp_path / "scratch",
            input_pins={
                "usac_erate_service_providers": prov_pin,
                "usac_erate_billed_entities": ben_pin,
            },
        )
    )

    # Corroborated SAM match attaches fcc_frn 0001234567 onto SAM UEI YLQMY5SGNE55 + positive judgement!
    claims = out.id_claim.to_pylist()
    assert len(claims) == 1
    assert claims[0]["anchor_system"] == "sam"
    assert claims[0]["anchor_identifier"] == "YLQMY5SGNE55"
    assert claims[0]["source_identifier"] == "0001234567"

    # Unlinked telecom (zero-padded 0000987654), unverified-address candidate (0005554443), & ambiguous school district (0018432109)
    # anchor cleanly in Tier-2 ref_org; conflicting duplicate FRN 0007776665 is held and NOT minted!
    obs_by_frn = {r["anchor_identifier"]: r for r in out.entity_obs.to_pylist()}
    assert set(obs_by_frn) == {"0000987654", "0005554443", "0018432109"}
    assert obs_by_frn["0000987654"]["role_or_kind"] == "telecom_provider"
    assert obs_by_frn["0000987654"]["mint_tier"] == "tier2_ref"
    loc_meta = json.loads(obs_by_frn["0000987654"]["evidence_locator"].split("#", 1)[1])
    assert loc_meta["raw_frn"] == "987654"
    assert obs_by_frn["0018432109"]["role_or_kind"] == "school_or_library"

    # DBA label emitted cleanly.
    assert [r["label"] for r in out.label_claim.to_pylist()] == ["Unlinked Fiber"]

    # Zero-sentinel 0000000000 & invalid_integer_type held in usac-frn-invalid-held;
    # unverified address (0005554443), conflicting duplicate FRN (0007776665), cross-org existing FRN (0003332221),
    # and ambiguous SAM/IPEDS candidate (0018432109) held in usac-frn-corroboration-review;
    # ONLY corroborated same-org SAM match (0001234567 -> YLQMY5SGNE55) gets a positive judgement!
    jq = out.judgement_or_queue.to_pylist()
    assert len([r for r in jq if r["record_kind"] == "judgement"]) == 1
    invalid_held = [r for r in jq if r["ruling"] == "usac-frn-invalid-held"]
    assert len(invalid_held) == 2
    assert any("143000001" in r["rationale_or_detail"] for r in invalid_held)
    corrob_held = [r for r in jq if r["ruling"] == "usac-frn-corroboration-review"]
    assert any(
        "0003332221" in r["rationale_or_detail"]
        and "org:ambig00000000001" in r["rationale_or_detail"]
        for r in corrob_held
    )
    assert "0003332221" not in obs_by_frn

    connector_engine._validate_connector_output_duckdb(
        conn,
        out,
        allowed_source_shas=frozenset(p.sha256 for p in out.source_pins),
        allow_tier2_mint=True,
    )
    _assert_no_open_held_collision(out)


def test_usac_erate_refuses_int64_frn_column_and_fcc_cores_url(tmp_path: Path) -> None:
    int_pin = _write_pin(
        tmp_path / "int_frn.parquet",
        pa.table(
            {
                "spin": pa.array(["1"], type=pa.string()),
                "service_provider_name": pa.array(
                    ["Bad Int Carrier"], type=pa.string()
                ),
                "dba_name": pa.array([None], type=pa.string()),
                "fcc_frn": pa.array([1234567], type=pa.int64()),
                "frn_status": pa.array(["bad"], type=pa.string()),
                "city": pa.array(["DC"], type=pa.string()),
                "state": pa.array(["DC"], type=pa.string()),
                "zip5": pa.array(["20001"], type=pa.string()),
                "source_locator_json": pa.array(["{}"], type=pa.string()),
            }
        ),
        "fcc_frn",
    )
    with pytest.raises(ValueError, match="guard:fcc-frn-ten-digit-text"):
        UsacErateConnector().extract(
            ConnectorContext(
                as_of=AS_OF,
                base_tables={},
                scratch_dir=tmp_path,
                input_pins={"usac_erate_service_providers": int_pin},
            )
        )

    cores_pin = _write_pin(
        tmp_path / "cores.parquet",
        pa.Table.from_pylist(
            [{"spin": "1", "service_provider_name": "X", "fcc_frn": "0001234567"}]
        ),
        "fcc_frn",
        source_url="https://apps.fcc.gov/cores/userLogin.do",
    )
    with pytest.raises(ValueError, match="FCC CORES"):
        UsacErateConnector().extract(
            ConnectorContext(
                as_of=AS_OF,
                base_tables={},
                scratch_dir=tmp_path,
                input_pins={"usac_erate_service_providers": cores_pin},
            )
        )


def test_j0_8_usac_erate_1to1_promotion_and_negative_controls(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """J0-8 / P1-1: Address-absent 1:1 promotions stay opt-in by default for org_precision_gate()
    safety, and when opted in promote unambiguous 1:1 non-generic SAM/IPEDS matches while blocking
    generic school names, blank-FRN sibling duplicates, base_labels collisions, generic tokens, and 2-FRN collisions."""
    _patch_stream_3d_registries(monkeypatch)
    base_dir = tmp_path / "base_j08"
    base_dir.mkdir(parents=True, exist_ok=True)
    orgs_p = base_dir / "organizations.parquet"
    ids_p = base_dir / "entity-identifiers.parquet"
    labels_p = base_dir / "entity-labels.parquet"
    pq.write_table(
        pa.Table.from_pylist(
            [
                {"org_id": "org:sam_wa1", "canonical_name": "Cascade Broadband Corporation", "org_kind": "sam_entity", "parent_org_id": None, "state": "WA", "country": "US", "status": "active", "audience": "publishable"},
                {"org_id": "org:ipeds_or1", "canonical_name": "Willamette Technical Institute", "org_kind": "ipeds_institution", "parent_org_id": None, "state": "OR", "country": "US", "status": "active", "audience": "publishable"},
                # Planted negative: generic token name -> MUST HOLD!
                {"org_id": "org:sam_gen1", "canonical_name": "National Telecom Services LLC", "org_kind": "sam_entity", "parent_org_id": None, "state": "WA", "country": "US", "status": "active", "audience": "publishable"},
                # Planted negative: 2 distinct USAC FRNs share same (name, state) -> MUST HOLD!
                {"org_id": "org:sam_dup1", "canonical_name": "Twin Peak Fiber LLC", "org_kind": "sam_entity", "parent_org_id": None, "state": "WA", "country": "US", "status": "active", "audience": "publishable"},
                # Planted negative (P1-1): generic school name ("St Mary Elementary School") -> MUST HOLD!
                {"org_id": "org:ipeds_sch1", "canonical_name": "St Mary Elementary School", "org_kind": "ipeds_institution", "parent_org_id": None, "state": "OR", "country": "US", "status": "active", "audience": "publishable"},
                # Planted negative (P1-1): blank-FRN sibling USAC row shares (name, state) -> MUST HOLD!
                {"org_id": "org:sam_blank1", "canonical_name": "Olympic Backbone Systems LLC", "org_kind": "sam_entity", "parent_org_id": None, "state": "WA", "country": "US", "status": "active", "audience": "publishable"},
                # Planted negative (P1-1): base_labels alias on second org creates 2-org collision -> MUST HOLD!
                {"org_id": "org:sam_lbl1", "canonical_name": "Rainier Fiber Networks LLC", "org_kind": "sam_entity", "parent_org_id": None, "state": "WA", "country": "US", "status": "active", "audience": "publishable"},
                {"org_id": "org:sam_lbl2", "canonical_name": "Puget Sound Holdings LLC", "org_kind": "sam_entity", "parent_org_id": None, "state": "WA", "country": "US", "status": "active", "audience": "publishable"},
            ]
        ),
        orgs_p,
    )
    pq.write_table(
        pa.Table.from_pylist(
            [
                {"entity_kind": "organization", "source_system": "sam", "source_identifier": "CAS111111111", "person_id": None, "org_id": "org:sam_wa1", "is_primary": True, "valid_from": None, "valid_through": None, "audience": "publishable"},
                {"entity_kind": "organization", "source_system": "ipeds_unitid", "source_identifier": "209999", "person_id": None, "org_id": "org:ipeds_or1", "is_primary": True, "valid_from": None, "valid_through": None, "audience": "publishable"},
                {"entity_kind": "organization", "source_system": "sam", "source_identifier": "GEN222222222", "person_id": None, "org_id": "org:sam_gen1", "is_primary": True, "valid_from": None, "valid_through": None, "audience": "publishable"},
                {"entity_kind": "organization", "source_system": "sam", "source_identifier": "DUP333333333", "person_id": None, "org_id": "org:sam_dup1", "is_primary": True, "valid_from": None, "valid_through": None, "audience": "publishable"},
                {"entity_kind": "organization", "source_system": "ipeds_unitid", "source_identifier": "208888", "person_id": None, "org_id": "org:ipeds_sch1", "is_primary": True, "valid_from": None, "valid_through": None, "audience": "publishable"},
                {"entity_kind": "organization", "source_system": "sam", "source_identifier": "BLK444444444", "person_id": None, "org_id": "org:sam_blank1", "is_primary": True, "valid_from": None, "valid_through": None, "audience": "publishable"},
                {"entity_kind": "organization", "source_system": "sam", "source_identifier": "LBL555555555", "person_id": None, "org_id": "org:sam_lbl1", "is_primary": True, "valid_from": None, "valid_through": None, "audience": "publishable"},
                {"entity_kind": "organization", "source_system": "sam", "source_identifier": "LBL666666666", "person_id": None, "org_id": "org:sam_lbl2", "is_primary": True, "valid_from": None, "valid_through": None, "audience": "publishable"},
            ]
        ),
        ids_p,
    )
    pq.write_table(
        pa.Table.from_pylist(
            [
                {"entity_kind": "organization", "entity_id": "org:sam_lbl2", "label_kind": "dba", "label": "Rainier Fiber Networks LLC"},
            ]
        ),
        labels_p,
    )

    prov_pin = _write_pin(
        tmp_path / "prov_j08.parquet",
        pa.Table.from_pylist(
            [
                # 1) Unambiguous 1:1 SAM corp (Corporation <-> Corp) -> PROMOTED when opted in!
                {"spin": "143010001", "service_provider_name": "Cascade Broadband Corp", "dba_name": None, "fcc_frn": "0011111111", "frn_status": "exact_10_digit", "city": "Seattle", "state": "WA", "zip5": "98101", "source_locator_json": "{}"},
                # 2) Planted negative: generic token name -> HELD!
                {"spin": "143010002", "service_provider_name": "National Telecom Services LLC", "dba_name": None, "fcc_frn": "0022222222", "frn_status": "exact_10_digit", "city": "Seattle", "state": "WA", "zip5": "98101", "source_locator_json": "{}"},
                # 3) Planted negative: 2 distinct USAC FRNs targeting same SAM org -> BOTH HELD!
                {"spin": "143010003", "service_provider_name": "Twin Peak Fiber LLC", "dba_name": None, "fcc_frn": "0033333331", "frn_status": "exact_10_digit", "city": "Tacoma", "state": "WA", "zip5": "98402", "source_locator_json": "{}"},
                {"spin": "143010004", "service_provider_name": "Twin Peak Fiber LLC", "dba_name": None, "fcc_frn": "0033333332", "frn_status": "exact_10_digit", "city": "Tacoma", "state": "WA", "zip5": "98402", "source_locator_json": "{}"},
                # 4) Planted negative (P1-1): blank-FRN sibling record breaks 1:1 uniqueness -> HELD!
                {"spin": "143010005", "service_provider_name": "Olympic Backbone Systems LLC", "dba_name": None, "fcc_frn": "0055555555", "frn_status": "exact_10_digit", "city": "Olympia", "state": "WA", "zip5": "98501", "source_locator_json": "{}"},
                {"spin": "143010006", "service_provider_name": "Olympic Backbone Systems LLC", "dba_name": None, "fcc_frn": None, "frn_status": "absent", "city": "Olympia", "state": "WA", "zip5": "98501", "source_locator_json": "{}"},
                # 5) Planted negative (P1-1): base_labels DBA collision on 2nd SAM org -> HELD!
                {"spin": "143010007", "service_provider_name": "Rainier Fiber Networks LLC", "dba_name": None, "fcc_frn": "0066666666", "frn_status": "exact_10_digit", "city": "Seattle", "state": "WA", "zip5": "98101", "source_locator_json": "{}"},
            ]
        ),
        "fcc_frn",
    )
    ben_pin = _write_pin(
        tmp_path / "ben_j08.parquet",
        pa.Table.from_pylist(
            [
                # 6) Unambiguous 1:1 IPEDS institution -> PROMOTED when opted in!
                {"ben": "150001", "billed_entity_name": "Willamette Technical Institute", "entity_type": "School", "fcc_frn": "0044444444", "frn_status": "exact_10_digit", "city": "Salem", "state": "OR", "zip5": "97301", "source_locator_json": "{}"},
                # 7) Planted negative (P1-1): generic school name ("St Mary Elementary School") -> HELD!
                {"ben": "150002", "billed_entity_name": "St Mary Elementary School", "entity_type": "School", "fcc_frn": "0077777777", "frn_status": "exact_10_digit", "city": "Portland", "state": "OR", "zip5": "97201", "source_locator_json": "{}"},
            ]
        ),
        "fcc_frn",
    )

    base_map = {
        "linked/organizations": orgs_p,
        "linked/entity-identifiers": ids_p,
        "linked/entity-labels": labels_p,
    }
    pins_map = {
        "usac_erate_service_providers": prov_pin,
        "usac_erate_billed_entities": ben_pin,
    }

    # A) Default allow_unverified_name_state_1to1=False holds address-absent pairs safely for org_precision_gate()!
    out_def = UsacErateConnector().extract(
        ConnectorContext(
            as_of=AS_OF,
            base_tables=base_map,
            scratch_dir=tmp_path / "scratch_j08_def",
            input_pins=pins_map,
        )
    )
    assert not any(
        r["record_kind"] == "judgement" for r in out_def.judgement_or_queue.to_pylist()
    )
    strict_cands = [
        r["rationale_or_detail"]
        for r in out_def.judgement_or_queue.to_pylist()
        if "strict_1to1_candidate=true" in r["rationale_or_detail"]
    ]
    assert len(strict_cands) == 2
    assert any("0011111111" in d for d in strict_cands)
    assert any("0044444444" in d for d in strict_cands)

    # B) Opted-in allow_unverified_name_state_1to1=True promotes ONLY the 2 genuine 1:1 orgs!
    conn = UsacErateConnector(allow_unverified_name_state_1to1=True)
    out = conn.extract(
        ConnectorContext(
            as_of=AS_OF,
            base_tables=base_map,
            scratch_dir=tmp_path / "scratch_j08",
            input_pins=pins_map,
        )
    )
    connector_engine._validate_connector_output_duckdb(
        conn,
        out,
        allowed_source_shas=frozenset(p.sha256 for p in out.source_pins),
        allow_tier2_mint=True,
    )
    _assert_no_open_held_collision(out)

    promoted = {
        (r["left_source_identifier"], r["right_source_system"], r["right_source_identifier"])
        for r in out.judgement_or_queue.to_pylist()
        if r["record_kind"] == "judgement"
    }
    assert promoted == {
        ("0011111111", "sam", "CAS111111111"),
        ("0044444444", "ipeds_unitid", "209999"),
    }
    held = [
        r["rationale_or_detail"]
        for r in out.judgement_or_queue.to_pylist()
        if r["record_kind"] == "review_queue"
    ]
    assert len(held) == 6
    for neg_frn in ("0022222222", "0033333331", "0033333332", "0055555555", "0066666666", "0077777777"):
        assert any(neg_frn in d for d in held)
