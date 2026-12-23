"""Unit tests for Wave 2C GSA IOLP Federal Leases connector (connectors/gsa_iolp.py)."""

from __future__ import annotations

import json
from datetime import date
from hashlib import sha256
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from spicyentities.connector_spec import (
    ENTITY_OBS_SCHEMA,
    ID_CLAIM_SCHEMA,
    JUDGEMENT_OR_QUEUE_SCHEMA,
    LABEL_CLAIM_SCHEMA,
    REL_CLAIM_SCHEMA,
    ConnectorContext,
    ConnectorInputPin,
    ConnectorSpec,
    validate_arrow_table_schema,
)
from spicyentities.connectors.gsa_iolp import (
    GSA_IOLP_RULING_INVERTED_DATES,
    GSA_IOLP_RULING_UNCORROBORATED_LESSOR,
    GsaIolpConnector,
    resolve_facility_agency_slug,
)

AS_OF = date(2026, 12, 23)


def _write_pin(path: Path, table: pa.Table) -> ConnectorInputPin:
    path.parent.mkdir(parents=True, exist_ok=True)
    pq.write_table(table, path)
    return ConnectorInputPin(
        system="federal_agencies",
        provenance="catalog",
        path=path,
        sha256=sha256(path.read_bytes()).hexdigest(),
        observed_at="2026-11-24T06:43:04Z",
        scope=f"test:{path.stem}",
    )


def test_resolve_facility_agency_slug_guards_ambiguous_short_prefixes() -> None:
    # P2-8: Short ambiguous 2-3 char tokens MUST NOT false-match commercial/geographic buildings!
    assert resolve_facility_agency_slug("VA BEACH PLAZA", "N/A") is None
    assert resolve_facility_agency_slug("ICE HOUSE", "N/A") is None
    assert resolve_facility_agency_slug("DOE RUN BUILDING", "N/A") is None
    assert resolve_facility_agency_slug("DOT PLAZA", "N/A") is None
    assert resolve_facility_agency_slug("SEC TOWER", "N/A") is None
    # Unambiguous phrases, qualified prefixes, and explicit agency_code column DO resolve cleanly!
    assert resolve_facility_agency_slug("VA MEDICAL CENTER", "N/A") == "veterans-affairs-department"
    assert resolve_facility_agency_slug("ICE HSI BOSTON", "N/A") == "u-s-immigration-and-customs-enforcement"
    assert resolve_facility_agency_slug("DEPARTMENT OF ENERGY LAB", "N/A") == "energy-department"
    assert resolve_facility_agency_slug("2 UNION PLAZA", "N/A", agency_code="DOE") == "energy-department"
    assert resolve_facility_agency_slug("2 UNION PLAZA", "N/A", agency_code="DOT") == "transportation-department"


def test_gsa_iolp_never_mints_buildings_and_guards_dates_and_lessors(tmp_path: Path) -> None:
    conn = GsaIolpConnector()
    assert isinstance(conn, ConnectorSpec)
    assert conn.export_tier == "public_clean"

    data_dir = tmp_path / "gsa[iolp]?dir"
    leases_table = pa.Table.from_pylist([
        {
            # Clear federal agency prefix -> emits leases_facility_from + label_claim + review_queue lessor hold
            "location_code": "CT0286",
            "asset_name": "IRS WATERBURY",
            "installation_name": "N/A",
            "gsa_region": "1",
            "city": "WATERBURY",
            "state": "CT",
            "ownership": "leased",
            "asset_type": "BUILDING",
            "lease_number": "LCT00286",
            "lease_effective_date": date(2021, 8, 20),
            "lease_expiration_date": date(2031, 8, 19),
            "snapshot_date": date(2026, 11, 24),
            "source_record_id": "rec-1",
        },
        {
            # Bare street address -> NEVER minted as org, NEVER guessed as agency!
            "location_code": "CT3414",
            "asset_name": "2 UNION PLAZA",
            "installation_name": "N/A",
            "gsa_region": "1",
            "city": "NEW LONDON",
            "state": "CT",
            "ownership": "leased",
            "asset_type": "BUILDING",
            "lease_number": "LCT00005",
            "lease_effective_date": date(2019, 7, 27),
            "lease_expiration_date": date(2034, 7, 26),
            "snapshot_date": date(2026, 11, 24),
            "source_record_id": "rec-2",
        },
        {
            # P2-8: Ambiguous short prefix ("VA BEACH PLAZA", "ICE HOUSE") -> MUST NOT false-match!
            "location_code": "VA1001",
            "asset_name": "VA BEACH PLAZA",
            "installation_name": "ICE HOUSE",
            "gsa_region": "3",
            "city": "VIRGINIA BEACH",
            "state": "VA",
            "ownership": "leased",
            "asset_type": "BUILDING",
            "lease_number": "LVA01001",
            "lease_effective_date": date(2022, 1, 1),
            "lease_expiration_date": date(2032, 1, 1),
            "snapshot_date": date(2026, 11, 24),
            "source_record_id": "rec-ambig",
        },
        {
            # Inverted effective > expiration dates -> held in review_queue, NOT emitted in rel_claim!
            "location_code": "MA0502",
            "asset_name": "SSA HAVERHILL",
            "installation_name": "N/A",
            "gsa_region": "1",
            "city": "HAVERHILL",
            "state": "MA",
            "ownership": "leased",
            "asset_type": "BUILDING",
            "lease_number": "LMA00502",
            "lease_effective_date": date(2039, 2, 15),
            "lease_expiration_date": date(2024, 2, 16),
            "snapshot_date": date(2026, 11, 24),
            "source_record_id": "rec-3",
        },
    ])
    props_table = pa.Table.from_pylist([
        {
            "location_code": "MA6048",
            "asset_name": "ICE HSI BOSTON",
            "installation_name": "N/A",
            "city": "BOSTON",
            "state": "MA",
            "ownership": "leased",
            "building_status": "ACTIVE",
            "snapshot_date": date(2026, 11, 24),
        },
        {
            "location_code": "MO2071",
            "asset_name": "7654 NATURAL BRIDGE ROAD",
            "installation_name": "N/A",
            "city": "NORMANDY",
            "state": "MO",
            "ownership": "leased",
            "building_status": "ACTIVE",
            "snapshot_date": date(2026, 11, 24),
        },
    ])

    lease_pin = _write_pin(data_dir / "gsa_iolp_leases.parquet", leases_table)
    prop_pin = _write_pin(data_dir / "gsa_iolp_properties.parquet", props_table)

    ctx = ConnectorContext(
        as_of=AS_OF,
        base_tables={},
        scratch_dir=tmp_path / "scratch",
        input_pins={"gsa_iolp_leases": lease_pin, "gsa_iolp_properties": prop_pin},
    )
    out = conn.extract(ctx)

    validate_arrow_table_schema(out.entity_obs, ENTITY_OBS_SCHEMA, label="entity_obs")
    validate_arrow_table_schema(out.id_claim, ID_CLAIM_SCHEMA, label="id_claim")
    validate_arrow_table_schema(out.rel_claim, REL_CLAIM_SCHEMA, label="rel_claim")
    validate_arrow_table_schema(out.label_claim, LABEL_CLAIM_SCHEMA, label="label_claim")
    validate_arrow_table_schema(out.judgement_or_queue, JUDGEMENT_OR_QUEUE_SCHEMA, label="judgement_or_queue")

    # CRITICAL INVARIANT: physical buildings are NEVER minted as organizations!
    assert out.entity_obs.num_rows == 0
    assert out.id_claim.num_rows == 0

    # Only IRS WATERBURY emits a valid agency lease edge
    rels = out.rel_claim.to_pylist()
    assert len(rels) == 1
    assert rels[0]["relationship_type"] == "leases_facility_from"
    assert rels[0]["subject_system"] == "federal_agencies"
    assert rels[0]["subject_identifier"] == "internal-revenue-service"
    assert rels[0]["object_system"] == "org_mention"
    assert rels[0]["object_identifier"].startswith("gsa-iolp-facility:")
    assert rels[0]["valid_from"] == date(2021, 8, 20)
    assert rels[0]["valid_through"] == date(2031, 8, 19)
    # P2-7: last_observed_on is snapshot_date (2026-11-24), NEVER future expiration date (2031-08-19)!
    assert rels[0]["last_observed_on"] == date(2026, 11, 24)
    loc = json.loads(rels[0]["evidence_locator"].split("#", 1)[1])
    assert loc["lease_number"] == "LCT00286"

    # Both IRS lease & ICE HSI property emit facility metadata labels on federal_agencies
    lbl_agencies = {r["anchor_identifier"] for r in out.label_claim.to_pylist()}
    assert lbl_agencies == {"internal-revenue-service", "u-s-immigration-and-customs-enforcement"}

    # Review queue holds inverted dates AND uncorroborated lessor strings (zero positive merges)
    q_rows = out.judgement_or_queue.to_pylist()
    assert all(r["record_kind"] == "review_queue" for r in q_rows)
    assert {r["ruling"] for r in q_rows} == {
        GSA_IOLP_RULING_INVERTED_DATES,
        GSA_IOLP_RULING_UNCORROBORATED_LESSOR,
    }

    # Street-address-only & ambiguous short-prefix buildings never leaked
    serialized = json.dumps([rels, out.label_claim.to_pylist(), q_rows], default=str)
    assert "2 UNION PLAZA" not in serialized
    assert "7654 NATURAL BRIDGE ROAD" not in serialized
    assert "VA BEACH PLAZA" not in serialized
    assert "ICE HOUSE" not in serialized


def test_gsa_iolp_refuses_tampered_pin(tmp_path: Path) -> None:
    pin = _write_pin(
        tmp_path / "gsa_iolp_leases.parquet",
        pa.Table.from_pylist([{
            "location_code": "CT0286",
            "asset_name": "IRS WATERBURY",
            "installation_name": "N/A",
            "gsa_region": "1",
            "city": "WATERBURY",
            "state": "CT",
            "ownership": "leased",
            "asset_type": "BUILDING",
            "lease_number": "LCT00286",
            "lease_effective_date": date(2021, 8, 20),
            "lease_expiration_date": date(2031, 8, 19),
            "snapshot_date": date(2026, 11, 24),
            "source_record_id": "1",
        }]),
    )
    bad = ConnectorInputPin(
        system=pin.system,
        provenance=pin.provenance,
        path=pin.path,
        sha256="2" * 64,
        observed_at=pin.observed_at,
        scope=pin.scope,
    )
    with pytest.raises(ValueError, match="SHA-256 mismatch"):
        GsaIolpConnector().extract(
            ConnectorContext(as_of=AS_OF, base_tables={}, scratch_dir=tmp_path, input_pins={"gsa_iolp_leases": bad})
        )
