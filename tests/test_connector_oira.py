"""Unit tests for Wave 2C OMB OIRA Meetings connector (connectors/oira.py)."""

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
from spicyentities.connectors.oira import (
    OIRA_RULING_UNCORROBORATED_REQUESTOR,
    OIRA_RULING_UNMAPPED_AGENCY,
    OiraConnector,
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
        observed_at="2026-12-20T20:48:18Z",
        scope="test:oira",
    )


def test_oira_crosswalk_point_events_privacy_and_zero_name_only_merges(tmp_path: Path) -> None:
    conn = OiraConnector()
    assert isinstance(conn, ConnectorSpec)
    assert conn.export_tier == "public_clean"

    data_dir = tmp_path / "oira[12866]?dir"
    oira_table = pa.Table.from_pylist([
        {
            "meeting_id": "758923",
            "rin": "0910-AI80",
            "agency_code": "FDA",
            "agency_name": "Food and Drug Administration",
            "title": "Food Labeling Rule",
            "rule_stage": "Final Rule",
            "meeting_date": "2024-12-20",
            "meeting_status": "Completed",
            "requestor_organization": "FMI - The Food Industry Association",
            "requestor_name": "Private Contact Person",
            "url": "https://www.reginfo.gov/public/do/eoDetails?rrid=758923",
        },
        {
            # OCR disambiguated via RIN 09xx -> HHS (no fuzzy guessing!)
            "meeting_id": "760001",
            "rin": "0945-AA19",
            "agency_code": "OCR",
            "agency_name": "Office for Civil Rights",
            "title": "HIPAA Rule",
            "rule_stage": "Proposed Rule",
            "meeting_date": "2024-12-18",
            "meeting_status": "Completed",
            "requestor_organization": "Hospital Policy Coalition",
            "requestor_name": "Another Private Contact",
            "url": "https://www.reginfo.gov/public/do/eoDetails?rrid=760001",
        },
        {
            # Cancelled / No Show -> dropped!
            "meeting_id": "760002",
            "rin": "0910-AI80",
            "agency_code": "FDA",
            "agency_name": "Food and Drug Administration",
            "title": "Cancelled Meeting",
            "rule_stage": "Final Rule",
            "meeting_date": "2024-12-19",
            "meeting_status": "Cancelled",
            "requestor_organization": "Dropped Org LLC",
            "requestor_name": "Should Drop",
            "url": "",
        },
        {
            "meeting_id": "760003",
            "rin": "0910-AI80",
            "agency_code": "FDA",
            "agency_name": "Food and Drug Administration",
            "title": "No Show Meeting",
            "rule_stage": "Final Rule",
            "meeting_date": "2024-12-19",
            "meeting_status": "No Show",
            "requestor_organization": "No Show Org LLC",
            "requestor_name": "Should Drop Too",
            "url": "",
        },
        {
            # Unmapped agency code -> held in review_queue (no fuzzy guessing!)
            "meeting_id": "760004",
            "rin": "9999-ZZ01",
            "agency_code": "ZZZ_UNKNOWN",
            "agency_name": "Unknown Suboffice",
            "title": "Mystery Rule",
            "rule_stage": "Final Rule",
            "meeting_date": "2024-12-17",
            "meeting_status": "Completed",
            "requestor_organization": "Mystery Coalition",
            "requestor_name": "Mystery Person",
            "url": "",
        },
    ])

    pin = _write_pin(data_dir / "oira_meetings.parquet", oira_table)
    ctx = ConnectorContext(
        as_of=AS_OF,
        base_tables={},
        scratch_dir=tmp_path / "scratch",
        input_pins={"oira_meetings": pin},
    )
    out = conn.extract(ctx)

    validate_arrow_table_schema(out.entity_obs, ENTITY_OBS_SCHEMA, label="entity_obs")
    validate_arrow_table_schema(out.id_claim, ID_CLAIM_SCHEMA, label="id_claim")
    validate_arrow_table_schema(out.rel_claim, REL_CLAIM_SCHEMA, label="rel_claim")
    validate_arrow_table_schema(out.label_claim, LABEL_CLAIM_SCHEMA, label="label_claim")
    validate_arrow_table_schema(out.judgement_or_queue, JUDGEMENT_OR_QUEUE_SCHEMA, label="judgement_or_queue")

    assert out.entity_obs.num_rows == 0

    rels = out.rel_claim.to_pylist()
    assert len(rels) == 2
    by_agency = {r["object_identifier"]: r for r in rels}
    assert set(by_agency) == {"food-and-drug-administration", "health-and-human-services-department"}

    fda_rel = by_agency["food-and-drug-administration"]
    assert fda_rel["relationship_type"] == "oira_meeting_with"
    assert fda_rel["subject_system"] == "org_mention"
    assert fda_rel["subject_identifier"].startswith("oira-requestor-org:")
    assert fda_rel["valid_from"] == date(2024, 12, 20)
    assert fda_rel["valid_through"] == date(2024, 12, 20)
    assert fda_rel["validity_basis"] == "stated"
    loc = json.loads(fda_rel["evidence_locator"].split("#", 1)[1])
    assert loc["rin"] == "0910-AI80"
    assert loc["meeting_id"] == "758923"

    # Zero auto-merge judgements; uncorroborated requestors & unmapped agency held in review_queue!
    q_rows = out.judgement_or_queue.to_pylist()
    assert all(r["record_kind"] == "review_queue" for r in q_rows)
    assert len([r for r in q_rows if r["ruling"] == OIRA_RULING_UNCORROBORATED_REQUESTOR]) == 2
    assert len([r for r in q_rows if r["ruling"] == OIRA_RULING_UNMAPPED_AGENCY]) == 1

    # Zero requestor_name PII anywhere!
    serialized = json.dumps([rels, q_rows], default=str)
    for forbidden in ("Private Contact Person", "Another Private Contact", "Mystery Person", "Dropped Org LLC", "No Show Org LLC"):
        assert forbidden not in serialized


def test_oira_refuses_tampered_pin(tmp_path: Path) -> None:
    pin = _write_pin(
        tmp_path / "oira_meetings.parquet",
        pa.Table.from_pylist([{
            "meeting_id": "1",
            "rin": "0910-AI80",
            "agency_code": "FDA",
            "agency_name": "FDA",
            "title": "T",
            "rule_stage": "Final",
            "meeting_date": "2024-12-20",
            "meeting_status": "Completed",
            "requestor_organization": "Org",
            "requestor_name": "P",
            "url": "",
        }]),
    )
    bad_pin = ConnectorInputPin(
        system=pin.system,
        provenance=pin.provenance,
        path=pin.path,
        sha256="1" * 64,
        observed_at=pin.observed_at,
        scope=pin.scope,
    )
    with pytest.raises(ValueError, match="SHA-256 mismatch"):
        OiraConnector().extract(
            ConnectorContext(as_of=AS_OF, base_tables={}, scratch_dir=tmp_path, input_pins={"oira_meetings": bad_pin})
        )


def test_oira_excludes_personal_placeholder_requestor(tmp_path: Path) -> None:
    """Wave 2-VR catch: raw reginfo.gov XML carries literal 'Personal' in <REQUESTOR>."""
    tbl = pa.Table.from_pylist([
        {
            "meeting_id": "101",
            "rin": "0910-AI80",
            "agency_code": "FDA",
            "agency_name": "FDA",
            "title": "T1",
            "rule_stage": "Final",
            "meeting_date": "2024-03-10",
            "meeting_status": "Completed",
            "requestor_organization": "Personal",
            "requestor_name": "Private Citizen",
            "url": "",
        },
        {
            "meeting_id": "102",
            "rin": "0910-AI80",
            "agency_code": "FDA",
            "agency_name": "FDA",
            "title": "T2",
            "rule_stage": "Final",
            "meeting_date": "2024-03-11",
            "meeting_status": "Completed",
            "requestor_organization": "  PERSONAL  ",
            "requestor_name": "Private Citizen 2",
            "url": "",
        },
        {
            "meeting_id": "103",
            "rin": "0910-AI80",
            "agency_code": "FDA",
            "agency_name": "FDA",
            "title": "T3",
            "rule_stage": "Final",
            "meeting_date": "2024-03-12",
            "meeting_status": "Completed",
            "requestor_organization": "Real Trade Association",
            "requestor_name": "Org Rep",
            "url": "",
        },
    ])
    pin = _write_pin(tmp_path / "oira_personal.parquet", tbl)
    out = OiraConnector().extract(
        ConnectorContext(as_of=AS_OF, base_tables={}, scratch_dir=tmp_path, input_pins={"oira_meetings": pin})
    )
    assert out.rel_claim.num_rows == 1
    assert out.rel_claim.to_pylist()[0]["subject_mention_text"] == "Real Trade Association"
    assert out.judgement_or_queue.num_rows == 1
    serialized = json.dumps([out.rel_claim.to_pylist(), out.judgement_or_queue.to_pylist()], default=str)
    assert "Personal" not in serialized
    assert "PERSONAL" not in serialized
