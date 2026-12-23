"""Unit tests for Wave 2C FEC Deep Registrations connector (connectors/fec_deep.py)."""

from __future__ import annotations

import json
from datetime import date
from hashlib import sha256
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from spicyentities.connector_engine import StatutoryWallViolationError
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
from spicyentities.connectors.fec_deep import FecDeepConnector

AS_OF = date(2026, 12, 23)


def _write_pin(path: Path, table: pa.Table, system: str = "fec_committee") -> ConnectorInputPin:
    path.parent.mkdir(parents=True, exist_ok=True)
    pq.write_table(table, path)
    return ConnectorInputPin(
        system=system,
        provenance="catalog",
        path=path,
        sha256=sha256(path.read_bytes()).hexdigest(),
        observed_at="2026-11-28T07:21:52Z",
        scope=f"test:{path.stem}",
    )


@pytest.mark.parametrize(
    ("pin_key", "filename"),
    [
        ("fec_receipts", "fec_receipts.parquet"),
        ("fec_individual", "fec_individual_contributions.parquet"),
        ("org_committee_links", "org_committee_links.parquet"),
        ("itcont", "itcont_2024.parquet"),
        ("fec_disbursements", "fec_disbursements.parquet"),
        ("house_disclosure", "house_disclosure_2024.parquet"),
        ("fec_lobbyist_registrations", "fec_receipts_shadow.parquet"),
        ("fec_lobbyist_registrations", "nested_contributions/fec_lobbyist_registrations.parquet"),
        ("fec_registration_statements", "comments_archive/fec_registration_statements.parquet"),
    ],
)
def test_fec_deep_statutory_wall_refuses_forbidden_tables_fail_closed(
    tmp_path: Path, pin_key: str, filename: str
) -> None:
    pin = _write_pin(tmp_path / filename, pa.Table.from_pylist([{"committee_id": "C00123456"}]))
    ctx = ConnectorContext(
        as_of=AS_OF,
        base_tables={},
        scratch_dir=tmp_path / "scratch",
        input_pins={pin_key: pin},
    )
    with pytest.raises(StatutoryWallViolationError):
        FecDeepConnector().extract(ctx)


@pytest.mark.parametrize("bad_col", ["contributor_name", "receipt_amount", "disbursement_amount", "commenter_name", "comment_text"])
def test_fec_deep_refuses_forbidden_contributor_column_inside_allowed_filename(tmp_path: Path, bad_col: str) -> None:
    pin = _write_pin(
        tmp_path / "fec_lobbyist_registrations.parquet",
        pa.Table.from_pylist([
            {
                "committee_id": "C00123456",
                "committee_name": "ACME PAC",
                "committee_id_status": "source_id_shape",
                "is_lobbyist": True,
                "source_cycle": 2024,
                bad_col: "FORBIDDEN VALUE",
            }
        ]),
    )
    ctx = ConnectorContext(
        as_of=AS_OF,
        base_tables={},
        scratch_dir=tmp_path / "scratch",
        input_pins={"fec_lobbyist_registrations": pin},
    )
    with pytest.raises(StatutoryWallViolationError, match=bad_col):
        FecDeepConnector().extract(ctx)


def test_fec_deep_collapses_lobbyist_cycles_and_emits_affiliated_committees(tmp_path: Path) -> None:
    conn = FecDeepConnector()
    assert isinstance(conn, ConnectorSpec)
    assert conn.export_tier == "public_clean"
    assert conn.statutory_wall_attestation.excludes_52_usc_30111_a_4 is True

    # Glob metacharacters in path
    data_dir = tmp_path / "fec[deep]?slice"

    lob_table = pa.Table.from_pylist([
        {
            "committee_id": "C00894600",
            "committee_name": "GOOD PAC",
            "is_lobbyist": True,
            "committee_id_status": "source_id_shape",
            "filed_date": date(2020, 4, 15),
            "source_cycle": 2020,
        },
        {
            "committee_id": "C00894600",
            "committee_name": "GOOD PAC",
            "is_lobbyist": True,
            "committee_id_status": "valid",
            "filed_date": date(2022, 4, 15),
            "source_cycle": 2022,
        },
        {
            # P1-5: Odd-year cycle 2023 MUST be skipped so even-year 2-year tenures never overlap!
            "committee_id": "C00894600",
            "committee_name": "GOOD PAC",
            "is_lobbyist": True,
            "committee_id_status": "source_id_shape",
            "filed_date": date(2023, 4, 15),
            "source_cycle": 2023,
        },
        {
            # Gap of one cycle (2024 skipped) -> second tenure for 2026!
            "committee_id": "C00894600",
            "committee_name": "GOOD PAC",
            "is_lobbyist": True,
            "committee_id_status": "source_id_shape",
            "filed_date": date(2026, 2, 1),
            "source_cycle": 2026,
        },
        {
            # Non-lobbyist row -> skipped
            "committee_id": "C00111111",
            "committee_name": "NOT A BUNDLER PAC",
            "is_lobbyist": None,
            "committee_id_status": "source_id_shape",
            "filed_date": date(2024, 1, 1),
            "source_cycle": 2024,
        },
    ])

    reg_table = pa.Table.from_pylist([
        {
            "record_id": "rec-1",
            "committee_id": "C00894600",
            "committee_name": "GOOD PAC",
            "affiliated_committee_name": "GOODLANDER ALLIANCE",
            "affiliation_status": "source_name_only",
            "filed_committee_type": "N",
            "filed_committee_designation": "D",
            "organization_type": "",
            "treasurer_name": "SECRET TREASURER NAME",
            "committee_email": "treasurer@private.example",
            "committee_street_1": "555 Private St",
            "receipt_date": date(2024, 12, 30),
            "source_cycle": 2024,
            "committee_id_status": "source_id_shape",
        },
        {
            # Placeholder NONE -> skipped
            "record_id": "rec-2",
            "committee_id": "C00894634",
            "committee_name": "CODY FOR CALIFORNIA",
            "affiliated_committee_name": "NONE",
            "affiliation_status": "source_reported_none",
            "filed_committee_type": "H",
            "filed_committee_designation": "P",
            "organization_type": "",
            "treasurer_name": "ANOTHER TREASURER",
            "committee_email": "t2@private.example",
            "committee_street_1": "101 Hidden Ave",
            "receipt_date": date(2024, 12, 31),
            "source_cycle": 2024,
            "committee_id_status": "source_id_shape",
        },
        {
            # Self-reference -> skipped
            "record_id": "rec-3",
            "committee_id": "C00894600",
            "committee_name": "GOOD PAC",
            "affiliated_committee_name": "GOOD PAC",
            "affiliation_status": "source_name_only",
            "filed_committee_type": "N",
            "filed_committee_designation": "D",
            "organization_type": "",
            "treasurer_name": "SECRET TREASURER NAME",
            "committee_email": "treasurer@private.example",
            "committee_street_1": "555 Private St",
            "receipt_date": date(2024, 12, 31),
            "source_cycle": 2024,
            "committee_id_status": "source_id_shape",
        },
    ])

    lob_pin = _write_pin(data_dir / "fec_lobbyist_registrations.parquet", lob_table)
    reg_pin = _write_pin(data_dir / "fec_registration_statements.parquet", reg_table)

    ctx = ConnectorContext(
        as_of=AS_OF,
        base_tables={},
        scratch_dir=tmp_path / "scratch",
        input_pins={
            "fec_lobbyist_registrations": lob_pin,
            "fec_registration_statements": reg_pin,
        },
    )
    out = conn.extract(ctx)

    validate_arrow_table_schema(out.entity_obs, ENTITY_OBS_SCHEMA, label="entity_obs")
    validate_arrow_table_schema(out.id_claim, ID_CLAIM_SCHEMA, label="id_claim")
    validate_arrow_table_schema(out.rel_claim, REL_CLAIM_SCHEMA, label="rel_claim")
    validate_arrow_table_schema(out.label_claim, LABEL_CLAIM_SCHEMA, label="label_claim")
    validate_arrow_table_schema(out.judgement_or_queue, JUDGEMENT_OR_QUEUE_SCHEMA, label="judgement_or_queue")

    assert out.entity_obs.num_rows == 0

    # P1-5: Even-year lobbyist cycles collapse into non-overlapping committee-specific alias tenures,
    # and ZERO shared literal "lobbyist_bundled_committee" matching_alias rows are emitted!
    lbls = out.label_claim.to_pylist()
    assert not any(r["label"] == "lobbyist_bundled_committee" for r in lbls)
    aliases = [r for r in lbls if r["label_kind"] == "alias" and r["anchor_identifier"] == "C00894600"]
    assert [(r["tenure"], r["label"], r["valid_from"], r["valid_through"]) for r in aliases] == [
        (0, "GOOD PAC", date(2019, 1, 1), date(2022, 12, 31)),
        (1, "GOOD PAC", date(2025, 1, 1), date(2026, 12, 31)),
    ]

    # Affiliated committee edge: ONLY GOODLANDER ALLIANCE, zero person_mention, zero PII
    rels = out.rel_claim.to_pylist()
    assert len(rels) == 1
    assert rels[0]["relationship_type"] == "affiliated_committee"
    assert rels[0]["subject_system"] == "fec_committee"
    assert rels[0]["subject_identifier"] == "C00894600"
    assert rels[0]["object_system"] == "org_mention"
    assert rels[0]["object_identifier"].startswith("fec-affiliated-cmte:")
    assert rels[0]["object_mention_text"] == "GOODLANDER ALLIANCE"
    assert rels[0]["asserted_by"] == "fec:registration-statements"

    serialized = json.dumps([lbls, rels], default=str)
    for forbidden in ("SECRET TREASURER NAME", "treasurer@private.example", "555 Private St", "person_mention"):
        assert forbidden not in serialized
