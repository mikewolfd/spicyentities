"""Unit tests for Wave 2C SAM.gov Exclusions connector (connectors/sam_excl.py)."""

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
from spicyentities.connectors.sam_excl import (
    SAM_EXCL_RULING_INVERTED_DATES,
    SamExclConnector,
)

AS_OF = date(2026, 12, 23)


def _write_pin(path: Path, table: pa.Table) -> ConnectorInputPin:
    path.parent.mkdir(parents=True, exist_ok=True)
    pq.write_table(table, path)
    return ConnectorInputPin(
        system="sam_exclusion_id",
        provenance="catalog",
        path=path,
        sha256=sha256(path.read_bytes()).hexdigest(),
        observed_at="2026-11-25T17:05:46Z",
        scope="test:sam_excl",
    )


def test_sam_excl_strict_individual_filter_uei_linking_and_indefinite_dates(tmp_path: Path) -> None:
    conn = SamExclConnector()
    assert isinstance(conn, ConnectorSpec)
    assert conn.export_tier == "public_clean"
    assert conn.mint_tier == "tier2_ref"

    # Base SAM UEI table so existing UEI gets attached without duplicate entity_obs
    base_ids_path = tmp_path / "base" / "entity-identifiers.parquet"
    base_ids_path.parent.mkdir(parents=True, exist_ok=True)
    pq.write_table(
        pa.Table.from_pylist([
            {
                "entity_kind": "organization",
                "source_system": "sam",
                "source_identifier": "XPZTY4KVJL51",
                "person_id": None,
                "org_id": "org:aaaaaaaaaaaaaaaa",
                "is_primary": True,
                "valid_from": None,
                "valid_through": None,
                "audience": "publishable",
            }
        ]),
        base_ids_path,
    )

    data_dir = tmp_path / "sam[excl]?dir"
    excl_table = pa.Table.from_pylist([
        {
            # Individual classification -> MUST be dropped!
            "native_id": "000020f5-00d2-4829-b6f7-760fd61ff53f",
            "classification_raw": "Individual",
            "name_raw": "",
            "prefix_raw": "",
            "first_name_raw": "JOHN",
            "middle_name_raw": "",
            "last_name_raw": "PRIVATE",
            "suffix_raw": "",
            "uei": "",
            "cage_code": "",
            "npi": "",
            "exclusion_program_raw": "Reciprocal",
            "excluding_agency_raw": "HHS",
            "exclusion_type_raw": "Prohibition/Restriction",
            "active_date_raw": "2023-01-10",
            "termination_date_raw": "Indefinite",
            "creation_date_raw": "2023-01-10",
            "snapshot_date": "2026-11-25",
            "record_status_raw": "Active",
        },
        {
            # Firm classification BUT populated personal first/last name -> MUST also be dropped!
            "native_id": "11111111-1111-4111-8111-111111111111",
            "classification_raw": "Firm",
            "name_raw": "SUSPICIOUS SOLE PROP",
            "prefix_raw": "",
            "first_name_raw": "JANE",
            "middle_name_raw": "",
            "last_name_raw": "PERSON",
            "suffix_raw": "",
            "uei": "",
            "cage_code": "",
            "npi": "",
            "exclusion_program_raw": "Procurement",
            "excluding_agency_raw": "GSA",
            "exclusion_type_raw": "Ineligible",
            "active_date_raw": "2024-01-01",
            "termination_date_raw": "2027-01-01",
            "creation_date_raw": "2024-01-01",
            "snapshot_date": "2026-11-25",
            "record_status_raw": "Active",
        },
        {
            # Existing base SAM UEI + Indefinite termination + curated OFAC agency + cage/npi metadata
            "native_id": "46f774dc-79c1-4a03-b480-21a39b3069c8",
            "classification_raw": "Special Entity Designation",
            "name_raw": "0DAY TECHNOLOGIES",
            "prefix_raw": "",
            "first_name_raw": "",
            "middle_name_raw": "",
            "last_name_raw": "",
            "suffix_raw": "",
            "uei": "XPZTY4KVJL51",
            "cage_code": "1AB23",
            "npi": "1245319599",
            "exclusion_program_raw": "Reciprocal",
            "excluding_agency_raw": "OFAC",
            "exclusion_type_raw": "Prohibition/Restriction",
            "active_date_raw": "2023-02-24",
            "termination_date_raw": "Indefinite",
            "creation_date_raw": "2023-02-24",
            "snapshot_date": "2026-11-25",
            "record_status_raw": "Active",
        },
        {
            # Non-UEI Firm + unmapped excluding agency -> Tier-2 sam_exclusion_id anchor + org_mention agency
            "native_id": "c11dcac9-e974-4e97-9350-077d697b8909",
            "classification_raw": "Firm",
            "name_raw": "SHADY CONTRACTOR LLC",
            "prefix_raw": "",
            "first_name_raw": "",
            "middle_name_raw": "",
            "last_name_raw": "",
            "suffix_raw": "",
            "uei": "",
            "cage_code": "",
            "npi": "",
            "exclusion_program_raw": "Nonprocurement",
            "excluding_agency_raw": "CUSTOM_LOCAL_BOARD",
            "exclusion_type_raw": "Voluntary Exclusion",
            "active_date_raw": "",
            "termination_date_raw": "2028-05-01",
            "creation_date_raw": "2025-05-01",
            "snapshot_date": "2026-11-25",
            "record_status_raw": "Active",
        },
        {
            # P2-8: Unknown classification outside allowlist -> dropped!
            "native_id": "33333333-3333-4333-8333-333333333333",
            "classification_raw": "UnknownClass",
            "name_raw": "UNKNOWN CLASS ENTITY",
            "prefix_raw": "",
            "first_name_raw": "",
            "middle_name_raw": "",
            "last_name_raw": "",
            "suffix_raw": "",
            "uei": "",
            "cage_code": "",
            "npi": "",
            "exclusion_program_raw": "Procurement",
            "excluding_agency_raw": "EPA",
            "exclusion_type_raw": "Ineligible",
            "active_date_raw": "2024-01-01",
            "termination_date_raw": "Indefinite",
            "creation_date_raw": "2024-01-01",
            "snapshot_date": "2026-11-25",
            "record_status_raw": "Active",
        },
        {
            # P1-2: Multi-exclusion non-base UEI with two different name spellings ->
            # MUST emit ONE entity_obs, ONE canonical label, and ONE alias label (no duplicate canonical)!
            "native_id": "44444444-4444-4444-8444-444444444441",
            "classification_raw": "Firm",
            "name_raw": "MULTI EXCL CORP",
            "prefix_raw": "",
            "first_name_raw": "",
            "middle_name_raw": "",
            "last_name_raw": "",
            "suffix_raw": "",
            "uei": "NEWUEI123456",
            "cage_code": "",
            "npi": "",
            "exclusion_program_raw": "Procurement",
            "excluding_agency_raw": "EPA",
            "exclusion_type_raw": "Ineligible",
            "active_date_raw": "2024-01-01",
            "termination_date_raw": "2029-01-01",
            "creation_date_raw": "2024-01-01",
            "snapshot_date": "2026-11-25",
            "record_status_raw": "Active",
        },
        {
            "native_id": "44444444-4444-4444-8444-444444444442",
            "classification_raw": "Firm",
            "name_raw": "MULTI EXCL CORPORATION",
            "prefix_raw": "",
            "first_name_raw": "",
            "middle_name_raw": "",
            "last_name_raw": "",
            "suffix_raw": "",
            "uei": "NEWUEI123456",
            "cage_code": "",
            "npi": "",
            "exclusion_program_raw": "Nonprocurement",
            "excluding_agency_raw": "HHS",
            "exclusion_type_raw": "Ineligible",
            "active_date_raw": "2025-01-01",
            "termination_date_raw": "2030-01-01",
            "creation_date_raw": "2025-01-01",
            "snapshot_date": "2026-11-25",
            "record_status_raw": "Active",
        },
        {
            # Inverted dates sharing valid non-base UEI NEWUEI123456 -> held strictly on sam_exclusion_id,
            # NEVER poisoning NEWUEI123456 in open_held_keys!
            "native_id": "22222222-2222-4222-8222-222222222222",
            "classification_raw": "Firm",
            "name_raw": "MULTI EXCL CORP",
            "prefix_raw": "",
            "first_name_raw": "",
            "middle_name_raw": "",
            "last_name_raw": "",
            "suffix_raw": "",
            "uei": "NEWUEI123456",
            "cage_code": "",
            "npi": "",
            "exclusion_program_raw": "Procurement",
            "excluding_agency_raw": "EPA",
            "exclusion_type_raw": "Ineligible",
            "active_date_raw": "2025-06-01",
            "termination_date_raw": "2024-01-01",
            "creation_date_raw": "2025-06-01",
            "snapshot_date": "2026-11-25",
            "record_status_raw": "Active",
        },
    ])

    pin = _write_pin(data_dir / "sam_exclusion_observations.parquet", excl_table)
    ctx = ConnectorContext(
        as_of=AS_OF,
        base_tables={"linked/entity-identifiers": base_ids_path},
        scratch_dir=tmp_path / "scratch",
        input_pins={"sam_exclusion_observations": pin},
    )
    out = conn.extract(ctx)

    validate_arrow_table_schema(out.entity_obs, ENTITY_OBS_SCHEMA, label="entity_obs")
    validate_arrow_table_schema(out.id_claim, ID_CLAIM_SCHEMA, label="id_claim")
    validate_arrow_table_schema(out.rel_claim, REL_CLAIM_SCHEMA, label="rel_claim")
    validate_arrow_table_schema(out.label_claim, LABEL_CLAIM_SCHEMA, label="label_claim")
    validate_arrow_table_schema(out.judgement_or_queue, JUDGEMENT_OR_QUEUE_SCHEMA, label="judgement_or_queue")

    # ZERO individuals or unlisted classifications leaked anywhere!
    all_json = json.dumps(
        [out.entity_obs.to_pylist(), out.id_claim.to_pylist(), out.rel_claim.to_pylist(), out.label_claim.to_pylist(), out.judgement_or_queue.to_pylist()],
        default=str,
    )
    assert "000020f5-00d2-4829-b6f7-760fd61ff53f" not in all_json
    assert "11111111-1111-4111-8111-111111111111" not in all_json
    assert "SUSPICIOUS SOLE PROP" not in all_json
    assert "UNKNOWN CLASS ENTITY" not in all_json

    # Existing SAM UEI did NOT re-emit entity_obs; non-UEI firm & non-base UEI each emitted ONE tier2_ref entity_obs
    obs_by_anchor = {(r["anchor_system"], r["anchor_identifier"]): r for r in out.entity_obs.to_pylist()}
    assert set(obs_by_anchor) == {
        ("sam_exclusion_id", "c11dcac9-e974-4e97-9350-077d697b8909"),
        ("sam", "NEWUEI123456"),
    }
    assert all(r["mint_tier"] == "tier2_ref" for r in obs_by_anchor.values())

    # P1-2: Multi-exclusion non-base UEI NEWUEI123456 MUST have strictly ONE canonical label and ONE alias!
    multi_labels = [r for r in out.label_claim.to_pylist() if r["anchor_identifier"] == "NEWUEI123456"]
    assert [(r["label_kind"], r["label"]) for r in multi_labels] == [
        ("alias", "MULTI EXCL CORPORATION"),
        ("canonical", "MULTI EXCL CORP"),
    ]

    # id_claim: secondary sam_exclusion_id attached to existing SAM UEI + primary on non-UEI firm; ZERO nppes on org!
    id_rows = out.id_claim.to_pylist()
    assert all(r["source_system"] == "sam_exclusion_id" for r in id_rows)
    by_excl = {r["source_identifier"]: r for r in id_rows}
    assert by_excl["46f774dc-79c1-4a03-b480-21a39b3069c8"]["anchor_system"] == "sam"
    assert by_excl["46f774dc-79c1-4a03-b480-21a39b3069c8"]["anchor_identifier"] == "XPZTY4KVJL51"
    assert by_excl["46f774dc-79c1-4a03-b480-21a39b3069c8"]["is_primary"] is False

    # Relationships: OFAC curated slug + Indefinite + CAGE/NPI metadata, and CUSTOM_LOCAL_BOARD org_mention
    rels = {(r["subject_identifier"], r["object_identifier"]): r for r in out.rel_claim.to_pylist()}
    ofac_rel = rels[("XPZTY4KVJL51", "foreign-assets-control-office")]
    assert ofac_rel["relationship_type"] == "excluded_by_agency"
    assert ofac_rel["object_system"] == "federal_agencies"
    assert ofac_rel["valid_from"] == date(2023, 2, 24)
    assert ofac_rel["valid_through"] is None
    assert ofac_rel["last_observed_on"] == date(2026, 11, 25)
    assert ofac_rel["validity_basis"] == "stated"
    assert ofac_rel["role_detail"] == "Reciprocal:Prohibition/Restriction"
    loc = json.loads(ofac_rel["evidence_locator"].split("#", 1)[1])
    assert loc["cage_code"] == "1AB23"
    assert loc["npi"] == "1245319599"
    assert loc["excluding_agency_raw"] == "OFAC"
    assert loc["termination_date_raw"] == "Indefinite"

    unmapped_rel = next(r for r in rels.values() if r["subject_identifier"] == "c11dcac9-e974-4e97-9350-077d697b8909")
    assert unmapped_rel["object_system"] == "org_mention"
    assert unmapped_rel["object_identifier"].startswith("sam-excl-agency:")
    assert unmapped_rel["validity_basis"] == "observed_span"
    assert unmapped_rel["valid_from"] == date(2025, 5, 1)
    assert unmapped_rel["valid_through"] == date(2028, 5, 1)
    # P2-7: last_observed_on is snapshot_date (2026-11-25), NEVER future termination date (2028-05-01)!
    assert unmapped_rel["last_observed_on"] == date(2026, 11, 25)

    # Inverted dates held in review_queue keyed strictly on sam_exclusion_id (NEVER poisoning parent SAM UEI!)
    q_rows = out.judgement_or_queue.to_pylist()
    assert len(q_rows) == 1
    assert q_rows[0]["ruling"] == SAM_EXCL_RULING_INVERTED_DATES
    assert q_rows[0]["disposition"] == "held"
    assert q_rows[0]["left_source_system"] == "sam_exclusion_id"
    assert q_rows[0]["left_source_identifier"] == "22222222-2222-4222-8222-222222222222"
    assert q_rows[0]["right_source_system"] is None


def test_sam_excl_refuses_missing_pin(tmp_path: Path) -> None:
    with pytest.raises(ValueError, match="sam_exclusion_observations"):
        SamExclConnector().extract(
            ConnectorContext(as_of=AS_OF, base_tables={}, scratch_dir=tmp_path, input_pins={})
        )
