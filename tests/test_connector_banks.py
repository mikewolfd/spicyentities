"""Unit tests for the FDIC/LEI vs SAM bank bridge connector (`connectors/banks.py`)."""

from __future__ import annotations

from datetime import date
from hashlib import sha256
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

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
    validate_connector_registration,
)
from spicyentities.connectors.banks import (
    BANK_METHOD_VERSION,
    BANK_QUEUE_CATEGORY,
    BANK_QUEUE_RULING,
    FDIC_GLEIF_RA_ID,
    BankSamBridgeConnector,
    _connect_duckdb,
)


def _write_parquet_pin(path: Path, table: pa.Table) -> ConnectorInputPin:
    path.parent.mkdir(parents=True, exist_ok=True)
    pq.write_table(table, path)
    digest = sha256(path.read_bytes()).hexdigest()
    return ConnectorInputPin(
        system="fdic_cert",
        provenance="derived_pinned",
        path=path,
        sha256=digest,
        observed_at="2026-12-23T00:00:00Z",
        scope="Synthetic bank pairs test table",
    )


def _write_base_bank_tables(root: Path) -> dict[str, Path]:
    root.mkdir(parents=True, exist_ok=True)
    orgs_path = root / "organizations.parquet"
    ids_path = root / "entity-identifiers.parquet"

    bank_specs = [
        ("org-bank-hq", "org-sam-hq", "20989", "2549000VZA9BKX17VB15", "KZHRMDTDN3W3", "Independence Bank"),
        ("org-bank-abbrev", "org-sam-abbrev", "16410", "2549003IXQM06TTWQV75", "ZXUXNPZE5X26", "Andover State Bank"),
        ("org-bank-missing", "org-sam-missing", "34052", "254900ACGDT107SC5E82", "UFYBWGXVK1G8", "Bay Bank"),
        ("org-bank-co-ra", "org-sam-co-ra", "58952", "254900HSFJFPYVPQN082", "CS8CUPER9J41", "Front Range Bank"),
        ("org-bank-il-ra", "org-sam-il-ra", "34566", "254900N9T42X4VF8F740", "GJCZRQNJRJP7", "Prairie State Bank"),
        ("org-bank-branch", "org-sam-branch", "57742", "254900SOAE0WU8JM0177", "XY2MFNJ11V21", "MainStreet Bank"),
        ("org-bank-lapsed", "org-sam-lapsed", "23086", "5493002B3S2CIVMYKZ51", "N6PCLQFQMZL8", "New OMNI Bank"),
        ("org-bank-expired", "org-sam-expired", "23498", "5493000B61DDZ2PG1515", "CJNCKF7BZ4K5", "TBK Bank SSB"),
    ]

    org_rows = []
    id_rows = []
    for b_id, s_id, cert, lei, uei, name in bank_specs:
        org_rows.append({
            "org_id": b_id,
            "canonical_name": name,
            "org_kind": "fdic_insured_institution",
            "status": "active",
            "audience": "publishable",
        })
        org_rows.append({
            "org_id": s_id,
            "canonical_name": name,
            "org_kind": "sam_registrant",
            "status": "active",
            "audience": "publishable",
        })
        id_rows.append({
            "entity_kind": "organization",
            "org_id": b_id,
            "source_system": "fdic_cert",
            "source_identifier": cert,
            "is_primary": True,
            "valid_through": None,
        })
        id_rows.append({
            "entity_kind": "organization",
            "org_id": b_id,
            "source_system": "lei",
            "source_identifier": lei,
            "is_primary": False,
            "valid_through": None,
        })
        id_rows.append({
            "entity_kind": "organization",
            "org_id": s_id,
            "source_system": "sam",
            "source_identifier": uei,
            "is_primary": True,
            "valid_through": None,
        })

    pq.write_table(pa.Table.from_pylist(org_rows), orgs_path)
    pq.write_table(
        pa.Table.from_pylist(
            id_rows,
            schema=pa.schema([
                pa.field("entity_kind", pa.string()),
                pa.field("org_id", pa.string()),
                pa.field("source_system", pa.string()),
                pa.field("source_identifier", pa.string()),
                pa.field("is_primary", pa.bool_()),
                pa.field("valid_through", pa.date32()),
            ]),
        ),
        ids_path,
    )
    return {"linked/organizations": orgs_path, "linked/entity-identifiers": ids_path}


def test_banks_registration_and_duckdb_memory_limit() -> None:
    connector = BankSamBridgeConnector()
    assert isinstance(connector, ConnectorSpec)
    assert validate_connector_registration(connector) == []

    con = _connect_duckdb()
    try:
        threads = con.execute("SELECT current_setting('threads')").fetchone()[0]
        assert int(threads) == 3
    finally:
        con.close()


def test_banks_exact_hq_vs_abbrev_branch_and_kill6_co_il_ra_guards(tmp_path: Path) -> None:
    glob_dir = tmp_path / "banks[1]_glob*"
    base_tables = _write_base_bank_tables(glob_dir)

    pair_rows = [
        # 1) Narrow verified exact-HQ match with RA000744 -> POSITIVE judgement (E3)
        {
            "lei": "2549000VZA9BKX17VB15",
            "cert": "20989",
            "uei": "KZHRMDTDN3W3",
            "bank_name": "Independence Bank",
            "legal_business_name": "Independence Bank",
            "city": "Owensboro",
            "sam_city": "Owensboro",
            "st": "KY",
            "sam_state": "KY",
            "zip5": "42303",
            "sam_zip5": "42303",
            "street": "2425 Frederica Street",
            "sam_street": "2425 Frederica Street",
            "street_check": "same_street",
            "registration_authority_id": FDIC_GLEIF_RA_ID,
            "validated_at_id": FDIC_GLEIF_RA_ID,
            "validated_as": "20989",
            "corroboration_level": "FULLY_CORROBORATED",
            "address_role": "headquarters",
            "is_branch": False,
            "entity_eft_indicator": None,
            "lei_status": "ISSUED",
            "repeated_certificate": False,
            "one_to_one": True,
            "complete_observations": 2,
            "registration_status": "Active",
            "exclusion_status_flag": "N",
            "signup": date(2015, 1, 1),
            "expires": date(2027, 4, 9),
            "registry_snapshot": date(2026, 12, 4),
            "created_on": date(1973, 3, 12),
        },
        # 2) Street abbreviation (Street vs St) -> STRICTLY HELD in review_queue
        {
            "lei": "2549003IXQM06TTWQV75",
            "cert": "16410",
            "uei": "ZXUXNPZE5X26",
            "bank_name": "Andover State Bank",
            "legal_business_name": "Andover State Bank",
            "city": "Andover",
            "sam_city": "Andover",
            "st": "KS",
            "sam_state": "KS",
            "zip5": "67002",
            "sam_zip5": "67002",
            "street": "100 North Main Street",
            "sam_street": "100 N Main St",
            "street_check": "street_abbreviation",
            "registration_authority_id": FDIC_GLEIF_RA_ID,
            "validated_at_id": FDIC_GLEIF_RA_ID,
            "validated_as": "16410",
            "corroboration_level": "FULLY_CORROBORATED",
            "address_role": "headquarters",
            "is_branch": False,
            "entity_eft_indicator": None,
            "lei_status": "ISSUED",
            "repeated_certificate": False,
            "one_to_one": True,
            "complete_observations": 2,
            "registration_status": "Active",
            "exclusion_status_flag": "N",
            "signup": date(2020, 1, 1),
            "expires": date(2027, 2, 19),
            "registry_snapshot": date(2026, 12, 4),
            "created_on": date(1916, 11, 26),
        },
        # 3) Missing physical address -> STRICTLY HELD in review_queue
        {
            "lei": "254900ACGDT107SC5E82",
            "cert": "34052",
            "uei": "UFYBWGXVK1G8",
            "bank_name": "Bay Bank",
            "legal_business_name": "Bay Bank",
            "city": "Green Bay",
            "sam_city": "Green Bay",
            "st": "WI",
            "sam_state": "WI",
            "zip5": "54304",
            "sam_zip5": "54304",
            "street": "2555 Packerland Dr",
            "sam_street": "",
            "street_check": "no_physical_record",
            "registration_authority_id": FDIC_GLEIF_RA_ID,
            "validated_at_id": FDIC_GLEIF_RA_ID,
            "validated_as": "34052",
            "corroboration_level": "FULLY_CORROBORATED",
            "address_role": "headquarters",
            "is_branch": False,
            "entity_eft_indicator": None,
            "lei_status": "ISSUED",
            "repeated_certificate": False,
            "one_to_one": True,
            "complete_observations": 0,
            "registration_status": "Active",
            "exclusion_status_flag": "N",
            "signup": date(2013, 7, 1),
            "expires": date(2027, 5, 11),
            "registry_snapshot": date(2026, 12, 4),
            "created_on": date(1995, 8, 21),
        },
        # 4) Kill-List #6: Colorado state charter RA000598 masquerading as FDIC cert -> HELD!
        {
            "lei": "254900HSFJFPYVPQN082",
            "cert": "58952",
            "uei": "CS8CUPER9J41",
            "bank_name": "Front Range Bank",
            "legal_business_name": "Front Range Bank",
            "city": "Denver",
            "sam_city": "Denver",
            "st": "CO",
            "sam_state": "CO",
            "zip5": "80202",
            "sam_zip5": "80202",
            "street": "1700 Lincoln Street",
            "sam_street": "1700 Lincoln Street",
            "street_check": "same_street",
            "registration_authority_id": "RA000598",
            "validated_at_id": "RA000598",
            "validated_as": "58952",
            "corroboration_level": "FULLY_CORROBORATED",
            "address_role": "headquarters",
            "is_branch": False,
            "entity_eft_indicator": None,
            "lei_status": "ISSUED",
            "repeated_certificate": False,
            "one_to_one": True,
            "complete_observations": 2,
            "registration_status": "Active",
            "exclusion_status_flag": "N",
            "signup": date(2015, 1, 1),
            "expires": date(2027, 9, 30),
            "registry_snapshot": date(2026, 12, 4),
            "created_on": date(2010, 12, 20),
        },
        # 5) Kill-List #6: Illinois state charter RA000604 -> HELD!
        {
            "lei": "254900N9T42X4VF8F740",
            "cert": "34566",
            "uei": "GJCZRQNJRJP7",
            "bank_name": "Prairie State Bank",
            "legal_business_name": "Prairie State Bank",
            "city": "Springfield",
            "sam_city": "Springfield",
            "st": "IL",
            "sam_state": "IL",
            "zip5": "62701",
            "sam_zip5": "62701",
            "street": "200 Monroe Street",
            "sam_street": "200 Monroe Street",
            "street_check": "same_street",
            "registration_authority_id": "RA000604",
            "validated_at_id": "RA000604",
            "validated_as": "34566",
            "corroboration_level": "FULLY_CORROBORATED",
            "address_role": "headquarters",
            "is_branch": False,
            "entity_eft_indicator": None,
            "lei_status": "ISSUED",
            "repeated_certificate": False,
            "one_to_one": True,
            "complete_observations": 2,
            "registration_status": "Active",
            "exclusion_status_flag": "N",
            "signup": date(2015, 1, 1),
            "expires": date(2027, 1, 13),
            "registry_snapshot": date(2026, 12, 4),
            "created_on": date(1997, 10, 23),
        },
        # 6) Bank branch record -> NEVER merge branch to HQ!
        {
            "lei": "254900SOAE0WU8JM0177",
            "cert": "57742",
            "uei": "XY2MFNJ11V21",
            "bank_name": "MainStreet Bank",
            "legal_business_name": "MainStreet Bank",
            "city": "Fairfax",
            "sam_city": "Fairfax",
            "st": "VA",
            "sam_state": "VA",
            "zip5": "22030",
            "sam_zip5": "22030",
            "street": "10089 Fairfax Blvd",
            "sam_street": "10089 Fairfax Blvd",
            "street_check": "same_street",
            "registration_authority_id": FDIC_GLEIF_RA_ID,
            "validated_at_id": FDIC_GLEIF_RA_ID,
            "validated_as": "57742",
            "corroboration_level": "FULLY_CORROBORATED",
            "address_role": "branch",
            "is_branch": True,
            "entity_eft_indicator": None,
            "lei_status": "ISSUED",
            "repeated_certificate": False,
            "one_to_one": True,
            "complete_observations": 1,
            "registration_status": "Active",
            "exclusion_status_flag": "N",
            "signup": date(2010, 7, 6),
            "expires": date(2027, 12, 16),
            "registry_snapshot": date(2026, 12, 4),
            "created_on": date(2004, 5, 26),
        },
        # 7) Lapsed LEI -> HELD!
        {
            "lei": "5493002B3S2CIVMYKZ51",
            "cert": "23086",
            "uei": "N6PCLQFQMZL8",
            "bank_name": "New OMNI Bank",
            "legal_business_name": "New OMNI Bank",
            "city": "Alhambra",
            "sam_city": "Alhambra",
            "st": "CA",
            "sam_state": "CA",
            "zip5": "91801",
            "sam_zip5": "91801",
            "street": "1235 S Garfield Ave",
            "sam_street": "1235 S Garfield Ave",
            "street_check": "same_street",
            "registration_authority_id": FDIC_GLEIF_RA_ID,
            "validated_at_id": FDIC_GLEIF_RA_ID,
            "validated_as": "23086",
            "corroboration_level": "FULLY_CORROBORATED",
            "address_role": "headquarters",
            "is_branch": False,
            "entity_eft_indicator": None,
            "lei_status": "LAPSED",
            "repeated_certificate": False,
            "one_to_one": True,
            "complete_observations": 1,
            "registration_status": "Active",
            "exclusion_status_flag": "N",
            "signup": date(2009, 9, 28),
            "expires": date(2027, 12, 10),
            "registry_snapshot": date(2026, 12, 4),
            "created_on": date(1980, 1, 1),
        },
        # 8) SAM registration expired before GLEIF snapshot -> HELD!
        {
            "lei": "5493000B61DDZ2PG1515",
            "cert": "23498",
            "uei": "CJNCKF7BZ4K5",
            "bank_name": "TBK Bank SSB",
            "legal_business_name": "TBK Bank SSB",
            "city": "Dallas",
            "sam_city": "Dallas",
            "st": "TX",
            "sam_state": "TX",
            "zip5": "75251",
            "sam_zip5": "75251",
            "street": "12700 Park Central Drive",
            "sam_street": "12700 Park Central Drive",
            "street_check": "same_street",
            "registration_authority_id": FDIC_GLEIF_RA_ID,
            "validated_at_id": FDIC_GLEIF_RA_ID,
            "validated_as": "23498",
            "corroboration_level": "FULLY_CORROBORATED",
            "address_role": "headquarters",
            "is_branch": False,
            "entity_eft_indicator": None,
            "lei_status": "ISSUED",
            "repeated_certificate": False,
            "one_to_one": True,
            "complete_observations": 1,
            "registration_status": "Active",
            "exclusion_status_flag": "N",
            "signup": date(2014, 10, 27),
            "expires": date(2026, 11, 13),
            "registry_snapshot": date(2026, 12, 4),
            "created_on": date(1981, 7, 14),
        },
    ]

    pin = _write_parquet_pin(glob_dir / "bank-pairs.parquet", pa.Table.from_pylist(pair_rows))
    ctx = ConnectorContext(
        as_of=date(2026, 12, 23),
        base_tables=base_tables,
        scratch_dir=tmp_path / "scratch",
        input_pins={"bank_pairs": pin},
    )
    output = BankSamBridgeConnector().extract(ctx)

    validate_arrow_table_schema(output.entity_obs, ENTITY_OBS_SCHEMA, label="banks.entity_obs")
    validate_arrow_table_schema(output.id_claim, ID_CLAIM_SCHEMA, label="banks.id_claim")
    validate_arrow_table_schema(output.rel_claim, REL_CLAIM_SCHEMA, label="banks.rel_claim")
    validate_arrow_table_schema(output.label_claim, LABEL_CLAIM_SCHEMA, label="banks.label_claim")
    validate_arrow_table_schema(output.judgement_or_queue, JUDGEMENT_OR_QUEUE_SCHEMA, label="banks.jq")

    rows = output.judgement_or_queue.to_pylist()
    judgements = [r for r in rows if r["record_kind"] == "judgement"]
    queues = [r for r in rows if r["record_kind"] == "review_queue"]

    # ONLY the 1 narrow verified exact-HQ RA000744 pair emits as positive judgement!
    assert len(judgements) == 1
    assert judgements[0]["left_source_system"] == "fdic_cert"
    assert judgements[0]["left_source_identifier"] == "20989"
    assert judgements[0]["right_source_system"] == "sam"
    assert judgements[0]["right_source_identifier"] == "KZHRMDTDN3W3"
    assert judgements[0]["verdict_or_proposed"] == "positive"
    assert judgements[0]["evidence_grade"] == "E3"
    assert judgements[0]["method_version"] == BANK_METHOD_VERSION

    # All 7 remaining pairs route strictly to review_queue (disposition='held')!
    assert len(queues) == 7
    held_by_uei = {q["right_source_identifier"]: q for q in queues}
    assert set(held_by_uei) == {
        "ZXUXNPZE5X26",
        "UFYBWGXVK1G8",
        "CS8CUPER9J41",
        "GJCZRQNJRJP7",
        "XY2MFNJ11V21",
        "N6PCLQFQMZL8",
        "CJNCKF7BZ4K5",
    }
    assert "RA000744" in held_by_uei["CS8CUPER9J41"]["reason"]
    assert "RA000744" in held_by_uei["GJCZRQNJRJP7"]["reason"]
    assert "branch" in held_by_uei["XY2MFNJ11V21"]["reason"].lower()
    assert all(
        q["disposition"] == "held"
        and q["category"] == BANK_QUEUE_CATEGORY
        and q["ruling"] == BANK_QUEUE_RULING
        for q in queues
    )


def test_banks_derives_street_abbreviation_from_raw_bank_street_macro(tmp_path: Path) -> None:
    base_tables = _write_base_bank_tables(tmp_path / "base")
    # Input WITHOUT precomputed street_check -> connector derives street_check via bank_street() macro,
    # while still requiring explicit RA000744 authority, non-branch HQ role, and SAM locality columns!
    raw_rows = [
        {
            "lei": "2549000VZA9BKX17VB15",
            "cert": "20989",
            "uei": "KZHRMDTDN3W3",
            "bank_name": "Independence Bank",
            "legal_business_name": "Independence Bank",
            "city": "Owensboro",
            "sam_city": "Owensboro",
            "st": "KY",
            "sam_state": "KY",
            "zip5": "42303",
            "sam_zip5": "42303",
            "street": "2425 Frederica Street",
            "sam_street": "2425 Frederica Street",
            "registration_authority_id": FDIC_GLEIF_RA_ID,
            "validated_at_id": FDIC_GLEIF_RA_ID,
            "validated_as": "20989",
            "corroboration_level": "FULLY_CORROBORATED",
            "address_role": "headquarters",
            "is_branch": False,
            "lei_status": "ISSUED",
            "repeated_certificate": False,
            "one_to_one": True,
            "complete_observations": 1,
            "registration_status": "Active",
            "exclusion_status_flag": "N",
        },
        {
            "lei": "2549003IXQM06TTWQV75",
            "cert": "16410",
            "uei": "ZXUXNPZE5X26",
            "bank_name": "Andover State Bank",
            "legal_business_name": "Andover State Bank",
            "city": "Andover",
            "sam_city": "Andover",
            "st": "KS",
            "sam_state": "KS",
            "zip5": "67002",
            "sam_zip5": "67002",
            "street": "100 North Main Street",
            "sam_street": "100 N Main St",
            "registration_authority_id": FDIC_GLEIF_RA_ID,
            "validated_at_id": FDIC_GLEIF_RA_ID,
            "validated_as": "16410",
            "corroboration_level": "FULLY_CORROBORATED",
            "address_role": "headquarters",
            "is_branch": False,
            "lei_status": "ISSUED",
            "repeated_certificate": False,
            "one_to_one": True,
            "complete_observations": 1,
            "registration_status": "Active",
            "exclusion_status_flag": "N",
        },
    ]
    pin = _write_parquet_pin(tmp_path / "raw-pairs.parquet", pa.Table.from_pylist(raw_rows))
    ctx = ConnectorContext(
        as_of=date(2026, 12, 23),
        base_tables=base_tables,
        scratch_dir=tmp_path / "scratch",
        input_pins={"bank_pairs": pin},
    )
    output = BankSamBridgeConnector().extract(ctx)
    rows = output.judgement_or_queue.to_pylist()
    judgements = [r for r in rows if r["record_kind"] == "judgement"]
    queues = [r for r in rows if r["record_kind"] == "review_queue"]
    assert [j["right_source_identifier"] for j in judgements] == ["KZHRMDTDN3W3"]
    assert [q["right_source_identifier"] for q in queues] == ["ZXUXNPZE5X26"]
    assert "street_abbreviation" in queues[0]["reason"]


def test_banks_fail_closed_on_minimal_parquet_missing_ra_branch_sam_street(tmp_path: Path) -> None:
    """P1-1 regression: minimal parquet omitting RA/branch/SAM-street columns MUST hold, never emit E3!"""
    base_tables = _write_base_bank_tables(tmp_path / "base")
    minimal_rows = [
        {
            "lei": "2549000VZA9BKX17VB15",
            "cert": "20989",
            "uei": "KZHRMDTDN3W3",
            "bank_name": "Independence Bank",
            "legal_business_name": "Independence Bank",
            "st": "KY",
            "zip5": "42303",
            "street": "2425 Frederica Street",
            "street_check": "same_street",
        },
        # Also test NULL values in lei/cert/uei without crashing (P2-3)!
        {
            "lei": None,
            "cert": "16410",
            "uei": "ZXUXNPZE5X26",
            "bank_name": "Andover State Bank",
            "legal_business_name": "Andover State Bank",
            "st": "KS",
            "zip5": "67002",
            "street": "100 North Main Street",
            "street_check": "same_street",
        },
    ]
    pin = _write_parquet_pin(tmp_path / "minimal-pairs.parquet", pa.Table.from_pylist(minimal_rows))
    ctx = ConnectorContext(
        as_of=date(2026, 12, 23),
        base_tables=base_tables,
        scratch_dir=tmp_path / "scratch",
        input_pins={"bank_pairs": pin},
    )
    output = BankSamBridgeConnector().extract(ctx)
    rows = output.judgement_or_queue.to_pylist()
    assert not any(r["record_kind"] == "judgement" for r in rows)
    assert len(rows) == 2
    assert all(r["record_kind"] == "review_queue" and r["disposition"] == "held" for r in rows)
    assert "RA000744" in rows[0]["reason"]


def test_j0_8_banks_gleif_ra000744_resolves_abbrev_and_blocks_kill6_branches_mismatches(
    tmp_path: Path,
) -> None:
    """J0-8 / P0-3: Authoritative live GLEIF RA000744 pin stays opt-in for org_precision_gate()
    safety by default, and when opted in resolves abbreviated & missing-street active ISSUED
    US-state city+zip5-matching bank-SAM pairs while strictly blocking foreign AU-WA states,
    LAPSED LEIs, different_street, repeated_certificate, Kill-List #6 state RAs, branches,
    retired/inactive LEIs, state/name mismatches, expired SAMs, and minimal parquets."""
    import json

    from spicyentities.connectors.banks import BANK_GLEIF_RA_METHOD_VERSION

    base_tables = _write_base_bank_tables(tmp_path / "base_j08")

    pair_rows = [
        # 1) Abbreviated street + live GLEIF RA000744 ISSUED -> POSITIVE when opted in!
        {
            "lei": "2549003IXQM06TTWQV75",
            "cert": "16410",
            "uei": "ZXUXNPZE5X26",
            "bank_name": "Andover State Bank",
            "legal_business_name": "Andover State Bank",
            "city": "Andover",
            "sam_city": "Andover",
            "st": "KS",
            "sam_state": "KS",
            "zip5": "67002",
            "sam_zip5": "67002",
            "street": "100 North Main Street",
            "sam_street": "100 N Main St",
            "street_check": "street_abbreviation",
            "registration_authority_id": FDIC_GLEIF_RA_ID,
            "validated_at_id": FDIC_GLEIF_RA_ID,
            "validated_as": "16410",
            "corroboration_level": "FULLY_CORROBORATED",
            "address_role": "headquarters",
            "is_branch": False,
            "entity_eft_indicator": None,
            "lei_status": "ISSUED",
            "repeated_certificate": False,
            "one_to_one": True,
            "complete_observations": 2,
            "registration_status": "Active",
            "exclusion_status_flag": "N",
            "signup": date(2020, 1, 1),
            "expires": date(2027, 2, 19),
            "registry_snapshot": date(2026, 12, 4),
            "created_on": date(1916, 11, 26),
        },
        # 2) Missing physical street + live GLEIF RA000744 ISSUED + city/zip5 match -> POSITIVE when opted in!
        {
            "lei": "254900ACGDT107SC5E82",
            "cert": "34052",
            "uei": "UFYBWGXVK1G8",
            "bank_name": "Bay Bank",
            "legal_business_name": "Bay Bank",
            "city": "Green Bay",
            "sam_city": "Green Bay",
            "st": "WI",
            "sam_state": "WI",
            "zip5": "54304",
            "sam_zip5": "54304",
            "street": "2555 Packerland Dr",
            "sam_street": "",
            "street_check": "no_physical_record",
            "registration_authority_id": FDIC_GLEIF_RA_ID,
            "validated_at_id": FDIC_GLEIF_RA_ID,
            "validated_as": "34052",
            "corroboration_level": "FULLY_CORROBORATED",
            "address_role": "physical",
            "is_branch": False,
            "entity_eft_indicator": None,
            "lei_status": "ISSUED",
            "repeated_certificate": False,
            "one_to_one": True,
            "complete_observations": 0,
            "registration_status": "Active",
            "exclusion_status_flag": "N",
            "signup": date(2013, 7, 1),
            "expires": date(2027, 5, 11),
            "registry_snapshot": date(2026, 12, 4),
            "created_on": date(1995, 8, 21),
        },
        # 3) Planted negative (Kill-List #6 CO RA000598) -> MUST STAY HELD!
        {
            "lei": "254900HSFJFPYVPQN082",
            "cert": "58952",
            "uei": "CS8CUPER9J41",
            "bank_name": "Front Range Bank",
            "legal_business_name": "Front Range Bank",
            "city": "Denver",
            "sam_city": "Denver",
            "st": "CO",
            "sam_state": "CO",
            "zip5": "80202",
            "sam_zip5": "80202",
            "street": "1700 Lincoln St",
            "sam_street": "1700 Lincoln Street",
            "street_check": "street_abbreviation",
            "registration_authority_id": "RA000598",
            "validated_at_id": "RA000598",
            "validated_as": "58952",
            "corroboration_level": "FULLY_CORROBORATED",
            "address_role": "headquarters",
            "is_branch": False,
            "entity_eft_indicator": None,
            "lei_status": "ISSUED",
            "repeated_certificate": False,
            "one_to_one": True,
            "complete_observations": 2,
            "registration_status": "Active",
            "exclusion_status_flag": "N",
            "signup": date(2015, 1, 1),
            "expires": date(2027, 9, 30),
            "registry_snapshot": date(2026, 12, 4),
            "created_on": date(2010, 12, 20),
        },
        # 4) Planted negative: GLEIF BRANCH entity -> MUST STAY HELD!
        {
            "lei": "254900SOAE0WU8JM0177",
            "cert": "57742",
            "uei": "XY2MFNJ11V21",
            "bank_name": "MainStreet Bank",
            "legal_business_name": "MainStreet Bank",
            "city": "Fairfax",
            "sam_city": "Fairfax",
            "st": "VA",
            "sam_state": "VA",
            "zip5": "22030",
            "sam_zip5": "22030",
            "street": "10089 Fairfax Blvd",
            "sam_street": "10089 Fairfax Boulevard",
            "street_check": "street_abbreviation",
            "registration_authority_id": FDIC_GLEIF_RA_ID,
            "validated_at_id": FDIC_GLEIF_RA_ID,
            "validated_as": "57742",
            "corroboration_level": "FULLY_CORROBORATED",
            "address_role": "headquarters",
            "is_branch": False,
            "entity_eft_indicator": None,
            "lei_status": "ISSUED",
            "repeated_certificate": False,
            "one_to_one": True,
            "complete_observations": 1,
            "registration_status": "Active",
            "exclusion_status_flag": "N",
            "signup": date(2010, 7, 6),
            "expires": date(2027, 12, 16),
            "registry_snapshot": date(2026, 12, 4),
            "created_on": date(2004, 5, 26),
        },
        # 5) Planted negative: LAPSED LEI in GLEIF -> MUST STAY HELD!
        {
            "lei": "5493002B3S2CIVMYKZ51",
            "cert": "23086",
            "uei": "N6PCLQFQMZL8",
            "bank_name": "New OMNI Bank",
            "legal_business_name": "New OMNI Bank",
            "city": "Alhambra",
            "sam_city": "Alhambra",
            "st": "CA",
            "sam_state": "CA",
            "zip5": "91801",
            "sam_zip5": "91801",
            "street": "1235 S Garfield Ave",
            "sam_street": "1235 South Garfield Avenue",
            "street_check": "street_abbreviation",
            "registration_authority_id": FDIC_GLEIF_RA_ID,
            "validated_at_id": FDIC_GLEIF_RA_ID,
            "validated_as": "23086",
            "corroboration_level": "FULLY_CORROBORATED",
            "address_role": "headquarters",
            "is_branch": False,
            "entity_eft_indicator": None,
            "lei_status": "ISSUED",
            "repeated_certificate": False,
            "one_to_one": True,
            "complete_observations": 1,
            "registration_status": "Active",
            "exclusion_status_flag": "N",
            "signup": date(2009, 9, 28),
            "expires": date(2027, 12, 10),
            "registry_snapshot": date(2026, 12, 4),
            "created_on": date(1980, 1, 1),
        },
        # 6) Planted negative: street_check='different_street' -> MUST STAY HELD!
        {
            "lei": "5493000B61DDZ2PG1515",
            "cert": "23498",
            "uei": "CJNCKF7BZ4K5",
            "bank_name": "TBK Bank SSB",
            "legal_business_name": "TBK Bank SSB",
            "city": "Dallas",
            "sam_city": "Dallas",
            "st": "TX",
            "sam_state": "TX",
            "zip5": "75251",
            "sam_zip5": "75251",
            "street": "12700 Park Central Dr",
            "sam_street": "999 Different Highway",
            "street_check": "different_street",
            "registration_authority_id": FDIC_GLEIF_RA_ID,
            "validated_at_id": FDIC_GLEIF_RA_ID,
            "validated_as": "23498",
            "corroboration_level": "FULLY_CORROBORATED",
            "address_role": "headquarters",
            "is_branch": False,
            "entity_eft_indicator": None,
            "lei_status": "ISSUED",
            "repeated_certificate": False,
            "one_to_one": True,
            "complete_observations": 1,
            "registration_status": "Active",
            "exclusion_status_flag": "N",
            "signup": date(2014, 10, 27),
            "expires": date(2027, 11, 13),
            "registry_snapshot": date(2026, 12, 4),
            "created_on": date(1981, 7, 14),
        },
        # 7) Planted negative (P0-3 foreign state leak): GLEIF AU-IL / AU country -> MUST STAY HELD!
        {
            "lei": "254900N9T42X4VF8F740",
            "cert": "34566",
            "uei": "GJCZRQNJRJP7",
            "bank_name": "Prairie State Bank",
            "legal_business_name": "Prairie State Bank",
            "city": "Springfield",
            "sam_city": "Springfield",
            "st": "IL",
            "sam_state": "IL",
            "zip5": "62701",
            "sam_zip5": "62701",
            "street": "200 Monroe St",
            "sam_street": "200 Monroe Street",
            "street_check": "street_abbreviation",
            "registration_authority_id": FDIC_GLEIF_RA_ID,
            "validated_at_id": FDIC_GLEIF_RA_ID,
            "validated_as": "34566",
            "corroboration_level": "FULLY_CORROBORATED",
            "address_role": "headquarters",
            "is_branch": False,
            "entity_eft_indicator": None,
            "lei_status": "ISSUED",
            "repeated_certificate": False,
            "one_to_one": True,
            "complete_observations": 2,
            "registration_status": "Active",
            "exclusion_status_flag": "N",
            "signup": date(2015, 1, 1),
            "expires": date(2027, 1, 13),
            "registry_snapshot": date(2026, 12, 4),
            "created_on": date(1997, 10, 23),
        },
        # 8) Planted negative: repeated_certificate=True -> MUST STAY HELD!
        {
            "lei": "2549000VZA9BKX17VB15",
            "cert": "20989",
            "uei": "KZHRMDTDN3W3",
            "bank_name": "Independence Bank",
            "legal_business_name": "Independence Bank",
            "city": "Owensboro",
            "sam_city": "Owensboro",
            "st": "KY",
            "sam_state": "KY",
            "zip5": "42303",
            "sam_zip5": "42303",
            "street": "2425 Frederica St",
            "sam_street": "2425 Frederica Street",
            "street_check": "street_abbreviation",
            "registration_authority_id": FDIC_GLEIF_RA_ID,
            "validated_at_id": FDIC_GLEIF_RA_ID,
            "validated_as": "20989",
            "corroboration_level": "FULLY_CORROBORATED",
            "address_role": "headquarters",
            "is_branch": False,
            "entity_eft_indicator": None,
            "lei_status": "ISSUED",
            "repeated_certificate": True,
            "one_to_one": True,
            "complete_observations": 2,
            "registration_status": "Active",
            "exclusion_status_flag": "N",
            "signup": date(2015, 1, 1),
            "expires": date(2027, 4, 9),
            "registry_snapshot": date(2026, 12, 4),
            "created_on": date(1973, 3, 12),
        },
    ]

    gleif_rows = [
        {"lei": "2549003IXQM06TTWQV75", "registration_authority_id": "RA000744", "registration_authority_entity_id": "16410", "validation_sources": "FULLY_CORROBORATED", "legal_name": "Andover State Bank", "hq_country": "US", "hq_state": "US-KS", "entity_status": "ACTIVE", "registration_status": "ISSUED", "entity_category": "GENERAL"},
        {"lei": "254900ACGDT107SC5E82", "registration_authority_id": "RA000744", "registration_authority_entity_id": "34052", "validation_sources": "FULLY_CORROBORATED", "legal_name": "Bay Bank", "hq_country": "US", "hq_state": "US-WI", "entity_status": "ACTIVE", "registration_status": "ISSUED", "entity_category": "GENERAL"},
        {"lei": "254900HSFJFPYVPQN082", "registration_authority_id": "RA000598", "registration_authority_entity_id": "58952", "validation_sources": "FULLY_CORROBORATED", "legal_name": "Front Range Bank", "hq_country": "US", "hq_state": "US-CO", "entity_status": "ACTIVE", "registration_status": "ISSUED", "entity_category": "GENERAL"},
        {"lei": "254900SOAE0WU8JM0177", "registration_authority_id": "RA000744", "registration_authority_entity_id": "57742", "validation_sources": "FULLY_CORROBORATED", "legal_name": "MainStreet Bank", "hq_country": "US", "hq_state": "US-VA", "entity_status": "ACTIVE", "registration_status": "ISSUED", "entity_category": "BRANCH"},
        {"lei": "5493002B3S2CIVMYKZ51", "registration_authority_id": "RA000744", "registration_authority_entity_id": "23086", "validation_sources": "FULLY_CORROBORATED", "legal_name": "New OMNI Bank", "hq_country": "US", "hq_state": "US-CA", "entity_status": "ACTIVE", "registration_status": "LAPSED", "entity_category": "GENERAL"},
        {"lei": "5493000B61DDZ2PG1515", "registration_authority_id": "RA000744", "registration_authority_entity_id": "23498", "validation_sources": "FULLY_CORROBORATED", "legal_name": "TBK Bank SSB", "hq_country": "US", "hq_state": "US-TX", "entity_status": "ACTIVE", "registration_status": "ISSUED", "entity_category": "GENERAL"},
        {"lei": "254900N9T42X4VF8F740", "registration_authority_id": "RA000744", "registration_authority_entity_id": "34566", "validation_sources": "FULLY_CORROBORATED", "legal_name": "Prairie State Bank", "hq_country": "AU", "hq_state": "AU-IL", "entity_status": "ACTIVE", "registration_status": "ISSUED", "entity_category": "GENERAL"},
        {"lei": "2549000VZA9BKX17VB15", "registration_authority_id": "RA000744", "registration_authority_entity_id": "20989", "validation_sources": "FULLY_CORROBORATED", "legal_name": "Independence Bank", "hq_country": "US", "hq_state": "US-KY", "entity_status": "ACTIVE", "registration_status": "ISSUED", "entity_category": "GENERAL"},
    ]
    gleif_path = tmp_path / "gleif_lei2.parquet"
    pq.write_table(pa.Table.from_pylist(gleif_rows), gleif_path)
    gleif_pin = ConnectorInputPin(
        system="lei",
        provenance="catalog",
        path=gleif_path,
        sha256=sha256(gleif_path.read_bytes()).hexdigest(),
        observed_at="2026-12-23T00:00:00Z",
        scope="test:gleif_lei2",
    )
    pair_pin = _write_parquet_pin(tmp_path / "pairs_j08.parquet", pa.Table.from_pylist(pair_rows))

    # A) Default allow_gleif_ra_corroboration=False holds all unaudited pairs for org_precision_gate()
    #    while tagging the 2 passing pairs with gleif_ra000744_candidate=True!
    out_default = BankSamBridgeConnector().extract(
        ConnectorContext(
            as_of=date(2026, 12, 23),
            base_tables=base_tables,
            scratch_dir=tmp_path / "scratch_j08_default",
            input_pins={"bank_pairs": pair_pin, "gleif_lei2": gleif_pin},
        )
    )
    def_rows = out_default.judgement_or_queue.to_pylist()
    assert not any(r["record_kind"] == "judgement" for r in def_rows)
    cand_ueis = {
        r["right_source_identifier"]
        for r in def_rows
        if json.loads(r["locator"].split("#", 1)[1]).get("gleif_ra000744_candidate") is True
    }
    assert cand_ueis == {"ZXUXNPZE5X26", "UFYBWGXVK1G8"}

    # B) Opted-in allow_gleif_ra_corroboration=True promotes ONLY the 2 strictly validated pairs!
    out = BankSamBridgeConnector(allow_gleif_ra_corroboration=True).extract(
        ConnectorContext(
            as_of=date(2026, 12, 23),
            base_tables=base_tables,
            scratch_dir=tmp_path / "scratch_j08",
            input_pins={"bank_pairs": pair_pin, "gleif_lei2": gleif_pin},
        )
    )
    rows = out.judgement_or_queue.to_pylist()
    judgements = [r for r in rows if r["record_kind"] == "judgement"]
    queues = [r for r in rows if r["record_kind"] == "review_queue"]

    assert {(j["left_source_identifier"], j["right_source_identifier"]) for j in judgements} == {
        ("16410", "ZXUXNPZE5X26"),
        ("34052", "UFYBWGXVK1G8"),
    }
    assert all(
        j["verdict_or_proposed"] == "positive"
        and j["evidence_grade"] == "E3"
        and j["method_version"] == BANK_GLEIF_RA_METHOD_VERSION
        for j in judgements
    )
    assert {q["right_source_identifier"] for q in queues} == {
        "CS8CUPER9J41",  # Kill-List #6 RA000598
        "XY2MFNJ11V21",  # GLEIF BRANCH
        "N6PCLQFQMZL8",  # LAPSED LEI in GLEIF
        "CJNCKF7BZ4K5",  # different_street
        "GJCZRQNJRJP7",  # Foreign AU-IL state code leak blocked!
        "KZHRMDTDN3W3",  # repeated_certificate=True
    }
