"""Unit tests for the historical EINs bridge connector (`connectors/historical_eins.py`)."""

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
from spicyentities.connectors.historical_eins import (
    HISTORICAL_EIN_METHOD_VERSION,
    HISTORICAL_EIN_QUEUE_RULING,
    HistoricalEinsConnector,
    _connect_duckdb,
)


def _pin_parquet(path: Path, table: pa.Table) -> ConnectorInputPin:
    path.parent.mkdir(parents=True, exist_ok=True)
    pq.write_table(table, path)
    return ConnectorInputPin(
        system="ein",
        provenance="derived_pinned",
        path=path,
        sha256=sha256(path.read_bytes()).hexdigest(),
        observed_at="2026-12-23T00:00:00Z",
        scope="Synthetic historical EIN cohort",
    )


def _write_base_tables(root: Path) -> dict[str, Path]:
    root.mkdir(parents=True, exist_ok=True)
    orgs_path = root / "organizations.parquet"
    ids_path = root / "entity-identifiers.parquet"

    pq.write_table(
        pa.table({
            "org_id": [
                "org-empty-ok",
                "org-already-ein",
                "org-existing-owner",
                "org-batch-a",
                "org-batch-b",
                "org-bad-period",
                "org-roster-loc",
                "org-wrong-name",
            ],
            "canonical_name": [
                "National Civic Archive Inc",
                "Already Linked Foundation",
                "Incumbent EIN Holder Org",
                "Shared Batch Alpha",
                "Shared Batch Beta",
                "Undated Historical Org",
                "Roster Only Org",
                "Actual Name Corp",
            ],
            "state": ["DC", "VA", "NY", "CA", "CA", "MA", "TX", "OH"],
            "status": ["active"] * 8,
            "audience": ["publishable"] * 8,
        }),
        orgs_path,
    )

    pq.write_table(
        pa.table({
            "entity_kind": ["organization"] * 10,
            "org_id": [
                "org-empty-ok",
                "org-already-ein",
                "org-already-ein",
                "org-existing-owner",
                "org-existing-owner",
                "org-batch-a",
                "org-batch-b",
                "org-bad-period",
                "org-roster-loc",
                "org-wrong-name",
            ],
            "source_system": [
                "sam",
                "sam",
                "ein",
                "sam",
                "ein",
                "sam",
                "sam",
                "sam",
                "sam",
                "sam",
            ],
            "source_identifier": [
                "EMPTY1111111",
                "ALRDY2222222",
                "521111111",
                "INCUM3333333",
                "137777777",
                "BTCHA4444444",
                "BTCHB5555555",
                "UNDTD6666666",
                "ROSTR7777777",
                "WRNGN8888888",
            ],
            "is_primary": [True, True, False, True, False, True, True, True, True, True],
            "valid_through": pa.array([None] * 10, type=pa.date32()),
        }),
        ids_path,
    )
    return {"linked/organizations": orgs_path, "linked/entity-identifiers": ids_path}


def test_historical_eins_registration_and_duckdb_memory_limit() -> None:
    connector = HistoricalEinsConnector()
    assert isinstance(connector, ConnectorSpec)
    assert validate_connector_registration(connector) == []

    con = _connect_duckdb()
    try:
        threads = con.execute("SELECT current_setting('threads')").fetchone()[0]
        assert int(threads) == 3
    finally:
        con.close()


def test_historical_eins_bounds_crosswalk_empty_and_never_merges(tmp_path: Path) -> None:
    glob_dir = tmp_path / "hist[1]_star*"
    base_tables = _write_base_tables(glob_dir / "base")
    src_sha = "c" * 64

    cohort_tbl = pa.Table.from_pylist(
        [
            # 1) Valid corroborated historical EIN on crosswalk-empty public org with tax-period bounds
            {
                "org_id": "org-empty-ok",
                "ein": "529876543",
                "valid_from": date(2018, 1, 1),
                "valid_through": date(2022, 12, 31),
                "reported_name": "The National Civic Archive Incorporated",
                "reported_state": "DC",
                "evidence_locator": f"irs990:filings@sha256:{src_sha}#filing=2023001",
            },
            # 2) Org already holds an EIN (NOT crosswalk-empty) -> held
            {
                "org_id": "org-already-ein",
                "ein": "528888888",
                "valid_from": date(2019, 1, 1),
                "valid_through": date(2020, 12, 31),
                "reported_name": "Already Linked Foundation",
                "reported_state": "VA",
                "evidence_locator": f"irs990:filings@sha256:{src_sha}#filing=2021002",
            },
            # 3) Shared-EIN hijack: EIN already owned by org-existing-owner -> held!
            {
                "org_id": "org-empty-ok",
                "ein": "137777777",
                "valid_from": date(2019, 1, 1),
                "valid_through": date(2020, 12, 31),
                "reported_name": "National Civic Archive Inc",
                "reported_state": "DC",
                "evidence_locator": f"irs990:filings@sha256:{src_sha}#filing=2021003",
            },
            # 4 & 5) Batch shared-EIN conflict (same EIN claimed by two distinct orgs) -> both held!
            {
                "org_id": "org-batch-a",
                "ein": "941122334",
                "valid_from": date(2019, 1, 1),
                "valid_through": date(2020, 12, 31),
                "reported_name": "Shared Batch Alpha",
                "reported_state": "CA",
                "evidence_locator": f"irs990:filings@sha256:{src_sha}#filing=2021004",
            },
            {
                "org_id": "org-batch-b",
                "ein": "941122334",
                "valid_from": date(2019, 1, 1),
                "valid_through": date(2020, 12, 31),
                "reported_name": "Shared Batch Beta",
                "reported_state": "CA",
                "evidence_locator": f"irs990:filings@sha256:{src_sha}#filing=2021005",
            },
            # 6) Missing valid_through bound -> strictly rejected (must have tax-period bounds!)
            {
                "org_id": "org-bad-period",
                "ein": "041234567",
                "valid_from": date(2019, 1, 1),
                "valid_through": None,
                "reported_name": "Undated Historical Org",
                "reported_state": "MA",
                "evidence_locator": f"irs990:filings@sha256:{src_sha}#filing=2021006",
            },
            # 7) Non-primary bulk IRS EO BMF roster locator -> strictly refused!
            {
                "org_id": "org-roster-loc",
                "ein": "751234567",
                "valid_from": date(2019, 1, 1),
                "valid_through": date(2020, 12, 31),
                "reported_name": "Roster Only Org",
                "reported_state": "TX",
                "evidence_locator": f"spicy-regs:irs_exempt_organizations@sha256:{src_sha}#eo3.csv:10",
            },
            # 8) Uncorroborated name mismatch -> held!
            {
                "org_id": "org-wrong-name",
                "ein": "311234567",
                "valid_from": date(2019, 1, 1),
                "valid_through": date(2020, 12, 31),
                "reported_name": "Completely Unrelated Entity",
                "reported_state": "OH",
                "evidence_locator": f"irs990:filings@sha256:{src_sha}#filing=2021008",
            },
            # 9) Placeholder synthetic EIN 999999902 -> held!
            {
                "org_id": "org-empty-ok",
                "ein": "999999902",
                "valid_from": date(2019, 1, 1),
                "valid_through": date(2020, 12, 31),
                "reported_name": "National Civic Archive Inc",
                "reported_state": "DC",
                "evidence_locator": f"irs990:filings@sha256:{src_sha}#filing=2021009",
            },
        ],
        schema=pa.schema([
            pa.field("org_id", pa.string()),
            pa.field("ein", pa.string()),
            pa.field("valid_from", pa.date32()),
            pa.field("valid_through", pa.date32()),
            pa.field("reported_name", pa.string()),
            pa.field("reported_state", pa.string()),
            pa.field("evidence_locator", pa.string()),
        ]),
    )
    pin = _pin_parquet(glob_dir / "historical_eins.parquet", cohort_tbl)
    ctx = ConnectorContext(
        as_of=date(2026, 12, 23),
        base_tables=base_tables,
        scratch_dir=tmp_path / "scratch",
        input_pins={"historical_eins": pin},
    )
    output = HistoricalEinsConnector().extract(ctx)

    validate_arrow_table_schema(output.entity_obs, ENTITY_OBS_SCHEMA, label="hist.entity_obs")
    validate_arrow_table_schema(output.id_claim, ID_CLAIM_SCHEMA, label="hist.id_claim")
    validate_arrow_table_schema(output.rel_claim, REL_CLAIM_SCHEMA, label="hist.rel_claim")
    validate_arrow_table_schema(output.label_claim, LABEL_CLAIM_SCHEMA, label="hist.label_claim")
    validate_arrow_table_schema(output.judgement_or_queue, JUDGEMENT_OR_QUEUE_SCHEMA, label="hist.jq")

    # Exactly 1 valid bounded historical EIN attached!
    ids = output.id_claim.to_pylist()
    assert len(ids) == 1
    assert ids[0]["anchor_system"] == "sam"
    assert ids[0]["anchor_identifier"] == "EMPTY1111111"
    assert ids[0]["source_system"] == "ein"
    assert ids[0]["source_identifier"] == "529876543"
    assert ids[0]["is_primary"] is False
    assert ids[0]["valid_from"] == date(2018, 1, 1)
    assert ids[0]["valid_through"] == date(2022, 12, 31)
    assert ids[0]["method_version"] == HISTORICAL_EIN_METHOD_VERSION

    # ZERO positive judgements EVER emitted (EIN NEVER merges!).
    jq = output.judgement_or_queue.to_pylist()
    assert all(r["record_kind"] == "review_queue" for r in jq)
    assert len(jq) == 8
    reasons = " | ".join(r["reason"] for r in jq)
    for expected_outcome in (
        "org_not_crosswalk_empty",
        "shared_ein_hijack_blocked",
        "batch_shared_ein_conflict",
        "missing_or_invalid_tax_period",
        "invalid_or_non_primary_locator",
        "uncorroborated_name_mismatch",
        "invalid_or_placeholder_ein",
    ):
        assert expected_outcome in reasons
    assert all(r["disposition"] == "held" and r["ruling"] == HISTORICAL_EIN_QUEUE_RULING for r in jq)


def test_historical_eins_p2_null_ein_routes_cleanly_to_review_queue(tmp_path: Path) -> None:
    """P2-3 regression: NULL EIN coalesces safely without producing NULL review_queue fields."""
    base_tables = _write_base_tables(tmp_path / "base")
    src_sha = "d" * 64
    cohort_tbl = pa.Table.from_pylist(
        [
            {
                "org_id": "org-empty-ok",
                "ein": None,
                "valid_from": date(2019, 1, 1),
                "valid_through": date(2020, 12, 31),
                "reported_name": "National Civic Archive Inc",
                "reported_state": "DC",
                "evidence_locator": f"irs990:filings@sha256:{src_sha}#filing=2021099",
            }
        ],
        schema=pa.schema([
            pa.field("org_id", pa.string()),
            pa.field("ein", pa.string()),
            pa.field("valid_from", pa.date32()),
            pa.field("valid_through", pa.date32()),
            pa.field("reported_name", pa.string()),
            pa.field("reported_state", pa.string()),
            pa.field("evidence_locator", pa.string()),
        ]),
    )
    pin = _pin_parquet(tmp_path / "null_ein.parquet", cohort_tbl)
    out = HistoricalEinsConnector().extract(
        ConnectorContext(
            as_of=date(2026, 12, 23),
            base_tables=base_tables,
            scratch_dir=tmp_path / "scratch",
            input_pins={"historical_eins": pin},
        )
    )
    assert out.id_claim.num_rows == 0
    jq = out.judgement_or_queue.to_pylist()
    assert len(jq) == 1
    assert jq[0]["record_kind"] == "review_queue"
    assert "invalid_or_placeholder_ein" in jq[0]["reason"]
    assert jq[0]["rationale_or_detail"] is not None
    assert jq[0]["locator"] is not None
