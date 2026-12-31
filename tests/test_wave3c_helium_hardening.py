"""Adversarial regression tests for Wave 3C Helium XHigh audit hardening.

Covers every BLOCKER and WARNING fixed across:
- ``spicyentities.connectors.enforcement_tracker`` (BLOCKER 3 SQLite scratch +
  streaming Arrow RecordBatches + Parquet streaming, BLOCKER 4 metadata/ID PII
  scrubbing, WARNING 7 sentinel date rejection, WARNING 8 all-zero CIK sentinel,
  WARNING 11 csv.field_size_limit)
- ``spicyentities.connectors.cc_by_nc_sources`` (BLOCKER 6 filtered
  ``existing_leis``/``existing_rssds`` + zero dangling ``id_claim``/``label_claim``
  under ``allow_tier2_mint=False`` passing Stage 1-4 ``run_connectors()``,
  WARNING 7 sentinel date rejection, WARNING 11 csv.field_size_limit, Parquet
  streaming)
- ``spicyentities.connectors.state_lobbying_40`` (BLOCKER 3 Parquet streaming,
  WARNING 7 sentinel date rejection, WARNING 11 csv.field_size_limit)
- ``spicyentities.connectors.il_ia_la_ri_charters`` (BLOCKER 3 Parquet
  streaming, WARNING 7 sentinel date rejection across IA/LA/RI, WARNING 11
  csv.field_size_limit)
"""

from __future__ import annotations

import csv
import gzip
import hashlib
import json
import sqlite3
import zipfile
from datetime import date
from pathlib import Path

import openpyxl
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from spicyentities import connector_engine
from spicyentities.base_snapshot import freeze_base_snapshot, load_base_snapshot
from spicyentities.build import build_seed_release, write_catalog_declarations
from spicyentities.connector_engine import (
    EngineOptions,
    StatutoryWallViolationError,
    run_connectors,
)
from spicyentities.connector_spec import (
    ConnectorContext,
    ConnectorInputPin,
    validate_connector_registration,
)
from spicyentities.connectors import enforcement_tracker as enf_mod
from spicyentities.connectors.cc_by_nc_sources import (
    CcByNcPublicConnector,
    _probe_base_lookup,
)
from spicyentities.connectors._enforcement_dates import parse_enforcement_date
from spicyentities.connectors.enforcement_tracker import (
    _ENF_REL_STAGE_DB_NAME,
    EnforcementTrackerConnector,
    _aggregate_staged_enf_rels,
    _date_to_days,
)
from spicyentities.connectors.il_ia_la_ri_charters import (
    RING2_REGIONAL_CHARTERS_REF_FILENAME,
    RegionalStateChartersConnector,
)
from spicyentities.connectors.state_lobbying_40 import StateLobbying40Connector
from spicyentities.connectors.state_lobbying_and_travel import (
    STATE_LEGISLATURE_OFFICIAL_NAMES,
    resolve_state_legislature_endpoint,
)
from spicyentities.fixtures import write_fixture_ledger
from tests.test_connector_gleif_rr import _OfflineDdkBackend

AS_OF = date(2026, 12, 25)


def _pin(
    path: Path,
    *,
    system: str = "federal_agencies",
    scope: str = "test:helium-hardening",
) -> ConnectorInputPin:
    return ConnectorInputPin(
        system=system,
        provenance="retained",
        path=path,
        sha256=hashlib.sha256(path.read_bytes()).hexdigest(),
        observed_at="2026-12-25T00:00:00Z",
        scope=scope,
    )


def _write_csv(
    path: Path,
    headers: list[str],
    rows: list[list[str]],
    *,
    delimiter: str = ",",
    gz: bool = False,
) -> Path:
    opener = gzip.open if gz else open
    with opener(path, "wt", encoding="utf-8", newline="") as fh:
        writer = csv.writer(fh, delimiter=delimiter)
        writer.writerow(headers)
        writer.writerows(rows)
    return path


# ---------------------------------------------------------------------------
# 1. BLOCKER 4: Dirty PII in enforcement_tracker IDs & metadata cleanly scrubbed
# ---------------------------------------------------------------------------


def test_enforcement_tracker_scrubs_pii_in_ids_without_crashing(tmp_path: Path) -> None:
    conn = EnforcementTrackerConnector()

    # CMS fine_id="a@b.com" + dirty fine_amount phone number
    cms_csv = _write_csv(
        tmp_path / "cms_dirty_ids.csv",
        [
            "CMS Certification Number (CCN)",
            "Provider Name",
            "Penalty Date",
            "Penalty Type",
            "Fine ID",
            "Fine Amount",
        ],
        [
            ["015019", "MERRY WOOD LODGE", "2024-09-01", "Fine", "a@b.com", "5000 (202) 555-0199"],
            ["015020", "OAK GROVE HEALTH LLC", "2024-09-02", "Fine", "FINE-42 leak@cms.test", "12500"],
        ],
    )

    # EPA ECHO case_number="123-45-6789" (exact SSN!) and mixed case_number
    epa_zip = tmp_path / "epa_dirty_cases.zip"
    with zipfile.ZipFile(epa_zip, "w") as zf:
        zf.writestr(
            "CASE_FACILITIES.csv",
            "ACTIVITY_ID,CASE_NUMBER,REGISTRY_ID,FACILITY_NAME,FISCAL_YEAR\n"
            "1001,123-45-6789,110000318193,SWEPCO TUBE CORPORATION,2024\n"
            "1002,EPA-09 987-65-4321,110000318194,HEARTLAND CHEMICAL CORP,2024\n",
        )

    # Trade.gov CSL _id containing email & SSN
    csl_csv = _write_csv(
        tmp_path / "csl_dirty_ids.csv",
        ["_id", "source", "entity_number", "type", "programs", "name", "start_date"],
        [
            [
                "csl_user@example.com",
                "Specially Designated Nationals (SDN) - Treasury Department",
                "csl_user@example.com",
                "Entity",
                "SDGT",
                "SHADOW MARITIME HOLDINGS LTD",
                "2024-02-01",
            ],
            [
                "123-45-6789",
                "Entity List (EL) - Bureau of Industry and Security",
                "123-45-6789",
                "Entity",
                "BIS",
                "PACIFIC MICROELECTRONICS CORP",
                "2024-03-01",
            ],
        ],
    )

    # FEC legal docket JSONL with phone/email in doc_id & docket type
    fec_jsonl = tmp_path / "fec_dirty.jsonl"
    fec_jsonl.write_text(
        json.dumps(
            {
                "doc_id": "555-234-5678",
                "committee_id": "C00763649",
                "name": "CITIZENS PROSPERITY COMMITTEE",
                "type": "admin_fines a@b.com",
                "final_determination_date": "2025-05-09",
            }
        )
        + "\n",
        encoding="utf-8",
    )

    # HHS OIG LEIE with email inside EXCLTYPE
    oig_csv = _write_csv(
        tmp_path / "oig_dirty.csv",
        ["LASTNAME", "FIRSTNAME", "MIDNAME", "BUSNAME", "NPI", "DOB", "EXCLTYPE", "EXCLDATE"],
        [["", "", "", "BEACON PHARMACY INC", "1972902351", "", "1128b8 leak@oig.test", "20240501"]],
    )

    pins = {
        "cms_nhp": _pin(cms_csv, system="cms_ccn"),
        "epa_echo": _pin(epa_zip, system="epa_frs"),
        "trade_gov_csl": _pin(csl_csv),
        "fec_enforcement:af": _pin(fec_jsonl),
        "oig_leie": _pin(oig_csv, system="npi"),
    }

    out = conn.extract(
        ConnectorContext(
            as_of=AS_OF,
            base_tables={},
            scratch_dir=tmp_path / "scratch_pii",
            input_pins=pins,
        )
    )
    connector_engine._validate_connector_output_duckdb(
        conn,
        out,
        allowed_source_shas=frozenset(p.sha256 for p in out.source_pins),
        allow_tier2_mint=True,
    )

    rels = out.rel_claim.to_pylist()
    assert len(rels) == 8
    blob = json.dumps(rels, default=str)
    for leaked in (
        "a@b.com",
        "leak@cms.test",
        "555-0199",
        "123-45-6789",
        "987-65-4321",
        "csl_user@example.com",
        "555-234-5678",
        "leak@oig.test",
    ):
        assert leaked not in blob, f"Unscrubbed PII leaked into output: {leaked}"

    # Verify non-PII prefixes were preserved cleanly
    by_obj = {r["object_identifier"]: r for r in rels}
    assert "FINE-42" in by_obj["015020"]["evidence_locator"]
    assert "EPA-09" in by_obj["110000318194"]["evidence_locator"]


# ---------------------------------------------------------------------------
# 2. WARNING 8 + WARNING 7 (enforcement_tracker): All-zero CIK & 9999 dates
# ---------------------------------------------------------------------------


def test_enforcement_two_digit_years_respect_the_capture_day():
    for raw, expected in (
        ("15-Oct-68", date(1968, 10, 15)), ("01/02/68", date(1968, 1, 2)),
        ("02/29/68", date(1968, 2, 29)), ("2-Feb-01", date(2001, 2, 2)),
        ("12/25/26", AS_OF), ("12/26/26", date(1926, 12, 26)),
    ):
        assert parse_enforcement_date(raw, max_date=AS_OF) == expected
    assert parse_enforcement_date("02/29/00", max_date=date(1999, 1, 1)) is None
    assert parse_enforcement_date("01/02/34", min_year=1950, max_date=AS_OF) is None
    for raw in ("2026-12-26", "15-Oct-2068", "01/02/2068", "20680102"):
        assert parse_enforcement_date(raw, max_date=AS_OF) is None


def test_enforcement_tracker_rejects_zero_cik_and_9999_sentinel_dates(tmp_path: Path) -> None:
    conn = EnforcementTrackerConnector()

    for sentinel in ("9999-12-31", "99991231", "12/31/9999", "2101-01-01", "Dec 31, 9999"):
        assert parse_enforcement_date(sentinel, max_date=AS_OF) is None
    assert parse_enforcement_date("2100-12-31", max_date=AS_OF) is None

    sec_csv = _write_csv(
        tmp_path / "sec_zero_cik_and_dates.csv",
        ["date", "company_name", "cik"],
        [
            ["9999-12-31", "ZERO CIK ALPHA CORP", "0"],
            ["99991231", "ZERO CIK BETA LLC", "0000000000"],
            ["2024-06-10", "PATHOLOGICAL DIGITS EPSILON CORP", "9" * 5000],
            ["12/31/9999", "VALID CIK GAMMA INC", "320193"],
            ["2024-06-15", "VALID CIK DELTA INC", "0000789019"],
        ],
    )
    out = conn.extract(
        ConnectorContext(
            as_of=AS_OF,
            base_tables={},
            scratch_dir=tmp_path / "scratch_cik",
            input_pins={"sec_enforcement": _pin(sec_csv)},
        )
    )
    connector_engine._validate_connector_output_duckdb(
        conn,
        out,
        allowed_source_shas=frozenset(p.sha256 for p in out.source_pins),
        allow_tier2_mint=True,
    )

    rels = out.rel_claim.to_pylist()
    assert len(rels) == 5

    # All-zero CIK & pathological 5,000-digit CIK must NEVER emit invalid ("sec", ...) anchors
    obj_pairs = {(r["object_system"], r["object_identifier"]) for r in rels}
    assert ("sec", "0000000000") not in obj_pairs
    assert ("sec", "0000320193") in obj_pairs
    assert ("sec", "0000789019") in obj_pairs

    mention_rows = [r for r in rels if r["object_system"] == "org_mention"]
    assert {r["object_mention_text"] for r in mention_rows} == {
        "ZERO CIK ALPHA CORP",
        "ZERO CIK BETA LLC",
        "PATHOLOGICAL DIGITS EPSILON CORP",
    }

    # No 9999-12-31 sentinel dates leaked anywhere; all 3 sentinel rows are listings
    for r in rels:
        assert r["valid_from"] <= AS_OF
        if r["object_identifier"] == "0000789019":
            assert r["valid_from"] == date(2024, 6, 15)
            assert r["validity_basis"] == "stated"
        elif r["object_mention_text"] == "PATHOLOGICAL DIGITS EPSILON CORP":
            assert r["valid_from"] == date(2024, 6, 10)
            assert r["validity_basis"] == "stated"
        else:
            assert r["valid_from"] == AS_OF
            assert r["validity_basis"] == "snapshot"


# ---------------------------------------------------------------------------
# 3. BLOCKER 3: SQLite scratch symlink refusal, cleanup & streaming parity
# ---------------------------------------------------------------------------


def test_enforcement_tracker_sqlite_symlink_refusal_cleanup_and_streaming_parity(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    conn = EnforcementTrackerConnector()

    # Parquet input with duplicate same-date observations + out-of-order dates across agencies
    epa_pq = tmp_path / "epa_stream.parquet"
    pq.write_table(
        pa.table(
            {
                "case_number": ["C-1", "C-2", "C-3", "C-4", "C-5"],
                "registry_id": [
                    "110000318193",
                    "110000318193",
                    "110000318193",
                    "110000318193",
                    "110000318199",
                ],
                "facility_name": [
                    "SWEPCO TUBE CORPORATION",
                    "SWEPCO TUBE CORPORATION",
                    "SWEPCO TUBE CORPORATION",
                    "SWEPCO TUBE CORPORATION",
                    "DELTA REFINING LLC",
                ],
                "settlement_entered_date": [
                    "2025-02-01",
                    "2024-05-01",
                    "2024-05-01",
                    "2024-05-01",
                    "2023-03-15",
                ],
            }
        ),
        epa_pq,
    )
    epa_pin = _pin(epa_pq, system="epa_frs")

    # 3a. Symlink planted at scratch SQLite DB path -> HARD-REFUSED fail-closed!
    sym_scratch = tmp_path / "scratch_sym_db"
    sym_scratch.mkdir()
    decoy_target = tmp_path / "do_not_touch.sqlite"
    decoy_target.write_bytes(b"SENTINEL_BYTES")
    (sym_scratch / _ENF_REL_STAGE_DB_NAME).symlink_to(decoy_target)
    with pytest.raises(ValueError, match="symlink"):
        conn.extract(
            ConnectorContext(
                as_of=AS_OF,
                base_tables={},
                scratch_dir=sym_scratch,
                input_pins={"epa_echo": epa_pin},
            )
        )
    assert decoy_target.read_bytes() == b"SENTINEL_BYTES"

    # 3b. Symlinked scratch directory & symlinked ancestor directory -> HARD-REFUSED fail-closed!
    real_scratch = tmp_path / "real_scratch"
    real_scratch.mkdir()
    sym_dir = tmp_path / "sym_scratch_dir"
    sym_dir.symlink_to(real_scratch)
    for bad_scratch in (sym_dir, sym_dir / "nested_child"):
        with pytest.raises(ValueError, match="symlink"):
            conn.extract(
                ConnectorContext(
                    as_of=AS_OF,
                    base_tables={},
                    scratch_dir=bad_scratch,
                    input_pins={"epa_echo": epa_pin},
                )
            )

    # 3c. Force tiny SQLite & Arrow batch sizes to exercise multi-batch streaming & verify parity + cleanup!
    monkeypatch.setattr(enf_mod, "_SQLITE_BATCH_SIZE", 2)
    monkeypatch.setattr(enf_mod, "_ARROW_BATCH_SIZE", 2)
    monkeypatch.setattr(enf_mod, "_PARQUET_STREAM_BATCH_ROWS", 2)

    clean_scratch = tmp_path / "scratch_clean"
    out = conn.extract(
        ConnectorContext(
            as_of=AS_OF,
            base_tables={},
            scratch_dir=clean_scratch,
            input_pins={"epa_echo": epa_pin},
        )
    )
    # Zero leftover SQLite scratch DB after extraction!
    assert not (clean_scratch / _ENF_REL_STAGE_DB_NAME).exists()
    assert list(clean_scratch.iterdir()) == []

    rels = out.rel_claim.to_pylist()
    assert len(rels) == 3
    # Deterministic ORDER BY (subject_system, subject_identifier, object_system, object_identifier, valid_from)
    keys = [(r["object_identifier"], r["valid_from"]) for r in rels]
    assert keys == [
        ("110000318193", date(2024, 5, 1)),
        ("110000318193", date(2025, 2, 1)),
        ("110000318199", date(2023, 3, 15)),
    ]
    assert rels[0]["observation_count"] == 3
    assert rels[0]["valid_through"] is None
    assert rels[0]["first_observed_on"] == date(2024, 5, 1)
    assert rels[0]["last_observed_on"] == date(2024, 5, 1)
    assert rels[1]["observation_count"] == 1
    assert rels[2]["observation_count"] == 1

    # 3d. Direct SQLite aggregator parity test: exact observation_count, MIN(valid_from),
    #     MIN(first_observed_on), MAX(last_observed_on), AND open-ended NULL-preserving valid_through!
    agg_db = tmp_path / "direct_agg.sqlite"
    con = sqlite3.connect(str(agg_db))
    try:
        con.execute(
            """
            CREATE TABLE rel_stage (
                seq INTEGER PRIMARY KEY,
                subject_system TEXT NOT NULL,
                subject_identifier TEXT NOT NULL,
                object_system TEXT NOT NULL,
                object_identifier TEXT NOT NULL,
                object_mention_text TEXT,
                valid_from INTEGER NOT NULL,
                valid_through INTEGER,
                validity_basis TEXT NOT NULL,
                first_observed_on INTEGER,
                last_observed_on INTEGER,
                role_detail TEXT,
                evidence_locator TEXT NOT NULL,
                assertion_basis TEXT NOT NULL,
                source_sha256 TEXT NOT NULL
            )
            """
        )
        sha = "a" * 64
        loc_base = f"agency-enforcement:agency_enforcement_actions@sha256:{sha}#r"
        con.executemany(
            "INSERT INTO rel_stage VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
            [
                # Group 1 (open-ended NULL preserved even when sibling rows have non-NULL valid_through!)
                (
                    1, "federal_agencies", "environmental-protection-agency", "epa_frs", "110000000001",
                    None, _date_to_days(date(2024, 1, 10)), _date_to_days(date(2024, 12, 31)),
                    "stated", _date_to_days(date(2024, 1, 10)), _date_to_days(date(2024, 6, 1)),
                    "source=epa_echo;action=a", f"{loc_base}1", "publisher_stated", sha,
                ),
                (
                    2, "federal_agencies", "environmental-protection-agency", "epa_frs", "110000000001",
                    None, _date_to_days(date(2024, 1, 10)), None,
                    "stated", _date_to_days(date(2024, 1, 5)), _date_to_days(date(2025, 3, 15)),
                    "source=epa_echo;action=b", f"{loc_base}2", "publisher_stated", sha,
                ),
                (
                    3, "federal_agencies", "environmental-protection-agency", "epa_frs", "110000000001",
                    None, _date_to_days(date(2024, 1, 10)), _date_to_days(date(2025, 1, 1)),
                    "stated", _date_to_days(date(2024, 2, 1)), _date_to_days(date(2025, 1, 1)),
                    "source=epa_echo;action=c", f"{loc_base}3", "publisher_stated", sha,
                ),
                # Group 2 (all rows closed -> MAX(valid_through) preserved!)
                (
                    4, "federal_agencies", "environmental-protection-agency", "epa_frs", "110000000002",
                    None, _date_to_days(date(2023, 5, 1)), _date_to_days(date(2023, 10, 1)),
                    "stated", _date_to_days(date(2023, 5, 1)), _date_to_days(date(2023, 10, 1)),
                    "source=epa_echo;action=d", f"{loc_base}4", "publisher_stated", sha,
                ),
                (
                    5, "federal_agencies", "environmental-protection-agency", "epa_frs", "110000000002",
                    None, _date_to_days(date(2023, 5, 1)), _date_to_days(date(2024, 11, 15)),
                    "stated", _date_to_days(date(2023, 4, 20)), _date_to_days(date(2024, 11, 15)),
                    "source=epa_echo;action=e", f"{loc_base}5", "publisher_stated", sha,
                ),
            ],
        )
        con.commit()
        agg_tbl = _aggregate_staged_enf_rels(con, connector_name="enforcement_tracker")
    finally:
        con.close()
        agg_db.unlink(missing_ok=True)

    agg_rows = agg_tbl.to_pylist()
    assert len(agg_rows) == 2
    g1, g2 = agg_rows[0], agg_rows[1]
    assert g1["object_identifier"] == "110000000001"
    assert g1["observation_count"] == 3
    assert g1["valid_from"] == date(2024, 1, 10)
    assert g1["valid_through"] is None  # Open-ended NULL preserved!
    assert g1["first_observed_on"] == date(2024, 1, 5)
    assert g1["last_observed_on"] == date(2025, 3, 15)
    assert g1["evidence_locator"] == f"{loc_base}1"

    assert g2["object_identifier"] == "110000000002"
    assert g2["observation_count"] == 2
    assert g2["valid_from"] == date(2023, 5, 1)
    assert g2["valid_through"] == date(2024, 11, 15)
    assert g2["first_observed_on"] == date(2023, 4, 20)
    assert g2["last_observed_on"] == date(2024, 11, 15)

    # 3e. Fail-closed PII guard inside streaming RecordBatch builder still raises StatutoryWallViolationError!
    pii_db = tmp_path / "pii_guard.sqlite"
    con_pii = sqlite3.connect(str(pii_db))
    try:
        con_pii.execute(
            """
            CREATE TABLE rel_stage (
                seq INTEGER PRIMARY KEY,
                subject_system TEXT NOT NULL,
                subject_identifier TEXT NOT NULL,
                object_system TEXT NOT NULL,
                object_identifier TEXT NOT NULL,
                object_mention_text TEXT,
                valid_from INTEGER NOT NULL,
                valid_through INTEGER,
                validity_basis TEXT NOT NULL,
                first_observed_on INTEGER,
                last_observed_on INTEGER,
                role_detail TEXT,
                evidence_locator TEXT NOT NULL,
                assertion_basis TEXT NOT NULL,
                source_sha256 TEXT NOT NULL
            )
            """
        )
        con_pii.execute(
            "INSERT INTO rel_stage VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
            (
                1, "federal_agencies", "environmental-protection-agency", "epa_frs", "110000000001",
                None, _date_to_days(date(2024, 1, 10)), None, "stated",
                _date_to_days(date(2024, 1, 10)), _date_to_days(date(2024, 1, 10)),
                "source=epa_echo", "agency-enforcement:agency_enforcement_actions@sha256:" + "a" * 64 + "#leak@evil.org",
                "publisher_stated", "a" * 64,
            ),
        )
        con_pii.commit()
        with pytest.raises(StatutoryWallViolationError):
            _aggregate_staged_enf_rels(con_pii, connector_name="enforcement_tracker")
    finally:
        con_pii.close()
        pii_db.unlink(missing_ok=True)


def test_multi_row_group_parquet_streaming_is_byte_deterministic(tmp_path: Path) -> None:
    """BLOCKER 1 regression: multi-row-group Parquet streaming preserves row order deterministically."""
    n_rows = 20_000
    multi_rg_pq = tmp_path / "epa_multi_rg.parquet"
    pq.write_table(
        pa.table(
            {
                "case_number": [f"CASE-{i:06d}" for i in range(n_rows)],
                "registry_id": ["110000318193"] * n_rows,
                "facility_name": ["SWEPCO TUBE CORPORATION"] * n_rows,
                "settlement_entered_date": ["2024-05-01"] * n_rows,
            }
        ),
        multi_rg_pq,
        row_group_size=1_000,
    )
    pin = _pin(multi_rg_pq, system="epa_frs")
    conn = EnforcementTrackerConnector()

    observed_locators: list[str] = []
    for run_idx in range(6):
        out = conn.extract(
            ConnectorContext(
                as_of=AS_OF,
                base_tables={},
                scratch_dir=tmp_path / f"scratch_det_{run_idx}",
                input_pins={"epa_echo": pin},
            )
        )
        rows = out.rel_claim.to_pylist()
        assert len(rows) == 1
        assert rows[0]["observation_count"] == n_rows
        loc = rows[0]["evidence_locator"]
        assert '"case_number":"CASE-000000"' in loc
        assert '"row":"parquet:row=1"' in loc
        observed_locators.append(loc)

    assert len(set(observed_locators)) == 1


# ---------------------------------------------------------------------------
# 4. BLOCKER 6: cc_by_nc_sources filtered existing_leis & allow_tier2_mint=False
# ---------------------------------------------------------------------------


def test_cc_by_nc_existing_leis_filters_retired_internal_and_redirects(tmp_path: Path) -> None:
    base_dir = tmp_path / "base_leis"
    base_dir.mkdir()
    orgs_p = base_dir / "organizations.parquet"
    ids_p = base_dir / "entity-identifiers.parquet"
    redir_p = base_dir / "entity-redirects.parquet"

    lei_active_pub = "549300ACTIVEPUB00001"
    lei_inactive_pub = "549300INACTVPUB00002"
    lei_retired_pub = "549300RETIREDPB00003"
    lei_merged_pub = "549300MERGEDPUB00004"
    lei_active_int = "549300ACTIVEINT00005"
    lei_redir_to_active = "549300REDIRACTV00006"
    lei_redir_to_retired = "549300REDIRRETR00007"
    lei_id_internal_only = "549300IDINTERNL00008"
    lei_unanchored = "549300UNANCHORD00009"
    rssd_active_pub = "555111"
    rssd_redir_to_active = "555222"
    rssd_retired_pub = "555333"
    rssd_active_int = "555444"

    pq.write_table(
        pa.table(
            {
                "org_id": [
                    "org:1000000000000001",
                    "org:1000000000000002",
                    "org:1000000000000003",
                    "org:1000000000000004",
                    "org:1000000000000005",
                    "org:1000000000000008",
                ],
                "canonical_name": [
                    "Active Pub Corp",
                    "Inactive Pub Corp",
                    "Old Harbor Trading Corp",
                    "Merged Pub Corp",
                    "Internal Only Corp",
                    "Active With Internal LEI Corp",
                ],
                "status": ["active", "inactive", "retired", "merged", "active", "active"],
                "audience": [
                    "publishable",
                    "publishable",
                    "publishable",
                    "publishable",
                    "internal_evidence_only",
                    "publishable",
                ],
            }
        ),
        orgs_p,
    )
    pq.write_table(
        pa.table(
            {
                "entity_kind": ["organization"] * 12,
                "org_id": [
                    "org:1000000000000001",
                    "org:1000000000000002",
                    "org:1000000000000003",
                    "org:1000000000000004",
                    "org:1000000000000005",
                    "org:old_to_active0000",
                    "org:old_to_retired000",
                    "org:1000000000000008",
                    "org:1000000000000001",
                    "org:old_to_active0000",
                    "org:1000000000000003",
                    "org:1000000000000005",
                ],
                "source_system": ["lei"] * 8 + ["fed_rssd"] * 4,
                "source_identifier": [
                    lei_active_pub,
                    lei_inactive_pub,
                    lei_retired_pub,
                    lei_merged_pub,
                    lei_active_int,
                    lei_redir_to_active,
                    lei_redir_to_retired,
                    lei_id_internal_only,
                    rssd_active_pub,
                    rssd_redir_to_active,
                    rssd_retired_pub,
                    rssd_active_int,
                ],
                "is_primary": [True] * 8 + [False] * 4,
                "valid_from": pa.array([date(2020, 1, 1)] * 12, type=pa.date32()),
                "valid_through": pa.array([None] * 12, type=pa.date32()),
                "audience": [
                    "publishable",
                    "publishable",
                    "publishable",
                    "publishable",
                    "publishable",
                    "publishable",
                    "publishable",
                    "internal_evidence_only",
                    "publishable",
                    "publishable",
                    "publishable",
                    "publishable",
                ],
            }
        ),
        ids_p,
    )
    pq.write_table(
        pa.table(
            {
                "superseded_id": ["org:old_to_active0000", "org:old_to_retired000"],
                "current_id": ["org:1000000000000001", "org:1000000000000003"],
            }
        ),
        redir_p,
    )
    base_tables = {
        "linked/organizations": orgs_p,
        "linked/entity-identifiers": ids_p,
        "linked/entity-redirects": redir_p,
    }

    _, _, existing_leis, existing_rssds = _probe_base_lookup(base_tables)
    assert existing_leis == {lei_active_pub, lei_inactive_pub, lei_redir_to_active}
    assert lei_retired_pub not in existing_leis
    assert lei_merged_pub not in existing_leis
    assert lei_active_int not in existing_leis
    assert lei_redir_to_retired not in existing_leis
    assert lei_id_internal_only not in existing_leis
    assert existing_rssds == {rssd_active_pub, rssd_redir_to_active}
    assert rssd_retired_pub not in existing_rssds
    assert rssd_active_int not in existing_rssds

    # Now run CcByNcPublicConnector with allow_tier2_mint=False across OpenSanctions + Philly Fed HMDA!
    os_gz = tmp_path / "os_nomint.csv.gz"
    _write_csv(
        os_gz,
        ["id", "schema", "name", "birth_date", "addresses", "identifiers", "sanctions", "program_ids", "first_seen"],
        [
            # Anchored active publishable LEI -> keeps lei id_claim & lei rel_claim!
            ["OS-1", "Company", "Active Pub Corp", "", "", f"{lei_active_pub};gb/11111111", "OFAC SDN", "US-OFAC", "2024-01-01"],
            # Retired base LEI -> excluded from existing_leis -> 0 id_claim, rel_claim falls back to org_mention!
            ["OS-2", "Company", "Old Harbor Trading Corp", "", "", f"{lei_retired_pub};gb/22222222", "OFAC SDN", "US-OFAC", "2024-01-01"],
            # Internal-only base LEI -> excluded from existing_leis -> 0 id_claim, rel_claim falls back to org_mention!
            ["OS-3", "Company", "Internal Only Corp", "", "", f"{lei_active_int};gb/33333333", "OFAC SDN", "US-OFAC", "2024-01-01"],
            # Completely unanchored LEI -> 0 entity_obs, 0 id_claim, rel_claim falls back to org_mention!
            ["OS-4", "Company", "Unanchored Shadow Holdings Ltd", "", "", f"{lei_unanchored};gb/44444444", "OFAC SDN", "US-OFAC", "2024-01-01"],
        ],
        gz=True,
    )

    hmda_xlsx = tmp_path / "hmda_nomint.xlsx"
    wb = openpyxl.Workbook()
    ws = wb.active
    ws.append(["YEAR", "LEI", "TAXID", "NAMET", "RSSD", "NAMER"])
    ws.append([2025, lei_active_pub, "36-4040565", "ACTIVE PUB BANK CORP", 123456, "ACTIVE PUB BK"])
    ws.append([2025, lei_retired_pub, "36-4040566", "OLD HARBOR BANK CORP", 123457, "OLD HARBOR BK"])
    ws.append([2025, lei_unanchored, "36-4040567", "UNANCHORED LENDER CORP", 123458, "UNANCHORED BK"])
    ws.append([2025, "", "36-4040568", "UNANCHORED RSSD BANK CORP", 999888, "UNANCHORED RSSD"])
    # Positive active & redirected base fed_rssd rows (no LEI) -> admitted cleanly under allow_tier2_mint=False!
    ws.append([2025, "", "36-4040569", "ACTIVE RSSD COMMUNITY BANK CORP", int(rssd_active_pub), "ACTIVE RSSD BK"])
    ws.append([2025, "", "36-4040570", "REDIRECTED RSSD SAVINGS CORP", int(rssd_redir_to_active), "REDIR RSSD BK"])
    # Retired base fed_rssd (no LEI) -> excluded under allow_tier2_mint=False!
    ws.append([2025, "", "36-4040571", "RETIRED RSSD TRUST CORP", int(rssd_retired_pub), "RETIRED RSSD BK"])
    wb.save(hmda_xlsx)
    wb.close()

    conn = CcByNcPublicConnector()
    assert validate_connector_registration(conn, allow_tier2_mint=False) == []
    out = conn.extract(
        ConnectorContext(
            as_of=AS_OF,
            base_tables=base_tables,
            scratch_dir=tmp_path / "scratch_nomint",
            allow_tier2_mint=False,
            input_pins={
                "opensanctions_targets": _pin(os_gz, system="lei"),
                "philly_fed_hmda": _pin(hmda_xlsx, system="lei"),
            },
        )
    )
    connector_engine._validate_connector_output_duckdb(
        conn,
        out,
        allowed_source_shas=frozenset(p.sha256 for p in out.source_pins),
        allow_tier2_mint=False,
    )

    assert out.entity_obs.num_rows == 0

    # ONLY active/redirected publishable base LEI & fed_rssd anchors may appear in id_claim and label_claim!
    id_rows = out.id_claim.to_pylist()
    assert {(r["anchor_system"], r["anchor_identifier"]) for r in id_rows} == {
        ("lei", lei_active_pub),
        ("fed_rssd", rssd_active_pub),
        ("fed_rssd", rssd_redir_to_active),
    }
    assert {(r["source_system"], r["source_identifier"]) for r in id_rows} == {
        ("opencorporates_id", "gb/11111111"),
        ("fed_rssd", "123456"),
        ("ein", "364040565"),
        ("ein", "364040569"),
        ("ein", "364040570"),
    }

    lbl_rows = out.label_claim.to_pylist()
    assert {(r["anchor_system"], r["anchor_identifier"], r["label"]) for r in lbl_rows} == {
        ("lei", lei_active_pub, "ACTIVE PUB BK"),
        ("fed_rssd", rssd_active_pub, "ACTIVE RSSD BK"),
        ("fed_rssd", rssd_redir_to_active, "REDIR RSSD BK"),
    }

    # rel_claim uses lei ONLY for lei_active_pub; unanchored/retired/internal fall back to org_mention!
    rel_rows = out.rel_claim.to_pylist()
    assert len(rel_rows) == 4
    lei_rels = [r for r in rel_rows if r["object_system"] == "lei"]
    mention_rels = [r for r in rel_rows if r["object_system"] == "org_mention"]
    assert len(lei_rels) == 1 and lei_rels[0]["object_identifier"] == lei_active_pub
    assert len(mention_rels) == 3


def test_cc_by_nc_allow_tier2_mint_false_passes_stage4_run_connectors(tmp_path: Path) -> None:
    """Full Stage 1-4 run_connectors(allow_tier2_mint=False) passes with 0 dangling claims on unanchored LEIs."""
    env = tmp_path / "env_nomint"
    project = write_catalog_declarations(env / "datamap")
    ledger_tail = write_fixture_ledger(env / "ledger")
    fake_docspec = env / "mock-docspec"
    fake_docspec.write_text("#!/bin/sh\nexit 0\n", encoding="utf-8")
    fake_docspec.chmod(0o700)

    seed = build_seed_release(
        env / "catalog",
        backend=_OfflineDdkBackend(),
        docspec=fake_docspec,
        project_path=project,
        first_release=True,
        fixture_only=True,
    )
    snap_dir = env / "base_snap"
    manifest = freeze_base_snapshot(
        catalog_dir=seed.catalog_dir,
        data_dir=seed.data_dir,
        output_dir=snap_dir,
        ledger_path=ledger_tail,
    )
    base = load_base_snapshot(snap_dir, expected_lock_sha256=manifest.lock_sha256)

    # Plant unanchored LEIs in BOTH OpenSanctions & Philly Fed HMDA!
    os_gz = tmp_path / "e2e_os_unanchored.csv.gz"
    _write_csv(
        os_gz,
        ["id", "schema", "name", "birth_date", "addresses", "identifiers", "sanctions", "program_ids", "first_seen"],
        [
            [
                "OS-UNANC-1",
                "Company",
                "Unanchored Offshore Shipping Ltd",
                "",
                "",
                "549300UNANCHORED0099;gb/99887766",
                "GLOMAG EO 13818",
                "US-GLOMAG",
                "2025-01-10",
            ],
        ],
        gz=True,
    )
    hmda_csv = _write_csv(
        tmp_path / "e2e_hmda_unanchored.csv",
        ["YEAR", "LEI", "TAXID", "NAMET", "RSSD", "NAMER"],
        [
            ["2025", "549300UNANCHORED0088", "12-3456789", "UNANCHORED MORTGAGE BANK LLC", "7654321", "UNANCHORED MTG"],
        ],
    )

    attr_dir = tmp_path / "e2e_attr_nomint"
    conn = CcByNcPublicConnector(attribution_export_dir=attr_dir)

    res = run_connectors(
        base,
        [conn],
        output_dir=tmp_path / "e2e_out_nomint",
        ledger=ledger_tail,
        options=EngineOptions(as_of=AS_OF, allow_tier2_mint=False),
        connector_input_pins={
            "cc_by_nc_sources": {
                "opensanctions_targets": _pin(os_gz, system="lei"),
                "philly_fed_hmda": _pin(hmda_csv, system="lei"),
            }
        },
    )

    # Stage 4 completed cleanly with 0 unresolved label_claim / id_claim anchors!
    assert res.tables_dir.is_dir()
    out_rels = pq.read_table(res.tables_dir / "linked/entity-relationships.parquet").to_pylist()
    os_rels = [r for r in out_rels if r["relationship_type"] == "enforcement_action_against"]
    assert len(os_rels) == 1
    assert os_rels[0]["object_system"] == "org_mention"


# ---------------------------------------------------------------------------
# 5. WARNING 7: "9999-12-31" rejected in state_lobbying_40, il_ia_la_ri_charters, cc_by_nc_sources
# ---------------------------------------------------------------------------


def test_sentinel_9999_dates_rejected_across_lobbying_charters_and_ccbync(tmp_path: Path) -> None:
    # 5a. state_lobbying_40
    lob_csv = _write_csv(
        tmp_path / "lob_9999.csv",
        ["State", "FirmName", "ClientName", "LobbyistName", "start_date"],
        [
            ["MD", "Chesapeake Strategies LLC", "Maryland Hospital Association", "Elena Rivera", "9999-12-31"],
            ["MD", "Annapolis Advisors LLC", "Maryland Energy Coalition", "Marcus Vance", "12/31/9999"],
        ],
    )
    out_lob = StateLobbying40Connector().extract(
        ConnectorContext(
            as_of=AS_OF,
            base_tables={},
            scratch_dir=tmp_path / "s_lob_9999",
            input_pins={"state_lobbying:md": _pin(lob_csv, system="state_lobbying_firm")},
        )
    )
    lob_rels = out_lob.rel_claim.to_pylist()
    assert len(lob_rels) >= 4
    for r in lob_rels:
        assert r["valid_from"] == AS_OF
        assert r["validity_basis"] == "observed_span"

    # 5b. cc_by_nc_sources (uva_duke_prosecutions)
    uva_csv = _write_csv(
        tmp_path / "uva_9999.csv",
        ["COMPANY", "DISPOSITION_TYPE", "PRIMARY_CRIME_CODE", "DATE", "CASE_ID"],
        [
            ["Midwest Logistics LLC", "DP", "Fraud", "9999-12-31", "C-9999A"],
            ["Northern Energy Corp", "NP", "Fraud", "12/31/9999", "C-9999B"],
        ],
    )
    out_uva = CcByNcPublicConnector().extract(
        ConnectorContext(
            as_of=AS_OF,
            base_tables={},
            scratch_dir=tmp_path / "s_uva_9999",
            input_pins={"uva_duke_prosecutions": _pin(uva_csv, system="federal_agencies")},
        )
    )
    uva_rels = out_uva.rel_claim.to_pylist()
    assert len(uva_rels) == 2
    for r in uva_rels:
        assert r["valid_from"] == AS_OF
        assert r["validity_basis"] == "snapshot"

    # 5c. il_ia_la_ri_charters (IA CSV, LA NewCorp text, RI TSV)
    ia_csv = _write_csv(
        tmp_path / "ia_9999.csv",
        ["corp_number", "legal_name", "corporation_type", "effective_date"],
        [
            ["463356", "PRAIRIE CORN LLC", "DOMESTIC LLC", "9999-12-31"],
            ["463357", "HEARTLAND GRAIN CORP", "DOMESTIC CORP", "12/31/9999"],
        ],
    )
    la_txt = tmp_path / "la_9999.txt"
    la_txt.write_text(
        "\t47303015K   12/31/9999   BAYOU LOGISTICS LLC   223 SYLVESTER AVE RACELAND, LA 70394\n",
        encoding="utf-8",
    )
    ri_tsv = _write_csv(
        tmp_path / "ri_9999.tsv",
        ["corp_id", "corp_name", "incorp_dt", "charter"],
        [
            ["1819970", "Ocean State Marine Inc", "9999-12-31 00:00:00", "Profit"],
            ["1819971", "Providence Harbor LLC", "12/31/9999", "LLC"],
        ],
        delimiter="\t",
    )
    ring2_dir = tmp_path / "ring2_9999"
    RegionalStateChartersConnector(linked_only_ring1=True, ring2_export_dir=ring2_dir).extract(
        ConnectorContext(
            as_of=AS_OF,
            base_tables={},
            scratch_dir=tmp_path / "s_reg_9999",
            input_pins={
                "ia_charters": _pin(ia_csv, system="state_charter"),
                "la_charters": _pin(la_txt, system="state_charter"),
                "ri_charters": _pin(ri_tsv, system="state_charter"),
            },
        )
    )
    r2_rows = pq.read_table(ring2_dir / RING2_REGIONAL_CHARTERS_REF_FILENAME).to_pylist()
    assert len(r2_rows) == 5
    assert all(r["formation_date"] is None for r in r2_rows)


# ---------------------------------------------------------------------------
# 6. WARNING 11 (csv.field_size_limit) & BLOCKER 3 (Parquet streaming across all 4)
# ---------------------------------------------------------------------------


def test_wave3c_wide_csv_fields_and_parquet_streaming_across_all_four_connectors(
    tmp_path: Path,
) -> None:
    wide_blob = "X" * 200_000  # Exceeds Python's default 131,072-byte csv.field_size_limit!
    orig_limit = csv.field_size_limit()
    try:
        # 6a. enforcement_tracker wide CSV
        csv.field_size_limit(131_072)
        enf_wide = _write_csv(
            tmp_path / "enf_wide.csv",
            ["date", "title", "notes"],
            [["2025-01-15", "WIDE RECORD CORP", wide_blob]],
        )
        out_e = EnforcementTrackerConnector().extract(
            ConnectorContext(
                as_of=AS_OF,
                base_tables={},
                scratch_dir=tmp_path / "s_w_enf",
                input_pins={"cfpb_enforcement": _pin(enf_wide)},
            )
        )
        assert out_e.rel_claim.num_rows == 1
        assert csv.field_size_limit() >= 10 * 1024 * 1024

        # 6b. state_lobbying_40 wide CSV + Parquet streaming
        csv.field_size_limit(131_072)
        lob_wide = _write_csv(
            tmp_path / "lob_wide.csv",
            ["State", "FirmName", "ClientName", "LobbyistName", "notes"],
            [["MD", "Wide Capitol LLC", "Maryland Transit Coalition", "Clara Chen", wide_blob]],
        )
        lob_pq = tmp_path / "lob_stream.parquet"
        pq.write_table(
            pa.table(
                {
                    "state": ["VA", "VA"],
                    "lobbyist_firm_name": ["Virginia Policy Partners LLC", "Virginia Policy Partners LLC"],
                    "client_name": ["Commonwealth Solar Association", "Blue Ridge Healthcare Inc"],
                    "lobbyist_rep_name": ["David Park", "David Park"],
                    "year": [2025, 2025],
                }
            ),
            lob_pq,
        )
        out_l = StateLobbying40Connector().extract(
            ConnectorContext(
                as_of=AS_OF,
                base_tables={},
                scratch_dir=tmp_path / "s_w_lob",
                input_pins={
                    "state_lobbying:md": _pin(lob_wide, system="state_lobbying_firm"),
                    "chorus_va": _pin(lob_pq, system="state_lobbying_firm"),
                },
            )
        )
        assert out_l.rel_claim.num_rows >= 4
        assert csv.field_size_limit() >= 10 * 1024 * 1024

        # 6c. il_ia_la_ri_charters wide IA CSV + wide RI TSV + Parquet streaming (charters + CT managers)
        csv.field_size_limit(131_072)
        ia_wide = _write_csv(
            tmp_path / "ia_wide.csv",
            ["corp_number", "legal_name", "corporation_type", "effective_date", "notes"],
            [["550001", "WIDE IOWA VENTURES LLC", "DOMESTIC LLC", "2024-05-01", wide_blob]],
        )
        ri_wide = _write_csv(
            tmp_path / "ri_wide.tsv",
            ["corp_id", "corp_name", "incorp_dt", "charter", "notes"],
            [["660001", "WIDE RHODE ISLAND INC", "2024-06-01", "Profit", wide_blob]],
            delimiter="\t",
        )
        reg_pq = tmp_path / "reg_stream.parquet"
        pq.write_table(
            pa.table(
                {
                    "state_charter_id": ["US-CT|0001111", "US-CT|0002222"],
                    "jurisdiction": ["US-CT", "US-CT"],
                    "charter_number_raw": ["0001111", "0002222"],
                    "legal_name": ["CT PARENT HOLDINGS INC", "CT SUBSIDIARY OPERATING LLC"],
                    "status_norm": ["active", "active"],
                }
            ),
            reg_pq,
        )
        ct_mgr_pq = tmp_path / "ct_mgr_stream.parquet"
        pq.write_table(
            pa.table(
                {
                    "charter_id": ["US-CT|0002222"],
                    "manager_name_raw": ["CT PARENT HOLDINGS INC"],
                    "manager_role_raw": ["PRINCIPAL"],
                    "manager_charter_id_optional": ["US-CT|0001111"],
                }
            ),
            ct_mgr_pq,
        )
        out_r = RegionalStateChartersConnector().extract(
            ConnectorContext(
                as_of=AS_OF,
                base_tables={},
                scratch_dir=tmp_path / "s_w_reg",
                input_pins={
                    "ia_charters": _pin(ia_wide, system="state_charter"),
                    "ri_charters": _pin(ri_wide, system="state_charter"),
                    "regional_charters": _pin(reg_pq, system="state_charter"),
                    "ct_corporate_managers": _pin(ct_mgr_pq, system="state_charter"),
                },
            )
        )
        assert out_r.entity_obs.num_rows == 4
        assert out_r.rel_claim.num_rows == 1
        assert csv.field_size_limit() >= 10 * 1024 * 1024

        # 6d. cc_by_nc_sources wide CSV + Parquet streaming
        csv.field_size_limit(131_072)
        uva_wide = _write_csv(
            tmp_path / "uva_wide.csv",
            ["COMPANY", "DISPOSITION_TYPE", "PRIMARY_CRIME_CODE", "DATE", "CASE_ID", "notes"],
            [["Wide Compliance Corp", "DP", "Fraud", "2024-04-01", "C-WIDE", wide_blob]],
        )
        hmda_pq = tmp_path / "hmda_stream.parquet"
        pq.write_table(
            pa.table(
                {
                    "YEAR": [2025],
                    "LEI": ["549300STREAMING00001"],
                    "TAXID": ["45-6789012"],
                    "NAMET": ["STREAMING PARQUET BANK CORP"],
                    "RSSD": [445566],
                    "NAMER": ["STREAMING BK"],
                }
            ),
            hmda_pq,
        )
        out_c = CcByNcPublicConnector().extract(
            ConnectorContext(
                as_of=AS_OF,
                base_tables={},
                scratch_dir=tmp_path / "s_w_cc",
                input_pins={
                    "uva_duke_prosecutions": _pin(uva_wide, system="federal_agencies"),
                    "philly_fed_hmda": _pin(hmda_pq, system="lei"),
                },
            )
        )
        assert out_c.rel_claim.num_rows == 1
        assert out_c.entity_obs.num_rows == 1
        assert out_c.id_claim.num_rows == 2
        assert csv.field_size_limit() >= 10 * 1024 * 1024
    finally:
        csv.field_size_limit(orig_limit)


# ---------------------------------------------------------------------------
# 7. Cross-repo Phase-1B parity: state_lobbying_40 vs state_lobbying_and_travel
# ---------------------------------------------------------------------------


def test_state_lobbying_40_legislature_obs_matches_state_lobbying_and_travel_and_skips_base(
    tmp_path: Path,
) -> None:
    """state_lobbying_40 emits identical canonical_name & role_or_kind='state_legislative_body' for TX/IL and skips existing base anchors."""
    tx_il_csv = _write_csv(
        tmp_path / "tx_il_bills.csv",
        ["State", "FirmName", "ClientName", "Bill_ID", "year"],
        [
            ["TX", "Lone Star Advocacy LLC", "Texas Solar Association", "TX_HB_100", "2025"],
            ["IL", "Prairie Capitol Partners LLC", "Illinois Hospital Association", "IL_SB_200", "2025"],
        ],
    )
    pin = _pin(tx_il_csv, system="state_lobbying_firm")
    conn = StateLobbying40Connector()

    # 1. Without existing base state_legislature rows -> exact parity with state_lobbying_and_travel!
    out = conn.extract(
        ConnectorContext(
            as_of=AS_OF,
            base_tables={},
            scratch_dir=tmp_path / "s_leg_parity",
            input_pins={"state_lobbying:multi": pin},
        )
    )
    obs_by_leg = {
        r["anchor_identifier"]: r
        for r in out.entity_obs.to_pylist()
        if r["anchor_system"] == "state_legislature"
    }
    assert set(obs_by_leg) == {"state-leg:us-tx", "state-leg:us-il"}

    ref_obs: dict[str, dict[str, object]] = {}
    for st_code in ("TX", "IL"):
        resolve_state_legislature_endpoint(
            st_code,
            base_state_legs={},
            entity_obs_by_key=ref_obs,
            source_sha256=pin.sha256,
            evidence_locator=f"spicy-regs:state_lobbying@sha256:{pin.sha256}#ref:{st_code}",
        )
        leg_id = f"state-leg:us-{st_code.lower()}"
        assert obs_by_leg[leg_id]["canonical_name"] == STATE_LEGISLATURE_OFFICIAL_NAMES[st_code]
        assert obs_by_leg[leg_id]["canonical_name"] == ref_obs[leg_id]["canonical_name"]
        assert obs_by_leg[leg_id]["role_or_kind"] == "state_legislative_body"
        assert obs_by_leg[leg_id]["role_or_kind"] == ref_obs[leg_id]["role_or_kind"]
        assert obs_by_leg[leg_id]["mint_tier"] == ref_obs[leg_id]["mint_tier"]
        assert obs_by_leg[leg_id]["audience"] == ref_obs[leg_id]["audience"]

    assert obs_by_leg["state-leg:us-tx"]["canonical_name"] == "Texas Legislature"
    assert obs_by_leg["state-leg:us-il"]["canonical_name"] == "Illinois General Assembly"

    # 2. When state-leg:us-tx already exists in base_tables -> skips re-minting TX, still mints IL!
    base_dir = tmp_path / "base_legs"
    base_dir.mkdir()
    orgs_p = base_dir / "organizations.parquet"
    ids_p = base_dir / "entity-identifiers.parquet"
    pq.write_table(
        pa.table(
            {
                "org_id": ["ref_org:txleg00000000001"],
                "canonical_name": ["Texas Legislature"],
                "status": ["active"],
                "audience": ["publishable"],
            }
        ),
        orgs_p,
    )
    pq.write_table(
        pa.table(
            {
                "entity_kind": ["organization"],
                "org_id": ["ref_org:txleg00000000001"],
                "source_system": ["state_legislature"],
                "source_identifier": ["state-leg:us-tx"],
                "is_primary": [True],
                "audience": ["publishable"],
            }
        ),
        ids_p,
    )
    out_with_base = conn.extract(
        ConnectorContext(
            as_of=AS_OF,
            base_tables={
                "linked/organizations": orgs_p,
                "linked/entity-identifiers": ids_p,
            },
            scratch_dir=tmp_path / "s_leg_base",
            input_pins={"state_lobbying:multi": pin},
        )
    )
    leg_obs_ids = {
        r["anchor_identifier"]
        for r in out_with_base.entity_obs.to_pylist()
        if r["anchor_system"] == "state_legislature"
    }
    assert leg_obs_ids == {"state-leg:us-il"}
    # Both TX and IL state_lobbied_bill edges are still emitted cleanly!
    bill_objs = {
        r["object_identifier"]
        for r in out_with_base.rel_claim.to_pylist()
        if r["relationship_type"] == "state_lobbied_bill"
    }
    assert bill_objs == {"state-leg:us-tx", "state-leg:us-il"}


# ---------------------------------------------------------------------------
# 8. P0 BLOCKER B3 + ADVISORY #1: Canonical CC-BY-NC obs dedup & scoped probe
# ---------------------------------------------------------------------------


def test_cc_by_nc_canonical_obs_dedup_across_opensanctions_and_hmda_passes_stage4(
    tmp_path: Path,
) -> None:
    """P0 B3 regression: shared LEI across OpenSanctions & HMDA mints ONE entity_obs + alias label_claim."""
    env = tmp_path / "env_b3"
    project = write_catalog_declarations(env / "datamap")
    ledger_tail = write_fixture_ledger(env / "ledger")
    fake_docspec = env / "mock-docspec"
    fake_docspec.write_text("#!/bin/sh\nexit 0\n", encoding="utf-8")
    fake_docspec.chmod(0o700)

    seed = build_seed_release(
        env / "catalog",
        backend=_OfflineDdkBackend(),
        docspec=fake_docspec,
        project_path=project,
        first_release=True,
        fixture_only=True,
    )
    snap_dir = env / "base_snap"
    manifest = freeze_base_snapshot(
        catalog_dir=seed.catalog_dir,
        data_dir=seed.data_dir,
        output_dir=snap_dir,
        ledger_path=ledger_tail,
    )
    base = load_base_snapshot(snap_dir, expected_lock_sha256=manifest.lock_sha256)

    lei_a = "5493000KJ6VEEFTSNI20"
    lei_b = "98450057E3K708X9HP12"

    os_gz = tmp_path / "os_shared_leis.csv.gz"
    _write_csv(
        os_gz,
        ["id", "schema", "name", "birth_date", "addresses", "identifiers", "sanctions", "program_ids", "first_seen"],
        [
            ["OS-A", "Company", "Bank of Pontiac", "", "", f"{lei_a};us_il/1111", "OFAC", "US-OFAC", "2024-01-01"],
            ["OS-B", "Company", "Tioga-Franklin Savings Bank", "", "", lei_b, "OFAC", "US-OFAC", "2024-01-02"],
        ],
        gz=True,
    )
    hmda_csv = _write_csv(
        tmp_path / "hmda_shared_leis.csv",
        ["YEAR", "LEI", "TAXID", "NAMET", "RSSD", "NAMER"],
        [
            ["2025", lei_a, "37-0155240", "BANK OF PONTIAC", "555111", "BK OF PONTIAC"],
            ["2025", lei_b, "23-0958380", "TIOGA-FRANKLIN SAVINGS BANK", "555222", "TIOGA FRANKLIN SVG BK"],
        ],
    )
    pins = {
        "opensanctions_targets": _pin(os_gz, system="lei"),
        "philly_fed_hmda": _pin(hmda_csv, system="lei"),
    }

    conn = CcByNcPublicConnector(attribution_export_dir=tmp_path / "attr_b3")
    out = conn.extract(
        ConnectorContext(
            as_of=AS_OF,
            base_tables=base.tables,
            scratch_dir=tmp_path / "scratch_b3",
            allow_tier2_mint=True,
            input_pins=pins,
        )
    )
    connector_engine._validate_connector_output_duckdb(
        conn,
        out,
        allowed_source_shas=frozenset(p.sha256 for p in out.source_pins),
        allow_tier2_mint=True,
    )

    obs_rows = out.entity_obs.to_pylist()
    assert len(obs_rows) == 2
    assert {(r["obs_key"], r["anchor_system"], r["anchor_identifier"]) for r in obs_rows} == {
        (f"ccbync:lei:{lei_a}", "lei", lei_a),
        (f"ccbync:lei:{lei_b}", "lei", lei_b),
    }

    lbl_tuples = {(r["anchor_identifier"], r["label_kind"], r["label"]) for r in out.label_claim.to_pylist()}
    assert (lei_a, "alias", "BANK OF PONTIAC") in lbl_tuples
    assert (lei_b, "alias", "TIOGA-FRANKLIN SAVINGS BANK") in lbl_tuples
    assert (lei_a, "short", "BK OF PONTIAC") in lbl_tuples
    assert (lei_b, "short", "TIOGA FRANKLIN SVG BK") in lbl_tuples

    # Must clear Stage 1-4 run_connectors() without Conflicting entity_obs definitions!
    res = run_connectors(
        base,
        [conn],
        output_dir=tmp_path / "out_b3_stage4",
        ledger=ledger_tail,
        options=EngineOptions(as_of=AS_OF, allow_tier2_mint=True),
        connector_input_pins={"cc_by_nc_sources": pins},
    )
    assert res.tables_dir.is_dir()


def test_cc_by_nc_scoped_base_probe_matches_unscoped_parity(tmp_path: Path) -> None:
    """ADVISORY #1 regression: candidate semi-join _probe_base_lookup matches unscoped results identically."""
    base_dir = tmp_path / "base_scoped"
    base_dir.mkdir()
    orgs_p = base_dir / "organizations.parquet"
    ids_p = base_dir / "entity-identifiers.parquet"
    redir_p = base_dir / "entity-redirects.parquet"

    pq.write_table(
        pa.table(
            {
                "org_id": [
                    "org:1000000000000001",
                    "org:1000000000000002",
                    "org:1000000000000003",
                    "org:1000000000000004",
                    "org:1000000000000005",
                ],
                "canonical_name": [
                    "Acme Tracker Corp",
                    "Eliza Coffee Memorial Hospital",
                    "Ambiguous Shared Name LLC",
                    "Ambiguous Shared Name LLC",
                    "Retired Shadow Corp",
                ],
                "status": ["active", "active", "active", "active", "retired"],
                "audience": ["publishable"] * 5,
            }
        ),
        orgs_p,
    )
    pq.write_table(
        pa.table(
            {
                "entity_kind": ["organization"] * 9,
                "org_id": [
                    "org:1000000000000001",
                    "org:1000000000000001",
                    "org:1000000000000002",
                    "org:1000000000000002",
                    "org:1000000000000003",
                    "org:1000000000000004",
                    "org:old_redir_00000001",
                    "org:old_redir_00000001",
                    "org:1000000000000005",
                ],
                "source_system": [
                    "sam",
                    "lei",
                    "cms_pac_id",
                    "cms_ccn",
                    "sam",
                    "sam",
                    "lei",
                    "fed_rssd",
                    "lei",
                ],
                "source_identifier": [
                    "ZZZZ12345678",
                    "549300ACTIVE00000001",
                    "1234567890",
                    "010006",
                    "AAAA11111111",
                    "BBBB22222222",
                    "549300REDIR000000002",
                    "777888",
                    "549300RETIRED0000003",
                ],
                "is_primary": [True, False, True, False, True, True, False, False, True],
                "audience": ["publishable"] * 9,
            }
        ),
        ids_p,
    )
    pq.write_table(
        pa.table(
            {
                "superseded_id": ["org:old_redir_00000001"],
                "current_id": ["org:1000000000000001"],
            }
        ),
        redir_p,
    )
    base_tables = {
        "linked/organizations": orgs_p,
        "linked/entity-identifiers": ids_p,
        "linked/entity-redirects": redir_p,
    }

    unscoped = _probe_base_lookup(base_tables)
    scoped = _probe_base_lookup(
        base_tables,
        candidate_leis={"549300ACTIVE00000001", "549300REDIR000000002", "549300RETIRED0000003", "549300MISSING0000009"},
        candidate_rssds={"777888", "999999"},
        candidate_ccns={"010006", "999999"},
        candidate_norm_names={"acme tracker corp", "ambiguous shared name llc", "missing corp"},
        scratch_dir=tmp_path / "probe_scratch",
    )
    assert scoped[0] == {"acme tracker corp": ("sam", "ZZZZ12345678")}
    assert scoped[0]["acme tracker corp"] == unscoped[0]["acme tracker corp"]
    assert "ambiguous shared name llc" not in scoped[0]
    assert scoped[1] == {"010006": ("cms_pac_id", "1234567890")}
    assert scoped[1] == unscoped[1]
    assert scoped[2] == unscoped[2] == {"549300ACTIVE00000001", "549300REDIR000000002"}
    assert scoped[3] == unscoped[3] == {"777888"}

    # Empty candidate sets short-circuit cleanly with zero work!
    empty = _probe_base_lookup(
        base_tables,
        candidate_leis=set(),
        candidate_rssds=set(),
        candidate_ccns=set(),
        candidate_norm_names=set(),
        scratch_dir=tmp_path / "probe_empty",
    )
    assert empty == ({}, {}, set(), set())
