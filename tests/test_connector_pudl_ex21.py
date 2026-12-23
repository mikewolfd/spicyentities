"""Tests for Wave 3B PudlEx21Connector, EIA bleed quarantine, gaps-and-islands, and Stage 1-4 run_connectors()."""

from __future__ import annotations

import json
from datetime import date
from hashlib import sha256
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from spicyentities import connector_engine
from spicyentities.base_snapshot import freeze_base_snapshot, load_base_snapshot
from spicyentities.build import build_seed_release, write_catalog_declarations
from spicyentities.connector_engine import EngineOptions, run_connectors
from spicyentities.connector_spec import (
    ConnectorContext,
    ConnectorInputPin,
    ConnectorSpec,
)
from spicyentities.connectors.pudl_ex21 import (
    PUDL_EX21_SUB_SYSTEM,
    PudlEx21Connector,
    classify_ex21_subsidiary_name,
    make_parent_scoped_sub_key,
)
from spicyentities.fixtures import write_fixture_ledger
from tests.test_connector_gleif_rr import (
    _assert_zero_open_held_collision,
    _OfflineDdkBackend,
    _patch_stream_3b_registries,
)

AS_OF = date(2026, 12, 23)


def _write_pudl_parquet_pin(path: Path, rows: list[dict[str, Any]]) -> ConnectorInputPin:
    path.parent.mkdir(parents=True, exist_ok=True)
    pq.write_table(pa.Table.from_pylist(rows), path)
    return ConnectorInputPin(
        system="sec",
        provenance="catalog",
        path=path,
        sha256=sha256(path.read_bytes()).hexdigest(),
        observed_at="2026-12-20T00:00:00Z",
        scope="test:pudl-ex21",
    )


def test_pudl_ex21_eia_quarantine_garbage_filter_gaps_and_islands_and_duckdb_validator(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _patch_stream_3b_registries(monkeypatch)
    conn = PudlEx21Connector()
    assert isinstance(conn, ConnectorSpec)
    assert conn.raw_visual_review_ref.disposition == "unresolved_gap"

    # Two distinct parents owning identically named "Holdings LLC" in Delaware MUST NEVER collide!
    k1 = make_parent_scoped_sub_key("0001326801", "holdings llc", "delaware")
    k2 = make_parent_scoped_sub_key("0000019617", "holdings llc", "delaware")
    assert k1 != k2 and k1.startswith("pudl-ex21-sub:") and k2.startswith("pudl-ex21-sub:")

    # Garbage filter checks
    assert classify_ex21_subsidiary_name("bermuda) ltd") == (False, "unbalanced_parentheses")
    assert classify_ex21_subsidiary_name("mg") == (False, "too_short_or_few_letters")
    assert classify_ex21_subsidiary_name("<td>Bad</td>") == (False, "html_or_entity_markup")
    assert classify_ex21_subsidiary_name("See Note 1") == (False, "header_or_footnote_boilerplate")
    assert classify_ex21_subsidiary_name("Delaware LLC") == (False, "pure_legal_suffix_or_jurisdiction")

    rows = [
        # Meta Group Inc across 2020, 2021 (island 1) and 2023 (island 2 after 2022 gap!) + EIA bleed Cubico USA!
        {
            "filename_sec10k": "0001326801-20-000013.txt", "report_date": date(2020, 12, 31),
            "parent_company_cik": "1326801", "parent_company_name": "Meta Platforms, Inc.",
            "subsidiary_company_name": "meta group inc", "subsidiary_company_location": "Delaware",
            "fraction_owned": 1.0, "subsidiary_cik": None,
            "company_id_eia": "64899", "utility_id_eia": "64899", "plant_id_eia": "99999",
            "eia_utility_name": "Cubico USA", "ferc_id": "777",
        },
        {
            "filename_sec10k": "0001326801-21-000013.txt", "report_date": date(2021, 12, 31),
            "parent_company_cik": "1326801", "parent_company_name": "Meta Platforms, Inc.",
            "subsidiary_company_name": "Meta Group Inc", "subsidiary_company_location": "Delaware",
            "fraction_owned": 1.0, "subsidiary_cik": None,
            "company_id_eia": "64899", "utility_id_eia": "64899", "plant_id_eia": "99999",
            "eia_utility_name": "Cubico USA", "ferc_id": "777",
        },
        {
            "filename_sec10k": "0001326801-23-000013.txt", "report_date": date(2023, 12, 31),
            "parent_company_cik": "1326801", "parent_company_name": "Meta Platforms, Inc.",
            "subsidiary_company_name": "Meta Group Inc", "subsidiary_company_location": "Delaware",
            "fraction_owned": 0.80, "subsidiary_cik": None,
            "company_id_eia": "64899", "utility_id_eia": "64899", "plant_id_eia": "99999",
            "eia_utility_name": "Cubico USA", "ferc_id": "777",
        },
        # Same generic "Holdings LLC" under two distinct parents -> distinct parent-scoped Tier-2 ref_orgs!
        {
            "filename_sec10k": "0001326801-23-000013.txt", "report_date": date(2023, 12, 31),
            "parent_company_cik": "1326801", "parent_company_name": "Meta Platforms, Inc.",
            "subsidiary_company_name": "Alpha Holdings LLC", "subsidiary_company_location": "Delaware",
            "fraction_owned": 1.0, "subsidiary_cik": None,
            "company_id_eia": None, "utility_id_eia": None, "plant_id_eia": None,
            "eia_utility_name": None, "ferc_id": None,
        },
        {
            "filename_sec10k": "0000019617-23-000231.txt", "report_date": date(2023, 12, 31),
            "parent_company_cik": "19617", "parent_company_name": "JPMORGAN CHASE & CO",
            "subsidiary_company_name": "Alpha Holdings LLC", "subsidiary_company_location": "Delaware",
            "fraction_owned": 1.0, "subsidiary_cik": None,
            "company_id_eia": None, "utility_id_eia": None, "plant_id_eia": None,
            "eia_utility_name": None, "ferc_id": None,
        },
        # Case A: verified non-self subsidiary_cik across 2022 + 2023 -> 1 collapsed sec -> sec episode!
        {
            "filename_sec10k": "0000019617-22-000231.txt", "report_date": date(2022, 12, 31),
            "parent_company_cik": "19617", "parent_company_name": "JPMORGAN CHASE & CO",
            "subsidiary_company_name": "JPMorgan Chase Bank, N.A.", "subsidiary_company_location": "Ohio",
            "fraction_owned": 1.0, "subsidiary_cik": "835271",
            "company_id_eia": None, "utility_id_eia": None, "plant_id_eia": None,
            "eia_utility_name": None, "ferc_id": None,
        },
        {
            "filename_sec10k": "0000019617-23-000231.txt", "report_date": date(2023, 12, 31),
            "parent_company_cik": "19617", "parent_company_name": "JPMORGAN CHASE & CO",
            "subsidiary_company_name": "JPMorgan Chase Bank, N.A.", "subsidiary_company_location": "Ohio",
            "fraction_owned": 1.0, "subsidiary_cik": "835271",
            "company_id_eia": None, "utility_id_eia": None, "plant_id_eia": None,
            "eia_utility_name": None, "ferc_id": None,
        },
        # HTML/OCR garbage rows -> ALL rejected and counted!
        {
            "filename_sec10k": "0001326801-23-000013.txt", "report_date": date(2023, 12, 31),
            "parent_company_cik": "1326801", "parent_company_name": "Meta Platforms, Inc.",
            "subsidiary_company_name": "bermuda) ltd", "subsidiary_company_location": "Bermuda",
            "fraction_owned": None, "subsidiary_cik": None,
            "company_id_eia": None, "utility_id_eia": None, "plant_id_eia": None,
            "eia_utility_name": None, "ferc_id": None,
        },
        {
            "filename_sec10k": "0001326801-23-000013.txt", "report_date": date(2023, 12, 31),
            "parent_company_cik": "1326801", "parent_company_name": "Meta Platforms, Inc.",
            "subsidiary_company_name": "mg", "subsidiary_company_location": "Delaware",
            "fraction_owned": None, "subsidiary_cik": None,
            "company_id_eia": None, "utility_id_eia": None, "plant_id_eia": None,
            "eia_utility_name": None, "ferc_id": None,
        },
        {
            "filename_sec10k": "0001326801-23-000013.txt", "report_date": date(2023, 12, 31),
            "parent_company_cik": "1326801", "parent_company_name": "Meta Platforms, Inc.",
            "subsidiary_company_name": "Cayman Islands", "subsidiary_company_location": "Cayman Islands",
            "fraction_owned": None, "subsidiary_cik": None,
            "company_id_eia": None, "utility_id_eia": None, "plant_id_eia": None,
            "eia_utility_name": None, "ferc_id": None,
        },
    ]

    pin = _write_pudl_parquet_pin(tmp_path / "pudl.parquet", rows)
    scratch = tmp_path / "scratch"
    out = conn.extract(
        ConnectorContext(
            as_of=AS_OF,
            base_tables={},
            scratch_dir=scratch,
            allow_tier2_mint=True,
            input_pins={"pudl_ex21": pin},
        )
    )

    # Pass DuckDB validator + zero open_held_keys collision
    connector_engine._validate_connector_output_duckdb(
        conn,
        out,
        allowed_source_shas=frozenset(p.sha256 for p in out.source_pins),
        allow_tier2_mint=True,
    )
    _assert_zero_open_held_collision(out, "pudl_ex21")

    # Zero EIA / Cubico USA bleed anywhere in any output table!
    for tbl in (out.entity_obs, out.id_claim, out.rel_claim, out.label_claim, out.judgement_or_queue):
        txt = str(tbl.to_pylist()).lower()
        assert "cubico" not in txt
        assert "company_id_eia" not in txt
        assert "64899" not in txt

    # Filter stats receipt written & accurate
    stats = json.loads((scratch / "pudl_ex21_filter_stats.json").read_text(encoding="utf-8"))
    assert stats["rejected_rows"] == 3
    assert stats["rejected_by_reason"] == {
        "pure_legal_suffix_or_jurisdiction": 1,
        "too_short_or_few_letters": 1,
        "unbalanced_parentheses": 1,
    }
    assert set(stats["quarantined_columns"]) == {
        "company_id_eia",
        "utility_id_eia",
        "plant_id_eia",
        "eia_utility_name",
        "ferc_id",
    }

    # Check Tier-2 ref_orgs: 3 distinct parent-scoped subsidiaries (Meta Group + Meta's Alpha Holdings + JPM's Alpha Holdings)
    obs = out.entity_obs.to_pylist()
    assert len(obs) == 3
    assert all(o["anchor_system"] == PUDL_EX21_SUB_SYSTEM and o["mint_tier"] == "tier2_ref" for o in obs)
    assert len({o["anchor_identifier"] for o in obs}) == 3

    # Check gaps-and-islands episodes + strictly bounded filing_period valid_through (NEVER None!)
    rels = out.rel_claim.to_pylist()
    assert len(rels) == 5
    assert all(r["validity_basis"] == "filing_period" for r in rels)
    assert all(r["valid_through"] is not None for r in rels)

    sec_sec = [r for r in rels if r["subject_system"] == "sec"]
    assert len(sec_sec) == 1
    assert sec_sec[0]["valid_from"] == date(2022, 1, 1)
    assert sec_sec[0]["valid_through"] == date(2023, 12, 31)
    assert sec_sec[0]["observation_count"] == 2
    assert sec_sec[0]["assertion_basis"] == "publisher_stated"

    meta_group_key = make_parent_scoped_sub_key("0001326801", "meta group inc", "delaware")
    meta_eps = [r for r in rels if r["subject_identifier"] == meta_group_key]
    assert len(meta_eps) == 2  # Island 1 (2020-2021) + Island 2 (2023) separated by 2022 gap!
    assert (meta_eps[0]["valid_from"], meta_eps[0]["valid_through"], meta_eps[0]["observation_count"]) == (
        date(2020, 1, 1), date(2021, 12, 31), 2
    )
    assert (meta_eps[1]["valid_from"], meta_eps[1]["valid_through"], meta_eps[1]["observation_count"]) == (
        date(2023, 1, 1), date(2023, 12, 31), 1
    )
    assert json.loads(meta_eps[1]["role_detail"])["fraction_owned"] == 0.8


def test_pudl_ex21_full_stage_1_to_4_run_connectors(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Run PudlEx21Connector end-to-end through full connector_engine.run_connectors() Stages 1-4."""
    _patch_stream_3b_registries(monkeypatch)
    root = tmp_path / "env"
    project = write_catalog_declarations(root / "datamap")
    ledger_tail = write_fixture_ledger(root / "ledger")
    fake_docspec = root / "mock-docspec"
    fake_docspec.write_text("#!/bin/sh\nexit 0\n", encoding="utf-8")
    fake_docspec.chmod(0o700)
    res = build_seed_release(
        root / "catalog",
        backend=_OfflineDdkBackend(),
        docspec=fake_docspec,
        project_path=project,
        first_release=True,
        fixture_only=True,
    )
    snap_dir = root / "base_snap"
    manifest = freeze_base_snapshot(
        catalog_dir=res.catalog_dir,
        data_dir=res.data_dir,
        output_dir=snap_dir,
        ledger_path=ledger_tail,
    )
    base = load_base_snapshot(snap_dir, expected_lock_sha256=manifest.lock_sha256)

    # Pick an actual active publishable SEC CIK from the frozen fixture base snapshot!
    base_ids = pq.read_table(base.tables["linked/entity-identifiers"]).to_pylist()
    sec_ciks = sorted(
        {r["source_identifier"] for r in base_ids if r["source_system"] == "sec" and r["audience"] == "publishable"}
    )
    assert sec_ciks, "Fixture catalog should contain at least one publishable SEC issuer"
    parent_cik = sec_ciks[0]

    pin = _write_pudl_parquet_pin(
        tmp_path / "inputs" / "pudl.parquet",
        [
            {
                "filename_sec10k": f"{parent_cik}-22-000001.txt",
                "report_date": date(2022, 12, 31),
                "parent_company_cik": parent_cik,
                "parent_company_name": "Fixture Parent Corp",
                "subsidiary_company_name": "Fixture Operating Subsidiary LLC",
                "subsidiary_company_location": "Delaware",
                "fraction_owned": 1.0,
                "subsidiary_cik": None,
                "company_id_eia": "99999",
                "eia_utility_name": "Cubico USA",
            },
            {
                "filename_sec10k": f"{parent_cik}-23-000001.txt",
                "report_date": date(2023, 12, 31),
                "parent_company_cik": parent_cik,
                "parent_company_name": "Fixture Parent Corp",
                "subsidiary_company_name": "Fixture Operating Subsidiary LLC",
                "subsidiary_company_location": "Delaware",
                "fraction_owned": 1.0,
                "subsidiary_cik": None,
                "company_id_eia": "99999",
                "eia_utility_name": "Cubico USA",
            },
        ],
    )

    build_res = run_connectors(
        base,
        [PudlEx21Connector()],
        output_dir=tmp_path / "engine_out",
        ledger=ledger_tail,
        options=EngineOptions(as_of=AS_OF, allow_tier2_mint=True),
        input_pins={"pudl_ex21": pin},
    )

    orgs = pq.read_table(build_res.tables_dir / "linked/organizations.parquet").to_pylist()
    ex21_orgs = [o for o in orgs if o["org_kind"] == "sec_exhibit21_subsidiary"]
    assert len(ex21_orgs) == 1 and ex21_orgs[0]["org_id"].startswith("ref_org:")

    rels = pq.read_table(build_res.tables_dir / "linked/entity-relationships.parquet").to_pylist()
    ex21_rels = [r for r in rels if r["asserted_by"] == "sec:pudl-exhibit21"]
    assert len(ex21_rels) == 1
    assert ex21_rels[0]["audience"] == "publishable"
    assert ex21_rels[0]["observation_count"] == 2
    assert ex21_rels[0]["valid_from"] == date(2022, 1, 1)
    assert ex21_rels[0]["valid_through"] == date(2023, 12, 31)
