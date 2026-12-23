"""Unit & Stage 1-4 integration tests for all-year IRS Form 990 Schedule R connector (`ss-8lov`)."""

from __future__ import annotations

import json
from datetime import date
from hashlib import sha256
from pathlib import Path

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from spicyentities import connector_engine, connector_spec, guards, rulings
from spicyentities.base_snapshot import freeze_base_snapshot, load_base_snapshot
from spicyentities.build import build_seed_release, write_catalog_declarations
from spicyentities.connector_engine import (
    EngineOptions,
    _validate_connector_output_duckdb,
    run_connectors,
)
from spicyentities.connector_spec import (
    CONNECTOR_SCHEMAS,
    ConnectorContext,
    ConnectorInputPin,
    ConnectorSpec,
    validate_arrow_table_schema,
    validate_connector_registration,
)
from spicyentities.connectors.schedule_r import (
    SCHEDULE_R_ASSERTER,
    SCHEDULE_R_QUEUE_RULING,
    SCHEDULE_R_VISUAL_REVIEW_REF,
    ScheduleRConnector,
)
from spicyentities.fixtures import write_fixture_ledger
from spicyentities.ledger import copy_ledger
from spicyentities.rulings import Ruling
from tests.test_connector_engine import _OfflineDdkBackend

REPO_ROOT = Path(__file__).resolve().parents[1]
STREAM_3C_FRAGMENT = (
    REPO_ROOT / "src" / "spicyentities" / "connectors" / "fragments" / "stream_3c.json"
)
AS_OF = date(2026, 12, 23)


def _pin_parquet(
    path: Path, table: pa.Table, *, system: str = "ein"
) -> ConnectorInputPin:
    path.parent.mkdir(parents=True, exist_ok=True)
    pq.write_table(table, path)
    return ConnectorInputPin(
        system=system,
        provenance="retained",
        path=path,
        sha256=sha256(path.read_bytes()).hexdigest(),
        observed_at="2026-12-23T00:00:00Z",
        scope="all-year Schedule R test fixture",
    )


def _apply_stream_3c_fragment(monkeypatch: pytest.MonkeyPatch) -> dict:
    """Apply stream_3c.json declarations in-memory (simulating serialized 3-INT)."""
    frag = json.loads(STREAM_3C_FRAGMENT.read_text(encoding="utf-8"))
    g = frag["guards_py"]
    merged_rels = dict(guards.RELATIONSHIP_TYPES)
    for rtype, (subjs, objs) in g["RELATIONSHIP_TYPES"].items():
        merged_rels[rtype] = (tuple(subjs), tuple(objs))
    merged_asserters = {**guards.RELATIONSHIP_ASSERTERS, **g["RELATIONSHIP_ASSERTERS"]}
    merged_ns = {**guards.LOCATOR_NAMESPACES, **g["LOCATOR_NAMESPACES"]}
    merged_aud = {
        **guards.RELATIONSHIP_AUDIENCE_RULES,
        **g["RELATIONSHIP_AUDIENCE_RULES"],
    }
    merged_rulings = dict(rulings.RULINGS)
    for rid, spec in frag["rulings_py"]["RULINGS"].items():
        merged_rulings[rid] = Ruling(spec["section"], spec["disposition"], spec["text"])

    for mod in (guards, connector_spec, connector_engine):
        if hasattr(mod, "RELATIONSHIP_TYPES"):
            monkeypatch.setattr(mod, "RELATIONSHIP_TYPES", merged_rels)
        if hasattr(mod, "RELATIONSHIP_ASSERTERS"):
            monkeypatch.setattr(mod, "RELATIONSHIP_ASSERTERS", merged_asserters)
        if hasattr(mod, "LOCATOR_NAMESPACES"):
            monkeypatch.setattr(mod, "LOCATOR_NAMESPACES", merged_ns)
        if hasattr(mod, "RELATIONSHIP_AUDIENCE_RULES"):
            monkeypatch.setattr(mod, "RELATIONSHIP_AUDIENCE_RULES", merged_aud)
    monkeypatch.setattr(rulings, "RULINGS", merged_rulings)
    monkeypatch.setattr(connector_engine, "RULINGS", merged_rulings)
    return frag


def _assert_zero_open_held_keys_collision(out) -> None:
    """Mirror connector_engine open_held_keys check: 0 collisions with entity_obs/id_claim/label_claim anchors."""
    con = duckdb.connect(":memory:")
    try:
        con.register("c_obs", out.entity_obs)
        con.register("c_id", out.id_claim)
        con.register("c_lbl", out.label_claim)
        con.register("c_jq", out.judgement_or_queue)
        sql = """
            WITH open_held_keys AS (
                SELECT entity_kind, left_source_system AS src_sys, left_source_identifier AS src_id
                FROM c_jq WHERE record_kind = 'review_queue' AND disposition = 'held'
                UNION
                SELECT entity_kind, right_source_system, right_source_identifier
                FROM c_jq WHERE record_kind = 'review_queue' AND disposition = 'held' AND right_source_system IS NOT NULL
            )
            SELECT
                (SELECT COUNT(*) FROM c_obs o JOIN open_held_keys h
                 ON h.entity_kind = o.entity_kind AND h.src_sys = o.anchor_system AND h.src_id = o.anchor_identifier)
              + (SELECT COUNT(*) FROM c_id i JOIN open_held_keys h
                 ON h.entity_kind = i.entity_kind AND (
                     (h.src_sys = i.anchor_system AND h.src_id = i.anchor_identifier)
                  OR (h.src_sys = i.source_system AND h.src_id = i.source_identifier)
                 ))
              + (SELECT COUNT(*) FROM c_lbl l JOIN open_held_keys h
                 ON h.entity_kind = l.entity_kind AND h.src_sys = l.anchor_system AND h.src_id = l.anchor_identifier)
        """
        assert int(con.execute(sql).fetchone()[0]) == 0
    finally:
        con.close()


def _write_base_orgs(root: Path) -> dict[str, Path]:
    root.mkdir(parents=True, exist_ok=True)
    orgs_path = root / "organizations.parquet"
    ids_path = root / "entity-identifiers.parquet"
    pq.write_table(
        pa.table(
            {
                "org_id": [
                    "org-filer",
                    "org-exempt",
                    "org-ctrl",
                    "org-spons",
                    "org-taxable",
                ],
                "canonical_name": [
                    "Civic Foundation Alpha",
                    "Sister Charity Beta",
                    "Controlled Ops Inc",
                    "Sponsored Community Project",
                    "Related Taxable Sub LLC",
                ],
                "state": ["DC", "DC", "DC", "DC", "DC"],
                "status": ["active"] * 5,
                "audience": ["publishable"] * 5,
            }
        ),
        orgs_path,
    )
    pq.write_table(
        pa.table(
            {
                "entity_kind": ["organization"] * 10,
                "org_id": [
                    "org-filer",
                    "org-filer",
                    "org-exempt",
                    "org-exempt",
                    "org-ctrl",
                    "org-ctrl",
                    "org-spons",
                    "org-spons",
                    "org-taxable",
                    "org-taxable",
                ],
                "source_system": ["sam", "ein"] * 5,
                "source_identifier": [
                    "SAMFILER1111",
                    "350883520",
                    "SAMEXMPT2222",
                    "843803269",
                    "SAMCTRLD3333",
                    "461234567",
                    "SAMSPONS4444",
                    "521234567",
                    "SAMTAXBL5555",
                    "611234567",
                ],
                "is_primary": [True, False] * 5,
                "valid_from": pa.array([None] * 10, type=pa.date32()),
                "valid_through": pa.array([None] * 10, type=pa.date32()),
            }
        ),
        ids_path,
    )
    return {"linked/organizations": orgs_path, "linked/entity-identifiers": ids_path}


def test_schedule_r_gaps_and_islands_hygiene_all_predicates_and_duckdb_validation(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _apply_stream_3c_fragment(monkeypatch)
    conn = ScheduleRConnector()
    assert isinstance(conn, ConnectorSpec)
    assert conn.raw_visual_review_ref == SCHEDULE_R_VISUAL_REVIEW_REF
    assert validate_connector_registration(conn) == []

    base_tables = _write_base_orgs(tmp_path / "base")
    dc_native = (
        '{"tag":"{http://www.irs.gov/efile}LegalDomicileStateCd","tail":"","text":"DC"}'
    )
    spons_native = '{"tag":"{http://www.irs.gov/efile}PrimaryActivitiesTxt","text":"Fiscally sponsored project"}'

    # Multi-year filings: 2019, 2020, 2021 (island 1) + GAP 2022 + 2023, 2024 (island 2)
    filings_rows = [
        {
            "filing_id": f"F-{yr}",
            "ein": "350883520",
            "organization_name": "Civic Foundation Alpha",
            "tax_year": str(yr),
            "tax_period_begin": f"{yr}-01-01",
            "tax_period_end": f"{yr}-12-31",
            "submission_year": yr + 1,
        }
        for yr in (2019, 2020, 2021, 2023, 2024)
    ]
    sr_rows: list[dict] = []
    # Contiguous island 1 (2019-2021) + island 2 (2023-2024) for affiliated_exempt_org
    for idx, yr in enumerate((2019, 2020, 2021, 2023, 2024), start=1):
        sr_rows.append(
            {
                "filing_id": f"F-{yr}",
                "ein": "350883520",
                "part": "II",
                "source_element": "IdRelatedTaxExemptOrgGrp",
                "organization_name": "Sister Charity Beta",
                "related_ein_raw": "843803269",
                "related_ein_status": "reported",
                "exempt_code_section_raw": "501C3",
                "controlled_organization": False,
                "entry_ordinal": idx,
                "native_entry_json": dc_native,
            }
        )
    # controlled_by_exempt_org (controlled_organization=True ONLY)
    sr_rows.append(
        {
            "filing_id": "F-2024",
            "ein": "350883520",
            "part": "IV",
            "source_element": "IdRelatedOrgTxblCorpTrGrp",
            "organization_name": "Controlled Ops Inc",
            "related_ein_raw": "461234567",
            "related_ein_status": "reported",
            "exempt_code_section_raw": None,
            "controlled_organization": True,
            "entry_ordinal": 10,
            "native_entry_json": dc_native,
        }
    )
    # fiscally_sponsored_by (Part II explicit fiscal sponsorship evidence)
    sr_rows.append(
        {
            "filing_id": "F-2024",
            "ein": "350883520",
            "part": "II",
            "source_element": "IdRelatedTaxExemptOrgGrp",
            "organization_name": "Sponsored Community Project",
            "related_ein_raw": "521234567",
            "related_ein_status": "reported",
            "exempt_code_section_raw": "501C3",
            "controlled_organization": False,
            "entry_ordinal": 11,
            "native_entry_json": dc_native + " " + spons_native,
        }
    )
    # related_taxable_org (Part III non-controlled)
    sr_rows.append(
        {
            "filing_id": "F-2024",
            "ein": "350883520",
            "part": "III",
            "source_element": "IdRelatedOrgTxblPartnershipGrp",
            "organization_name": "Related Taxable Sub LLC",
            "related_ein_raw": "611234567",
            "related_ein_status": "reported",
            "exempt_code_section_raw": None,
            "controlled_organization": None,
            "entry_ordinal": 12,
            "native_entry_json": dc_native,
        }
    )
    # Stripped EIN statuses: all_zero, all_nines, same_as_filer, absent, not_applicable
    for ord_idx, (raw_ein, st, name) in enumerate(
        [
            ("000000000", "all_zero", "Zero EIN Project"),
            ("999999999", "all_nines", "Nines EIN Project"),
            ("350883520", "same_as_filer", "Self EIN Project"),
            (None, "absent", "Absent EIN Project"),
            ("N/A", "not_applicable", "Not Applicable EIN Project"),
        ],
        start=20,
    ):
        sr_rows.append(
            {
                "filing_id": "F-2024",
                "ein": "350883520",
                "part": "II",
                "source_element": "IdRelatedTaxExemptOrgGrp",
                "organization_name": name,
                "related_ein_raw": raw_ein,
                "related_ein_status": st,
                "exempt_code_section_raw": "501C3",
                "controlled_organization": False,
                "entry_ordinal": ord_idx,
                "native_entry_json": dc_native,
            }
        )
    # Part V dollar transaction MUST be strictly excluded!
    sr_rows.append(
        {
            "filing_id": "F-2024",
            "ein": "350883520",
            "part": "V",
            "source_element": "TransactionsRelatedOrgGrp",
            "organization_name": "Sister Charity Beta",
            "related_ein_raw": "843803269",
            "related_ein_status": "reported",
            "exempt_code_section_raw": None,
            "controlled_organization": False,
            "entry_ordinal": 99,
            "native_entry_json": dc_native,
        }
    )

    sr_tbl = pa.Table.from_pylist(
        sr_rows,
        schema=pa.schema(
            [
                pa.field("filing_id", pa.string()),
                pa.field("ein", pa.string()),
                pa.field("part", pa.string()),
                pa.field("source_element", pa.string()),
                pa.field("organization_name", pa.string()),
                pa.field("related_ein_raw", pa.string()),
                pa.field("related_ein_status", pa.string()),
                pa.field("exempt_code_section_raw", pa.string()),
                pa.field("controlled_organization", pa.bool_()),
                pa.field("entry_ordinal", pa.int64()),
                pa.field("native_entry_json", pa.string()),
            ]
        ),
    )
    sr_pin = _pin_parquet(tmp_path / "irs990_schedule_r.parquet", sr_tbl)
    fl_pin = _pin_parquet(
        tmp_path / "irs990_filings.parquet", pa.Table.from_pylist(filings_rows)
    )

    ctx = ConnectorContext(
        as_of=AS_OF,
        base_tables=base_tables,
        scratch_dir=tmp_path / "scratch",
        input_pins={"schedule_r": sr_pin, "irs990_filings": fl_pin},
    )
    out = conn.extract(ctx)
    for attr, schema in CONNECTOR_SCHEMAS.items():
        validate_arrow_table_schema(
            getattr(out, attr), schema, label=f"schedule_r.{attr}"
        )

    # Full DuckDB validation + zero open_held_keys collisions!
    _validate_connector_output_duckdb(
        conn,
        out,
        allowed_source_shas=frozenset({sr_pin.sha256, fl_pin.sha256}),
        allow_tier2_mint=True,
    )
    _assert_zero_open_held_keys_collision(out)

    rels = out.rel_claim.to_pylist()
    # Gaps-and-islands: 5 filings across 2019-2021 + 2023-2024 collapse into EXACTLY 2 episodes!
    aff_eps = [
        r
        for r in rels
        if r["relationship_type"] == "affiliated_exempt_org"
        and r["object_identifier"] == "SAMEXMPT2222"
    ]
    assert [
        (r["valid_from"], r["valid_through"], r["observation_count"]) for r in aff_eps
    ] == [
        (date(2019, 1, 1), date(2021, 12, 31), 3),
        (date(2023, 1, 1), date(2024, 12, 31), 2),
    ]
    # Verify all 4 predicates and directions!
    pub_by_type = {
        (r["relationship_type"], r["subject_identifier"], r["object_identifier"])
        for r in rels
        if r["audience"] == "publishable"
    }
    assert ("affiliated_exempt_org", "SAMFILER1111", "SAMEXMPT2222") in pub_by_type
    assert ("controlled_by_exempt_org", "SAMCTRLD3333", "SAMFILER1111") in pub_by_type
    assert ("fiscally_sponsored_by", "SAMSPONS4444", "SAMFILER1111") in pub_by_type
    assert ("related_taxable_org", "SAMFILER1111", "SAMTAXBL5555") in pub_by_type
    # Part V excluded!
    assert all("TransactionsRelatedOrgGrp" not in r["evidence_locator"] for r in rels)
    # ZERO EIN merges (ZERO positive judgements)!
    jq = out.judgement_or_queue.to_pylist()
    assert not any(r["record_kind"] == "judgement" for r in jq)
    assert len(jq) == 3  # all_zero, all_nines, same_as_filer
    assert all(
        r["left_source_system"] == "org_mention" and r["right_source_system"] is None
        for r in jq
    )
    assert all(r["ruling"] == SCHEDULE_R_QUEUE_RULING for r in jq)
    assert all(r["asserted_by"] == SCHEDULE_R_ASSERTER for r in rels)


def test_schedule_r_full_stage4_run_connectors_integration(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Full Stage 1-4 connector_engine.run_connectors() verification against a real frozen DDK base snapshot."""
    _apply_stream_3c_fragment(monkeypatch)
    root = tmp_path.resolve()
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
    snap_dir = root / "base-snapshot"
    manifest = freeze_base_snapshot(
        catalog_dir=res.catalog_dir,
        data_dir=res.data_dir,
        output_dir=snap_dir,
        ledger_path=ledger_tail,
    )
    base_orig = load_base_snapshot(snap_dir, expected_lock_sha256=manifest.lock_sha256)

    # Create a test copy of linked/entity-identifiers attaching corroborated non-primary EINs
    # onto two active publishable fixture orgs (`3M COMPANY` sam:YLQMY5SGNE55 and
    # `Example Public Holdings Inc.` sec:0000999901) so Schedule R emits real publishable Stage-4 edges!
    from dataclasses import replace

    orig_ids = pq.read_table(base_orig.tables["linked/entity-identifiers"])
    enriched_ids_path = root / "enriched-entity-identifiers.parquet"
    ein_rows = pa.Table.from_pylist(
        [
            {
                **{k: None for k in orig_ids.schema.names},
                "entity_kind": "organization",
                "org_id": "org:d6aaa55a00f2a9e2",
                "source_system": "ein",
                "source_identifier": "410417775",
                "is_primary": False,
                "audience": "publishable",
                "evidence_grade": "E1",
                "method_version": "anchor:direct@v1",
            },
            {
                **{k: None for k in orig_ids.schema.names},
                "entity_kind": "organization",
                "org_id": "org:14ceee2032e782b8",
                "source_system": "ein",
                "source_identifier": "131234567",
                "is_primary": False,
                "audience": "publishable",
                "evidence_grade": "E1",
                "method_version": "anchor:direct@v1",
            },
        ],
        schema=orig_ids.schema,
    )
    pq.write_table(pa.concat_tables([orig_ids, ein_rows]), enriched_ids_path)
    base = replace(
        base_orig,
        tables={**base_orig.tables, "linked/entity-identifiers": enriched_ids_path},
    )

    fl_tbl = pa.Table.from_pylist(
        [
            {
                "filing_id": "202400100000000001",
                "ein": "410417775",
                "organization_name": "3M COMPANY",
                "tax_year": "2022",
                "tax_period_begin": "2022-01-01",
                "tax_period_end": "2022-12-31",
                "submission_year": 2023,
            },
            {
                "filing_id": "202400100000000002",
                "ein": "410417775",
                "organization_name": "3M COMPANY",
                "tax_year": "2023",
                "tax_period_begin": "2023-01-01",
                "tax_period_end": "2023-12-31",
                "submission_year": 2024,
            },
        ]
    )
    sr_tbl = pa.Table.from_pylist(
        [
            {
                "filing_id": "202400100000000001",
                "ein": "410417775",
                "part": "II",
                "source_element": "IdRelatedTaxExemptOrgGrp",
                "organization_name": "Example Public Holdings Inc.",
                "related_ein_raw": "131234567",
                "related_ein_status": "reported",
                "exempt_code_section_raw": "501C3",
                "controlled_organization": False,
                "entry_ordinal": 1,
                "native_entry_json": "{}",
            },
            {
                "filing_id": "202400100000000002",
                "ein": "410417775",
                "part": "II",
                "source_element": "IdRelatedTaxExemptOrgGrp",
                "organization_name": "Example Public Holdings Inc.",
                "related_ein_raw": "131234567",
                "related_ein_status": "reported",
                "exempt_code_section_raw": "501C3",
                "controlled_organization": False,
                "entry_ordinal": 1,
                "native_entry_json": "{}",
            },
            {
                "filing_id": "202400100000000002",
                "ein": "410417775",
                "part": "II",
                "source_element": "IdRelatedTaxExemptOrgGrp",
                "organization_name": "Fixture Sponsored Affiliate Org",
                "related_ein_raw": "000000000",
                "related_ein_status": "all_zero",
                "exempt_code_section_raw": "501C3",
                "controlled_organization": False,
                "entry_ordinal": 2,
                "native_entry_json": "{}",
            },
        ],
        schema=pa.schema(
            [
                pa.field("filing_id", pa.string()),
                pa.field("ein", pa.string()),
                pa.field("part", pa.string()),
                pa.field("source_element", pa.string()),
                pa.field("organization_name", pa.string()),
                pa.field("related_ein_raw", pa.string()),
                pa.field("related_ein_status", pa.string()),
                pa.field("exempt_code_section_raw", pa.string()),
                pa.field("controlled_organization", pa.bool_()),
                pa.field("entry_ordinal", pa.int64()),
                pa.field("native_entry_json", pa.string()),
            ]
        ),
    )
    sr_pin = _pin_parquet(root / "pins/sr.parquet", sr_tbl)
    fl_pin = _pin_parquet(root / "pins/fl.parquet", fl_tbl)

    run_ledger = copy_ledger(root / "run-ledger", ledger_tail)
    build_res = run_connectors(
        base,
        [ScheduleRConnector(schedule_r_pin=sr_pin, filings_pin=fl_pin)],
        output_dir=root / "engine-out",
        ledger=run_ledger,
        options=EngineOptions(as_of=AS_OF, run_precision_gate=False),
    )
    con = duckdb.connect(":memory:")
    try:
        con.register(
            "rel",
            con.read_parquet(
                str(build_res.tables_dir / "linked/entity-relationships.parquet")
            ),
        )
        con.register(
            "rq",
            con.read_parquet(str(build_res.tables_dir / "linked/review-queue.parquet")),
        )
        # Contiguous 2022-2023 filings collapsed into ONE publishable episode!
        aff = con.execute(
            "SELECT valid_from, valid_through, observation_count, audience "
            "FROM rel WHERE asserted_by = ? AND relationship_type = 'affiliated_exempt_org' AND audience = 'publishable'",
            [SCHEDULE_R_ASSERTER],
        ).fetchall()
        assert aff == [(date(2022, 1, 1), date(2023, 12, 31), 2, "publishable")]
        held = con.execute(
            "SELECT COUNT(*) FROM rq WHERE ruling = ?", [SCHEDULE_R_QUEUE_RULING]
        ).fetchone()[0]
        assert held == 1
    finally:
        con.close()


def test_p1_3_fiscal_sponsorship_excludes_ambiguous_negated_and_org_name_false_triggers(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """P1-3 regression: only explicit non-negated passive/project PrimaryActivitiesTxt
    triggers fiscally_sponsored_by; ambiguous 'fiscal sponsor' / 'fiscal sponsorship program',
    negated 'Not fiscally sponsored', and org names stay affiliated_exempt_org (filer -> related).
    """
    _apply_stream_3c_fragment(monkeypatch)
    base_tables = _write_base_orgs(tmp_path / "base")
    filings = pa.Table.from_pylist(
        [
            {
                "filing_id": "F-2024",
                "ein": "350883520",
                "organization_name": "Civic Foundation Alpha",
                "tax_year": "2024",
                "tax_period_begin": "2024-01-01",
                "tax_period_end": "2024-12-31",
                "submission_year": 2025,
            }
        ]
    )
    sr_rows = [
        # 1) Ambiguous "Fiscal sponsor" -> MUST stay affiliated_exempt_org (filer -> related)!
        {
            "filing_id": "F-2024",
            "ein": "350883520",
            "part": "II",
            "source_element": "IdRelatedTaxExemptOrgGrp",
            "organization_name": "Sister Charity Beta",
            "related_ein_raw": "843803269",
            "related_ein_status": "reported",
            "exempt_code_section_raw": "501C3",
            "controlled_organization": False,
            "entry_ordinal": 1,
            "native_entry_json": '{"tag":"{http://www.irs.gov/efile}PrimaryActivitiesTxt","text":"Fiscal sponsor and grantmaker"}',
        },
        # 2) Negated "Not fiscally sponsored" -> MUST stay affiliated_exempt_org!
        {
            "filing_id": "F-2024",
            "ein": "350883520",
            "part": "II",
            "source_element": "IdRelatedTaxExemptOrgGrp",
            "organization_name": "Controlled Ops Inc",
            "related_ein_raw": "461234567",
            "related_ein_status": "reported",
            "exempt_code_section_raw": "501C3",
            "controlled_organization": False,
            "entry_ordinal": 2,
            "native_entry_json": '{"tag":"{http://www.irs.gov/efile}PrimaryActivitiesTxt","text":"Not fiscally sponsored independent charity"}',
        },
        # 3) Org name mentions "Fiscal Sponsorship" with empty PrimaryActivitiesTxt -> MUST stay affiliated_exempt_org!
        {
            "filing_id": "F-2024",
            "ein": "350883520",
            "part": "II",
            "source_element": "IdRelatedTaxExemptOrgGrp",
            "organization_name": "Fiscal Sponsorship Coalition Inc",
            "related_ein_raw": "",
            "related_ein_status": "absent",
            "exempt_code_section_raw": "501C3",
            "controlled_organization": False,
            "entry_ordinal": 3,
            "native_entry_json": '{"tag":"{http://www.irs.gov/efile}BusinessNameLine1Txt","text":"Fiscal Sponsorship Project Coalition"}',
        },
        # 4) Explicit passive "Fiscally sponsored project" -> emits fiscally_sponsored_by (related -> filer)!
        {
            "filing_id": "F-2024",
            "ein": "350883520",
            "part": "II",
            "source_element": "IdRelatedTaxExemptOrgGrp",
            "organization_name": "Sponsored Community Project",
            "related_ein_raw": "521234567",
            "related_ein_status": "reported",
            "exempt_code_section_raw": "501C3",
            "controlled_organization": False,
            "entry_ordinal": 4,
            "native_entry_json": '{"tag":"{http://www.irs.gov/efile}PrimaryActivitiesTxt","text":"Fiscally sponsored education initiative"}',
        },
    ]
    sr_schema = pa.schema(
        [
            pa.field("filing_id", pa.string()),
            pa.field("ein", pa.string()),
            pa.field("part", pa.string()),
            pa.field("source_element", pa.string()),
            pa.field("organization_name", pa.string()),
            pa.field("related_ein_raw", pa.string()),
            pa.field("related_ein_status", pa.string()),
            pa.field("exempt_code_section_raw", pa.string()),
            pa.field("controlled_organization", pa.bool_()),
            pa.field("entry_ordinal", pa.int64()),
            pa.field("native_entry_json", pa.string()),
        ]
    )
    sr_pin = _pin_parquet(
        tmp_path / "sr.parquet", pa.Table.from_pylist(sr_rows, schema=sr_schema)
    )
    fl_pin = _pin_parquet(tmp_path / "fl.parquet", filings)
    out = ScheduleRConnector().extract(
        ConnectorContext(
            as_of=AS_OF,
            base_tables=base_tables,
            scratch_dir=tmp_path / "scratch",
            input_pins={"schedule_r": sr_pin, "irs990_filings": fl_pin},
        )
    )
    rels = out.rel_claim.to_pylist()
    by_rel = {
        (r["relationship_type"], r["subject_identifier"], r["object_identifier"])
        for r in rels
    }
    assert ("affiliated_exempt_org", "SAMFILER1111", "SAMEXMPT2222") in by_rel
    assert ("affiliated_exempt_org", "SAMFILER1111", "SAMCTRLD3333") in by_rel
    assert ("fiscally_sponsored_by", "SAMSPONS4444", "SAMFILER1111") in by_rel
    # Only the explicit passive row triggered fiscally_sponsored_by; org-name mention stayed affiliated_exempt_org!
    assert (
        sum(1 for r in rels if r["relationship_type"] == "fiscally_sponsored_by") == 1
    )
    coalition = [
        r
        for r in rels
        if r["object_mention_text"] == "Fiscal Sponsorship Coalition Inc"
    ]
    assert (
        len(coalition) == 1
        and coalition[0]["relationship_type"] == "affiliated_exempt_org"
    )


def test_p1_5_multi_partition_pins_directory_rejection_and_deterministic_arg_min_tiebreak(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """P1-5 regression:
    (a) multi-partition concrete file pins (schedule_r:2023 + schedule_r:2024) union cleanly
        with per-partition source_sha256 and all pins preserved in output.source_pins,
    (b) unverified directory pins are refused fail-closed,
    (c) same-year same-entry_ordinal ties pick the lexicographically smallest filing_id
        deterministically regardless of input row ordering.
    """
    _apply_stream_3c_fragment(monkeypatch)
    base_tables = _write_base_orgs(tmp_path / "base")
    sr_schema = pa.schema(
        [
            pa.field("filing_id", pa.string()),
            pa.field("ein", pa.string()),
            pa.field("part", pa.string()),
            pa.field("source_element", pa.string()),
            pa.field("organization_name", pa.string()),
            pa.field("related_ein_raw", pa.string()),
            pa.field("related_ein_status", pa.string()),
            pa.field("exempt_code_section_raw", pa.string()),
            pa.field("controlled_organization", pa.bool_()),
            pa.field("entry_ordinal", pa.int64()),
            pa.field("native_entry_json", pa.string()),
        ]
    )

    fl_2023 = _pin_parquet(
        tmp_path / "fl_2023.parquet",
        pa.Table.from_pylist(
            [
                {
                    "filing_id": "F-2023-B",
                    "ein": "350883520",
                    "organization_name": "Civic Foundation Alpha",
                    "tax_year": "2023",
                    "tax_period_begin": "2023-01-01",
                    "tax_period_end": "2023-12-31",
                    "submission_year": 2024,
                },
                {
                    "filing_id": "F-2023-A",
                    "ein": "350883520",
                    "organization_name": "Civic Foundation Alpha",
                    "tax_year": "2023",
                    "tax_period_begin": "2023-01-01",
                    "tax_period_end": "2023-12-31",
                    "submission_year": 2024,
                },
            ]
        ),
    )
    fl_2024 = _pin_parquet(
        tmp_path / "fl_2024.parquet",
        pa.Table.from_pylist(
            [
                {
                    "filing_id": "F-2024-Z",
                    "ein": "350883520",
                    "organization_name": "Civic Foundation Alpha",
                    "tax_year": "2024",
                    "tax_period_begin": "2024-01-01",
                    "tax_period_end": "2024-12-31",
                    "submission_year": 2025,
                },
            ]
        ),
    )
    # Reverse filing_id order in sr_2023 ("F-2023-B" before "F-2023-A", both entry_ordinal=1!)
    sr_2023 = _pin_parquet(
        tmp_path / "sr_2023.parquet",
        pa.Table.from_pylist(
            [
                {
                    "filing_id": "F-2023-B",
                    "ein": "350883520",
                    "part": "II",
                    "source_element": "IdRelatedTaxExemptOrgGrp",
                    "organization_name": "Sister Charity Beta",
                    "related_ein_raw": "843803269",
                    "related_ein_status": "reported",
                    "exempt_code_section_raw": "501C4",
                    "controlled_organization": False,
                    "entry_ordinal": 1,
                    "native_entry_json": "{}",
                },
                {
                    "filing_id": "F-2023-A",
                    "ein": "350883520",
                    "part": "II",
                    "source_element": "IdRelatedTaxExemptOrgGrp",
                    "organization_name": "Sister Charity Beta",
                    "related_ein_raw": "843803269",
                    "related_ein_status": "reported",
                    "exempt_code_section_raw": "501C3",
                    "controlled_organization": False,
                    "entry_ordinal": 1,
                    "native_entry_json": "{}",
                },
            ],
            schema=sr_schema,
        ),
    )
    sr_2024 = _pin_parquet(
        tmp_path / "sr_2024.parquet",
        pa.Table.from_pylist(
            [
                {
                    "filing_id": "F-2024-Z",
                    "ein": "350883520",
                    "part": "II",
                    "source_element": "IdRelatedTaxExemptOrgGrp",
                    "organization_name": "Sister Charity Beta",
                    "related_ein_raw": "843803269",
                    "related_ein_status": "reported",
                    "exempt_code_section_raw": "501C3",
                    "controlled_organization": False,
                    "entry_ordinal": 1,
                    "native_entry_json": "{}",
                },
            ],
            schema=sr_schema,
        ),
    )

    conn = ScheduleRConnector()
    out = conn.extract(
        ConnectorContext(
            as_of=AS_OF,
            base_tables=base_tables,
            scratch_dir=tmp_path / "scratch",
            input_pins={
                "schedule_r:2023": sr_2023,
                "schedule_r:2024": sr_2024,
                "irs990_filings:2023": fl_2023,
                "irs990_filings:2024": fl_2024,
            },
        )
    )
    assert len(out.source_pins) == 4
    _validate_connector_output_duckdb(
        conn,
        out,
        allowed_source_shas=frozenset(p.sha256 for p in out.source_pins),
        allow_tier2_mint=False,
    )
    rels = out.rel_claim.to_pylist()
    assert len(rels) == 1
    assert rels[0]["observation_count"] == 3
    assert rels[0]["valid_from"] == date(2023, 1, 1)
    assert rels[0]["valid_through"] == date(2024, 12, 31)
    # Deterministic struct_pack tie-break picks "F-2023-A" (and its "501C3" & sr_2023 sha256) over "F-2023-B"!
    assert '"filing_id":"F-2023-A"' in rels[0]["evidence_locator"]
    assert "section=501C3" in rels[0]["role_detail"]
    assert rels[0]["source_sha256"] == sr_2023.sha256

    # Unverified directory pin MUST fail closed!
    bad_dir = tmp_path / "unverified_dir"
    bad_dir.mkdir()
    bad_pin = ConnectorInputPin(
        system="ein",
        provenance="retained",
        path=bad_dir,
        sha256="0" * 64,
        observed_at="2026-12-23T00:00:00Z",
        scope="directory should fail",
    )
    with pytest.raises(ValueError, match="unverified directory pin"):
        conn.extract(
            ConnectorContext(
                as_of=AS_OF,
                base_tables=base_tables,
                scratch_dir=tmp_path / "scratch2",
                input_pins={"schedule_r": bad_pin, "irs990_filings": fl_2023},
            )
        )
