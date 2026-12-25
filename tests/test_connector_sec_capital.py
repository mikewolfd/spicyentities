"""Unit & Stage 1-4 integration tests for SEC Capital Markets connector (ADV + DERA 3/4/5, 13F, N-CEN, Form D)."""

from __future__ import annotations

import json
from datetime import date
from decimal import Decimal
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
    StatutoryWallViolationError,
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
from spicyentities.connectors.sec_capital import (
    RULING_ADV_INDIVIDUAL_HELD,
    RULING_FORMD_RELATED_INTERNAL,
    SEC_ADV_ASSERTER,
    SEC_CAPITAL_VISUAL_REVIEW_REF,
    SEC_DERA_13F_ASSERTER,
    SEC_DERA_NCEN_ASSERTER,
    SecCapitalConnector,
)
from spicyentities.fixtures import write_fixture_ledger
from spicyentities.ledger import copy_ledger, issue
from spicyentities.rulings import Ruling
from tests.test_connector_engine import _OfflineDdkBackend

REPO_ROOT = Path(__file__).resolve().parents[1]
STREAM_3C_FRAGMENT = (
    REPO_ROOT / "src" / "spicyentities" / "connectors" / "fragments" / "stream_3c.json"
)
AS_OF = date(2026, 12, 23)


def _pin_parquet(path: Path, table: pa.Table, *, system: str) -> ConnectorInputPin:
    path.parent.mkdir(parents=True, exist_ok=True)
    pq.write_table(table, path)
    return ConnectorInputPin(
        system=system,
        provenance="retained",
        path=path,
        sha256=sha256(path.read_bytes()).hexdigest(),
        observed_at="2026-12-23T00:00:00Z",
        scope=f"Wave 3C SEC capital test fixture ({system})",
    )


def _apply_stream_3c_fragment(monkeypatch: pytest.MonkeyPatch) -> dict:
    """Apply stream_3c.json declarations in-memory (simulating serialized 3-INT)."""
    frag = json.loads(STREAM_3C_FRAGMENT.read_text(encoding="utf-8"))
    g = frag["guards_py"]

    merged_sys = {**guards.SYSTEM_DEFINITIONS, "sec_crd": None, "sec_adv_file": None}
    merged_sys.pop("sec_adv_owner", None)
    merged_local = {
        **guards.LOCAL_GRAMMARS,
        "sec_crd": r"^[1-9][0-9]{0,7}$",
        "sec_adv_file": r"^80[12]-[1-9][0-9]{0,6}$",
    }
    merged_kinds = {
        **guards.SYSTEM_KINDS,
        "sec_crd": "organization",
        "sec_adv_file": "organization",
    }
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
        if hasattr(mod, "SYSTEM_DEFINITIONS"):
            monkeypatch.setattr(mod, "SYSTEM_DEFINITIONS", merged_sys)
        if hasattr(mod, "LOCAL_GRAMMARS"):
            monkeypatch.setattr(mod, "LOCAL_GRAMMARS", merged_local)
        if hasattr(mod, "SYSTEM_KINDS"):
            monkeypatch.setattr(mod, "SYSTEM_KINDS", merged_kinds)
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


def _write_base_tables(root: Path) -> dict[str, Path]:
    root.mkdir(parents=True, exist_ok=True)
    orgs_path = root / "organizations.parquet"
    ids_path = root / "entity-identifiers.parquet"
    pq.write_table(
        pa.table(
            {
                "org_id": ["org-acme-sec", "org-fund-trust", "org-comgr"],
                "canonical_name": [
                    "Acme Public Corp",
                    "Vanguard Index Funds",
                    "CoManager Capital Inc",
                ],
                "state": ["NY", "PA", "NY"],
                "status": ["active"] * 3,
                "audience": ["publishable"] * 3,
            }
        ),
        orgs_path,
    )
    pq.write_table(
        pa.table(
            {
                "entity_kind": ["organization"] * 3,
                "org_id": ["org-acme-sec", "org-fund-trust", "org-comgr"],
                "source_system": ["sec", "sec", "sec"],
                "source_identifier": ["0000100001", "0000036405", "0001086364"],
                "is_primary": [True, True, True],
                "valid_from": pa.array([None] * 3, type=pa.date32()),
                "valid_through": pa.array([None] * 3, type=pa.date32()),
            }
        ),
        ids_path,
    )
    return {"linked/organizations": orgs_path, "linked/entity-identifiers": ids_path}


def test_sec_capital_all_feeds_privacy_walls_and_duckdb_validation(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _apply_stream_3c_fragment(monkeypatch)
    conn = SecCapitalConnector()
    assert isinstance(conn, ConnectorSpec)
    assert conn.raw_visual_review_ref == SEC_CAPITAL_VISUAL_REVIEW_REF
    assert validate_connector_registration(conn) == []

    base_tables = _write_base_tables(tmp_path / "base")

    # 1) SEC FOIA ADV Firms + Schedule A/B
    firms_pin = _pin_parquet(
        tmp_path / "sec_adv_firms.parquet",
        pa.table(
            {
                "crd_number": ["104518", "107105", "288378"],
                "adv_file_number": ["801-48408", "801-56972", "802-74518"],
                "adviser_type": ["RIA", "RIA", "ERA"],
                "legal_name": [
                    "Acme Public Corp",
                    "Acme Parent Adviser LLC",
                    "Peak Venture ERA LP",
                ],
                "dba_name": [None, "Acme Parent Advisers", None],
                "cik": ["0000100001", None, None],
                "lei": [None, None, None],
                "state": ["NY", "NY", "CA"],
                "country": ["US", "US", "US"],
            }
        ),
        system="sec_crd",
    )
    sched_a_pin = _pin_parquet(
        tmp_path / "sec_adv_schedule_a.parquet",
        pa.table(
            {
                "crd_number": ["104518", "104518", "288378"],
                "owner_type_code": ["DE", "I", "FE"],
                "owner_org_name": ["Acme Parent Adviser LLC", None, "Cayman GP Ltd"],
                "owner_crd_number": ["107105", None, None],
                "owner_record_sha256": ["a" * 64, "b" * 64, "c" * 64],
                "ownership_code_raw": ["E", "D", "C"],
                "ownership_range": [">=75%", "50%-75%", "25%-50%"],
                "ownership_min_pct": pa.array(
                    [Decimal("75.00"), Decimal("50.00"), Decimal("25.00")],
                    type=pa.decimal128(5, 2),
                ),
                "ownership_max_pct": pa.array(
                    [Decimal("100.00"), Decimal("75.00"), Decimal("50.00")],
                    type=pa.decimal128(5, 2),
                ),
                "control_person": [True, True, True],
                "is_natural_person": [False, True, False],
                "observed_at": ["2026-04-01T00:00:00Z"] * 3,
            }
        ),
        system="sec_crd",
    )
    sched_b_pin = _pin_parquet(
        tmp_path / "sec_adv_schedule_b.parquet",
        pa.table(
            {
                "crd_number": ["104518"],
                "owner_type_code": ["DE"],
                "owner_org_name": ["Ultimate Offshore Parent Inc"],
                "owner_crd_number": [None],
                "owner_record_sha256": ["d" * 64],
                "ownership_code_raw": ["E"],
                "ownership_range": [">=75%"],
                "control_person": [True],
                "is_natural_person": [False],
                "observed_at": ["2026-04-01T00:00:00Z"],
            }
        ),
        system="sec_crd",
    )

    # 2) SEC DERA Form 3/4/5 (SUBMISSION + REPORTINGOWNER ONLY)
    f345_pin = _pin_parquet(
        tmp_path / "sec_dera_form345_owners.parquet",
        pa.table(
            {
                "quarter": ["2026q2", "2026q2", "2026q2"],
                "accession_number": [
                    "0001-26-000001",
                    "0001-26-000002",
                    "0001-26-000003",
                ],
                "filing_date": ["2026-04-15", "2026-04-16", "2026-04-17"],
                "document_type": ["4", "4", "4"],
                "issuer_cik": ["0000100001", "0000100001", "0000100001"],
                "issuer_name": ["Acme Public Corp"] * 3,
                "owner_cik": ["0009000001", "0009000002", "0009000003"],
                "owner_name": [
                    "HARRIS STAYCE D /CA/",
                    "SMITH FAMILY TRUST",
                    "DOE PRIVATE TENPCT",
                ],
                "is_director": [True, False, False],
                "is_officer": [True, False, False],
                "is_ten_percent_owner": [True, True, True],
                "is_other": [False, False, False],
                "officer_title": ["CEO", None, None],
                "other_text": [None, None, None],
            }
        ),
        system="sec",
    )

    # 3) SEC DERA Form 13F (manager hierarchy only)
    f13_pin = _pin_parquet(
        tmp_path / "sec_dera_13f_managers.parquet",
        pa.table(
            {
                "quarter": ["2026q2"],
                "accession_number": ["0000950123-26-000010"],
                "filing_date": ["2026-05-15"],
                "report_period": ["2026-03-31"],
                "submission_type": ["13F-HR"],
                "filing_manager_cik": ["0000100001"],
                "filing_manager_name": ["Acme Public Corp"],
                "filing_manager_crd": ["104518"],
                "other_manager_source": ["OTHERMANAGER"],
                "other_manager_cik": ["0001086364"],
                "other_manager_name": ["CoManager Capital Inc"],
                "other_manager_crd": [None],
                "sequence_number": ["1"],
            }
        ),
        system="sec",
    )

    # 4) SEC DERA Form N-CEN (fund -> adviser)
    ncen_pin = _pin_parquet(
        tmp_path / "sec_dera_ncen_funds.parquet",
        pa.table(
            {
                "quarter": ["2026q2"],
                "accession_number": ["0001145549-26-000100"],
                "filing_date": ["2026-05-01"],
                "registrant_cik": ["0000036405"],
                "registrant_name": ["Vanguard Index Funds"],
                "series_id": ["S000002839"],
                "series_name": ["Vanguard 500 Index Fund"],
                "service_provider_role": ["adviser"],
                "provider_name": ["Acme Parent Adviser LLC"],
                "provider_crd": ["107105"],
                "provider_cik": [None],
                "provider_lei": [None],
            }
        ),
        system="sec",
    )

    # 5) SEC DERA Form D (ISSUERS PREVIOUSNAMES + privacy-walled RELATEDPERSONS audit)
    formd_pin = _pin_parquet(
        tmp_path / "sec_dera_formd_issuers.parquet",
        pa.table(
            {
                "quarter": ["2026q2"],
                "accession_number": ["0001999999-26-000005"],
                "filing_date": ["2026-04-20"],
                "issuer_cik": ["0000100001"],
                "entity_name": ["Acme Public Corp"],
                "previous_names_json": ['["Old Acme Holdings Inc", "Acme Beta LLC"]'],
            }
        ),
        system="sec",
    )
    formd_rp_pin = _pin_parquet(
        tmp_path / "sec_dera_formd_rp.parquet",
        pa.table(
            {
                "accession_number": ["0001999999-26-000005"],
                "role": ["Executive Officer"],
            }
        ),
        system="sec",
    )

    ctx = ConnectorContext(
        as_of=AS_OF,
        base_tables=base_tables,
        scratch_dir=tmp_path / "scratch",
        input_pins={
            "sec_adv_firms": firms_pin,
            "sec_adv_schedule_a": sched_a_pin,
            "sec_adv_schedule_b": sched_b_pin,
            "sec_dera_form345_owners": f345_pin,
            "sec_dera_13f_managers": f13_pin,
            "sec_dera_ncen_funds": ncen_pin,
            "sec_dera_formd_issuers": formd_pin,
            "sec_dera_formd_related_persons": formd_rp_pin,
        },
    )
    out = conn.extract(ctx)
    for attr, schema in CONNECTOR_SCHEMAS.items():
        validate_arrow_table_schema(
            getattr(out, attr), schema, label=f"sec_capital.{attr}"
        )

    _validate_connector_output_duckdb(
        conn,
        out,
        allowed_source_shas=frozenset(p.sha256 for p in out.source_pins),
        allow_tier2_mint=False,
    )
    assert conn.mint_tier == "tier1_minted"
    _assert_zero_open_held_keys_collision(out)

    # Verify ADV corroborated CIK attachment (`104518` & `801-48408` onto base `sec:0000100001`) + new ERA `802-74518`!
    id_claims = {
        (
            r["anchor_system"],
            r["anchor_identifier"],
            r["source_system"],
            r["source_identifier"],
        )
        for r in out.id_claim.to_pylist()
    }
    assert ("sec", "0000100001", "sec_crd", "104518") in id_claims
    assert ("sec", "0000100001", "sec_adv_file", "801-48408") in id_claims
    assert ("sec_crd", "288378", "sec_adv_file", "802-74518") in id_claims

    # Hard privacy wall: ZERO DE/FE/I='I' or Form D RELATEDPERSONS in entity_obs or publishable rel_claim!
    obs = out.entity_obs.to_pylist()
    assert not any(
        r["anchor_system"] == "sec_crd" and r["entity_kind"] == "person" for r in obs
    )
    rels = out.rel_claim.to_pylist()
    assert not any(
        r["asserted_by"] == SEC_ADV_ASSERTER
        and (r["subject_kind"] == "person" or r["object_kind"] == "person")
        for r in rels
    )
    # Schedule A publishable org->org edge preserves raw code=E and range=>=75%
    adv_pub = [
        r
        for r in rels
        if r["relationship_type"] == "sec_adv_direct_owner_of"
        and r["audience"] == "publishable"
    ]
    assert len(adv_pub) == 1
    assert "code=E;range=>=75%" in adv_pub[0]["role_detail"]

    # Section 16 privacy wall: Harris director/officer=publishable, Harris 10%=internal, trust=internal, private 10%=internal!
    f345_rels = {
        (r["subject_identifier"], r["relationship_type"]): r["audience"]
        for r in rels
        if r["asserted_by"] == "sec:forms345"
    }
    assert f345_rels[("0009000001", "director_of")] == "publishable"
    assert f345_rels[("0009000001", "officer_of")] == "publishable"
    assert f345_rels[("0009000001", "ten_percent_owner_of")] == "internal_evidence_only"
    assert f345_rels[("0009000002", "ten_percent_owner_of")] == "internal_evidence_only"
    assert f345_rels[("0009000003", "ten_percent_owner_of")] == "internal_evidence_only"

    # 13F & N-CEN publishable edges verified!
    assert any(
        r["asserted_by"] == SEC_DERA_13F_ASSERTER
        and r["relationship_type"] == "sec_13f_manager_of"
        and r["audience"] == "publishable"
        for r in rels
    )
    assert any(
        r["asserted_by"] == SEC_DERA_NCEN_ASSERTER
        and r["relationship_type"] == "sec_ncen_adviser_of"
        and r["audience"] == "publishable"
        for r in rels
    )

    # Form D PREVIOUSNAMES emitted as label_kind='former' onto base sec:0000100001!
    former_lbls = {
        r["label"]
        for r in out.label_claim.to_pylist()
        if r["label_kind"] == "former" and r["anchor_identifier"] == "0000100001"
    }
    assert former_lbls == {"Old Acme Holdings Inc", "Acme Beta LLC"}

    # Review queue contains ONLY internal_evidence_only holds on mention handles!
    jq = out.judgement_or_queue.to_pylist()
    assert {r["ruling"] for r in jq} == {
        RULING_ADV_INDIVIDUAL_HELD,
        RULING_FORMD_RELATED_INTERNAL,
    }
    assert all(
        r["audience"] == "internal_evidence_only"
        and r["left_source_system"] == "person_mention"
        and r["right_source_system"] is None
        for r in jq
    )


def test_sec_capital_refuses_forbidden_infotable_pii_and_trade_columns(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _apply_stream_3c_fragment(monkeypatch)
    base_tables = _write_base_tables(tmp_path / "base")

    bad_13f = _pin_parquet(
        tmp_path / "bad13f.parquet", pa.table({"cusip": ["037833100"]}), system="sec"
    )
    with pytest.raises(StatutoryWallViolationError, match="INFOTABLE"):
        SecCapitalConnector().extract(
            ConnectorContext(
                as_of=AS_OF,
                base_tables=base_tables,
                scratch_dir=tmp_path / "s1",
                input_pins={"sec_dera_13f_managers": bad_13f},
            )
        )

    bad_f345 = _pin_parquet(
        tmp_path / "bad345.parquet",
        pa.table({"trade_value_usd": [100.0]}),
        system="sec",
    )
    with pytest.raises(StatutoryWallViolationError, match="PII/holdings/trade"):
        SecCapitalConnector().extract(
            ConnectorContext(
                as_of=AS_OF,
                base_tables=base_tables,
                scratch_dir=tmp_path / "s2",
                input_pins={"sec_dera_form345_owners": bad_f345},
            )
        )

    bad_fd = _pin_parquet(
        tmp_path / "badfd.parquet", pa.table({"street1": ["42 Home Rd"]}), system="sec"
    )
    with pytest.raises(StatutoryWallViolationError, match="residential PII"):
        SecCapitalConnector().extract(
            ConnectorContext(
                as_of=AS_OF,
                base_tables=base_tables,
                scratch_dir=tmp_path / "s3",
                input_pins={"sec_dera_formd_related_persons": bad_fd},
            )
        )


def test_sec_capital_full_stage4_run_connectors_and_zero_private_paths(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """End-to-end Stage 1-4 connector_engine.run_connectors() verification against frozen DDK fixture snapshot."""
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
    base = load_base_snapshot(snap_dir, expected_lock_sha256=manifest.lock_sha256)

    # Fixture publishable SEC issuer: 0000999901
    firms_pin = _pin_parquet(
        root / "pins/firms.parquet",
        pa.table(
            {
                "crd_number": ["288378"],
                "adv_file_number": ["802-74518"],
                "adviser_type": ["ERA"],
                "legal_name": ["Peak Venture ERA LP"],
                "dba_name": [None],
                "cik": [None],
                "lei": [None],
                "state": ["CA"],
                "country": ["US"],
            }
        ),
        system="sec_crd",
    )
    sched_a_pin = _pin_parquet(
        root / "pins/sched_a.parquet",
        pa.table(
            {
                "crd_number": ["288378"],
                "owner_type_code": ["I"],
                "owner_org_name": [None],
                "owner_crd_number": [None],
                "owner_record_sha256": ["e" * 64],
                "ownership_code_raw": ["D"],
                "ownership_range": ["50%-75%"],
                "control_person": [True],
                "is_natural_person": [True],
                "observed_at": ["2026-04-01T00:00:00Z"],
            }
        ),
        system="sec_crd",
    )
    formd_pin = _pin_parquet(
        root / "pins/formd.parquet",
        pa.table(
            {
                "quarter": ["2026q2"],
                "accession_number": ["0001999999-26-000005"],
                "filing_date": ["2026-04-20"],
                "issuer_cik": ["0000999901"],
                "entity_name": ["Fixture Issuer"],
                "previous_names_json": ['["Fixture Former Name Corp"]'],
            }
        ),
        system="sec",
    )

    run_ledger = copy_ledger(root / "run-ledger", ledger_tail)
    issue([("organization", "sec_crd", "288378")], path=run_ledger)

    conn = SecCapitalConnector(
        input_pins={
            "sec_adv_firms": firms_pin,
            "sec_adv_schedule_a": sched_a_pin,
            "sec_dera_formd_issuers": formd_pin,
        }
    )
    build_res = run_connectors(
        base,
        [conn],
        output_dir=root / "engine-out",
        ledger=run_ledger,
        options=EngineOptions(as_of=AS_OF, run_precision_gate=False),
    )

    con = duckdb.connect(":memory:")
    try:
        con.register(
            "ids",
            con.read_parquet(
                str(build_res.tables_dir / "linked/entity-identifiers.parquet")
            ),
        )
        con.register(
            "lbl",
            con.read_parquet(
                str(build_res.tables_dir / "linked/entity-labels.parquet")
            ),
        )
        con.register(
            "rq",
            con.read_parquet(str(build_res.tables_dir / "linked/review-queue.parquet")),
        )

        crd_rows = con.execute(
            "SELECT org_id, audience FROM ids WHERE source_system = 'sec_crd' AND source_identifier = '288378'"
        ).fetchall()
        assert len(crd_rows) == 1 and crd_rows[0][1] == "publishable"
        adv_rows = con.execute(
            "SELECT org_id, audience FROM ids WHERE source_system = 'sec_adv_file' AND source_identifier = '802-74518'"
        ).fetchall()
        assert adv_rows == crd_rows
        former = con.execute(
            "SELECT label FROM lbl WHERE label_kind = 'former' AND label = 'Fixture Former Name Corp'"
        ).fetchall()
        assert former == [("Fixture Former Name Corp",)]
        held_indiv = con.execute(
            "SELECT COUNT(*) FROM rq WHERE ruling = ?", [RULING_ADV_INDIVIDUAL_HELD]
        ).fetchone()[0]
        assert held_indiv == 1
    finally:
        con.close()

    # Zero private paths check across all Stream 3C spicyentities files!
    home_name = Path.home().name
    forbidden = (
        "/" + "Users/",
        "/" + "home/",
        "/" + "private/var",
        "." + "gemini",
        "anti" + "gravity",
        home_name,
    )
    for rel_path in (
        "src/spicyentities/connectors/sec_capital.py",
        "src/spicyentities/connectors/schedule_r.py",
        "src/spicyentities/connectors/fragments/stream_3c.json",
        "tests/test_connector_sec_capital.py",
        "tests/test_connector_schedule_r.py",
    ):
        text = (REPO_ROOT / rel_path).read_text(encoding="utf-8")
        for token in forbidden:
            msg = f"Forbidden private path token {token!r} in {rel_path}"
            assert token not in text, msg


def test_p0_1_sql_privacy_and_ein_guards_fail_closed_across_entity_and_projected_tables() -> (
    None
):
    """P0-1 regression: verify all 3 stream_3c.json SQL guards catch leaks in BOTH
    entity_relationships AND projected_relationships (${object}), including 1-hop
    entity_redirects, NULL/publishable audiences, related_person_row/sec-formd-rp:
    markers, and entity_identifiers(ein, is_primary=TRUE).
    """
    frag = json.loads(STREAM_3C_FRAGMENT.read_text(encoding="utf-8"))
    guards_by_name = {
        g["name"]: g["query"].replace("${object}", "projected_relationships")
        for g in frag["guards_py"]["sql_guards"]
    }

    con = duckdb.connect(":memory:")
    try:
        con.execute("""
            CREATE TABLE people (person_id VARCHAR);
            CREATE TABLE entity_redirects (superseded_id VARCHAR, entity_kind VARCHAR, current_id VARCHAR, reason VARCHAR);
            CREATE TABLE entity_identifiers (
                entity_kind VARCHAR, org_id VARCHAR, person_id VARCHAR,
                source_system VARCHAR, source_identifier VARCHAR, is_primary BOOLEAN
            );
            CREATE TABLE entity_relationships (
                relationship_key VARCHAR, relationship_type VARCHAR,
                subject_kind VARCHAR, subject_system VARCHAR, subject_identifier VARCHAR,
                object_kind VARCHAR, object_system VARCHAR, object_identifier VARCHAR,
                role_detail VARCHAR, asserted_by VARCHAR, evidence_locator VARCHAR, audience VARCHAR
            );
            CREATE TABLE projected_relationships (
                relationship_key VARCHAR,
                subject_kind VARCHAR, subject_system VARCHAR, subject_identifier VARCHAR, subject_entity_id VARCHAR,
                object_kind VARCHAR, object_system VARCHAR, object_identifier VARCHAR, object_entity_id VARCHAR,
                role_detail VARCHAR, asserted_by VARCHAR, audience VARCHAR
            );
            CREATE TABLE entity_judgements (
                retracted_at TIMESTAMP, judgement VARCHAR,
                left_source_system VARCHAR, right_source_system VARCHAR
            );
        """)
        # Clean baseline -> all 3 guards return 0, including a clean corp-to-corp ADV edge
        # touching a person -> org S8_REKINDED corporate org (P1-R2-1 regression)!
        con.execute("INSERT INTO people VALUES ('person:001')")
        con.execute("""
            INSERT INTO entity_redirects VALUES
            ('org:old_rekind', 'organization', 'person:001', 'rekinded'),
            ('person:old_cantor', 'person', 'org:cantor', 'rekinded')
        """)
        con.execute("""
            INSERT INTO entity_identifiers VALUES
            ('organization', 'org:old_rekind', NULL, 'sec_crd', '999', TRUE),
            ('organization', 'org:cantor', NULL, 'sec_crd', '134', TRUE),
            ('organization', 'org:ok', NULL, 'sec_crd', '104518', TRUE),
            ('organization', 'org:ok', NULL, 'ein', '123456789', FALSE)
        """)
        con.execute("""
            INSERT INTO entity_relationships VALUES
            ('rk-adv-clean', 'sec_adv_direct_owner_of', 'person', 'person_mention', 'sec-adv-indiv:1',
             'organization', 'sec_crd', '104518', 'schedule=A', 'sec:foia-adv-schedule-ab', 'loc', 'internal_evidence_only'),
            ('rk-adv-cantor-clean', 'sec_adv_direct_owner_of', 'organization', 'sec_crd', '134',
             'organization', 'sec_crd', '104518', 'schedule=A', 'sec:foia-adv-schedule-ab', 'loc-cantor', 'publishable'),
            ('rk-fd-clean', 'director_of', 'person', 'person_mention', 'sec-formd-rp:abc',
             'organization', 'sec', '0000100001', 'related_person_row', 'sec:forms345',
             'spicy-regs:sec_dera_formd_issuers#{"related_person_row":1}', 'internal_evidence_only')
        """)
        con.execute("""
            INSERT INTO projected_relationships VALUES
            ('rk-adv-clean', 'person', 'person_mention', 'sec-adv-indiv:1', 'person:001',
             'organization', 'sec_crd', '104518', 'org:ok', 'schedule=A',
             'sec:foia-adv-schedule-ab', 'internal_evidence_only'),
            ('rk-adv-cantor-clean', 'organization', 'sec_crd', '134', 'org:cantor',
             'organization', 'sec_crd', '104518', 'org:ok', 'schedule=A',
             'sec:foia-adv-schedule-ab', 'publishable'),
            ('rk-fd-clean', 'person', 'person_mention', 'sec-formd-rp:abc', 'sec-formd-rp:abc',
             'organization', 'sec', '0000100001', 'org:ok', 'related_person_row',
             'sec:forms345', 'internal_evidence_only')
        """)
        for gname, sql in guards_by_name.items():
            assert con.execute(sql).fetchone()[0] == 0, f"{gname} false positive"

        # 1) ADV individual leak via org -> person rekind on entity_relationships (NULL audience!) + projected leak
        con.execute("""
            INSERT INTO entity_relationships VALUES
            ('rk-adv-leak-1', 'sec_adv_direct_owner_of', 'organization', 'sec_crd', '999',
             'organization', 'sec_crd', '104518', 'schedule=A', 'sec:foia-adv-schedule-ab', 'loc2', NULL)
        """)
        assert (
            con.execute(
                guards_by_name["guard:sec-adv-individuals-internal"]
            ).fetchone()[0]
            == 1
        )
        con.execute("""
            INSERT INTO projected_relationships VALUES
            ('rk-adv-leak-2', 'organization', 'sec_crd', '999', 'org:old_rekind',
             'organization', 'sec_crd', '104518', 'org:ok', 'schedule=A',
             'sec:foia-adv-schedule-ab', 'publishable')
        """)
        assert (
            con.execute(
                guards_by_name["guard:sec-adv-individuals-internal"]
            ).fetchone()[0]
            == 2
        )

        # 2) Form D related_person_row / sec-formd-rp: leak in entity_relationships, joined projected row,
        #    AND direct projected_relationships.subject_identifier='sec-formd-rp:...' (P2-R2-2)!
        con.execute("""
            INSERT INTO entity_relationships VALUES
            ('rk-fd-leak-1', 'director_of', 'person', 'person_mention', 'sec-formd-rp:leak1',
             'organization', 'sec', '0000100001', NULL, 'sec:forms345',
             'spicy-regs:sec_dera_formd_issuers#{"related_person_row":2}', 'publishable')
        """)
        assert (
            con.execute(
                guards_by_name["guard:sec-formd-relatedpersons-internal"]
            ).fetchone()[0]
            == 1
        )
        con.execute("""
            INSERT INTO projected_relationships VALUES
            ('rk-fd-leak-1', 'person', 'sec_person', '0009999999', 'person:001',
             'organization', 'sec', '0000100001', 'org:ok', NULL, 'sec:forms345', NULL)
        """)
        assert (
            con.execute(
                guards_by_name["guard:sec-formd-relatedpersons-internal"]
            ).fetchone()[0]
            == 2
        )
        con.execute("""
            INSERT INTO projected_relationships VALUES
            ('rk-fd-leak-direct-proj', 'person', 'person_mention', 'sec-formd-rp:direct1', NULL,
             'organization', 'sec', '0000100001', 'org:ok', NULL, 'sec:forms345', 'publishable')
        """)
        assert (
            con.execute(
                guards_by_name["guard:sec-formd-relatedpersons-internal"]
            ).fetchone()[0]
            == 3
        )

        # 3) guard:no-ein-merge catches BOTH primary EIN identifier AND positive EIN judgement
        con.execute(
            "INSERT INTO entity_identifiers VALUES ('organization', 'org:bad', NULL, 'ein', '987654321', TRUE)"
        )
        assert con.execute(guards_by_name["guard:no-ein-merge"]).fetchone()[0] == 1
        con.execute(
            "INSERT INTO entity_judgements VALUES (NULL, 'positive', 'ein', 'sam')"
        )
        assert con.execute(guards_by_name["guard:no-ein-merge"]).fetchone()[0] == 2
    finally:
        con.close()


def test_p0_2_sam_anchored_base_org_emits_signature_safe_sec_endpoints(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """P0-2 regression: base org anchored on `sam` with secondary `sec` CIK attaches `id_claim`
    onto `sam:SAMBANK11111`, while Schedule A/B, 13F, and N-CEN edges use signature-allowed
    `sec`/`sec_crd` endpoints (NEVER `sam`), passing strict DuckDB validation.
    """
    _apply_stream_3c_fragment(monkeypatch)
    base_dir = tmp_path / "base"
    base_dir.mkdir(parents=True, exist_ok=True)
    orgs_path = base_dir / "organizations.parquet"
    ids_path = base_dir / "entity-identifiers.parquet"
    pq.write_table(
        pa.table(
            {
                "org_id": ["org-sam-bank", "org-fund-trust", "org-comgr"],
                "canonical_name": [
                    "First Federal SAM Bank Corp",
                    "Vanguard Index Funds",
                    "CoManager Capital Inc",
                ],
                "state": ["NY", "PA", "NY"],
                "status": ["active"] * 3,
                "audience": ["publishable"] * 3,
            }
        ),
        orgs_path,
    )
    pq.write_table(
        pa.table(
            {
                "entity_kind": ["organization"] * 4,
                "org_id": [
                    "org-sam-bank",
                    "org-sam-bank",
                    "org-fund-trust",
                    "org-comgr",
                ],
                "source_system": ["sam", "sec", "sec", "sec"],
                "source_identifier": [
                    "SAMBANK11111",
                    "0000100001",
                    "0000036405",
                    "0001086364",
                ],
                "is_primary": [True, False, True, True],
                "valid_from": pa.array([None] * 4, type=pa.date32()),
                "valid_through": pa.array([None] * 4, type=pa.date32()),
            }
        ),
        ids_path,
    )
    base_tables = {
        "linked/organizations": orgs_path,
        "linked/entity-identifiers": ids_path,
    }

    firms_pin = _pin_parquet(
        tmp_path / "firms.parquet",
        pa.table(
            {
                "crd_number": ["104518", "107105"],
                "adv_file_number": ["801-48408", "801-56972"],
                "adviser_type": ["RIA", "RIA"],
                "legal_name": [
                    "First Federal SAM Bank Corp",
                    "Bank Parent Advisers LLC",
                ],
                "dba_name": [None, None],
                "cik": ["0000100001", None],
                "lei": [None, None],
                "state": ["NY", "NY"],
                "country": ["US", "US"],
            }
        ),
        system="sec_crd",
    )
    sched_a_pin = _pin_parquet(
        tmp_path / "sched_a.parquet",
        pa.table(
            {
                "crd_number": ["104518"],
                "owner_type_code": ["DE"],
                "owner_org_name": ["Bank Parent Advisers LLC"],
                "owner_crd_number": ["107105"],
                "owner_record_sha256": ["a" * 64],
                "ownership_code_raw": ["E"],
                "ownership_range": [">=75%"],
                "control_person": [True],
                "is_natural_person": [False],
                "observed_at": ["2026-04-01T00:00:00Z"],
            }
        ),
        system="sec_crd",
    )
    f13_pin = _pin_parquet(
        tmp_path / "f13.parquet",
        pa.table(
            {
                "quarter": ["2026q2"],
                "accession_number": ["0000950123-26-000010"],
                "filing_date": ["15-MAY-2026"],
                "report_period": ["31-MAR-2026"],
                "submission_type": ["13F-HR"],
                "filing_manager_cik": [None],
                "filing_manager_name": ["First Federal SAM Bank Corp"],
                "filing_manager_crd": ["104518"],
                "other_manager_source": ["OTHERMANAGER"],
                "other_manager_cik": ["0001086364"],
                "other_manager_name": ["CoManager Capital Inc"],
                "other_manager_crd": [None],
                "sequence_number": ["1"],
            }
        ),
        system="sec",
    )
    ncen_pin = _pin_parquet(
        tmp_path / "ncen.parquet",
        pa.table(
            {
                "quarter": ["2026q2"],
                "accession_number": ["0001145549-26-000100"],
                "filing_date": ["01-MAY-2026"],
                "registrant_cik": ["0000036405"],
                "registrant_name": ["Vanguard Index Funds"],
                "series_id": ["S000002839"],
                "series_name": ["Vanguard 500 Index Fund"],
                "service_provider_role": ["adviser"],
                "provider_name": ["First Federal SAM Bank Corp"],
                "provider_crd": ["104518"],
                "provider_cik": [None],
                "provider_lei": [None],
            }
        ),
        system="sec",
    )
    conn = SecCapitalConnector()
    out = conn.extract(
        ConnectorContext(
            as_of=AS_OF,
            base_tables=base_tables,
            scratch_dir=tmp_path / "scratch",
            input_pins={
                "sec_adv_firms": firms_pin,
                "sec_adv_schedule_a": sched_a_pin,
                "sec_dera_13f_managers": f13_pin,
                "sec_dera_ncen_funds": ncen_pin,
            },
        )
    )
    _validate_connector_output_duckdb(
        conn,
        out,
        allowed_source_shas=frozenset(p.sha256 for p in out.source_pins),
        allow_tier2_mint=False,
    )
    id_claims = {
        (
            r["anchor_system"],
            r["anchor_identifier"],
            r["source_system"],
            r["source_identifier"],
        )
        for r in out.id_claim.to_pylist()
    }
    assert ("sam", "SAMBANK11111", "sec_crd", "104518") in id_claims
    assert ("sam", "SAMBANK11111", "sec_adv_file", "801-48408") in id_claims
    rels = out.rel_claim.to_pylist()
    assert len(rels) == 3
    assert all(
        r["subject_system"] != "sam" and r["object_system"] != "sam" for r in rels
    )
    assert all(r["audience"] == "publishable" for r in rels)


def test_p0_3_p0_4_p1_1_p2_3_trust_unknown_dates_span_collapse_ncen_dedup_and_dual_corrob_holds(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Combined targeted regression for P0-3, P0-4, P1-1, and P2-3."""
    _apply_stream_3c_fragment(monkeypatch)
    base_dir = tmp_path / "base"
    base_dir.mkdir(parents=True, exist_ok=True)
    orgs_path = base_dir / "organizations.parquet"
    ids_path = base_dir / "entity-identifiers.parquet"
    redir_path = base_dir / "entity-redirects.parquet"
    people_path = base_dir / "people.parquet"
    pq.write_table(
        pa.table(
            {
                "org_id": ["org-issuer", "org-trust-cur", "org-fund", "org-lei-other"],
                "canonical_name": [
                    "Acme Public Corp",
                    "Alpha Private Holding LP",
                    "Vanguard Index Funds",
                    "Unrelated LEI Holder Corp",
                ],
                "org_kind": [
                    "corporation",
                    "sec_reporting_trust",
                    "corporation",
                    "corporation",
                ],
                "state": ["NY", "DE", "PA", "TX"],
                "status": ["active"] * 4,
                "audience": [
                    "publishable",
                    "internal_evidence_only",
                    "publishable",
                    "publishable",
                ],
            }
        ),
        orgs_path,
    )
    pq.write_table(
        pa.table(
            {
                "entity_kind": [
                    "organization",
                    "organization",
                    "organization",
                    "organization",
                    "person",
                ],
                "org_id": [
                    "org-issuer",
                    "org-trust-old",
                    "org-fund",
                    "org-lei-other",
                    None,
                ],
                "person_id": [None, None, None, None, "person-quar"],
                "source_system": ["sec", "sec", "sec", "lei", "sec_person"],
                "source_identifier": [
                    "0000100001",
                    "0008880001",
                    "0000036405",
                    "5493001KJTIIGC8Y1R12",
                    "0008880003",
                ],
                "is_primary": [True, True, True, True, True],
                "valid_from": pa.array([None] * 5, type=pa.date32()),
                "valid_through": pa.array([None] * 5, type=pa.date32()),
            }
        ),
        ids_path,
    )
    pq.write_table(
        pa.table(
            {
                "superseded_id": ["org-trust-old"],
                "entity_kind": ["organization"],
                "current_id": ["org-trust-cur"],
            }
        ),
        redir_path,
    )
    pq.write_table(
        pa.table(
            {
                "person_id": ["person-quar"],
                "status": ["retired"],
                "audience": ["internal_evidence_only"],
            }
        ),
        people_path,
    )
    base_tables = {
        "linked/organizations": orgs_path,
        "linked/entity-identifiers": ids_path,
        "linked/entity-redirects": redir_path,
        "linked/people": people_path,
    }

    # P2-3: ADV firm failing BOTH cik (state/name mismatch) AND lei corroboration -> 2 distinct mention_ids!
    # P1-1: Duplicate Schedule A rows for same (owner, adviser, valid_from) -> 1 collapsed row (obs=2)!
    firms_pin = _pin_parquet(
        tmp_path / "firms.parquet",
        pa.table(
            {
                "crd_number": ["300001", "300002"],
                "adv_file_number": ["801-30001", "801-30002"],
                "adviser_type": ["RIA", "RIA"],
                "legal_name": ["Mismatch Adviser LLC", "Parent Adviser LLC"],
                "dba_name": [None, None],
                "cik": ["0000100001", None],
                "lei": ["5493001KJTIIGC8Y1R12", None],
                "state": ["CA", "NY"],
                "country": ["US", "US"],
            }
        ),
        system="sec_crd",
    )
    sched_a_pin = _pin_parquet(
        tmp_path / "sched_a.parquet",
        pa.table(
            {
                "crd_number": ["300001", "300001"],
                "owner_type_code": ["DE", "DE"],
                "owner_org_name": ["Parent Adviser LLC", "Parent Adviser LLC"],
                "owner_crd_number": ["300002", "300002"],
                "owner_record_sha256": ["1" * 64, "2" * 64],
                "ownership_code_raw": ["E", "E"],
                "ownership_range": [">=75%", ">=75%"],
                "control_person": [True, True],
                "is_natural_person": [False, False],
                "observed_at": ["15-APR-2026", "2026-04-15"],
            }
        ),
        system="sec_crd",
    )

    # P0-3 + P0-4 + P1-1:
    # - 0008880001: base sec_reporting_trust (via 1-hop redirect!) named "Alpha Private Holding LP" (no trust keyword!) -> forced INTERNAL!
    # - 0008880002: unknown-tier ambiguous owner "SMITH & JONES" (KIND_HELD) -> SKIPPED from entity_obs & rel_claim!
    # - 0008880003: quarantined/retired base sec_person -> forced INTERNAL even on director_of!
    # - 0008880004: director across 3 real SEC DERA dates spaced 300 days apart (>600 total days) + 1 BAD-DATE row skipped!
    f345_pin = _pin_parquet(
        tmp_path / "f345.parquet",
        pa.table(
            {
                "quarter": [
                    "2024q1",
                    "2024q4",
                    "2025q3",
                    "2026q2",
                    "2026q2",
                    "2026q2",
                    "2026q2",
                ],
                "accession_number": [f"0001-26-00000{i}" for i in range(1, 8)],
                "filing_date": [
                    "15-JAN-2024",
                    "10-NOV-2024",
                    "05-SEP-2025",
                    "BAD-DATE-XYZ",
                    "04/20/2026",
                    "15-APR-2026",
                    "16-APR-2026",
                ],
                "document_type": ["4"] * 7,
                "issuer_cik": ["0000100001"] * 7,
                "issuer_name": ["Acme Public Corp"] * 7,
                "owner_cik": [
                    "0008880004",
                    "0008880004",
                    "0008880004",
                    "0008880004",
                    "0008880001",
                    "0008880002",
                    "0008880003",
                ],
                "owner_name": [
                    "JONES ALICE M",
                    "JONES ALICE M",
                    "JONES ALICE M",
                    "JONES ALICE M",
                    "Alpha Private Holding LP",
                    "SMITH & JONES",
                    "QUARANTINED PERSON J",
                ],
                "is_director": [True, True, True, True, False, False, True],
                "is_officer": [False] * 7,
                "is_ten_percent_owner": [False, False, False, False, True, True, False],
                "is_other": [False] * 7,
                "officer_title": [None] * 7,
                "other_text": [None] * 7,
            }
        ),
        system="sec",
    )

    # P1-1: N-CEN fund with 2 series & 2 roles to same adviser on same filing date -> 1 collapsed row!
    ncen_pin = _pin_parquet(
        tmp_path / "ncen.parquet",
        pa.table(
            {
                "quarter": ["2026q2", "2026q2"],
                "accession_number": ["0001145549-26-000100", "0001145549-26-000100"],
                "filing_date": ["01-MAY-2026", "01-MAY-2026"],
                "registrant_cik": ["0000036405", "0000036405"],
                "registrant_name": ["Vanguard Index Funds", "Vanguard Index Funds"],
                "series_id": ["S000002839", "S000002840"],
                "series_name": ["Fund A", "Fund B"],
                "service_provider_role": ["adviser", "sub_adviser"],
                "provider_name": ["Parent Adviser LLC", "Parent Adviser LLC"],
                "provider_crd": ["300002", "300002"],
                "provider_cik": [None, None],
                "provider_lei": [None, None],
            }
        ),
        system="sec",
    )

    conn = SecCapitalConnector()
    out = conn.extract(
        ConnectorContext(
            as_of=AS_OF,
            base_tables=base_tables,
            scratch_dir=tmp_path / "scratch",
            input_pins={
                "sec_adv_firms": firms_pin,
                "sec_adv_schedule_a": sched_a_pin,
                "sec_dera_form345_owners": f345_pin,
                "sec_dera_ncen_funds": ncen_pin,
            },
        )
    )
    _validate_connector_output_duckdb(
        conn,
        out,
        allowed_source_shas=frozenset(p.sha256 for p in out.source_pins),
        allow_tier2_mint=False,
    )
    _assert_zero_open_held_keys_collision(out)

    # P2-3: Dual corroboration failures (cik AND lei) produce 2 distinct mention_id holds!
    corrob_holds = [
        r["left_source_identifier"]
        for r in out.judgement_or_queue.to_pylist()
        if r["category"] == "sec-capital-uncorroborated-held"
    ]
    assert len(corrob_holds) == 2 and len(set(corrob_holds)) == 2

    # P1-1: Schedule A duplicate rows collapsed to 1 row with observation_count == 2
    adv_rels = [
        r
        for r in out.rel_claim.to_pylist()
        if r["relationship_type"] == "sec_adv_direct_owner_of"
    ]
    assert (
        len(adv_rels) == 1
        and adv_rels[0]["observation_count"] == 2
        and adv_rels[0]["valid_from"] == date(2026, 4, 15)
    )

    # P1-1 + P0-4: Alice Jones open-ended director_of collapses 3 filings across >600 days into ONE episode; BAD-DATE skipped!
    alice_rels = [
        r for r in out.rel_claim.to_pylist() if r["subject_identifier"] == "0008880004"
    ]
    assert len(alice_rels) == 1
    assert alice_rels[0]["valid_from"] == date(2024, 1, 15)
    assert alice_rels[0]["last_observed_on"] == date(2025, 9, 5)
    assert alice_rels[0]["valid_through"] is None
    assert alice_rels[0]["observation_count"] == 3

    # P0-3: Redirected base sec_reporting_trust ("Alpha Private Holding LP") stays strictly INTERNAL!
    trust_rels = [
        r for r in out.rel_claim.to_pylist() if r["subject_identifier"] == "0008880001"
    ]
    assert (
        len(trust_rels) == 1 and trust_rels[0]["audience"] == "internal_evidence_only"
    )
    assert trust_rels[0]["valid_from"] == date(2026, 4, 20)

    # P0-3: Unknown-tier "XYZ" skipped completely from entity_obs AND rel_claim!
    assert not any(
        r["anchor_identifier"] == "0008880002" for r in out.entity_obs.to_pylist()
    )
    assert not any(
        r["subject_identifier"] == "0008880002" for r in out.rel_claim.to_pylist()
    )

    # P0-3: Quarantined/retired base sec_person stays strictly INTERNAL!
    quar_rels = [
        r for r in out.rel_claim.to_pylist() if r["subject_identifier"] == "0008880003"
    ]
    assert len(quar_rels) == 1 and quar_rels[0]["audience"] == "internal_evidence_only"

    # P1-1: N-CEN multi-series + multi-role collapsed into ONE row with merged sorted role_detail!
    ncen_rels = [
        r
        for r in out.rel_claim.to_pylist()
        if r["relationship_type"] == "sec_ncen_adviser_of"
    ]
    assert len(ncen_rels) == 1
    assert ncen_rels[0]["observation_count"] == 2
    assert (
        ncen_rels[0]["role_detail"]
        == "role=adviser;series=S000002839|role=sub_adviser;series=S000002840"
    )


def test_j0_3_adv_owners_ciks_leis_13f_ncen_formd_multi_file_and_negative_controls(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """J0-3: Full unlock verification for ADV corporate owners, firm CIKs/LEIs, multi-valued sec_adv_file,
    13F managers, N-CEN live GLEIF LEIs, and Form D institutional issuers + planted privacy/precision traps."""
    _apply_stream_3c_fragment(monkeypatch)
    ext_sys = {**guards.SYSTEM_DEFINITIONS, "sec_adv_owner": None}
    ext_kinds = {**guards.SYSTEM_KINDS, "sec_adv_owner": "organization"}
    ext_grammars = {
        **guards.LOCAL_GRAMMARS,
        "sec_adv_owner": r"^sec-adv-owner:[0-9a-f]{16}$",
    }
    ext_rels = dict(guards.RELATIONSHIP_TYPES)
    for rt in ("sec_adv_direct_owner_of", "sec_adv_indirect_owner_of"):
        subjs, objs = ext_rels[rt]
        ext_rels[rt] = ((*subjs, "sec_adv_owner"), objs)
    ext_mult = {**guards.MULTIPLICITY_OVERRIDES, "sec_adv_file": "multiple"}

    for mod in (guards, connector_spec, connector_engine):
        if hasattr(mod, "SYSTEM_DEFINITIONS"):
            monkeypatch.setattr(mod, "SYSTEM_DEFINITIONS", ext_sys)
        if hasattr(mod, "SYSTEM_KINDS"):
            monkeypatch.setattr(mod, "SYSTEM_KINDS", ext_kinds)
        if hasattr(mod, "LOCAL_GRAMMARS"):
            monkeypatch.setattr(mod, "LOCAL_GRAMMARS", ext_grammars)
        if hasattr(mod, "RELATIONSHIP_TYPES"):
            monkeypatch.setattr(mod, "RELATIONSHIP_TYPES", ext_rels)
    monkeypatch.setattr(guards, "MULTIPLICITY_OVERRIDES", ext_mult)

    conn = SecCapitalConnector()
    assert conn.mint_tier == "hybrid"
    assert "sec_adv_owner" in conn.identifier_systems
    assert validate_connector_registration(conn, allow_tier2_mint=True) == []

    base_tables = _write_base_tables(tmp_path / "base")
    # Valid ISO-17442 MOD-97-10 LEIs:
    lei_adv_ok = "5493001KJTIIGC8Y1R12"
    lei_ncen_cust = "2549000VZA9BKX17VB15"
    lei_rr_shared = "2549003IXQM06TTWQV75"
    lei_rr_parent = "254900ACGDT107SC5E82"
    lei_bad_checksum = "5493001KJTIIGC8Y1R99"

    gleif_lei2_pin = _pin_parquet(
        tmp_path / "gleif_lei_entities.parquet",
        pa.Table.from_pylist(
            [
                {
                    "lei": lei_adv_ok,
                    "legal_name": "Meridian Capital Advisors LLC",
                    "hq_country": "US",
                    "entity_status": "ACTIVE",
                    "registration_status": "ISSUED",
                },
                {
                    "lei": lei_ncen_cust,
                    "legal_name": "Independence Custodian Bank NA",
                    "hq_country": "US",
                    "entity_status": "ACTIVE",
                    "registration_status": "ISSUED",
                },
                {
                    "lei": lei_rr_shared,
                    "legal_name": "Andover Asset Management Inc",
                    "hq_country": "US",
                    "entity_status": "ACTIVE",
                    "registration_status": "ISSUED",
                },
                {
                    "lei": lei_rr_parent,
                    "legal_name": "Bay Parent Holdings Corp",
                    "hq_country": "US",
                    "entity_status": "ACTIVE",
                    "registration_status": "ISSUED",
                },
            ]
        ),
        system="lei",
    )
    gleif_rr_pin = _pin_parquet(
        tmp_path / "gleif_relationships.parquet",
        pa.Table.from_pylist(
            [{"child_lei": lei_rr_shared, "parent_lei": lei_rr_parent}]
        ),
        system="lei",
    )

    firms_pin = _pin_parquet(
        tmp_path / "firms_j03.parquet",
        pa.Table.from_pylist(
            [
                # Dual RIA/ERA firm (801- AND 802-) + net-new unique CIK + valid GLEIF-verified LEI!
                {
                    "crd_number": "301001",
                    "adv_file_number": "801-11111",
                    "adviser_type": "RIA",
                    "legal_name": "Meridian Capital Advisors LLC",
                    "dba_name": None,
                    "cik": "0007770001",
                    "lei": lei_adv_ok,
                    "state": "NY",
                    "country": "US",
                },
                {
                    "crd_number": "301001",
                    "adv_file_number": "802-22222",
                    "adviser_type": "ERA",
                    "legal_name": "Meridian Capital Advisors LLC",
                    "dba_name": None,
                    "cik": "0007770001",
                    "lei": lei_adv_ok,
                    "state": "NY",
                    "country": "US",
                },
                # Planted negatives: shared CIK across 2 CRDs (301002 & 301003), bad MOD-97 LEI, & gleif_rr LEI!
                {
                    "crd_number": "301002",
                    "adv_file_number": "801-33333",
                    "adviser_type": "RIA",
                    "legal_name": "Andover Asset Management Inc",
                    "dba_name": None,
                    "cik": "0007779999",
                    "lei": lei_rr_shared,
                    "state": "KS",
                    "country": "US",
                },
                {
                    "crd_number": "301003",
                    "adv_file_number": "801-44444",
                    "adviser_type": "RIA",
                    "legal_name": "Sister Conflict Adviser LLC",
                    "dba_name": None,
                    "cik": "0007779999",
                    "lei": lei_bad_checksum,
                    "state": "KS",
                    "country": "US",
                },
            ]
        ),
        system="sec_crd",
    )

    sched_a_pin = _pin_parquet(
        tmp_path / "sched_a_j03.parquet",
        pa.Table.from_pylist(
            [
                # 1) Corporate DE owner resolved by exact corp_match_key onto base sec:0000100001 ("Acme Public Corp")!
                {
                    "crd_number": "301001",
                    "owner_type_code": "DE",
                    "owner_org_name": "Acme Public Corporation",
                    "owner_crd_number": None,
                    "owner_record_sha256": "1" * 64,
                    "ownership_code_raw": "D",
                    "ownership_range": "50%-75%",
                    "control_person": True,
                    "is_natural_person": False,
                    "observed_at": "2026-06-01T00:00:00Z",
                },
                # 2) Unresolved corporate FE owner -> mints Tier-2 sec_adv_owner (publishable)!
                {
                    "crd_number": "301001",
                    "owner_type_code": "FE",
                    "owner_org_name": "Nordic Sovereign Holdings Ltd",
                    "owner_crd_number": None,
                    "owner_record_sha256": "2" * 64,
                    "ownership_code_raw": "C",
                    "ownership_range": "25%-50%",
                    "control_person": True,
                    "is_natural_person": False,
                    "observed_at": "2026-06-01T00:00:00Z",
                },
                # 3) Planted negative: DE trust/family office -> sec_reporting_trust + internal_evidence_only!
                {
                    "crd_number": "301001",
                    "owner_type_code": "DE",
                    "owner_org_name": "Smith Family Office LLC",
                    "owner_crd_number": None,
                    "owner_record_sha256": "3" * 64,
                    "ownership_code_raw": "B",
                    "ownership_range": "10%-25%",
                    "control_person": False,
                    "is_natural_person": False,
                    "observed_at": "2026-06-01T00:00:00Z",
                },
                # 4) Planted negative: natural-person DE/FE/I='I' -> 100% locked in review_queue!
                {
                    "crd_number": "301001",
                    "owner_type_code": "I",
                    "owner_org_name": None,
                    "owner_crd_number": None,
                    "owner_record_sha256": "4" * 64,
                    "ownership_code_raw": "E",
                    "ownership_range": ">=75%",
                    "control_person": True,
                    "is_natural_person": True,
                    "observed_at": "2026-06-01T00:00:00Z",
                },
            ]
        ),
        system="sec_crd",
    )

    f13_pin = _pin_parquet(
        tmp_path / "f13_j03.parquet",
        pa.Table.from_pylist(
            [
                # Net-new 13F institutional managers -> minted Tier-2 sec orgs -> publishable edge!
                {
                    "quarter": "2026q2",
                    "accession_number": "0000950123-26-000999",
                    "filing_date": "2026-05-15",
                    "report_period": "2026-03-31",
                    "submission_type": "13F-HR",
                    "filing_manager_cik": "0007771301",
                    "filing_manager_name": "Horizon Quantitative Advisors LP",
                    "filing_manager_crd": None,
                    "other_manager_source": "OTHERMANAGER",
                    "other_manager_cik": "0007771302",
                    "other_manager_name": "Horizon Institutional Partners LLC",
                    "other_manager_crd": None,
                    "sequence_number": "1",
                },
                # Planted negative: family office 13F manager -> stays sec_reporting_trust + internal!
                {
                    "quarter": "2026q2",
                    "accession_number": "0000950123-26-000998",
                    "filing_date": "2026-05-15",
                    "report_period": "2026-03-31",
                    "submission_type": "13F-HR",
                    "filing_manager_cik": "0007771303",
                    "filing_manager_name": "Miller Family Office LP",
                    "filing_manager_crd": None,
                    "other_manager_source": "OTHERMANAGER",
                    "other_manager_cik": "0007771302",
                    "other_manager_name": "Horizon Institutional Partners LLC",
                    "other_manager_crd": None,
                    "sequence_number": "2",
                },
            ]
        ),
        system="sec",
    )

    ncen_pin = _pin_parquet(
        tmp_path / "ncen_j03.parquet",
        pa.Table.from_pylist(
            [
                # Net-new N-CEN registered mutual fund + live GLEIF LEI custodian -> publishable!
                {
                    "quarter": "2026q2",
                    "accession_number": "0001145549-26-000200",
                    "filing_date": "2026-05-01",
                    "registrant_cik": "0007772001",
                    "registrant_name": "Cascade Index ETF Trust",
                    "series_id": "S000009999",
                    "series_name": "Cascade US Core ETF",
                    "service_provider_role": "custodian",
                    "provider_name": "Independence Custodian Bank NA",
                    "provider_crd": None,
                    "provider_cik": None,
                    "provider_lei": lei_ncen_cust,
                }
            ]
        ),
        system="sec",
    )

    formd_pin = _pin_parquet(
        tmp_path / "formd_j03.parquet",
        pa.Table.from_pylist(
            [
                # Net-new corporate Form D issuer -> publishable Tier-2 sec + former name!
                {
                    "quarter": "2026q2",
                    "accession_number": "0001999999-26-000101",
                    "filing_date": "2026-04-20",
                    "issuer_cik": "0007773001",
                    "entity_name": "Aurora Photonics Inc",
                    "entity_type": "Corporation",
                    "state_or_country": "DE",
                    "previous_names_json": '["Aurora Optics LLC"]',
                },
                # Planted negative: Form D Business Trust -> strictly sec_reporting_trust + internal!
                {
                    "quarter": "2026q2",
                    "accession_number": "0001999999-26-000102",
                    "filing_date": "2026-04-20",
                    "issuer_cik": "0007773002",
                    "entity_name": "Private Grantor Vehicle",
                    "entity_type": "Business Trust",
                    "state_or_country": "DE",
                    "previous_names_json": None,
                },
            ]
        ),
        system="sec",
    )

    out = conn.extract(
        ConnectorContext(
            as_of=AS_OF,
            base_tables=base_tables,
            scratch_dir=tmp_path / "scratch_j03",
            allow_tier2_mint=True,
            input_pins={
                "gleif_lei2": gleif_lei2_pin,
                "gleif_rr": gleif_rr_pin,
                "sec_adv_firms": firms_pin,
                "sec_adv_schedule_a": sched_a_pin,
                "sec_dera_13f_managers": f13_pin,
                "sec_dera_ncen_funds": ncen_pin,
                "sec_dera_formd_issuers": formd_pin,
            },
        )
    )
    _validate_connector_output_duckdb(
        conn,
        out,
        allowed_source_shas=frozenset(p.sha256 for p in out.source_pins),
        allow_tier2_mint=True,
    )
    _assert_zero_open_held_keys_collision(out)

    # 1) Multi-valued sec_adv_file + unique ADV CIK + GLEIF-valid LEI attached to CRD 301001;
    #    shared CIK 0007779999, bad-checksum LEI, and gleif_rr-contested LEI strictly omitted!
    claims = {
        (r["anchor_identifier"], r["source_system"], r["source_identifier"])
        for r in out.id_claim.to_pylist()
    }
    assert ("301001", "sec_adv_file", "801-11111") in claims
    assert ("301001", "sec_adv_file", "802-22222") in claims
    assert ("301001", "sec", "0007770001") in claims
    assert ("301001", "lei", lei_adv_ok) in claims
    assert not any(s == "0007779999" for _, _, s in claims)
    assert not any(s == lei_bad_checksum for _, _, s in claims)
    assert not any(s == lei_rr_shared for _, _, s in claims)

    # 2) Verify Tier-2 entity_obs privacy & minting across ADV owners, 13F, N-CEN, Form D!
    obs_by_key = {(r["anchor_system"], r["anchor_identifier"]): r for r in out.entity_obs.to_pylist()}
    assert obs_by_key[("sec", "0007771301")]["audience"] == "publishable"
    assert obs_by_key[("sec", "0007771303")]["role_or_kind"] == "sec_reporting_trust"
    assert obs_by_key[("sec", "0007771303")]["audience"] == "internal_evidence_only"
    assert obs_by_key[("sec", "0007772001")]["role_or_kind"] == "investment_company"
    assert obs_by_key[("lei", lei_ncen_cust)]["role_or_kind"] == "gleif_legal_entity"
    assert obs_by_key[("sec", "0007773001")]["role_or_kind"] == "sec_formd_issuer"
    assert obs_by_key[("sec", "0007773001")]["audience"] == "publishable"
    assert obs_by_key[("sec", "0007773002")]["role_or_kind"] == "sec_reporting_trust"
    assert obs_by_key[("sec", "0007773002")]["audience"] == "internal_evidence_only"

    # 3) ADV corporate edges: Acme -> base sec:0000100001 (publishable), Nordic -> Tier-2 sec_adv_owner (publishable),
    #    Smith Family Office -> internal_evidence_only, DE/FE/I='I' -> review_queue ONLY!
    rels = out.rel_claim.to_pylist()
    adv_rels = [r for r in rels if r["relationship_type"] == "sec_adv_direct_owner_of"]
    assert any(r["subject_system"] == "sec" and r["subject_identifier"] == "0000100001" and r["audience"] == "publishable" for r in adv_rels)
    assert any(r["subject_system"] == "sec_adv_owner" and r["audience"] == "publishable" for r in adv_rels)
    assert any(r["subject_system"] == "sec_adv_owner" and r["audience"] == "internal_evidence_only" for r in adv_rels)
    assert not any(r["subject_kind"] == "person" for r in adv_rels)

    # 4) 13F corporate publishable + family-office internal + N-CEN LEI publishable + Form D former label!
    assert any(r["relationship_type"] == "sec_13f_manager_of" and r["subject_identifier"] == "0007771301" and r["audience"] == "publishable" for r in rels)
    assert any(r["relationship_type"] == "sec_13f_manager_of" and r["subject_identifier"] == "0007771303" and r["audience"] == "internal_evidence_only" for r in rels)
    assert any(r["relationship_type"] == "sec_ncen_adviser_of" and r["subject_identifier"] == "0007772001" and r["object_system"] == "lei" and r["object_identifier"] == lei_ncen_cust and r["audience"] == "publishable" for r in rels)
    assert any(r["anchor_identifier"] == "0007773001" and r["label"] == "Aurora Optics LLC" for r in out.label_claim.to_pylist())
    assert [r["ruling"] for r in out.judgement_or_queue.to_pylist()] == [RULING_ADV_INDIVIDUAL_HELD]

    # P0-2, P0-4 & P1-4 regression checks:
    # (a) Generic LLC ADV owners ("GP LLC") on 2 RIAs stay per-adviser org_mention (ZERO cross-RIA super-nodes!)
    #     and DE vs FE distinctive owners get distinct sec_adv_owner IDs!
    # (b) Absent gleif_lei2 pin -> ADV emits ZERO lei id_claims (fail closed!); LAPSED/FUND LEIs excluded!
    # (c) S8_CONFIRMED_PERSONS CIK & Form D Individual entity_type NEVER mint as orgs;
    #     Form D former labels NEVER attach onto known_trust_org_ciks / known_nonpub_sec_org_ciks!
    from spicyentities.rulings import S8_CONFIRMED_PERSONS

    s8_person_cik = next(iter(sorted(S8_CONFIRMED_PERSONS)))
    lei_lapsed = "254900HSFJFPYVPQN082"
    lei_fund = "254900SOAE0WU8JM0177"
    gleif_neg_pin = _pin_parquet(
        tmp_path / "gleif_neg.parquet",
        pa.Table.from_pylist(
            [
                {"lei": lei_lapsed, "legal_name": "Lapsed Adviser LLC", "hq_country": "US", "entity_status": "ACTIVE", "registration_status": "LAPSED", "entity_category": "GENERAL"},
                {"lei": lei_fund, "legal_name": "Fund Vehicle LP", "hq_country": "US", "entity_status": "ACTIVE", "registration_status": "ISSUED", "entity_category": "FUND"},
                {"lei": lei_adv_ok, "legal_name": "Meridian Capital Advisors Corp", "hq_country": "US", "entity_status": "ACTIVE", "registration_status": "ISSUED", "entity_category": "GENERAL"},
            ]
        ),
        system="lei",
    )
    firms_neg_pin = _pin_parquet(
        tmp_path / "firms_neg.parquet",
        pa.Table.from_pylist(
            [
                {"crd_number": "401001", "adv_file_number": "801-51111", "adviser_type": "RIA", "legal_name": "Lapsed Adviser LLC", "dba_name": None, "cik": s8_person_cik, "lei": lei_lapsed, "state": "NY", "country": "US"},
                {"crd_number": "401002", "adv_file_number": "801-52222", "adviser_type": "RIA", "legal_name": "Fund Vehicle LP", "dba_name": None, "cik": None, "lei": lei_fund, "state": "NY", "country": "US"},
                # Suffix mismatch (LLC vs GLEIF Corp) -> MUST NOT claim LEI!
                {"crd_number": "401003", "adv_file_number": "801-53333", "adviser_type": "RIA", "legal_name": "Meridian Capital Advisors LLC", "dba_name": None, "cik": None, "lei": lei_adv_ok, "state": "NY", "country": "US"},
            ]
        ),
        system="sec_crd",
    )
    sched_neg_pin = _pin_parquet(
        tmp_path / "sched_neg.parquet",
        pa.Table.from_pylist(
            [
                {"crd_number": "401001", "owner_type_code": "DE", "owner_org_name": "GP LLC", "owner_crd_number": None, "owner_record_sha256": "a" * 64, "ownership_code_raw": "E", "ownership_range": ">=75%", "control_person": True, "is_natural_person": False, "observed_at": "2026-06-01T00:00:00Z"},
                {"crd_number": "401002", "owner_type_code": "DE", "owner_org_name": "GP LLC", "owner_crd_number": None, "owner_record_sha256": "b" * 64, "ownership_code_raw": "E", "ownership_range": ">=75%", "control_person": True, "is_natural_person": False, "observed_at": "2026-06-01T00:00:00Z"},
                {"crd_number": "401001", "owner_type_code": "DE", "owner_org_name": "Nordic Sovereign Holdings Ltd", "owner_crd_number": None, "owner_record_sha256": "c" * 64, "ownership_code_raw": "C", "ownership_range": "25%-50%", "control_person": True, "is_natural_person": False, "observed_at": "2026-06-01T00:00:00Z"},
                {"crd_number": "401002", "owner_type_code": "FE", "owner_org_name": "Nordic Sovereign Holdings Ltd", "owner_crd_number": None, "owner_record_sha256": "d" * 64, "ownership_code_raw": "C", "ownership_range": "25%-50%", "control_person": True, "is_natural_person": False, "observed_at": "2026-06-01T00:00:00Z"},
            ]
        ),
        system="sec_crd",
    )
    formd_neg_pin = _pin_parquet(
        tmp_path / "formd_neg.parquet",
        pa.Table.from_pylist(
            [
                {"quarter": "2026q2", "accession_number": "0001999999-26-000201", "filing_date": "2026-04-20", "issuer_cik": "0007774001", "entity_name": "Solo Founder", "entity_type": "Individual", "state_or_country": "DE", "previous_names_json": '["Old Solo"]'},
                {"quarter": "2026q2", "accession_number": "0001999999-26-000202", "filing_date": "2026-04-20", "issuer_cik": s8_person_cik, "entity_name": "Confirmed Person Entity", "entity_type": "Corporation", "state_or_country": "DE", "previous_names_json": '["Old Person"]'},
                # Known trust CIK 0000100003 from base_tables -> MUST NOT attach former label!
                {"quarter": "2026q2", "accession_number": "0001999999-26-000203", "filing_date": "2026-04-20", "issuer_cik": "0000100003", "entity_name": "Smith Family Trust", "entity_type": "Business Trust", "state_or_country": "DE", "previous_names_json": '["Old Trust Label"]'},
            ]
        ),
        system="sec",
    )
    out_neg = conn.extract(
        ConnectorContext(
            as_of=AS_OF,
            base_tables=base_tables,
            scratch_dir=tmp_path / "scratch_j03_neg",
            allow_tier2_mint=True,
            input_pins={
                "gleif_lei2": gleif_neg_pin,
                "sec_adv_firms": firms_neg_pin,
                "sec_adv_schedule_a": sched_neg_pin,
                "sec_dera_formd_issuers": formd_neg_pin,
            },
        )
    )
    # Zero LEI or S8 person CIK id_claims emitted!
    neg_claims = out_neg.id_claim.to_pylist()
    assert not any(r["source_system"] == "lei" for r in neg_claims)
    assert not any(r["source_system"] == "sec" and r["source_identifier"] == s8_person_cik for r in neg_claims)
    # Generic "GP LLC" stayed per-adviser org_mention with 2 DISTINCT IDs (ZERO super-node!);
    # DE vs FE "Nordic Sovereign Holdings Ltd" got 2 DISTINCT sec_adv_owner IDs!
    neg_rels = out_neg.rel_claim.to_pylist()
    gp_edges = [r for r in neg_rels if r["subject_mention_text"] == "GP LLC"]
    assert len(gp_edges) == 2
    assert all(r["subject_system"] == "org_mention" and r["audience"] == "internal_evidence_only" for r in gp_edges)
    assert len({r["subject_identifier"] for r in gp_edges}) == 2
    nordic_edges = [r for r in neg_rels if r["subject_system"] == "sec_adv_owner"]
    assert len(nordic_edges) == 2
    assert len({r["subject_identifier"] for r in nordic_edges}) == 2
    # Form D individual, S8 person CIK, and trust former label all strictly blocked!
    neg_obs_ids = {(r["anchor_system"], r["anchor_identifier"]) for r in out_neg.entity_obs.to_pylist()}
    assert ("sec", "0007774001") not in neg_obs_ids
    assert ("sec", s8_person_cik) not in neg_obs_ids
    assert not any(r["label"] == "Old Trust Label" for r in out_neg.label_claim.to_pylist())

    # Absent gleif_lei2 pin -> ADV fails closed and emits ZERO lei id_claims!
    out_no_gleif = conn.extract(
        ConnectorContext(
            as_of=AS_OF,
            base_tables=base_tables,
            scratch_dir=tmp_path / "scratch_j03_nogleif",
            allow_tier2_mint=True,
            input_pins={"sec_adv_firms": firms_pin},
        )
    )
    assert not any(r["source_system"] == "lei" for r in out_no_gleif.id_claim.to_pylist())
