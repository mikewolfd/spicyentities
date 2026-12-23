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
STREAM_3C_FRAGMENT = REPO_ROOT / "src" / "spicyentities" / "connectors" / "fragments" / "stream_3c.json"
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
    merged_local = {
        **guards.LOCAL_GRAMMARS,
        "sec_crd": r"^[1-9][0-9]{0,7}$",
        "sec_adv_file": r"^80[12]-[1-9][0-9]{0,6}$",
    }
    merged_kinds = {**guards.SYSTEM_KINDS, "sec_crd": "organization", "sec_adv_file": "organization"}
    merged_rels = dict(guards.RELATIONSHIP_TYPES)
    for rtype, (subjs, objs) in g["RELATIONSHIP_TYPES"].items():
        merged_rels[rtype] = (tuple(subjs), tuple(objs))
    merged_asserters = {**guards.RELATIONSHIP_ASSERTERS, **g["RELATIONSHIP_ASSERTERS"]}
    merged_ns = {**guards.LOCATOR_NAMESPACES, **g["LOCATOR_NAMESPACES"]}
    merged_aud = {**guards.RELATIONSHIP_AUDIENCE_RULES, **g["RELATIONSHIP_AUDIENCE_RULES"]}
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
        pa.table({
            "org_id": ["org-acme-sec", "org-fund-trust", "org-comgr"],
            "canonical_name": ["Acme Public Corp", "Vanguard Index Funds", "CoManager Capital Inc"],
            "state": ["NY", "PA", "NY"],
            "status": ["active"] * 3,
            "audience": ["publishable"] * 3,
        }),
        orgs_path,
    )
    pq.write_table(
        pa.table({
            "entity_kind": ["organization"] * 3,
            "org_id": ["org-acme-sec", "org-fund-trust", "org-comgr"],
            "source_system": ["sec", "sec", "sec"],
            "source_identifier": ["0000100001", "0000036405", "0001086364"],
            "is_primary": [True, True, True],
            "valid_from": pa.array([None] * 3, type=pa.date32()),
            "valid_through": pa.array([None] * 3, type=pa.date32()),
        }),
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
        pa.table({
            "crd_number": ["104518", "107105", "288378"],
            "adv_file_number": ["801-48408", "801-56972", "802-74518"],
            "adviser_type": ["RIA", "RIA", "ERA"],
            "legal_name": ["Acme Public Corp", "Acme Parent Adviser LLC", "Peak Venture ERA LP"],
            "dba_name": [None, "Acme Parent Advisers", None],
            "cik": ["0000100001", None, None],
            "lei": [None, None, None],
            "state": ["NY", "NY", "CA"],
            "country": ["US", "US", "US"],
        }),
        system="sec_crd",
    )
    sched_a_pin = _pin_parquet(
        tmp_path / "sec_adv_schedule_a.parquet",
        pa.table({
            "crd_number": ["104518", "104518", "288378"],
            "owner_type_code": ["DE", "I", "FE"],
            "owner_org_name": ["Acme Parent Adviser LLC", None, "Cayman GP Ltd"],
            "owner_crd_number": ["107105", None, None],
            "owner_record_sha256": ["a" * 64, "b" * 64, "c" * 64],
            "ownership_code_raw": ["E", "D", "C"],
            "ownership_range": [">=75%", "50%-75%", "25%-50%"],
            "ownership_min_pct": pa.array([Decimal("75.00"), Decimal("50.00"), Decimal("25.00")], type=pa.decimal128(5, 2)),
            "ownership_max_pct": pa.array([Decimal("100.00"), Decimal("75.00"), Decimal("50.00")], type=pa.decimal128(5, 2)),
            "control_person": [True, True, True],
            "is_natural_person": [False, True, False],
            "observed_at": ["2026-04-01T00:00:00Z"] * 3,
        }),
        system="sec_crd",
    )
    sched_b_pin = _pin_parquet(
        tmp_path / "sec_adv_schedule_b.parquet",
        pa.table({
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
        }),
        system="sec_crd",
    )

    # 2) SEC DERA Form 3/4/5 (SUBMISSION + REPORTINGOWNER ONLY)
    f345_pin = _pin_parquet(
        tmp_path / "sec_dera_form345_owners.parquet",
        pa.table({
            "quarter": ["2026q2", "2026q2", "2026q2"],
            "accession_number": ["0001-26-000001", "0001-26-000002", "0001-26-000003"],
            "filing_date": ["2026-04-15", "2026-04-16", "2026-04-17"],
            "document_type": ["4", "4", "4"],
            "issuer_cik": ["0000100001", "0000100001", "0000100001"],
            "issuer_name": ["Acme Public Corp"] * 3,
            "owner_cik": ["0009000001", "0009000002", "0009000003"],
            "owner_name": ["HARRIS STAYCE D /CA/", "SMITH FAMILY TRUST", "DOE PRIVATE TENPCT"],
            "is_director": [True, False, False],
            "is_officer": [True, False, False],
            "is_ten_percent_owner": [True, True, True],
            "is_other": [False, False, False],
            "officer_title": ["CEO", None, None],
            "other_text": [None, None, None],
        }),
        system="sec",
    )

    # 3) SEC DERA Form 13F (manager hierarchy only)
    f13_pin = _pin_parquet(
        tmp_path / "sec_dera_13f_managers.parquet",
        pa.table({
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
        }),
        system="sec",
    )

    # 4) SEC DERA Form N-CEN (fund -> adviser)
    ncen_pin = _pin_parquet(
        tmp_path / "sec_dera_ncen_funds.parquet",
        pa.table({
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
        }),
        system="sec",
    )

    # 5) SEC DERA Form D (ISSUERS PREVIOUSNAMES + privacy-walled RELATEDPERSONS audit)
    formd_pin = _pin_parquet(
        tmp_path / "sec_dera_formd_issuers.parquet",
        pa.table({
            "quarter": ["2026q2"],
            "accession_number": ["0001999999-26-000005"],
            "filing_date": ["2026-04-20"],
            "issuer_cik": ["0000100001"],
            "entity_name": ["Acme Public Corp"],
            "previous_names_json": ['["Old Acme Holdings Inc", "Acme Beta LLC"]'],
        }),
        system="sec",
    )
    formd_rp_pin = _pin_parquet(
        tmp_path / "sec_dera_formd_rp.parquet",
        pa.table({"accession_number": ["0001999999-26-000005"], "role": ["Executive Officer"]}),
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
        validate_arrow_table_schema(getattr(out, attr), schema, label=f"sec_capital.{attr}")

    _validate_connector_output_duckdb(
        conn, out, allowed_source_shas=frozenset(p.sha256 for p in out.source_pins), allow_tier2_mint=True
    )
    _assert_zero_open_held_keys_collision(out)

    # Verify ADV corroborated CIK attachment (`104518` & `801-48408` onto base `sec:0000100001`) + new ERA `802-74518`!
    id_claims = {(r["anchor_system"], r["anchor_identifier"], r["source_system"], r["source_identifier"]) for r in out.id_claim.to_pylist()}
    assert ("sec", "0000100001", "sec_crd", "104518") in id_claims
    assert ("sec", "0000100001", "sec_adv_file", "801-48408") in id_claims
    assert ("sec_crd", "288378", "sec_adv_file", "802-74518") in id_claims

    # Hard privacy wall: ZERO DE/FE/I='I' or Form D RELATEDPERSONS in entity_obs or publishable rel_claim!
    obs = out.entity_obs.to_pylist()
    assert not any(r["anchor_system"] == "sec_crd" and r["entity_kind"] == "person" for r in obs)
    rels = out.rel_claim.to_pylist()
    assert not any(r["asserted_by"] == SEC_ADV_ASSERTER and (r["subject_kind"] == "person" or r["object_kind"] == "person") for r in rels)
    # Schedule A publishable org->org edge preserves raw code=E and range=>=75%
    adv_pub = [r for r in rels if r["relationship_type"] == "sec_adv_direct_owner_of" and r["audience"] == "publishable"]
    assert len(adv_pub) == 1
    assert "code=E;range=>=75%" in adv_pub[0]["role_detail"]

    # Section 16 privacy wall: Harris director/officer=publishable, Harris 10%=internal, trust=internal, private 10%=internal!
    f345_rels = {(r["subject_identifier"], r["relationship_type"]): r["audience"] for r in rels if r["asserted_by"] == "sec:forms345"}
    assert f345_rels[("0009000001", "director_of")] == "publishable"
    assert f345_rels[("0009000001", "officer_of")] == "publishable"
    assert f345_rels[("0009000001", "ten_percent_owner_of")] == "internal_evidence_only"
    assert f345_rels[("0009000002", "ten_percent_owner_of")] == "internal_evidence_only"
    assert f345_rels[("0009000003", "ten_percent_owner_of")] == "internal_evidence_only"

    # 13F & N-CEN publishable edges verified!
    assert any(r["asserted_by"] == SEC_DERA_13F_ASSERTER and r["relationship_type"] == "sec_13f_manager_of" and r["audience"] == "publishable" for r in rels)
    assert any(r["asserted_by"] == SEC_DERA_NCEN_ASSERTER and r["relationship_type"] == "sec_ncen_adviser_of" and r["audience"] == "publishable" for r in rels)

    # Form D PREVIOUSNAMES emitted as label_kind='former' onto base sec:0000100001!
    former_lbls = {r["label"] for r in out.label_claim.to_pylist() if r["label_kind"] == "former" and r["anchor_identifier"] == "0000100001"}
    assert former_lbls == {"Old Acme Holdings Inc", "Acme Beta LLC"}

    # Review queue contains ONLY internal_evidence_only holds on mention handles!
    jq = out.judgement_or_queue.to_pylist()
    assert {r["ruling"] for r in jq} == {RULING_ADV_INDIVIDUAL_HELD, RULING_FORMD_RELATED_INTERNAL}
    assert all(r["audience"] == "internal_evidence_only" and r["left_source_system"] == "person_mention" and r["right_source_system"] is None for r in jq)


def test_sec_capital_refuses_forbidden_infotable_pii_and_trade_columns(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _apply_stream_3c_fragment(monkeypatch)
    base_tables = _write_base_tables(tmp_path / "base")

    bad_13f = _pin_parquet(tmp_path / "bad13f.parquet", pa.table({"cusip": ["037833100"]}), system="sec")
    with pytest.raises(StatutoryWallViolationError, match="INFOTABLE"):
        SecCapitalConnector().extract(
            ConnectorContext(as_of=AS_OF, base_tables=base_tables, scratch_dir=tmp_path / "s1", input_pins={"sec_dera_13f_managers": bad_13f})
        )

    bad_f345 = _pin_parquet(tmp_path / "bad345.parquet", pa.table({"trade_value_usd": [100.0]}), system="sec")
    with pytest.raises(StatutoryWallViolationError, match="PII/holdings/trade"):
        SecCapitalConnector().extract(
            ConnectorContext(as_of=AS_OF, base_tables=base_tables, scratch_dir=tmp_path / "s2", input_pins={"sec_dera_form345_owners": bad_f345})
        )

    bad_fd = _pin_parquet(tmp_path / "badfd.parquet", pa.table({"street1": ["42 Home Rd"]}), system="sec")
    with pytest.raises(StatutoryWallViolationError, match="residential PII"):
        SecCapitalConnector().extract(
            ConnectorContext(as_of=AS_OF, base_tables=base_tables, scratch_dir=tmp_path / "s3", input_pins={"sec_dera_formd_related_persons": bad_fd})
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
        pa.table({
            "crd_number": ["288378"],
            "adv_file_number": ["802-74518"],
            "adviser_type": ["ERA"],
            "legal_name": ["Peak Venture ERA LP"],
            "dba_name": [None],
            "cik": [None],
            "lei": [None],
            "state": ["CA"],
            "country": ["US"],
        }),
        system="sec_crd",
    )
    sched_a_pin = _pin_parquet(
        root / "pins/sched_a.parquet",
        pa.table({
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
        }),
        system="sec_crd",
    )
    formd_pin = _pin_parquet(
        root / "pins/formd.parquet",
        pa.table({
            "quarter": ["2026q2"],
            "accession_number": ["0001999999-26-000005"],
            "filing_date": ["2026-04-20"],
            "issuer_cik": ["0000999901"],
            "entity_name": ["Fixture Issuer"],
            "previous_names_json": ['["Fixture Former Name Corp"]'],
        }),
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
        con.register("ids", con.read_parquet(str(build_res.tables_dir / "linked/entity-identifiers.parquet")))
        con.register("lbl", con.read_parquet(str(build_res.tables_dir / "linked/entity-labels.parquet")))
        con.register("rq", con.read_parquet(str(build_res.tables_dir / "linked/review-queue.parquet")))

        crd_rows = con.execute(
            "SELECT org_id, audience FROM ids WHERE source_system = 'sec_crd' AND source_identifier = '288378'"
        ).fetchall()
        assert len(crd_rows) == 1 and crd_rows[0][1] == "publishable"
        adv_rows = con.execute(
            "SELECT org_id, audience FROM ids WHERE source_system = 'sec_adv_file' AND source_identifier = '802-74518'"
        ).fetchall()
        assert adv_rows == crd_rows
        former = con.execute("SELECT label FROM lbl WHERE label_kind = 'former' AND label = 'Fixture Former Name Corp'").fetchall()
        assert former == [("Fixture Former Name Corp",)]
        held_indiv = con.execute("SELECT COUNT(*) FROM rq WHERE ruling = ?", [RULING_ADV_INDIVIDUAL_HELD]).fetchone()[0]
        assert held_indiv == 1
    finally:
        con.close()

    # Zero private paths check across all Stream 3C spicyentities files!
    home_name = Path.home().name
    forbidden = ("/" + "Users/", "/" + "home/", "/" + "private/var", "." + "gemini", "anti" + "gravity", home_name)
    for rel_path in (
        "src/spicyentities/connectors/sec_capital.py",
        "src/spicyentities/connectors/schedule_r.py",
        "src/spicyentities/connectors/fragments/stream_3c.json",
        "tests/test_connector_sec_capital.py",
        "tests/test_connector_schedule_r.py",
    ):
        text = (REPO_ROOT / rel_path).read_text(encoding="utf-8")
        for token in forbidden:
            assert token not in text, f"Forbidden private path token {token!r} in {rel_path}"
