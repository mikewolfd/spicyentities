"""Unit tests for the USAspending missing parent UEIs & raw action_date triples connector."""

from __future__ import annotations

import zipfile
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
    validate_connector_registration,
)
from spicyentities.connectors.usaspending_raw import (
    ACTION_DATE_TRIPLES_SCHEMA,
    USASPENDING_CYCLE_CATEGORY,
    USASPENDING_CYCLE_RULING,
    UsaspendingRawConnector,
    _connect_duckdb,
    assert_not_corpfam_or_enclave,
    recover_action_date_triples,
)


def _pin_file(path: Path, *, system: str = "sam", scope: str = "Synthetic RL5 test") -> ConnectorInputPin:
    return ConnectorInputPin(
        system=system,
        provenance="derived_pinned",
        path=path,
        sha256=sha256(path.read_bytes()).hexdigest(),
        observed_at="2026-12-23T00:00:00Z",
        scope=scope,
    )


def _make_bulk_zip(path: Path, members: dict[str, str]) -> ConnectorInputPin:
    path.parent.mkdir(parents=True, exist_ok=True)
    with zipfile.ZipFile(path, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        for name, content in members.items():
            zf.writestr(name, content)
    return _pin_file(path, scope="Synthetic USAspending bulk prime-transaction archive")


def _write_base_ids(root: Path, ueis: list[str]) -> dict[str, Path]:
    root.mkdir(parents=True, exist_ok=True)
    ids_path = root / "entity-identifiers.parquet"
    pq.write_table(
        pa.table({
            "entity_kind": ["organization"] * len(ueis),
            "org_id": [f"org-{i}" for i in range(len(ueis))],
            "source_system": ["sam"] * len(ueis),
            "source_identifier": ueis,
            "is_primary": [True] * len(ueis),
        }),
        ids_path,
    )
    return {"linked/entity-identifiers": ids_path}


def test_usaspending_registration_and_duckdb_memory_limit() -> None:
    connector = UsaspendingRawConnector()
    assert isinstance(connector, ConnectorSpec)
    assert validate_connector_registration(connector) == []

    con = _connect_duckdb()
    try:
        threads = con.execute("SELECT current_setting('threads')").fetchone()[0]
        assert int(threads) == 3
    finally:
        con.close()


def test_usaspending_tier2_missing_parents_triples_and_6_cycles(tmp_path: Path) -> None:
    glob_dir = tmp_path / "rl5[1]_star*"
    # Base already holds child UEIs + 6 cyclic pairs, but MISSES parent UEI P11111111111!
    cycle_pairs = [
        (f"C{i}0000000001", f"C{i}0000000002")
        for i in range(1, 7)
    ]
    base_ueis = ["CHILD0000001", "CHILD0000002"] + [u for pair in cycle_pairs for u in pair]
    base_tables = _write_base_ids(glob_dir / "base", base_ueis)

    # Create bulk ZIP with exact 5-column header and exact action_date triples (NO backfilled gaps!).
    header = "recipient_uei,recipient_name,recipient_parent_uei,recipient_parent_name,action_date\n"
    zip_pin = _make_bulk_zip(
        glob_dir / "All_PrimeTransactions.zip",
        {
            "All_Contracts_1.csv": header
            + "CHILD0000001,Alpha Sub LLC,P11111111111,Parent Holding Corp,2026-01-10\n"
            + "UNRELATED001,Noise Inc,NOISEPARENT1,Noise Parent,2026-02-01\n"
            + "CHILD0000001,Alpha Sub LLC,P11111111111,Parent Holding Corp,2026-04-15\n",
            "All_Assistance_1.csv": header
            + "CHILD0000001,Alpha Sub LLC,P11111111111,Parent Holding Corp,2026-07-20\n",
        },
    )
    zip_sha = zip_pin.sha256

    # Endpoints table: P11111111111 is a missing parent; INDIV0000001 is an individual (excluded!).
    ep_path = glob_dir / "rl5_endpoint_ueis.parquet"
    pq.write_table(
        pa.Table.from_pylist([
            {
                "source_system": "sam",
                "source_identifier": "P11111111111",
                "entity_kind": "organization",
                "name": "Parent Holding Corp",
                "profile_category": "business",
                "edges_as_child": 0,
                "edges_as_parent": 2,
                "in_landed_sam_snapshot": False,
            },
            {
                "source_system": "sam",
                "source_identifier": "INDIV0000001",
                "entity_kind": "organization",
                "name": "Jane Doe Sole Prop",
                "profile_category": "sole_proprietorship",
                "edges_as_child": 0,
                "edges_as_parent": 1,
                "in_landed_sam_snapshot": False,
            },
            {
                "source_system": "sam",
                "source_identifier": "CHILD0000001",
                "entity_kind": "organization",
                "name": "Alpha Sub LLC",
                "profile_category": "business",
                "edges_as_child": 1,
                "edges_as_parent": 0,
                "in_landed_sam_snapshot": True,
            },
        ]),
        ep_path,
    )
    ep_pin = _pin_file(ep_path)

    # Edges: 1 observed_span edge + 1 recipient-profile edge (both pointing to missing parent P11111111111)
    # + 6 multi-asserter 2-cycles (12 directed edges)!
    prof_sha = "b" * 64
    edge_rows = [
        {
            "relationship_type": "ultimate_parent",
            "subject_identifier": "CHILD0000001",
            "object_identifier": "P11111111111",
            "valid_from": date(2026, 1, 10),
            "valid_through": date(2026, 7, 20),
            "validity_basis": "observed_span",
            "first_observed_on": date(2026, 1, 10),
            "last_observed_on": date(2026, 7, 20),
            "observation_count": 3,
            "role_detail": None,
            "asserted_by": "usaspending:prime-transaction-parent",
            "method_version": "rl5-usaspending-parent@1",
            "evidence_locator": f"usaspending:prime_transaction@sha256:{zip_sha}#summary",
            "assertion_basis": "publisher_stated",
        },
        {
            "relationship_type": "ultimate_parent",
            "subject_identifier": "CHILD0000002",
            "object_identifier": "P11111111111",
            "valid_from": date(2026, 12, 5),
            "valid_through": date(2026, 12, 5),
            "validity_basis": "snapshot",
            "first_observed_on": date(2026, 12, 5),
            "last_observed_on": date(2026, 12, 5),
            "observation_count": 1,
            "role_detail": None,
            "asserted_by": "usaspending:recipient-profile",
            "method_version": "rl5-usaspending-parent@1",
            "evidence_locator": f"usaspending:recipient_profile@sha256:{prof_sha}#line=42",
            "assertion_basis": "publisher_stated",
        },
    ]
    for idx, (a, b) in enumerate(cycle_pairs, start=1):
        # Cross-asserter 2-cycle: a -> b via recipient-profile, b -> a via recipient-profile!
        edge_rows.append({
            "relationship_type": "ultimate_parent",
            "subject_identifier": a,
            "object_identifier": b,
            "valid_from": date(2026, 12, 5),
            "valid_through": date(2026, 12, 5),
            "validity_basis": "snapshot",
            "first_observed_on": date(2026, 12, 5),
            "last_observed_on": date(2026, 12, 5),
            "observation_count": 1,
            "role_detail": None,
            "asserted_by": "usaspending:recipient-profile",
            "method_version": "rl5-usaspending-parent@1",
            "evidence_locator": f"usaspending:recipient_profile@sha256:{prof_sha}#cyc={idx}a",
            "assertion_basis": "publisher_stated",
        })
        edge_rows.append({
            "relationship_type": "ultimate_parent",
            "subject_identifier": b,
            "object_identifier": a,
            "valid_from": date(2026, 12, 5),
            "valid_through": date(2026, 12, 5),
            "validity_basis": "snapshot",
            "first_observed_on": date(2026, 12, 5),
            "last_observed_on": date(2026, 12, 5),
            "observation_count": 1,
            "role_detail": None,
            "asserted_by": "usaspending:recipient-profile",
            "method_version": "rl5-usaspending-parent@1",
            "evidence_locator": f"usaspending:recipient_profile@sha256:{prof_sha}#cyc={idx}b",
            "assertion_basis": "publisher_stated",
        })

    ed_path = glob_dir / "rl5_ultimate_parent_edges.parquet"
    pq.write_table(
        pa.Table.from_pylist(
            edge_rows,
            schema=pa.schema([
                pa.field("relationship_type", pa.string()),
                pa.field("subject_identifier", pa.string()),
                pa.field("object_identifier", pa.string()),
                pa.field("valid_from", pa.date32()),
                pa.field("valid_through", pa.date32()),
                pa.field("validity_basis", pa.string()),
                pa.field("first_observed_on", pa.date32()),
                pa.field("last_observed_on", pa.date32()),
                pa.field("observation_count", pa.int64()),
                pa.field("role_detail", pa.string()),
                pa.field("asserted_by", pa.string()),
                pa.field("method_version", pa.string()),
                pa.field("evidence_locator", pa.string()),
                pa.field("assertion_basis", pa.string()),
            ]),
        ),
        ed_path,
    )
    ed_pin = _pin_file(ed_path)

    ctx = ConnectorContext(
        as_of=date(2026, 12, 23),
        base_tables=base_tables,
        scratch_dir=tmp_path / "scratch[1]",
        input_pins={
            "rl5_endpoint_ueis": ep_pin,
            "rl5_ultimate_parent_edges": ed_pin,
            "rl5_bulk_transactions_zip": zip_pin,
        },
    )
    output = UsaspendingRawConnector().extract(ctx)

    validate_arrow_table_schema(output.entity_obs, ENTITY_OBS_SCHEMA, label="usa.entity_obs")
    validate_arrow_table_schema(output.id_claim, ID_CLAIM_SCHEMA, label="usa.id_claim")
    validate_arrow_table_schema(output.rel_claim, REL_CLAIM_SCHEMA, label="usa.rel_claim")
    validate_arrow_table_schema(output.label_claim, LABEL_CLAIM_SCHEMA, label="usa.label_claim")
    validate_arrow_table_schema(output.judgement_or_queue, JUDGEMENT_OR_QUEUE_SCHEMA, label="usa.jq")

    # 1) Tier-2 ref_org minted for P11111111111 ONLY (individual excluded, base-present skipped!).
    obs = output.entity_obs.to_pylist()
    assert len(obs) == 1
    assert obs[0]["anchor_identifier"] == "P11111111111"
    assert obs[0]["mint_tier"] == "tier2_ref"
    assert obs[0]["role_or_kind"] == "usaspending_parent_unregistered"
    assert obs[0]["audience"] == "publishable"

    # 2) Non-cyclic edges publish with newly unlocked Tier-2 parent AND exact member/row locator!
    rels = output.rel_claim.to_pylist()
    assert len(rels) == 2
    by_child = {r["subject_identifier"]: r for r in rels}
    assert by_child["CHILD0000001"]["audience"] == "publishable"
    assert by_child["CHILD0000001"]["evidence_locator"] == (
        f"usaspending:prime_transaction@sha256:{zip_sha}#All_Contracts_1.csv/1"
    )
    assert by_child["CHILD0000002"]["audience"] == "publishable"

    # 3) All 6 2-cycles (12 directed edges) are quarantined in review_queue (ZERO cycles in rel_claim!).
    queues = output.judgement_or_queue.to_pylist()
    assert len(queues) == 12
    assert all(
        q["category"] == USASPENDING_CYCLE_CATEGORY
        and q["ruling"] == USASPENDING_CYCLE_RULING
        and q["disposition"] == "held"
        for q in queues
    )

    # 4) Verify recover_action_date_triples directly recovers exact 3 observed dates (no gap backfill!).
    triples = recover_action_date_triples(
        bulk_zip_pin=zip_pin,
        observed_span_episodes=pq.read_table(ed_path),
        scratch_dir=tmp_path / "triples-check",
    )
    validate_arrow_table_schema(triples, ACTION_DATE_TRIPLES_SCHEMA, label="triples")
    t_rows = triples.to_pylist()
    assert [(r["action_date"], r["member"], r["row_number"]) for r in t_rows] == [
        (date(2026, 1, 10), "All_Contracts_1.csv", 1),
        (date(2026, 4, 15), "All_Contracts_1.csv", 3),
        (date(2026, 7, 20), "All_Assistance_1.csv", 1),
    ]
    assert t_rows[1]["locator"] == f"usaspending:prime_transaction@sha256:{zip_sha}#All_Contracts_1.csv/3"


def test_usaspending_f743077_invariants_and_corpfam_enclave_refusals(tmp_path: Path) -> None:
    header = "recipient_uei,recipient_name,recipient_parent_uei,recipient_parent_name,action_date\n"
    zip_pin = _make_bulk_zip(
        tmp_path / "bulk.zip",
        {"part1.csv": header + "CHILD0000001,Sub,P11111111111,Parent,2026-01-10\n"},
    )
    # Wrong observation_count (2 vs actual 1) MUST fail closed!
    bad_episode = pa.Table.from_pylist([
        {
            "subject_identifier": "CHILD0000001",
            "object_identifier": "P11111111111",
            "valid_from": date(2026, 1, 10),
            "valid_through": date(2026, 1, 10),
            "validity_basis": "observed_span",
            "observation_count": 2,
            "evidence_locator": f"usaspending:prime_transaction@sha256:{zip_pin.sha256}#summary",
        }
    ])
    with pytest.raises(ValueError, match="Unreconciled parent transaction dates"):
        recover_action_date_triples(bulk_zip_pin=zip_pin, observed_span_episodes=bad_episode)

    # CorpFam circular derivative and OpenDataFoundation enclave MUST fail closed!
    with pytest.raises(ValueError, match="CorpFam"):
        assert_not_corpfam_or_enclave("usaspending:corpfam-supplier-edges")
    with pytest.raises(ValueError, match="enclave"):
        assert_not_corpfam_or_enclave("opendatafoundation_uei_dump.parquet", export_tier="public_clean")


def test_usaspending_p1_unrelated_malformed_date_enclave_row_and_inactive_org(tmp_path: Path) -> None:
    """P1-4 & P2-5 regressions: NOT-A-DATE on unrelated CSV row succeeds; malformed matched row fails;
    row-level OpenDataFoundation enclave fails; inactive base org stays internal; duplicate UEIs dedupe."""
    header = "recipient_uei,recipient_name,recipient_parent_uei,recipient_parent_name,action_date\n"
    zip_pin = _make_bulk_zip(
        tmp_path / "mixed_dates.zip",
        {
            "part1.csv": header
            + "NOISE1111111,Noise Org,NOISE2222222,Noise Parent,NOT-A-DATE\n"
            + "chld11111111,Alpha Sub,prnt22222222,Parent Corp,2026-03-15\n",
        },
    )
    ep = pa.Table.from_pylist([
        {
            "subject_identifier": "CHLD11111111",
            "object_identifier": "PRNT22222222",
            "valid_from": date(2026, 3, 15),
            "valid_through": date(2026, 3, 15),
            "validity_basis": "observed_span",
            "observation_count": 1,
            "evidence_locator": f"usaspending:prime_transaction@sha256:{zip_pin.sha256}#summary",
        }
    ])
    # Unrelated NOT-A-DATE row MUST NOT crash!
    triples = recover_action_date_triples(bulk_zip_pin=zip_pin, observed_span_episodes=ep)
    assert triples.num_rows == 1
    assert triples.to_pylist()[0]["action_date"] == date(2026, 3, 15)
    assert triples.to_pylist()[0]["row_number"] == 2

    # Matched row with NOT-A-DATE MUST fail closed!
    bad_zip = _make_bulk_zip(
        tmp_path / "bad_matched.zip",
        {"part1.csv": header + "CHLD11111111,Alpha Sub,PRNT22222222,Parent Corp,NOT-A-DATE\n"},
    )
    bad_ep = pa.Table.from_pylist([
        {
            "subject_identifier": "CHLD11111111",
            "object_identifier": "PRNT22222222",
            "valid_from": date(2026, 3, 15),
            "valid_through": date(2026, 3, 15),
            "validity_basis": "observed_span",
            "observation_count": 1,
            "evidence_locator": f"usaspending:prime_transaction@sha256:{bad_zip.sha256}#summary",
        }
    ])
    with pytest.raises(ValueError, match="invalid action_date"):
        recover_action_date_triples(bulk_zip_pin=bad_zip, observed_span_episodes=bad_ep)

    # Inactive base org + duplicate parent UEI rows in rl5_endpoints!
    base_dir = tmp_path / "base"
    base_dir.mkdir()
    pq.write_table(
        pa.table({
            "org_id": ["org-inactive"],
            "status": ["inactive"],
            "audience": ["publishable"],
        }),
        base_dir / "orgs.parquet",
    )
    pq.write_table(
        pa.table({
            "entity_kind": ["organization"],
            "org_id": ["org-inactive"],
            "source_system": ["sam"],
            "source_identifier": ["CHLD11111111"],
            "is_primary": [True],
            "valid_through": pa.array([None], type=pa.date32()),
        }),
        base_dir / "ids.parquet",
    )
    ep_path = tmp_path / "ep_dup.parquet"
    pq.write_table(
        pa.Table.from_pylist([
            {
                "source_system": "sam",
                "source_identifier": "PRNT22222222",
                "entity_kind": "organization",
                "name": "Parent Corp",
                "name_source": "usaspending",
                "profile_category": "business",
                "edges_as_child": 0,
                "edges_as_parent": 1,
            },
            {
                "source_system": "sam",
                "source_identifier": "PRNT22222222",
                "entity_kind": "organization",
                "name": "Parent Corp",
                "name_source": "usaspending",
                "profile_category": "business",
                "edges_as_child": 0,
                "edges_as_parent": 3,
            },
        ]),
        ep_path,
    )
    ed_path = tmp_path / "ed_inact.parquet"
    pq.write_table(
        pa.Table.from_pylist(
            [
                {
                    "relationship_type": "ultimate_parent",
                    "subject_identifier": "CHLD11111111",
                    "object_identifier": "PRNT22222222",
                    "valid_from": date(2026, 12, 5),
                    "valid_through": date(2026, 12, 5),
                    "validity_basis": "snapshot",
                    "first_observed_on": date(2026, 12, 5),
                    "last_observed_on": date(2026, 12, 5),
                    "observation_count": 1,
                    "role_detail": None,
                    "asserted_by": "usaspending:recipient-profile",
                    "method_version": "rl5-usaspending-parent@1",
                    "evidence_locator": f"usaspending:recipient_profile@sha256:{'b' * 64}#line=1",
                    "assertion_basis": "publisher_stated",
                }
            ],
            schema=pa.schema([
                pa.field("relationship_type", pa.string()),
                pa.field("subject_identifier", pa.string()),
                pa.field("object_identifier", pa.string()),
                pa.field("valid_from", pa.date32()),
                pa.field("valid_through", pa.date32()),
                pa.field("validity_basis", pa.string()),
                pa.field("first_observed_on", pa.date32()),
                pa.field("last_observed_on", pa.date32()),
                pa.field("observation_count", pa.int64()),
                pa.field("role_detail", pa.string()),
                pa.field("asserted_by", pa.string()),
                pa.field("method_version", pa.string()),
                pa.field("evidence_locator", pa.string()),
                pa.field("assertion_basis", pa.string()),
            ]),
        ),
        ed_path,
    )
    out = UsaspendingRawConnector().extract(
        ConnectorContext(
            as_of=date(2026, 12, 23),
            base_tables={
                "linked/organizations": base_dir / "orgs.parquet",
                "linked/entity-identifiers": base_dir / "ids.parquet",
            },
            scratch_dir=tmp_path / "scratch_dup",
            input_pins={
                "rl5_endpoint_ueis": _pin_file(ep_path),
                "rl5_ultimate_parent_edges": _pin_file(ed_path),
            },
        )
    )
    # Duplicate UEI deduplicated to 1 obs_key; inactive child org forces audience='internal_evidence_only'!
    assert out.entity_obs.num_rows == 1
    assert out.rel_claim.to_pylist()[0]["audience"] == "internal_evidence_only"

    # Row-level OpenDataFoundation enclave string inside rl5_endpoints MUST fail closed in public_clean mode!
    ep_enclave_path = tmp_path / "ep_enclave.parquet"
    pq.write_table(
        pa.Table.from_pylist([
            {
                "source_system": "sam",
                "source_identifier": "PRNT22222222",
                "entity_kind": "organization",
                "name": "Parent Corp",
                "name_source": "opendatafoundation_mirror",
                "profile_category": "business",
                "edges_as_child": 0,
                "edges_as_parent": 1,
            }
        ]),
        ep_enclave_path,
    )
    with pytest.raises(ValueError, match="OpenDataFoundation enclave"):
        UsaspendingRawConnector().extract(
            ConnectorContext(
                as_of=date(2026, 12, 23),
                base_tables={"linked/entity-identifiers": base_dir / "ids.parquet"},
                scratch_dir=tmp_path / "scratch_enc",
                input_pins={
                    "rl5_endpoint_ueis": _pin_file(ep_enclave_path),
                    "rl5_ultimate_parent_edges": _pin_file(ed_path),
                },
            )
        )
