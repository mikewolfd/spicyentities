"""Targeted regression tests for real-corpus scale & fidelity fixes discovered during seed-v71 GA."""

from __future__ import annotations

import csv
import json
from datetime import date
from hashlib import sha256
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from spicyentities import publish_public as pp
from spicyentities.connector_spec import ConnectorContext, ConnectorInputPin
from spicyentities.connectors.gleif_rr import (
    GleifRrConnector,
    _load_all_base_leis,
    _load_base_state,
)
from spicyentities.connectors.openstates import (
    OPENSTATES_RULING_EXTERNAL_ID,
    OpenStatesConnector,
)
from spicyentities.connectors.pudl_ex21 import PudlEx21Connector
from spicyentities.connectors.state_charters import StateChartersConnector
from spicyentities.ledger import mint_reference_id, mint_reference_ids_batch
from tests.test_connector_gleif_rr import _patch_stream_3b_registries
from tests.test_connector_openstates import _write_base_people as _write_os_base_people
from tests.test_connector_openstates import _write_pin as _write_os_pin
from tests.test_connector_state_charters import (
    _patch_stream_4a_registries,
    _write_pin as _write_sc_pin,
)
from spicyentities.statutory_agent_stoplist import STOPLIST_SCHEMA, write_stoplist_parquet

AS_OF = date(2026, 11, 22)


def test_mint_reference_ids_batch_bit_exact_and_fail_closed() -> None:
    """Batch Tier-2 minting MUST match mint_reference_id() bit-for-bit and reject every invalid input."""
    samples = [
        ("organization", "state_charter", "US-CO|20201234567"),
        ("organization", "state_charter", "US-TX|0800123456"),
        ("organization", "pudl_ex21_sub", "pudl-ex21-sub:0123456789abcdef"),
        ("organization", "lei", "5493001KJTIIGC8Y1R12"),
        ("organization", "fcc_frn", "0001234567"),
        ("person", "sec_person", "0001234567"),
    ]
    expected = [mint_reference_id(k, s, i) for k, s, i in samples]
    actual = mint_reference_ids_batch(
        [k for k, _, _ in samples],
        [s for _, s, _ in samples],
        [i for _, _, i in samples],
    )
    assert actual == expected

    # Fail-closed checks: control chars, untrimmed, empty, bad grammar, EIN non-merge-key, wrong kind.
    bad_batches = [
        (["organization"], ["state_charter"], ["US-CO|123\x00456"]),
        (["organization"], ["state_charter"], ["US-CO|123\x1f456"]),
        (["organization"], ["state_charter"], ["US-CO|123\x7f456"]),
        (["organization"], ["state_charter"], [" US-CO|123456"]),
        (["organization"], ["state_charter"], [""]),
        (["organization"], ["state_charter"], ["US-CO:20201234567"]),
        (["organization"], ["lei"], ["NOT_AN_LEI"]),
        (["organization"], ["ein"], ["123456789"]),
        (["person"], ["lei"], ["5493001KJTIIGC8Y1R12"]),
    ]
    for ks, ss, ids in bad_batches:
        with pytest.raises(ValueError):
            mint_reference_ids_batch(ks, ss, ids)


def test_gleif_rr_future_or_inactive_base_lei_emits_alias_never_duplicate_canonical(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Reproducer for BANK BELVEB OJSC (valid_from > as_of): never emit duplicate entity_obs or canonical label."""
    _patch_stream_3b_registries(monkeypatch)
    child_lei = "25340038P8SYW80B9W34"
    parent_lei = "54930022222222222202"

    base_dir = tmp_path / "base"
    base_dir.mkdir()
    ei_path = base_dir / "entity-identifiers.parquet"
    orgs_path = base_dir / "organizations.parquet"
    pq.write_table(
        pa.Table.from_pylist(
            [
                {
                    "entity_kind": "organization",
                    "source_system": "lei",
                    "source_identifier": child_lei,
                    "org_id": "ref_org:8f042baf7b8be718",
                    "audience": "publishable",
                    "valid_from": date(2026, 12, 18),  # > AS_OF (2026-11-22)!
                    "valid_through": None,
                },
                {
                    "entity_kind": "organization",
                    "source_system": "lei",
                    "source_identifier": parent_lei,
                    "org_id": "org:2222222222222222",
                    "audience": "publishable",
                    "valid_from": date(2020, 1, 1),
                    "valid_through": None,
                },
            ]
        ),
        ei_path,
    )
    pq.write_table(
        pa.Table.from_pylist(
            [
                {
                    "org_id": "ref_org:8f042baf7b8be718",
                    "canonical_name": "BANK BELVEB OJSC",
                    "state": None,
                    "status": "active",
                    "audience": "publishable",
                },
                {
                    "org_id": "org:2222222222222222",
                    "canonical_name": "VEB PARENT CORP",
                    "state": None,
                    "status": "active",
                    "audience": "publishable",
                },
            ]
        ),
        orgs_path,
    )
    base_tables = {"linked/entity-identifiers": ei_path, "linked/organizations": orgs_path}

    # Preserve exact 3-tuple signature of _load_base_state while _load_all_base_leis catches future LEI.
    active_leis, base_fdic, base_edges = _load_base_state(base_tables, as_of=AS_OF)
    assert child_lei not in active_leis
    assert parent_lei in active_leis
    assert base_fdic == {} and base_edges == set()
    assert _load_all_base_leis(base_tables) == {child_lei, parent_lei}

    rr_path = tmp_path / "gleif_rr.parquet"
    lei2_path = tmp_path / "gleif_lei2.parquet"
    pq.write_table(
        pa.Table.from_pylist(
            [
                {
                    "child_lei": child_lei,
                    "child_node_type": "LEI",
                    "parent_lei": parent_lei,
                    "parent_node_type": "LEI",
                    "relationship_type": "IS_DIRECTLY_CONSOLIDATED_BY",
                    "relationship_status": "ACTIVE",
                    "registration_status": "PUBLISHED",
                    "validation_documents": "ACCOUNTS_FILING",
                    "validation_sources": "FULLY_CORROBORATED",
                    "start_date": "2020-01-01",
                    "end_date": None,
                }
            ]
        ),
        rr_path,
    )
    pq.write_table(
        pa.Table.from_pylist(
            [
                {
                    "lei": child_lei,
                    "legal_name": "Belvnesheconombank OJSC",
                    "entity_category": "GENERAL",
                    "entity_status": "ACTIVE",
                    "registration_status": "ISSUED",
                    "hq_country": "BY",
                    "hq_region": None,
                    "legal_jurisdiction": "BY",
                    "registration_authority_id": None,
                    "registration_authority_entity_id": None,
                    "last_update_date": "2026-11-01",
                },
                {
                    "lei": parent_lei,
                    "legal_name": "VEB PARENT CORP",
                    "entity_category": "GENERAL",
                    "entity_status": "ACTIVE",
                    "registration_status": "ISSUED",
                    "hq_country": "RU",
                    "hq_region": None,
                    "legal_jurisdiction": "RU",
                    "registration_authority_id": None,
                    "registration_authority_entity_id": None,
                    "last_update_date": "2026-11-01",
                },
            ]
        ),
        lei2_path,
    )
    pins = {
        "gleif_rr": ConnectorInputPin(
            system="gleif_relationships",
            provenance="catalog",
            path=rr_path,
            sha256=sha256(rr_path.read_bytes()).hexdigest(),
            observed_at="2026-11-22T00:00:00Z",
            scope="test:gleif_rr",
        ),
        "gleif_lei2": ConnectorInputPin(
            system="gleif_lei_entities",
            provenance="catalog",
            path=lei2_path,
            sha256=sha256(lei2_path.read_bytes()).hexdigest(),
            observed_at="2026-11-22T00:00:00Z",
            scope="test:gleif_lei2",
        ),
    }
    ctx = ConnectorContext(
        as_of=AS_OF,
        base_tables=base_tables,
        scratch_dir=tmp_path / "scratch",
        allow_tier2_mint=True,
        input_pins=pins,
    )
    out = GleifRrConnector().extract(ctx)
    obs_anchors = set(out.entity_obs["anchor_identifier"].to_pylist())
    assert child_lei not in obs_anchors, "Existing base LEI must NOT emit duplicate entity_obs"
    child_labels = [
        row for row in out.label_claim.to_pylist() if row["anchor_identifier"] == child_lei
    ]
    assert len(child_labels) == 1
    assert child_labels[0]["label_kind"] == "alias"
    assert child_labels[0]["label"] == "Belvnesheconombank OJSC"


def test_openstates_defer_unverified_crosslinks_routes_to_review_queue(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """defer_unverified_crosslinks=True must emit zero active positive person judgements."""
    from tests.test_connector_cisa_gov import _patch_stream_3d_registries

    _patch_stream_3d_registries(monkeypatch)
    base_tables = _write_os_base_people(tmp_path / "base")

    people_pin = _write_os_pin(
        tmp_path / "os_people.parquet",
        pa.Table.from_pylist(
            [
                {
                    "ocd_person_id": "ocd-person/11111111-1111-4111-8111-111111111111",
                    "name": "Maria Alvarez",
                    "given_name": "Maria",
                    "family_name": "Alvarez",
                    "birth_year": 1974,
                    "primary_party": "Democratic",
                    "other_names_json": "[]",
                    "external_ids_json": json.dumps({"bioguide": ["A000371"]}),
                    "state_code": "CA",
                    "record_status": "active",
                    "role_bucket": "legislature",
                    "source_locator_json": "{}",
                }
            ]
        ),
        "openstates_people",
    )
    orgs_pin = _write_os_pin(
        tmp_path / "os_orgs.parquet",
        pa.Table.from_pylist(
            [
                {
                    "ocd_organization_id": "ocd-organization/aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa",
                    "name": "California State Senate",
                    "classification": "upper",
                    "chamber": "upper",
                    "jurisdiction": "ocd-jurisdiction/country:us/state:ca/government",
                    "state_code": "CA",
                    "parent_organization_id": None,
                    "source_locator_json": "{}",
                }
            ]
        ),
        "openstates_organizations",
    )
    roles_pin = _write_os_pin(
        tmp_path / "os_roles.parquet",
        pa.schema(
            [
                pa.field("role_record_id", pa.string()),
                pa.field("ocd_person_id", pa.string()),
                pa.field("role_kind", pa.string()),
                pa.field("role_type", pa.string()),
                pa.field("ocd_organization_id", pa.string()),
                pa.field("jurisdiction", pa.string()),
                pa.field("state_code", pa.string()),
                pa.field("district", pa.string()),
                pa.field("party", pa.string()),
                pa.field("role_title", pa.string()),
                pa.field("start_date", pa.string()),
                pa.field("end_date", pa.string()),
                pa.field("source_locator_json", pa.string()),
            ]
        ).empty_table(),
        "openstates_roles",
    )
    ctx = ConnectorContext(
        as_of=AS_OF,
        base_tables=base_tables,
        scratch_dir=tmp_path / "scratch",
        allow_tier2_mint=True,
        input_pins={
            "openstates_people": people_pin,
            "openstates_organizations": orgs_pin,
            "openstates_roles": roles_pin,
        },
    )
    out = OpenStatesConnector(defer_unverified_crosslinks=True).extract(ctx)
    jq_rows = out.judgement_or_queue.to_pylist()
    assert not any(r["record_kind"] == "judgement" for r in jq_rows)
    held = [r for r in jq_rows if r["record_kind"] == "review_queue"]
    assert len(held) == 1
    assert held[0]["ruling"] == OPENSTATES_RULING_EXTERNAL_ID
    assert held[0]["left_source_system"] == "person_mention"
    assert "ocd-person/11111111-1111-4111-8111-111111111111" in set(
        out.entity_obs["anchor_identifier"].to_pylist()
    )


def test_pudl_ex21_duckdb_parquet_fast_path_matches_csv_path(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """DuckDB streaming Parquet fast path must produce bit-identical rows to the CSV path."""
    _patch_stream_3b_registries(monkeypatch)
    base_dir = tmp_path / "base"
    base_dir.mkdir()
    ids_p = base_dir / "entity-identifiers.parquet"
    orgs_p = base_dir / "organizations.parquet"
    pq.write_table(
        pa.Table.from_pylist(
            [
                {
                    "entity_kind": "organization",
                    "source_system": "sec",
                    "source_identifier": "0001326801",
                    "org_id": "org:meta111111111111",
                    "audience": "publishable",
                    "valid_from": None,
                    "valid_through": None,
                }
            ]
        ),
        ids_p,
    )
    pq.write_table(
        pa.Table.from_pylist(
            [
                {
                    "org_id": "org:meta111111111111",
                    "canonical_name": "Meta Platforms, Inc.",
                    "status": "active",
                    "audience": "publishable",
                }
            ]
        ),
        orgs_p,
    )
    base_tables = {"linked/entity-identifiers": ids_p, "linked/organizations": orgs_p}

    rows = [
        {
            "filename_sec10k": "0001326801-24-000012.txt",
            "report_date": "2024-12-31",
            "parent_company_cik": "1326801",
            "parent_company_name": "Meta Platforms, Inc.",
            "subsidiary_company_name": "Instagram\x07  LLC",
            "subsidiary_company_location": "Delaware",
            "fraction_owned": "1.0",
            "subsidiary_cik": "",
        },
        {
            "filename_sec10k": "0001326801-25-000012.txt",
            "report_date": "2025-12-31",
            "parent_company_cik": "1326801",
            "parent_company_name": "Meta Platforms, Inc.",
            "subsidiary_company_name": "Instagram LLC",
            "subsidiary_company_location": "Delaware",
            "fraction_owned": "1.0",
            "subsidiary_cik": "",
        },
        {
            "filename_sec10k": "0001326801-25-000012.txt",
            "report_date": "2025-12-31",
            "parent_company_cik": "1326801",
            "parent_company_name": "Meta Platforms, Inc.",
            "subsidiary_company_name": "WhatsApp Inc.",
            "subsidiary_company_location": "Québec",
            "fraction_owned": "",
            "subsidiary_cik": "",
        },
    ]
    pq_path = tmp_path / "ex21.parquet"
    csv_path = tmp_path / "ex21.csv"
    pq.write_table(pa.Table.from_pylist(rows), pq_path)
    with csv_path.open("w", newline="", encoding="utf-8") as fh:
        w = csv.DictWriter(fh, fieldnames=list(rows[0].keys()))
        w.writeheader()
        w.writerows(rows)

    def _run(path: Path) -> Any:
        pin = ConnectorInputPin(
            system="pudl_ex21_subsidiaries",
            provenance="catalog",
            path=path,
            sha256=sha256(path.read_bytes()).hexdigest(),
            observed_at="2026-11-22T00:00:00Z",
            scope="test:pudl",
        )
        sc_dir = tmp_path / f"sc-{path.suffix}"
        sc_dir.mkdir(parents=True, exist_ok=True)
        # Plant a stale scratch duckdb file to verify crash-recovery unlinks cleanly before connect.
        (sc_dir / "pudl_ex21.duckdb").write_bytes(b"not-a-valid-duckdb-file")
        ctx = ConnectorContext(
            as_of=AS_OF,
            base_tables=base_tables,
            scratch_dir=sc_dir,
            allow_tier2_mint=True,
            input_pins={"pudl_ex21": pin},
        )
        return PudlEx21Connector().extract(ctx)

    out_pq = _run(pq_path)
    out_csv = _run(csv_path)
    assert out_pq.entity_obs.num_rows == out_csv.entity_obs.num_rows == 2
    assert out_pq.rel_claim.num_rows == out_csv.rel_claim.num_rows == 2
    assert sorted(
        (
            r["anchor_identifier"],
            r["canonical_name"],
            r["normalized_name"],
            r["evidence_locator"].split("#", 1)[1],
        )
        for r in out_pq.entity_obs.to_pylist()
    ) == sorted(
        (
            r["anchor_identifier"],
            r["canonical_name"],
            r["normalized_name"],
            r["evidence_locator"].split("#", 1)[1],
        )
        for r in out_csv.entity_obs.to_pylist()
    )
    assert sorted(
        (
            r["subject_identifier"],
            r["object_identifier"],
            r["valid_from"],
            r["valid_through"],
            r["role_detail"],
            r["evidence_locator"].split("#", 1)[1],
        )
        for r in out_pq.rel_claim.to_pylist()
    ) == sorted(
        (
            r["subject_identifier"],
            r["object_identifier"],
            r["valid_from"],
            r["valid_through"],
            r["role_detail"],
            r["evidence_locator"].split("#", 1)[1],
        )
        for r in out_csv.rel_claim.to_pylist()
    )
    assert sorted(
        (r["anchor_identifier"], r["label_kind"], r["label"])
        for r in out_pq.label_claim.to_pylist()
    ) == sorted(
        (r["anchor_identifier"], r["label_kind"], r["label"])
        for r in out_csv.label_claim.to_pylist()
    )


def test_state_charters_multipartition_pins_and_vectorized_invariants(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Multi-partition state_business_charters:* pins must extract strictly Tier-2 orgs with zero person leaks."""
    _patch_stream_4a_registries(monkeypatch)
    def _charter(jur: str, num: str, name: str) -> dict[str, Any]:
        return {
            "state_charter_id": f"{jur}|{num}",
            "jurisdiction": jur,
            "charter_number_raw": num,
            "legal_name": name,
            "status_norm": "active",
            "formation_date": date(2020, 1, 1),
            "dissolution_date": None,
            "principal_address_norm": f"100 MAIN ST | DENVER | {jur.split('-')[1]}",
            "registered_agent_name_raw": None,
            "registered_agent_name_norm": None,
            "registered_agent_address_norm": None,
            "is_statutory_agent_name": False,
            "is_statutory_agent_address": False,
            "release_date": AS_OF,
            "source_locator_json": "{}",
        }

    p_co = _write_sc_pin(
        tmp_path / "co.parquet",
        pa.Table.from_pylist(
            [
                _charter("US-CO", "20201111111", "ROCKY MOUNTAIN HOLDINGS LLC"),
                _charter("US-CO", "20202222222", "ALPINE VENTURES INC"),
            ]
        ),
        "state_business_charters_us_co",
    )
    p_ct = _write_sc_pin(
        tmp_path / "ct.parquet",
        pa.Table.from_pylist([_charter("US-CT", "0998877", "NUTMEG CAPITAL CORP")]),
        "state_business_charters_us_ct",
    )
    p_mgr = _write_sc_pin(
        tmp_path / "mgr.parquet",
        pa.Table.from_pylist(
            [
                {
                    "charter_id": "US-CO|20201111111",
                    "manager_name_raw": "ALPINE VENTURES INC",
                    "manager_role_raw": "Manager",
                    "manager_charter_id_optional": "US-CO|20202222222",
                    "source_locator_json": "{}",
                },
                {
                    "charter_id": "US-CO|20201111111",
                    "manager_name_raw": "Jane Private Member",
                    "manager_role_raw": "Member",
                    "manager_charter_id_optional": None,
                    "source_locator_json": "{}",
                },
            ]
        ),
        "state_corporate_managers",
    )
    stop_path = tmp_path / "stop.parquet"
    write_stoplist_parquet(
        pa.Table.from_pylist(
            [
                {
                    "entry_kind": "agent_name",
                    "normalized_key": "CT CORPORATION SYSTEM",
                    "distinct_charter_count": 500,
                    "jurisdictions": "US-CO",
                    "source_basis": "seed_known_ra",
                }
            ],
            schema=STOPLIST_SCHEMA,
        ),
        stop_path,
    )
    p_stop = ConnectorInputPin(
        system="state_statutory_agent_stoplist",
        provenance="catalog",
        path=stop_path,
        sha256=sha256(stop_path.read_bytes()).hexdigest(),
        observed_at="2026-11-22T00:00:00Z",
        scope="test:stoplist",
    )
    ctx = ConnectorContext(
        as_of=AS_OF,
        base_tables={},
        scratch_dir=tmp_path / "scratch",
        allow_tier2_mint=True,
        input_pins={
            "state_business_charters:US-CO": p_co,
            "state_business_charters:US-CT": p_ct,
            "state_corporate_managers": p_mgr,
            "statutory_agent_stoplist": p_stop,
        },
    )
    out = StateChartersConnector().extract(ctx)
    assert out.entity_obs.num_rows == 3
    assert set(out.entity_obs["mint_tier"].to_pylist()) == {"tier2_ref"}
    assert set(out.entity_obs["entity_kind"].to_pylist()) == {"organization"}
    assert out.rel_claim.num_rows == 1
    assert out.rel_claim["subject_kind"].to_pylist() == ["organization"]
    assert out.rel_claim["object_kind"].to_pylist() == ["organization"]


def test_publish_public_entity_resolution_sharding_registered() -> None:
    """entity_resolution must be registered for entity_kind v2 sharding once > shard_max_bytes."""
    assert pp.SHARDED_TABLE_PARTITION_COLUMNS["entity_resolution"] == "entity_kind"


def test_normalize_name_ascii_fast_path_bit_exact() -> None:
    """ASCII fast path in normalize_name() must match full Unicode NFD/NFC path bit-for-bit."""
    import re
    import unicodedata
    from spicyentities.names import normalize_name

    non_alnum = re.compile(r"[\W_]+")

    def _ref(text: str | None) -> str:
        folded = unicodedata.normalize("NFD", unicodedata.normalize("NFC", text or "").lower())
        stripped = "".join(ch for ch in folded if not unicodedata.combining(ch))
        return non_alnum.sub(" ", unicodedata.normalize("NFC", stripped)).strip()

    ascii_samples = [
        None,
        "",
        "   ",
        "Hart InterCivic, Inc.",
        "AT&T Mobility LLC (US-TX)",
        "A_B_C---123!@#$%^&*()+=",
        "".join(chr(c) for c in range(128)),
    ]
    unicode_samples = [
        "Café Müller & Söhne GmbH",
        "José García-López",
        "БАНК БЕЛВЭБ",
        "東京株式会社",
    ]
    for sample in (*ascii_samples, *unicode_samples):
        assert normalize_name(sample) == _ref(sample), repr(sample)


def test_streaming_search_entities_audit_catches_cross_rg_leak_and_unsorted_dup(
    tmp_path: Path,
) -> None:
    """Row-group streaming _audit_search_entities_parquet() catches privacy leaks and unsorted dups across RGs."""
    def _row(sid: str, mk: str, eid: str) -> dict[str, Any]:
        return {
            "source_id": sid,
            "member_key": mk,
            "entity_id": eid,
            "entity_kind": "organization",
            "title": "Acme Corp",
            "summary": "Acme Corp",
            "body": "Acme Corp",
            "canonical_name": "Acme Corp",
            "label": None if sid == "organizations" else "Acme Corp",
            "label_kind": None,
            "source_system": None,
            "source_identifier": None,
            "current_id": None,
            "status": "active",
            "entity_kinds": ["organization"] if sid == "organizations" else ["label"],
            "org_kinds": ["sam_registrant"],
            "states": ["TX"],
            "identifier_schemes": [],
            "identifiers": [eid],
            "rank_score": 1,
        }

    # Unsorted duplicate split across two 2-row row groups + non-publishable org in RG 2.
    rows = [
        _row("organizations", "org:2222222222222222", "org:2222222222222222"),
        _row("organizations", "org:1111111111111111", "org:1111111111111111"),
        _row("organizations", "org:2222222222222222", "org:2222222222222222"),
        _row("organizations", "org:9999999999999999", "org:9999999999999999"),
    ]
    tbl = pa.Table.from_pylist(rows, schema=pp.SEARCH_ENTITIES_SCHEMA)
    raw_path = tmp_path / "tmp.parquet"
    pq.write_table(tbl, raw_path, compression="zstd", row_group_size=2, write_page_index=True)
    sha12 = sha256(raw_path.read_bytes()).hexdigest()[:12]
    part_path = tmp_path / f"part-{sha12}.parquet"
    raw_path.rename(part_path)

    allowed_orgs = {"org:1111111111111111", "org:2222222222222222"}
    n, viol_set = pp._audit_search_entities_parquet(
        part_path,
        pub_orgs_set=allowed_orgs,
        pub_people_set=set(),
        orgs_rows=2,
        people_rows=0,
        labels_rows=0,
        identifiers_rows=0,
        redirects_rows=0,
        require_zstd_and_sort=True,
    )
    assert n == 4
    assert any("non-publishable org_id" in v and "org:9999999999999999" in v for v in viol_set), viol_set
    assert any("duplicate (source_id, member_key)" in v for v in viol_set), viol_set
    assert any("not sorted ascending" in v for v in viol_set), viol_set

    # Fallback Arrow-array path produces the exact same violations.
    n2, viol_arr = pp._audit_search_entities_parquet(
        part_path,
        pub_orgs_arr=pa.array(sorted(allowed_orgs)),
        pub_people_arr=pa.array([], type=pa.string()),
        pub_entities_arr=pa.array(sorted(allowed_orgs)),
        orgs_rows=2,
        people_rows=0,
        labels_rows=0,
        identifiers_rows=0,
        redirects_rows=0,
        require_zstd_and_sort=True,
    )
    assert n2 == 4
    assert viol_arr == viol_set


def test_resolver_pack_spilled_build_refuses_orphan_entity_resolution(tmp_path: Path) -> None:
    """Two-stage spilled resolver_pack.build() must refuse entity_resolution rows missing from entities."""
    from spicyentities.resolver import digest
    from spicyentities.resolver_pack import build as build_resolver_pack
    from tests.test_resolver import DAY, export as export_resolver_fixture

    root = tmp_path / "pub"
    export_resolver_fixture(root)
    er_path = root / "snapshot" / "entity_resolution.parquet"
    er_rows = pq.read_table(er_path).to_pylist()
    er_rows.append(
        {
            "entity_id": "org:orphan",
            "entity_kind": "organization",
            "status": "active",
            "audience": "publishable",
            "as_of": DAY,
            "current_entity_id": "org:orphan",
            "current_successor_entity_ids": None,
        }
    )
    pq.write_table(pa.Table.from_pylist(er_rows), er_path)
    pub_json = root / "publication.v1.json"
    m = json.loads(pub_json.read_text(encoding="utf-8"))
    m["tables"]["entity_resolution"]["rows"] = len(er_rows)
    m["tables"]["entity_resolution"]["bytes"] = er_path.stat().st_size
    m["tables"]["entity_resolution"]["sha256"] = digest(er_path)
    pub_json.write_text(json.dumps(m), encoding="utf-8")

    with pytest.raises(ValueError, match="Missing entity row"):
        build_resolver_pack(root, tmp_path / "pack", publication_sha256=digest(pub_json))


def test_mint_reference_ids_batch_supports_unregistered_tier2_system() -> None:
    """mint_reference_ids_batch() must match mint_reference_id() on valid unregistered source-scoped systems."""
    from spicyentities.ledger import mint_reference_id, mint_reference_ids_batch

    got = mint_reference_ids_batch(
        ["organization", "organization"],
        ["irs_eo_bmf", "irs_eo_bmf"],
        ["123456789", "987654321"],
    )
    expected = [
        mint_reference_id("organization", "irs_eo_bmf", "123456789"),
        mint_reference_id("organization", "irs_eo_bmf", "987654321"),
    ]
    assert got == expected


def test_state_charters_allow_tier2_mint_false_quarantines_ambiguous_manager(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """When allow_tier2_mint=False, two same-named active charters (one admitted, one not) MUST quarantine."""
    _patch_stream_4a_registries(monkeypatch)

    def _charter(jur: str, num: str, name: str) -> dict[str, Any]:
        return {
            "state_charter_id": f"{jur}|{num}",
            "jurisdiction": jur,
            "charter_number_raw": num,
            "legal_name": name,
            "status_norm": "active",
            "formation_date": date(2020, 1, 1),
            "dissolution_date": None,
            "principal_address_norm": "100 MAIN ST | DENVER | CO",
            "registered_agent_name_raw": None,
            "registered_agent_name_norm": None,
            "registered_agent_address_norm": None,
            "is_statutory_agent_name": False,
            "is_statutory_agent_address": False,
            "release_date": AS_OF,
            "source_locator_json": "{}",
        }

    p_co = _write_sc_pin(
        tmp_path / "co_ambig.parquet",
        pa.Table.from_pylist(
            [
                _charter("US-CO", "20201111111", "MANAGED TARGET LLC"),
                _charter("US-CO", "20202222222", "DUP MANAGER HOLDINGS INC"),
                _charter("US-CO", "20203333333", "DUP MANAGER HOLDINGS INC"),
            ]
        ),
        "state_business_charters_us_co",
    )
    p_mgr = _write_sc_pin(
        tmp_path / "mgr_ambig.parquet",
        pa.Table.from_pylist(
            [
                {
                    "charter_id": "US-CO|20201111111",
                    "manager_name_raw": "DUP MANAGER HOLDINGS INC",
                    "manager_role_raw": "Manager",
                    "manager_charter_id_optional": None,
                    "source_locator_json": "{}",
                }
            ]
        ),
        "state_corporate_managers",
    )
    stop_path = tmp_path / "stop_ambig.parquet"
    write_stoplist_parquet(
        pa.Table.from_pylist(
            [
                {
                    "entry_kind": "agent_name",
                    "normalized_key": "CT CORPORATION SYSTEM",
                    "distinct_charter_count": 500,
                    "jurisdictions": "US-CO",
                    "source_basis": "seed_known_ra",
                }
            ],
            schema=STOPLIST_SCHEMA,
        ),
        stop_path,
    )
    p_stop = ConnectorInputPin(
        system="state_registered_agent_stoplist",
        provenance="catalog",
        path=stop_path,
        sha256=sha256(stop_path.read_bytes()).hexdigest(),
        observed_at="2026-11-22T00:00:00Z",
        scope="test:stoplist",
    )
    # Only the managed charter and ONE of the two same-named active managers exist in base!
    base_orgs_pq = tmp_path / "base_orgs.parquet"
    base_ids_pq = tmp_path / "base_ids.parquet"
    pq.write_table(
        pa.Table.from_pylist(
            [
                {
                    "org_id": "org:target",
                    "canonical_name": "MANAGED TARGET LLC",
                    "status": "active",
                    "audience": "publishable",
                },
                {
                    "org_id": "org:mgr1",
                    "canonical_name": "DUP MANAGER HOLDINGS INC",
                    "status": "active",
                    "audience": "publishable",
                },
            ]
        ),
        base_orgs_pq,
    )
    pq.write_table(
        pa.Table.from_pylist(
            [
                {
                    "org_id": "org:target",
                    "entity_kind": "organization",
                    "source_system": "state_charter",
                    "source_identifier": "US-CO|20201111111",
                    "is_primary": True,
                    "audience": "publishable",
                    "valid_from": date(2020, 1, 1),
                    "valid_through": None,
                },
                {
                    "org_id": "org:mgr1",
                    "entity_kind": "organization",
                    "source_system": "state_charter",
                    "source_identifier": "US-CO|20202222222",
                    "is_primary": True,
                    "audience": "publishable",
                    "valid_from": date(2020, 1, 1),
                    "valid_through": None,
                },
            ]
        ),
        base_ids_pq,
    )
    sc_dir = tmp_path / "sc_ambig"
    sc_dir.mkdir(parents=True, exist_ok=True)
    # Also plant stale state_charters.duckdb to verify crash recovery unlinks cleanly.
    (sc_dir / "state_charters.duckdb").write_bytes(b"corrupt")
    ctx = ConnectorContext(
        as_of=AS_OF,
        base_tables={"linked/organizations": base_orgs_pq, "linked/entity-identifiers": base_ids_pq},
        scratch_dir=sc_dir,
        allow_tier2_mint=False,
        input_pins={
            "state_business_charters:us_co": p_co,
            "state_corporate_managers": p_mgr,
            "state_statutory_agent_stoplist": p_stop,
        },
    )
    out = StateChartersConnector().extract(ctx)
    assert out.rel_claim.num_rows == 0, "Ambiguous manager must NOT falsely resolve when allow_tier2_mint=False"
    jq_cats = [r["category"] for r in out.judgement_or_queue.to_pylist()]
    assert "state-charter-manager-ambiguous" in jq_cats


def test_state_charters_invariants_fail_closed_on_nulls() -> None:
    """_assert_charters_privacy_and_tier2_invariants must reject NULL entity_kind or NULL charter IDs."""
    from spicyentities.connector_spec import (
        ENTITY_OBS_SCHEMA,
        ID_CLAIM_SCHEMA,
        JUDGEMENT_OR_QUEUE_SCHEMA,
        LABEL_CLAIM_SCHEMA,
        REL_CLAIM_SCHEMA,
        ConnectorOutput,
    )
    from spicyentities.connectors.state_charters import (
        _assert_charters_privacy_and_tier2_invariants,
    )

    bad_obs = pa.Table.from_pylist(
        [
            {
                "obs_key": "k1",
                "entity_kind": None,
                "anchor_system": "state_charter",
                "anchor_identifier": "US-CO|20201111111",
                "canonical_name": "TEST LLC",
                "normalized_name": "test llc",
                "role_or_kind": "state_registered_entity",
                "parent_anchor_system": None,
                "parent_anchor_identifier": None,
                "state": "CO",
                "country": "US",
                "birth_year": None,
                "status": "active",
                "audience": "publishable",
                "mint_tier": "tier2_ref",
                "source_sha256": "a" * 64,
                "evidence_locator": "spicy-regs:test#{}",
            }
        ],
        schema=ENTITY_OBS_SCHEMA,
    )
    out = ConnectorOutput(
        entity_obs=bad_obs,
        id_claim=ID_CLAIM_SCHEMA.empty_table(),
        rel_claim=REL_CLAIM_SCHEMA.empty_table(),
        label_claim=LABEL_CLAIM_SCHEMA.empty_table(),
        judgement_or_queue=JUDGEMENT_OR_QUEUE_SCHEMA.empty_table(),
        source_pins=(),
    )
    with pytest.raises(ValueError, match="state-charter-no-private-individuals"):
        _assert_charters_privacy_and_tier2_invariants(out)
