"""Track 5 (`ss-s8or` Part A) tests: PUDL Ex.21 truncated-stub & mutual-2-cycle scrub + opt-in Ring-2 state_charters mode."""

from __future__ import annotations

import csv
import json
from dataclasses import replace
from datetime import UTC, date, datetime
from hashlib import sha256
from pathlib import Path
from typing import Any

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from spicyentities import connector_engine, guards
from spicyentities.base_snapshot import freeze_base_snapshot, load_base_snapshot
from spicyentities.build import build_seed_release, write_catalog_declarations
from spicyentities.connector_engine import EngineOptions, run_connectors
from spicyentities.connector_spec import (
    ConnectorContext,
    ConnectorInputPin,
    validate_arrow_table_schema,
    validate_connector_registration,
)
from spicyentities.connectors.pudl_ex21 import (
    CATEGORY_MUTUAL_COFILER_CYCLE,
    CATEGORY_TRUNCATED_STUB,
    PUDL_EX21_SUB_SYSTEM,
    RULING_MUTUAL_COFILER_CYCLE,
    RULING_TRUNCATED_STUB,
    PudlEx21Connector,
    classify_ex21_subsidiary_name,
    is_truncated_ex21_stub,
    make_parent_scoped_sub_key,
    stripped_ex21_core_tokens,
)
from spicyentities.connectors.state_charters import (
    RING2_STATE_CHARTERS_MANIFEST_FILENAME,
    RING2_STATE_CHARTERS_MANIFEST_SCHEMA_VERSION,
    RING2_STATE_CHARTERS_REF_FILENAME,
    RING2_STATE_CHARTERS_REF_SCHEMA,
    RING2_STATE_CHARTERS_STATS_FILENAME,
    StateChartersConnector,
)
from spicyentities.fixtures import write_fixture_ledger
from spicyentities.names import normalize_name
from spicyentities.statutory_agent_stoplist import (
    StoplistLookup,
    write_stoplist_parquet,
)
from tests.test_connector_gleif_rr import (
    _assert_zero_open_held_collision,
    _OfflineDdkBackend,
    _patch_stream_3b_registries,
)
from tests.test_connector_state_charters import (
    _assert_no_open_held_collision,
    _patch_stream_4a_registries,
    _write_base_with_gleif_ra,
    _write_pin,
)

AS_OF = date(2026, 12, 25)
DATAMAP_ROOT = Path(__file__).resolve().parents[1] / "datamap"


def _df_to_duckdb(sql: str, target_table: str) -> str:
    """Translate DataFusion ODCS guard SQL to DuckDB SQL for live guard verification."""
    q = sql.replace("${object}", target_table)
    q = q.replace("regexp_like(", "regexp_matches(")
    q = q.replace("to_char(valid_from, '%Y-%m-%d')", "strftime(valid_from, '%Y-%m-%d')")
    q = q.replace("encode(sha256(", "sha256(").replace("), 'hex')", ")")
    return q


def _assert_all_live_entity_resolution_and_relationship_guards_zero(
    build_res: Any, *, as_of: date
) -> None:
    """Materialize L4 answer views over Stage 1-4 output and verify 0 violations across ALL guards."""
    with duckdb.connect() as db:
        for alias, fname in (
            ("people", "linked/people.parquet"),
            ("organizations", "linked/organizations.parquet"),
            ("entity_identifiers", "linked/entity-identifiers.parquet"),
            ("entity_matches", "linked/entity-matches.parquet"),
            ("entity_labels", "linked/entity-labels.parquet"),
            ("entity_relationships", "linked/entity-relationships.parquet"),
            ("entity_judgements", "linked/entity-judgements.parquet"),
            ("entity_redirects", "linked/entity-redirects.parquet"),
            ("entity_lifecycle_events", "linked/entity-lifecycle-events.parquet"),
            ("review_queue", "linked/review-queue.parquet"),
            ("government_units", "linked/government-units.parquet"),
            ("government_unit_codes", "linked/government-unit-codes.parquet"),
            ("government_unit_events", "linked/government-unit-events.parquet"),
            ("federal_agencies", "source/federal-agencies.parquet"),
            ("bundle_identifier_claims", "source/bundle-identifier-claims.parquet"),
            ("relationship_mentions", "source/relationship-mentions.parquet"),
        ):
            db.register(alias, db.read_parquet(str(build_res.tables_dir / fname)))
        db.register(
            "prior_entity_judgements",
            db.read_parquet(str(build_res.prior_judgements_path)),
        )
        db.register(
            "prior_review_queue",
            db.read_parquet(str(build_res.prior_review_queue_path)),
        )

        as_of_lit = f"DATE '{as_of.isoformat()}'"
        er_sql = (
            (DATAMAP_ROOT / "answers/sql/entity_resolution.sql")
            .read_text(encoding="utf-8")
            .replace("$as_of", as_of_lit)
        )
        ep_sql = (
            (DATAMAP_ROOT / "answers/sql/relationship_episodes.sql")
            .read_text(encoding="utf-8")
            .replace("$as_of", as_of_lit)
            .replace("$event_cutoff_date", as_of_lit)
        )
        pr_sql = (
            (DATAMAP_ROOT / "answers/sql/projected_relationships.sql")
            .read_text(encoding="utf-8")
            .replace("$as_of", as_of_lit)
        )
        db.register("entity_resolution", db.execute(er_sql).to_arrow_table())
        db.register("relationship_episodes", db.execute(ep_sql).to_arrow_table())
        pr_tbl = db.execute(pr_sql).to_arrow_table()
        ep_idx = pr_tbl.schema.get_field_index("episode_count")
        pr_tbl = pr_tbl.set_column(
            ep_idx, "episode_count", pr_tbl.column(ep_idx).cast(pa.int64())
        )
        db.register("projected_relationships", pr_tbl)

        for rule in guards.entity_resolution_guards():
            cnt = int(
                db.execute(
                    _df_to_duckdb(rule["query"], "entity_resolution")
                ).fetchone()[0]
            )
            assert cnt == 0, f"Guard failed: {rule['name']} returned {cnt} violations"

        for rule in guards.relationship_guards():
            cnt = int(
                db.execute(
                    _df_to_duckdb(rule["query"], "projected_relationships")
                ).fetchone()[0]
            )
            assert cnt == 0, f"Guard failed: {rule['name']} returned {cnt} violations"


def _write_pudl_pin(path: Path, rows: list[dict[str, Any]]) -> ConnectorInputPin:
    path.parent.mkdir(parents=True, exist_ok=True)
    if path.suffix.lower() == ".csv":
        with path.open("w", newline="", encoding="utf-8") as fh:
            writer = csv.DictWriter(fh, fieldnames=list(rows[0].keys()))
            writer.writeheader()
            for r in rows:
                writer.writerow(
                    {
                        k: (v.isoformat() if isinstance(v, date) else ("" if v is None else v))
                        for k, v in r.items()
                    }
                )
    else:
        pq.write_table(pa.Table.from_pylist(rows), path)
    return ConnectorInputPin(
        system="sec",
        provenance="catalog",
        path=path,
        sha256=sha256(path.read_bytes()).hexdigest(),
        observed_at="2026-12-25T00:00:00Z",
        scope=f"test:{path.name}",
    )


def test_pudl_ex21_truncated_stub_classifier_and_valid_negative_controls() -> None:
    """Reject empty-core / bare single-generic-word parser stubs while passing all legitimate named subsidiaries."""
    rejected_stubs = [
        "MANAGEMENT, INC",
        "SYSTEMS, INC",
        "GROUP, INC",
        "HOLDINGS, LLC",
        "Services, L.P.",
        "Partners, Co.",
        "Properties, Inc.",
        "Investments, Ltd.",
        "Ventures, Corp.",
        "Capital, LLC",
        "Enterprises, Inc.",
        "Industries, Corp.",
        "International, Inc.",
        "Solutions, LLC",
        "Technologies, Inc.",
        "Consulting, LLC",
        "Financial, Inc.",
        "Development Corporation",
        "Operations, Inc.",
        "Resources, LLC",
        "Holding Company",
        "The Management Company, Inc.",
        "Management, P.C.",
        "Services, P.A.",
        "Capital, N.A.",
        "P.C., Inc.",
        "LLC",
        "Inc.",
        "Corp., LLC",
        "S.A. de C.V.",
        "S. de R.L.",
        "S. de R.L. de C.V.",
        "S.à r.l.",
        "S.a.r.l.",
        "DE C.V",
        "S.R.L.",
        "LTDA",
        "GmbH & Co. KG",
    ]
    for stub in rejected_stubs:
        assert is_truncated_ex21_stub(stub) is True, f"Expected truncated stub: {stub!r}"
        assert classify_ex21_subsidiary_name(stub) == (
            False,
            "truncated_generic_stub",
        ), f"Unexpected classification for {stub!r}"

    # Pure jurisdiction / dotted U.S.A. checks (never split mid-acronym!)
    for jur in ("U.S.A.", "U.S.A. Inc", "Delaware LLC", "Cayman Islands"):
        assert classify_ex21_subsidiary_name(jur) == (
            False,
            "pure_legal_suffix_or_jurisdiction",
        ), f"Unexpected jurisdiction classification for {jur!r}"

    # Planted negative controls: legitimate named, dotted-acronym, Unicode, and numbered subsidiaries MUST pass cleanly!
    valid_controls = [
        "Alphabet Holdings LLC",
        "BlackRock Investment Management, Inc.",
        "Sierra Systems Group Inc.",
        "GE Capital Services, Inc.",
        "C.V.S. Inc",
        "G.E. Capital",
        "S.C. Johnson",
        "A.B.C. LLC",
        "A.L.P. Inc",
        "A.B.V. Inc",
        "Alphabet Inc",
        "Apple Inc",
        "Target Corp",
        "Progressive Corp",
        "Capital One",
        "Bank of America",
        "American Express",
        "Systems & Services Inc",
        "Société Générale",
        "Café Inc",
        "Ö Management, Inc.",
        "9192-8515 Québec Inc",
        "West Netherlands B.V.",
        "York France S.A.S.",
        "Acme Mexico S. de R.L. de C.V.",
        "SCS Corporation",
        "SCS Ventures, Incorporated",
        "CV Technology Company Limited",
        "FSB Service Corporation, Inc.",
        "A & A S.R.L.",
        "3M Company",
        "Capital Group Inc.",
        "Meta Group Inc",
        "Alpha Holdings LLC",
        "SunTrust Capital III",
        "Iberia Civic Impact Partners LLC",
    ]
    for name in valid_controls:
        assert is_truncated_ex21_stub(name) is False, f"False stub rejection on {name!r}"
        assert classify_ex21_subsidiary_name(name) == (
            True,
            None,
        ), f"Legitimate subsidiary rejected: {name!r} (core={stripped_ex21_core_tokens(name)})"


def test_pudl_ex21_scrubs_stubs_and_mutual_2cycles_with_parquet_csv_parity(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Scrub truncated stubs & bidirectional co-filer 2-cycles identically across Parquet and CSV paths."""
    _patch_stream_3b_registries(monkeypatch)
    conn = PudlEx21Connector()

    rows = [
        # --- Truncated parser-junk stubs (including multi-year repetition -> 1 deduplicated queue row) ---
        {
            "filename_sec10k": "0000092122-21-000001.txt",
            "report_date": date(2021, 12, 31),
            "parent_company_cik": "92122",
            "parent_company_name": "SOUTHERN CO",
            "subsidiary_company_name": "MANAGEMENT, INC",
            "subsidiary_company_location": "Delaware",
            "fraction_owned": 1.0,
            "subsidiary_cik": None,
        },
        {
            "filename_sec10k": "0000092122-22-000001.txt",
            "report_date": date(2022, 12, 31),
            "parent_company_cik": "92122",
            "parent_company_name": "SOUTHERN CO",
            "subsidiary_company_name": "Management, Inc.",
            "subsidiary_company_location": "Delaware",
            "fraction_owned": 1.0,
            "subsidiary_cik": None,
        },
        {
            "filename_sec10k": "0000092122-22-000001.txt",
            "report_date": date(2022, 12, 31),
            "parent_company_cik": "92122",
            "parent_company_name": "SOUTHERN CO",
            "subsidiary_company_name": "SYSTEMS, INC",
            "subsidiary_company_location": "Delaware",
            "fraction_owned": 1.0,
            "subsidiary_cik": None,
        },
        {
            "filename_sec10k": "0000092122-22-000001.txt",
            "report_date": date(2022, 12, 31),
            "parent_company_cik": "92122",
            "parent_company_name": "SOUTHERN CO",
            "subsidiary_company_name": "GROUP, INC",
            "subsidiary_company_location": "Delaware",
            "fraction_owned": 1.0,
            "subsidiary_cik": None,
        },
        {
            "filename_sec10k": "0000092122-22-000001.txt",
            "report_date": date(2022, 12, 31),
            "parent_company_cik": "92122",
            "parent_company_name": "SOUTHERN CO",
            "subsidiary_company_name": "HOLDINGS, LLC",
            "subsidiary_company_location": "Delaware",
            "fraction_owned": 1.0,
            "subsidiary_cik": None,
        },
        {
            "filename_sec10k": "0000092122-22-000001.txt",
            "report_date": date(2022, 12, 31),
            "parent_company_cik": "92122",
            "parent_company_name": "SOUTHERN CO",
            "subsidiary_company_name": "S. de R.L. de C.V.",
            "subsidiary_company_location": "Mexico",
            "fraction_owned": 1.0,
            "subsidiary_cik": None,
        },
        # --- Valid named subsidiary negative controls (incl. Unicode!) -> MUST pass cleanly! ---
        {
            "filename_sec10k": "0000092122-22-000001.txt",
            "report_date": date(2022, 12, 31),
            "parent_company_cik": "92122",
            "parent_company_name": "SOUTHERN CO",
            "subsidiary_company_name": "Alphabet Holdings LLC",
            "subsidiary_company_location": "Delaware",
            "fraction_owned": 1.0,
            "subsidiary_cik": None,
        },
        {
            "filename_sec10k": "0000092122-22-000001.txt",
            "report_date": date(2022, 12, 31),
            "parent_company_cik": "92122",
            "parent_company_name": "SOUTHERN CO",
            "subsidiary_company_name": "BlackRock Investment Management, Inc.",
            "subsidiary_company_location": "Delaware",
            "fraction_owned": 1.0,
            "subsidiary_cik": None,
        },
        {
            "filename_sec10k": "0000092122-22-000001.txt",
            "report_date": date(2022, 12, 31),
            "parent_company_cik": "92122",
            "parent_company_name": "SOUTHERN CO",
            "subsidiary_company_name": "Sierra Systems Group Inc.",
            "subsidiary_company_location": "Delaware",
            "fraction_owned": 1.0,
            "subsidiary_cik": None,
        },
        {
            "filename_sec10k": "0000092122-22-000001.txt",
            "report_date": date(2022, 12, 31),
            "parent_company_cik": "92122",
            "parent_company_name": "SOUTHERN CO",
            "subsidiary_company_name": "Ö Management, Inc.",
            "subsidiary_company_location": "Delaware",
            "fraction_owned": 1.0,
            "subsidiary_cik": None,
        },
        # --- Mutual co-filer 2-cycle #1: ALABAMA POWER CO (3153) <-> GEORGIA POWER CO (41091) ---
        {
            "filename_sec10k": "3153/0000092122-22-000010",
            "report_date": date(2022, 12, 31),
            "parent_company_cik": "3153",
            "parent_company_name": "ALABAMA POWER CO",
            "subsidiary_company_name": "GEORGIA POWER CO",
            "subsidiary_company_location": "Georgia",
            "fraction_owned": 1.0,
            "subsidiary_cik": "41091",
        },
        {
            "filename_sec10k": "41091/0000092122-22-000010",
            "report_date": date(2022, 12, 31),
            "parent_company_cik": "41091",
            "parent_company_name": "GEORGIA POWER CO",
            "subsidiary_company_name": "ALABAMA POWER CO",
            "subsidiary_company_location": "Alabama",
            "fraction_owned": 1.0,
            "subsidiary_cik": "3153",
        },
        # --- Mutual co-filer 2-cycle #2: AMERICAN ELECTRIC POWER (4904) <-> OHIO POWER CO (73986) ---
        {
            "filename_sec10k": "4904/0000004904-21-000011",
            "report_date": date(2021, 12, 31),
            "parent_company_cik": "4904",
            "parent_company_name": "AMERICAN ELECTRIC POWER CO INC",
            "subsidiary_company_name": "OHIO POWER CO",
            "subsidiary_company_location": "Ohio",
            "fraction_owned": 1.0,
            "subsidiary_cik": "73986",
        },
        {
            "filename_sec10k": "4904/0000004904-23-000011",
            "report_date": date(2023, 12, 31),
            "parent_company_cik": "4904",
            "parent_company_name": "AMERICAN ELECTRIC POWER CO INC",
            "subsidiary_company_name": "OHIO POWER CO",
            "subsidiary_company_location": "Ohio",
            "fraction_owned": 1.0,
            "subsidiary_cik": "73986",
        },
        {
            "filename_sec10k": "73986/0000004904-23-000011",
            "report_date": date(2023, 12, 31),
            "parent_company_cik": "73986",
            "parent_company_name": "OHIO POWER CO",
            "subsidiary_company_name": "AMERICAN ELECTRIC POWER CO INC",
            "subsidiary_company_location": "New York",
            "fraction_owned": 1.0,
            "subsidiary_cik": "4904",
        },
        # --- Legitimate UNIDIRECTIONAL sec -> sec edge touching 3153: ALABAMA POWER CO -> SOUTHERN CO (MUST SURVIVE!) ---
        {
            "filename_sec10k": "92122/0000092122-22-000010",
            "report_date": date(2022, 12, 31),
            "parent_company_cik": "92122",
            "parent_company_name": "SOUTHERN CO",
            "subsidiary_company_name": "ALABAMA POWER CO",
            "subsidiary_company_location": "Alabama",
            "fraction_owned": 1.0,
            "subsidiary_cik": "3153",
        },
    ]

    pq_pin = _write_pudl_pin(tmp_path / "ex21.parquet", rows)
    csv_pin = _write_pudl_pin(tmp_path / "ex21.csv", rows)

    sc_pq = tmp_path / "scratch_pq"
    sc_csv = tmp_path / "scratch_csv"
    out_pq = conn.extract(
        ConnectorContext(
            as_of=AS_OF,
            base_tables={},
            scratch_dir=sc_pq,
            allow_tier2_mint=True,
            input_pins={"pudl_ex21": pq_pin},
        )
    )
    out_csv = conn.extract(
        ConnectorContext(
            as_of=AS_OF,
            base_tables={},
            scratch_dir=sc_csv,
            allow_tier2_mint=True,
            input_pins={"pudl_ex21": csv_pin},
        )
    )

    for label, out in (("parquet", out_pq), ("csv", out_csv)):
        connector_engine._validate_connector_output_duckdb(
            conn,
            out,
            allowed_source_shas=frozenset(p.sha256 for p in out.source_pins),
            allow_tier2_mint=True,
        )
        _assert_zero_open_held_collision(out, f"pudl_ex21_{label}")

    # 1. Exactly the 4 legitimate named subsidiaries minted as Tier-2 ref_orgs (0 truncated stubs!)
    obs_names_pq = sorted(r["canonical_name"] for r in out_pq.entity_obs.to_pylist())
    obs_names_csv = sorted(r["canonical_name"] for r in out_csv.entity_obs.to_pylist())
    assert obs_names_pq == obs_names_csv == [
        "Alphabet Holdings LLC",
        "BlackRock Investment Management, Inc.",
        "Sierra Systems Group Inc.",
        "Ö Management, Inc.",
    ]

    # 2. Relationships: 4 named Tier-2 subsidiaries + 1 legitimate unidirectional sec->sec edge (3153 -> 92122);
    #    ZERO mutual 2-cycles remain!
    rels_pq = out_pq.rel_claim.to_pylist()
    rels_csv = out_csv.rel_claim.to_pylist()
    assert len(rels_pq) == len(rels_csv) == 5
    sec_pairs_pq = {
        (r["subject_identifier"], r["object_identifier"])
        for r in rels_pq
        if r["subject_system"] == "sec"
    }
    sec_pairs_csv = {
        (r["subject_identifier"], r["object_identifier"])
        for r in rels_csv
        if r["subject_system"] == "sec"
    }
    assert sec_pairs_pq == sec_pairs_csv == {("0000003153", "0000092122")}
    for a, b in sec_pairs_pq:
        assert (b, a) not in sec_pairs_pq

    # 3. Case A1 id_claim emitted ONLY for the surviving unidirectional edge (0000003153), NOT suppressed 2-cycles!
    id_anchors_pq = {
        (r["anchor_system"], r["anchor_identifier"], r["source_system"])
        for r in out_pq.id_claim.to_pylist()
    }
    id_anchors_csv = {
        (r["anchor_system"], r["anchor_identifier"], r["source_system"])
        for r in out_csv.id_claim.to_pylist()
    }
    assert id_anchors_pq == id_anchors_csv == {("sec", "0000003153", "pudl_ex21_sub")}

    # 4. review_queue contains 5 deduplicated truncated-stub rows + 2 mutual co-filer 2-cycle rows (bit-identical modulo pin sha)!
    jq_pq = out_pq.judgement_or_queue.to_pylist()
    jq_csv = out_csv.judgement_or_queue.to_pylist()
    assert len(jq_pq) == len(jq_csv) == 7

    stub_q_pq = [r for r in jq_pq if r["category"] == CATEGORY_TRUNCATED_STUB]
    cycle_q_pq = [r for r in jq_pq if r["category"] == CATEGORY_MUTUAL_COFILER_CYCLE]
    assert len(stub_q_pq) == 5
    assert len(cycle_q_pq) == 2
    assert all(
        r["disposition"] == "closed"
        and r["ruling"] == RULING_TRUNCATED_STUB
        and r["left_source_system"] == "org_mention"
        and r["right_source_system"] is None
        for r in stub_q_pq
    )
    assert all(
        r["disposition"] == "held"
        and r["ruling"] == RULING_MUTUAL_COFILER_CYCLE
        and r["left_source_system"] == "org_mention"
        and r["right_source_system"] is None
        for r in cycle_q_pq
    )

    def _jq_sig(rows_list: list[dict[str, Any]]) -> list[tuple[Any, ...]]:
        return [
            (
                r["category"],
                r["disposition"],
                r["ruling"],
                r["left_source_system"],
                r["left_source_identifier"],
                r["rationale_or_detail"],
                r["locator"].split("#", 1)[1],
            )
            for r in rows_list
        ]

    assert _jq_sig(jq_pq) == _jq_sig(jq_csv)

    # 5. Audit stats JSON matches across Parquet and CSV
    stats_pq = json.loads((sc_pq / "pudl_ex21_filter_stats.json").read_text(encoding="utf-8"))
    stats_csv = json.loads((sc_csv / "pudl_ex21_filter_stats.json").read_text(encoding="utf-8"))
    assert stats_pq == stats_csv
    assert stats_pq["rejected_by_reason"] == {"truncated_generic_stub": 6}
    assert stats_pq["truncated_stub_queue_rows"] == 5
    assert stats_pq["mutual_cofiler_2cycle_pairs_suppressed"] == 2
    assert stats_pq["mutual_cofiler_2cycle_episodes_suppressed"] == 5


def test_pudl_ex21_allow_tier2_mint_false_and_csv_base_alias_parity(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Verify allow_tier2_mint=False hygiene parity AND CSV/Parquet base_pudl_canonical alias parity."""
    _patch_stream_3b_registries(monkeypatch)
    conn = PudlEx21Connector()

    parent_cik = "0001326801"
    other_cik = "0000019617"
    key_diff = make_parent_scoped_sub_key(
        parent_cik, normalize_name("Existing Variant Sub LLC"), normalize_name("Delaware")
    )
    key_same = make_parent_scoped_sub_key(
        parent_cik, normalize_name("Existing Exact Sub LLC"), normalize_name("Delaware")
    )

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
                    "source_identifier": parent_cik,
                    "org_id": "org:par1",
                    "audience": "publishable",
                    "valid_from": None,
                    "valid_through": None,
                },
                {
                    "entity_kind": "organization",
                    "source_system": "sec",
                    "source_identifier": other_cik,
                    "org_id": "org:par2",
                    "audience": "publishable",
                    "valid_from": None,
                    "valid_through": None,
                },
                {
                    "entity_kind": "organization",
                    "source_system": PUDL_EX21_SUB_SYSTEM,
                    "source_identifier": key_diff,
                    "org_id": "ref_org:diff1",
                    "audience": "publishable",
                    "valid_from": None,
                    "valid_through": None,
                },
                {
                    "entity_kind": "organization",
                    "source_system": PUDL_EX21_SUB_SYSTEM,
                    "source_identifier": key_same,
                    "org_id": "ref_org:same1",
                    "audience": "publishable",
                    "valid_from": None,
                    "valid_through": None,
                },
            ]
        ),
        ids_p,
    )
    pq.write_table(
        pa.Table.from_pylist(
            [
                {"org_id": "org:par1", "canonical_name": "Parent One", "status": "active", "audience": "publishable"},
                {"org_id": "org:par2", "canonical_name": "Parent Two", "status": "active", "audience": "publishable"},
                {"org_id": "ref_org:diff1", "canonical_name": "Existing Variant Sub, L.L.C.", "status": "active", "audience": "publishable"},
                {"org_id": "ref_org:same1", "canonical_name": "Existing Exact Sub LLC", "status": "active", "audience": "publishable"},
            ]
        ),
        orgs_p,
    )
    base_tables = {"linked/entity-identifiers": ids_p, "linked/organizations": orgs_p}

    rows = [
        # Truncated stub -> queued & dropped even with allow_tier2_mint=False
        {
            "filename_sec10k": "f1.txt",
            "report_date": date(2023, 12, 31),
            "parent_company_cik": parent_cik,
            "parent_company_name": "Parent One",
            "subsidiary_company_name": "Management, P.C.",
            "subsidiary_company_location": "Delaware",
            "fraction_owned": 1.0,
            "subsidiary_cik": None,
        },
        # Mutual 2-cycle -> suppressed & queued even with allow_tier2_mint=False
        {
            "filename_sec10k": "joint.txt",
            "report_date": date(2023, 12, 31),
            "parent_company_cik": parent_cik,
            "parent_company_name": "Parent One",
            "subsidiary_company_name": "Parent Two",
            "subsidiary_company_location": "Delaware",
            "fraction_owned": 1.0,
            "subsidiary_cik": other_cik,
        },
        {
            "filename_sec10k": "joint.txt",
            "report_date": date(2023, 12, 31),
            "parent_company_cik": other_cik,
            "parent_company_name": "Parent Two",
            "subsidiary_company_name": "Parent One",
            "subsidiary_company_location": "Delaware",
            "fraction_owned": 1.0,
            "subsidiary_cik": parent_cik,
        },
        # Existing base pudl_ex21_sub with DIFFERENT canonical casing -> label_kind='alias' (Parquet + CSV parity!)
        {
            "filename_sec10k": "f1.txt",
            "report_date": date(2023, 12, 31),
            "parent_company_cik": parent_cik,
            "parent_company_name": "Parent One",
            "subsidiary_company_name": "Existing Variant Sub LLC",
            "subsidiary_company_location": "Delaware",
            "fraction_owned": 1.0,
            "subsidiary_cik": None,
        },
        # Existing base pudl_ex21_sub with IDENTICAL canonical_name -> 0 duplicate label_claim!
        {
            "filename_sec10k": "f1.txt",
            "report_date": date(2023, 12, 31),
            "parent_company_cik": parent_cik,
            "parent_company_name": "Parent One",
            "subsidiary_company_name": "Existing Exact Sub LLC",
            "subsidiary_company_location": "Delaware",
            "fraction_owned": 1.0,
            "subsidiary_cik": None,
        },
    ]

    pq_pin = _write_pudl_pin(tmp_path / "parity.parquet", rows)
    csv_pin = _write_pudl_pin(tmp_path / "parity.csv", rows)

    # 1. allow_tier2_mint=True: Parquet and CSV emit IDENTICAL alias-only label_claim (zero competing canonical!)
    out_pq = conn.extract(
        ConnectorContext(
            as_of=AS_OF,
            base_tables=base_tables,
            scratch_dir=tmp_path / "sc_pq_t2",
            allow_tier2_mint=True,
            input_pins={"pudl_ex21": pq_pin},
        )
    )
    out_csv = conn.extract(
        ConnectorContext(
            as_of=AS_OF,
            base_tables=base_tables,
            scratch_dir=tmp_path / "sc_csv_t2",
            allow_tier2_mint=True,
            input_pins={"pudl_ex21": csv_pin},
        )
    )
    lbl_pq = [
        (r["anchor_identifier"], r["label_kind"], r["label"])
        for r in out_pq.label_claim.to_pylist()
    ]
    lbl_csv = [
        (r["anchor_identifier"], r["label_kind"], r["label"])
        for r in out_csv.label_claim.to_pylist()
    ]
    assert lbl_pq == lbl_csv == [(key_diff, "alias", "Existing Variant Sub LLC")]

    # 2. allow_tier2_mint=False: 0 entity_obs, 0 label_claim, 0 mutual 2-cycle rels, 2 org_mention rels, 2 queue rows!
    for label, pin in (("pq", pq_pin), ("csv", csv_pin)):
        out_nm = conn.extract(
            ConnectorContext(
                as_of=AS_OF,
                base_tables=base_tables,
                scratch_dir=tmp_path / f"sc_{label}_nomint",
                allow_tier2_mint=False,
                input_pins={"pudl_ex21": pin},
            )
        )
        connector_engine._validate_connector_output_duckdb(
            conn,
            out_nm,
            allowed_source_shas=frozenset(p.sha256 for p in out_nm.source_pins),
            allow_tier2_mint=False,
        )
        _assert_zero_open_held_collision(out_nm, f"pudl_nomint_{label}")
        assert out_nm.entity_obs.num_rows == 0
        assert out_nm.label_claim.num_rows == 0
        assert out_nm.id_claim.num_rows == 0
        rels = out_nm.rel_claim.to_pylist()
        assert len(rels) == 2
        assert all(
            r["subject_system"] == "org_mention"
            and r["audience"] == "internal_evidence_only"
            for r in rels
        )
        q_cats = sorted(r["category"] for r in out_nm.judgement_or_queue.to_pylist())
        assert q_cats == [CATEGORY_MUTUAL_COFILER_CYCLE, CATEGORY_TRUNCATED_STUB]


def test_pudl_ex21_stage_1_to_4_run_connectors_with_stubs_and_2cycles(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Full Stage 1-4 run_connectors() lands truncated-stub & mutual-2-cycle queue rows cleanly and clears ALL guards."""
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

    base_ids = pq.read_table(base.tables["linked/entity-identifiers"]).to_pylist()
    sec_ciks = sorted(
        {
            r["source_identifier"]
            for r in base_ids
            if r["source_system"] == "sec" and r["audience"] == "publishable"
        }
    )
    assert len(sec_ciks) >= 2, "Fixture catalog needs at least 2 publishable SEC CIKs"
    cik_a, cik_b = sec_ciks[0], sec_ciks[1]

    pin = _write_pudl_pin(
        tmp_path / "inputs" / "pudl.parquet",
        [
            {
                "filename_sec10k": f"{cik_a}-23-000001.txt",
                "report_date": date(2023, 12, 31),
                "parent_company_cik": cik_a,
                "parent_company_name": "Fixture A Corp",
                "subsidiary_company_name": "MANAGEMENT, INC",
                "subsidiary_company_location": "Delaware",
                "fraction_owned": 1.0,
                "subsidiary_cik": None,
            },
            {
                "filename_sec10k": f"{cik_a}-23-000001.txt",
                "report_date": date(2023, 12, 31),
                "parent_company_cik": cik_a,
                "parent_company_name": "Fixture A Corp",
                "subsidiary_company_name": "Sierra Systems Group Inc.",
                "subsidiary_company_location": "Delaware",
                "fraction_owned": 1.0,
                "subsidiary_cik": None,
            },
            {
                "filename_sec10k": f"{cik_a}/joint-23-000099",
                "report_date": date(2023, 12, 31),
                "parent_company_cik": cik_a,
                "parent_company_name": "Fixture A Corp",
                "subsidiary_company_name": "Fixture B Corp",
                "subsidiary_company_location": "Delaware",
                "fraction_owned": 1.0,
                "subsidiary_cik": cik_b,
            },
            {
                "filename_sec10k": f"{cik_b}/joint-23-000099",
                "report_date": date(2023, 12, 31),
                "parent_company_cik": cik_b,
                "parent_company_name": "Fixture B Corp",
                "subsidiary_company_name": "Fixture A Corp",
                "subsidiary_company_location": "Delaware",
                "fraction_owned": 1.0,
                "subsidiary_cik": cik_a,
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
    assert [o["canonical_name"] for o in ex21_orgs] == ["Sierra Systems Group Inc."]

    rels = pq.read_table(
        build_res.tables_dir / "linked/entity-relationships.parquet"
    ).to_pylist()
    ex21_rels = [r for r in rels if r["relationship_type"] == "pudl_ex21_subsidiary_of"]
    assert len(ex21_rels) == 1
    assert ex21_rels[0]["subject_system"] == "pudl_ex21_sub"

    rq = pq.read_table(build_res.tables_dir / "linked/review-queue.parquet").to_pylist()
    cats = [r["category"] for r in rq]
    assert cats.count(CATEGORY_TRUNCATED_STUB) == 1
    assert cats.count(CATEGORY_MUTUAL_COFILER_CYCLE) == 1

    # Verify ALL live entity_resolution_guards() and relationship_guards() report 0 violations!
    _assert_all_live_entity_resolution_and_relationship_guards_zero(
        build_res, as_of=AS_OF
    )


def test_state_charters_ring2_option_validation_and_symlink_refusal(
    tmp_path: Path,
) -> None:
    """Enforce strict bool, contradictory-config guard, and fail-closed symlink/URI refusal on ring2_export_dir."""
    default_conn = StateChartersConnector()
    assert default_conn.linked_only_ring1 is False
    assert default_conn.ring2_export_dir is None
    assert default_conn.external_sidecar_targets() == ()

    for bad_bool in (1, 0, "true", "false", None, []):
        with pytest.raises(ValueError, match="linked_only_ring1 must be a bool"):
            StateChartersConnector(linked_only_ring1=bad_bool)  # type: ignore[arg-type]

    # Contradictory config guard: ring2_export_dir without linked_only_ring1=True MUST fail closed!
    with pytest.raises(ValueError, match="ring2_export_dir requires linked_only_ring1=True"):
        StateChartersConnector(
            linked_only_ring1=False, ring2_export_dir=tmp_path / "contradictory_ring2"
        )

    # Direct symlink ring2_export_dir refused
    real_dir = tmp_path / "real_ring2"
    real_dir.mkdir()
    sym_dir = tmp_path / "sym_ring2"
    sym_dir.symlink_to(real_dir, target_is_directory=True)
    with pytest.raises(ValueError, match="Refusing symlink for ring2_export_dir"):
        StateChartersConnector(linked_only_ring1=True, ring2_export_dir=sym_dir)

    # Ancestor symlink component refused
    nested_under_sym = sym_dir / "nested_export"
    with pytest.raises(ValueError, match="Refusing symlink ancestor component"):
        StateChartersConnector(
            linked_only_ring1=True, ring2_export_dir=nested_under_sym
        )

    # Remote URI and non-directory file refused
    with pytest.raises(ValueError, match="Refusing remote URI"):
        StateChartersConnector(
            linked_only_ring1=True, ring2_export_dir="s3://bucket/ring2"  # type: ignore[arg-type]
        )
    regular_file = tmp_path / "not_a_dir.txt"
    regular_file.write_text("hi", encoding="utf-8")
    with pytest.raises(ValueError, match="not a directory"):
        StateChartersConnector(linked_only_ring1=True, ring2_export_dir=regular_file)

    # Symlink planted inside ring2_export_dir after construction refused at extract() time!
    export_dir = tmp_path / "late_symlink_export"
    export_dir.mkdir()
    conn = StateChartersConnector(linked_only_ring1=True, ring2_export_dir=export_dir)
    decoy = tmp_path / "decoy.parquet"
    decoy.write_bytes(b"decoy")
    (export_dir / RING2_STATE_CHARTERS_REF_FILENAME).symlink_to(decoy)

    charters_pin = _write_pin(
        tmp_path / "c.parquet",
        pa.Table.from_pylist(
            [
                {
                    "state_charter_id": "US-CT|0009001",
                    "jurisdiction": "US-CT",
                    "charter_number_raw": "0009001",
                    "legal_name": "Isolated Charter LLC",
                    "status_norm": "active",
                    "formation_date": date(2020, 1, 1),
                    "dissolution_date": None,
                    "release_date": AS_OF,
                    "source_locator_json": "{}",
                }
            ]
        ),
    )
    with pytest.raises(ValueError, match="Refusing symlink inside ring2_export_dir"):
        conn.extract(
            ConnectorContext(
                as_of=AS_OF,
                base_tables={},
                scratch_dir=tmp_path / "scratch",
                allow_tier2_mint=True,
                input_pins={"state_business_charters": charters_pin},
            )
        )


def test_state_charters_linked_only_ring1_preserves_all_linked_and_routes_isolated_to_ring2(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """linked_only_ring1=True preserves 100% of GLEIF/base/judged/edge charters, enforces Ring-1/Ring-2 disjointness, and skips scratch Ring-2 when ring2_export_dir=None."""
    _patch_stream_4a_registries(monkeypatch)

    # Augment base tables with:
    # - GLEIF RA000600 match on US-CT|0001001
    # - Existing cross-registry base link (US-IL|3000001 on org with SEC CIK)
    # - Existing Ring-1 base-only state_charter (US-CT|0007777, 0 other IDs/edges -> MUST stay Ring-1 disjoint from Ring-2!)
    # - Existing base standing edge touching US-IA|4000001 (simulating Wave 3 state officer edge)
    # - Active positive base judgement touching US-CT|0005555 (preserved in Ring-1!)
    # - Retracted positive + active negative base judgements touching US-CT|0005556 & US-CT|0005557 (NOT preserved -> Ring-2!)
    base_dir = tmp_path / "base"
    base_tables = _write_base_with_gleif_ra(base_dir)
    base_orgs_tbl = pq.read_table(base_tables["linked/organizations"])
    base_ids_tbl = pq.read_table(base_tables["linked/entity-identifiers"])

    pq.write_table(
        pa.concat_tables(
            [
                base_orgs_tbl,
                pa.Table.from_pylist(
                    [
                        {
                            "org_id": "org:cccc111122223333",
                            "canonical_name": "Prairie State Industrial Inc",
                            "org_kind": "sec_registrant",
                            "parent_org_id": None,
                            "state": "IL",
                            "country": "US",
                            "status": "active",
                            "audience": "publishable",
                        },
                        {
                            "org_id": "ref_org:7777111122223333",
                            "canonical_name": "Existing Base Charter LLC",
                            "org_kind": "state_registered_entity",
                            "parent_org_id": None,
                            "state": "CT",
                            "country": "US",
                            "status": "active",
                            "audience": "publishable",
                        },
                    ],
                    schema=base_orgs_tbl.schema,
                ),
            ]
        ),
        base_tables["linked/organizations"],
    )
    pq.write_table(
        pa.concat_tables(
            [
                base_ids_tbl,
                pa.Table.from_pylist(
                    [
                        {
                            "entity_kind": "organization",
                            "source_system": "sec",
                            "source_identifier": "0001999999",
                            "person_id": None,
                            "org_id": "org:cccc111122223333",
                            "is_primary": True,
                            "valid_from": None,
                            "valid_through": None,
                            "audience": "publishable",
                        },
                        {
                            "entity_kind": "organization",
                            "source_system": "state_charter",
                            "source_identifier": "US-IL|3000001",
                            "person_id": None,
                            "org_id": "org:cccc111122223333",
                            "is_primary": False,
                            "valid_from": None,
                            "valid_through": None,
                            "audience": "publishable",
                        },
                        {
                            "entity_kind": "organization",
                            "source_system": "state_charter",
                            "source_identifier": "US-CT|0007777",
                            "person_id": None,
                            "org_id": "ref_org:7777111122223333",
                            "is_primary": True,
                            "valid_from": None,
                            "valid_through": None,
                            "audience": "publishable",
                        },
                    ],
                    schema=base_ids_tbl.schema,
                ),
            ]
        ),
        base_tables["linked/entity-identifiers"],
    )
    base_rels_p = base_dir / "entity-relationships.parquet"
    pq.write_table(
        pa.Table.from_pylist(
            [
                {
                    "relationship_type": "state_corporate_manager_of",
                    "subject_system": "state_charter",
                    "subject_identifier": "US-IA|4000001",
                    "object_system": "state_charter",
                    "object_identifier": "US-IA|4000099",
                }
            ]
        ),
        base_rels_p,
    )
    base_tables["linked/entity-relationships"] = base_rels_p

    base_jdg_p = base_dir / "entity-judgements.parquet"
    pq.write_table(
        pa.Table.from_pylist(
            [
                # Active positive judgement -> preserves US-CT|0005555 in Ring-1!
                {
                    "entity_kind": "organization",
                    "left_source_system": "state_charter",
                    "left_source_identifier": "US-CT|0005555",
                    "right_source_system": "sam",
                    "right_source_identifier": "YLQMY5SGNE55",
                    "judgement": "positive",
                    "retracted_at": None,
                },
                # Retracted positive judgement -> does NOT keep US-CT|0005556 in Ring-1!
                {
                    "entity_kind": "organization",
                    "left_source_system": "state_charter",
                    "left_source_identifier": "US-CT|0005556",
                    "right_source_system": "sam",
                    "right_source_identifier": "YLQMY5SGNE55",
                    "judgement": "positive",
                    "retracted_at": datetime(2026, 12, 1, tzinfo=UTC),
                },
                # Active NEGATIVE judgement -> does NOT keep US-CT|0005557 in Ring-1!
                {
                    "entity_kind": "organization",
                    "left_source_system": "state_charter",
                    "left_source_identifier": "US-CT|0005557",
                    "right_source_system": "sam",
                    "right_source_identifier": "YLQMY5SGNE55",
                    "judgement": "negative",
                    "retracted_at": None,
                },
            ]
        ),
        base_jdg_p,
    )
    base_tables["linked/entity-judgements"] = base_jdg_p

    in_dir = tmp_path / "inputs"
    charters_tbl = pa.Table.from_pylist(
        [
            # 1. GLEIF RA000600 exact match -> Ring-1 (id_claim + judgement, NOT Ring-2!)
            {
                "state_charter_id": "US-CT|0001001",
                "jurisdiction": "US-CT",
                "charter_number_raw": "0001001",
                "legal_name": "Nutmeg Precision Holdings LLC",
                "status_norm": "active",
                "formation_date": date(2019, 1, 10),
                "dissolution_date": None,
                "release_date": AS_OF,
                "source_locator_json": "{}",
            },
            # 2 & 3. PA corporate manager standing edge (2000001 manages 2000002) -> BOTH Ring-1!
            {
                "state_charter_id": "US-PA|2000001",
                "jurisdiction": "US-PA",
                "charter_number_raw": "2000001",
                "legal_name": "Keystone Parent Holdings LLC",
                "status_norm": "active",
                "formation_date": date(2018, 2, 1),
                "dissolution_date": None,
                "release_date": AS_OF,
                "source_locator_json": "{}",
            },
            {
                "state_charter_id": "US-PA|2000002",
                "jurisdiction": "US-PA",
                "charter_number_raw": "2000002",
                "legal_name": "Keystone Operating Sub LLC",
                "status_norm": "active",
                "formation_date": date(2020, 3, 1),
                "dissolution_date": None,
                "release_date": AS_OF,
                "source_locator_json": "{}",
            },
            # 4 & 5. PA merger standing edge (2000003 merged_into 2000004) -> BOTH Ring-1!
            {
                "state_charter_id": "US-PA|2000003",
                "jurisdiction": "US-PA",
                "charter_number_raw": "2000003",
                "legal_name": "Allegheny Legacy Corp",
                "status_norm": "merged",
                "formation_date": date(2010, 1, 1),
                "dissolution_date": date(2022, 6, 1),
                "release_date": AS_OF,
                "source_locator_json": "{}",
            },
            {
                "state_charter_id": "US-PA|2000004",
                "jurisdiction": "US-PA",
                "charter_number_raw": "2000004",
                "legal_name": "Allegheny Survivor Corp",
                "status_norm": "active",
                "formation_date": date(2015, 1, 1),
                "dissolution_date": None,
                "release_date": AS_OF,
                "source_locator_json": "{}",
            },
            # 6. Existing cross-registry base link (SEC + state_charter) -> Ring-1!
            {
                "state_charter_id": "US-IL|3000001",
                "jurisdiction": "US-IL",
                "charter_number_raw": "3000001",
                "legal_name": "Prairie State Industrial Inc",
                "status_norm": "active",
                "formation_date": date(2017, 4, 1),
                "dissolution_date": None,
                "release_date": AS_OF,
                "source_locator_json": "{}",
            },
            # 7. Existing Ring-1 base-only state_charter -> MUST stay in Ring-1 (strict Ring-1/Ring-2 disjointness!)
            {
                "state_charter_id": "US-CT|0007777",
                "jurisdiction": "US-CT",
                "charter_number_raw": "0007777",
                "legal_name": "Existing Base Charter LLC",
                "status_norm": "active",
                "formation_date": date(2018, 5, 1),
                "dissolution_date": None,
                "release_date": AS_OF,
                "source_locator_json": "{}",
            },
            # 8. Existing base standing edge participant (US-IA|4000001) -> Ring-1!
            {
                "state_charter_id": "US-IA|4000001",
                "jurisdiction": "US-IA",
                "charter_number_raw": "4000001",
                "legal_name": "Hawkeye Officer Holdings LLC",
                "status_norm": "active",
                "formation_date": date(2021, 5, 1),
                "dissolution_date": None,
                "release_date": AS_OF,
                "source_locator_json": "{}",
            },
            # 9. Active positive base judgement charter (US-CT|0005555) -> Ring-1!
            {
                "state_charter_id": "US-CT|0005555",
                "jurisdiction": "US-CT",
                "charter_number_raw": "0005555",
                "legal_name": "Judged Positive Charter LLC",
                "status_norm": "active",
                "formation_date": date(2019, 6, 1),
                "dissolution_date": None,
                "release_date": AS_OF,
                "source_locator_json": "{}",
            },
            # 10 & 11. Retracted / negative judged charters -> isolated -> Ring-2!
            {
                "state_charter_id": "US-CT|0005556",
                "jurisdiction": "US-CT",
                "charter_number_raw": "0005556",
                "legal_name": "Judged Retracted Charter LLC",
                "status_norm": "active",
                "formation_date": date(2019, 6, 1),
                "dissolution_date": None,
                "release_date": AS_OF,
                "source_locator_json": "{}",
            },
            {
                "state_charter_id": "US-CT|0005557",
                "jurisdiction": "US-CT",
                "charter_number_raw": "0005557",
                "legal_name": "Judged Negative Charter LLC",
                "status_norm": "active",
                "formation_date": date(2019, 6, 1),
                "dissolution_date": None,
                "release_date": AS_OF,
                "source_locator_json": "{}",
            },
            # 12, 13, 14. Isolated unlinked charters (0 cross-registry links, 0 edges) -> Ring-2!
            {
                "state_charter_id": "US-CT|0009001",
                "jurisdiction": "US-CT",
                "charter_number_raw": "0009001",
                "legal_name": "Cold Isolated Bakery LLC",
                "status_norm": "active",
                "formation_date": date(2022, 1, 1),
                "dissolution_date": None,
                "release_date": AS_OF,
                "source_locator_json": "{}",
            },
            {
                "state_charter_id": "US-PA|9000002",
                "jurisdiction": "US-PA",
                "charter_number_raw": "9000002",
                "legal_name": "Cold Isolated Drycleaners LLC",
                "status_norm": "active",
                "formation_date": date(2023, 1, 1),
                "dissolution_date": None,
                "release_date": AS_OF,
                "source_locator_json": "{}",
            },
            {
                "state_charter_id": "US-TX|9000003",
                "jurisdiction": "US-TX",
                "charter_number_raw": "00009000003",
                "legal_name": "Cold Isolated Ranch LLC",
                "status_norm": "dissolved",
                "formation_date": date(2015, 1, 1),
                "dissolution_date": date(2024, 1, 1),
                "release_date": AS_OF,
                "source_locator_json": "{}",
            },
            # 15 & 16. Cyclic manager pair (quarantined by Tarjan SCC -> 0 standing edges!) -> Ring-2!
            {
                "state_charter_id": "US-CT|0009101",
                "jurisdiction": "US-CT",
                "charter_number_raw": "0009101",
                "legal_name": "Ring2 Cycle One LLC",
                "status_norm": "active",
                "formation_date": date(2021, 1, 1),
                "dissolution_date": None,
                "release_date": AS_OF,
                "source_locator_json": "{}",
            },
            {
                "state_charter_id": "US-CT|0009102",
                "jurisdiction": "US-CT",
                "charter_number_raw": "0009102",
                "legal_name": "Ring2 Cycle Two LLC",
                "status_norm": "active",
                "formation_date": date(2021, 1, 1),
                "dissolution_date": None,
                "release_date": AS_OF,
                "source_locator_json": "{}",
            },
        ]
    )
    managers_tbl = pa.Table.from_pylist(
        [
            {
                "charter_id": "US-PA|2000002",
                "manager_name_raw": "Keystone Parent Holdings LLC",
                "manager_role_raw": "Managing Member",
                "manager_charter_id_optional": "US-PA|2000001",
                "source_locator_json": "{}",
            },
            {
                "charter_id": "US-CT|0009102",
                "manager_name_raw": "Ring2 Cycle One LLC",
                "manager_role_raw": "Manager",
                "manager_charter_id_optional": "US-CT|0009101",
                "source_locator_json": "{}",
            },
            {
                "charter_id": "US-CT|0009101",
                "manager_name_raw": "Ring2 Cycle Two LLC",
                "manager_role_raw": "Manager",
                "manager_charter_id_optional": "US-CT|0009102",
                "source_locator_json": "{}",
            },
        ]
    )
    mergers_tbl = pa.Table.from_pylist(
        [
            {
                "entity_charter_id": "US-PA|2000003",
                "survivor_charter_id": "US-PA|2000004",
                "merger_date": date(2022, 6, 1),
                "merger_type": "statutory_merger",
            }
        ]
    )
    name_history_tbl = pa.Table.from_pylist(
        [
            {
                "state_charter_id": "US-CT|0001001",
                "historical_name": "Old Nutmeg Foundry LLC",
                "name_type": "former",
                "valid_from": date(2019, 1, 10),
                "valid_through": date(2020, 1, 1),
            },
            {
                "state_charter_id": "US-PA|2000002",
                "historical_name": "Old Keystone Operating LLC",
                "name_type": "former",
                "valid_from": date(2020, 3, 1),
                "valid_through": date(2021, 3, 1),
            },
            {
                "state_charter_id": "US-IL|3000001",
                "historical_name": "Old Prairie Works Inc",
                "name_type": "former",
                "valid_from": date(2017, 4, 1),
                "valid_through": date(2019, 4, 1),
            },
            # Existing Ring-1 base-only charter former name -> PRESERVED in Ring-1!
            {
                "state_charter_id": "US-CT|0007777",
                "historical_name": "Old Base Charter Alias LLC",
                "name_type": "former",
                "valid_from": date(2018, 5, 1),
                "valid_through": date(2019, 5, 1),
            },
            # Ring-2 isolated charter former name -> MUST NOT bloat Ring-1 label_claim!
            {
                "state_charter_id": "US-CT|0009001",
                "historical_name": "Old Cold Bakery LLC",
                "name_type": "dba",
                "valid_from": date(2022, 1, 1),
                "valid_through": None,
            },
        ]
    )
    stoplist_path = in_dir / "stoplist.parquet"
    write_stoplist_parquet(StoplistLookup.default_seed_only(), stoplist_path)

    pins = {
        "state_business_charters": _write_pin(in_dir / "charters.parquet", charters_tbl),
        "state_corporate_managers": _write_pin(in_dir / "managers.parquet", managers_tbl),
        "state_charter_mergers": _write_pin(in_dir / "mergers.parquet", mergers_tbl),
        "state_charter_name_history": _write_pin(
            in_dir / "name_history.parquet", name_history_tbl
        ),
        "state_statutory_agent_stoplist": ConnectorInputPin(
            system="state_charter",
            provenance="catalog",
            path=stoplist_path,
            sha256=sha256(stoplist_path.read_bytes()).hexdigest(),
            observed_at="2026-12-25T00:00:00Z",
            scope="test:stoplist",
        ),
    }

    conn_default = StateChartersConnector()
    out_default = conn_default.extract(
        ConnectorContext(
            as_of=AS_OF,
            base_tables=base_tables,
            scratch_dir=tmp_path / "scratch_default",
            allow_tier2_mint=True,
            input_pins=pins,
        )
    )

    ring2_dir = tmp_path / "ring2_out"
    conn_ring2 = StateChartersConnector(
        linked_only_ring1=True, ring2_export_dir=ring2_dir
    )
    assert validate_connector_registration(conn_ring2, allow_tier2_mint=True) == []
    assert conn_ring2.external_sidecar_targets() == (
        ring2_dir / RING2_STATE_CHARTERS_REF_FILENAME,
        ring2_dir / RING2_STATE_CHARTERS_MANIFEST_FILENAME,
    )
    out_ring2 = conn_ring2.extract(
        ConnectorContext(
            as_of=AS_OF,
            base_tables=base_tables,
            scratch_dir=tmp_path / "scratch_ring2",
            allow_tier2_mint=True,
            input_pins=pins,
        )
    )

    connector_engine._validate_connector_output_duckdb(
        conn_ring2,
        out_ring2,
        allowed_source_shas=frozenset(p.sha256 for p in out_ring2.source_pins),
        allow_tier2_mint=True,
    )
    _assert_no_open_held_collision(out_ring2)

    # 1. Default emits all 13 non-base/non-GLEIF charters; Ring-2 emits ONLY the 6 new Ring-1 charters!
    assert out_default.entity_obs.num_rows == 13
    ring1_obs_cids = {r["anchor_identifier"] for r in out_ring2.entity_obs.to_pylist()}
    assert ring1_obs_cids == {
        "US-PA|2000001",
        "US-PA|2000002",
        "US-PA|2000003",
        "US-PA|2000004",
        "US-IA|4000001",
        "US-CT|0005555",  # active positive base judgement!
    }

    # 2. ZERO lost GLEIF corroborations, standing edges, or review_queue rows vs default mode!
    assert out_ring2.id_claim.to_pylist() == out_default.id_claim.to_pylist()
    assert out_ring2.rel_claim.to_pylist() == out_default.rel_claim.to_pylist()
    assert (
        out_ring2.judgement_or_queue.to_pylist()
        == out_default.judgement_or_queue.to_pylist()
    )

    # 3. label_claim keeps ALL 4 Ring-1 charter aliases (incl. existing base US-CT|0007777) and drops Ring-2 alias!
    lbl_targets = {
        (r["anchor_system"], r["anchor_identifier"], r["label"])
        for r in out_ring2.label_claim.to_pylist()
    }
    assert lbl_targets == {
        ("sam", "YLQMY5SGNE55", "Old Nutmeg Foundry LLC"),
        ("state_charter", "US-PA|2000002", "Old Keystone Operating LLC"),
        ("state_charter", "US-IL|3000001", "Old Prairie Works Inc"),
        ("state_charter", "US-CT|0007777", "Old Base Charter Alias LLC"),
    }

    # 4. External Ring-2 Parquet partition & manifest contain ONLY the 7 isolated charters (strictly disjoint from Ring-1!)
    ring2_pq = ring2_dir / RING2_STATE_CHARTERS_REF_FILENAME
    ring2_mf = ring2_dir / RING2_STATE_CHARTERS_MANIFEST_FILENAME
    assert ring2_pq.is_file() and ring2_mf.is_file()

    ring2_tbl = pq.read_table(ring2_pq)
    validate_arrow_table_schema(
        ring2_tbl, RING2_STATE_CHARTERS_REF_SCHEMA, label="ring2_state_charters_ref"
    )
    ring2_cids = {r["state_charter_id"] for r in ring2_tbl.to_pylist()}
    assert ring2_cids == {
        "US-CT|0005556",
        "US-CT|0005557",
        "US-CT|0009001",
        "US-PA|9000002",
        "US-TX|9000003",
        "US-CT|0009101",
        "US-CT|0009102",
    }
    # Strict Ring-1 / Ring-2 disjointness (including existing base US-CT|0007777 and US-IL|3000001!)
    all_ring1_cids = ring1_obs_cids | {"US-CT|0001001", "US-IL|3000001", "US-CT|0007777"}
    assert ring2_cids.isdisjoint(all_ring1_cids)
    assert len(all_ring1_cids) + len(ring2_cids) == 16

    mf = json.loads(ring2_mf.read_text(encoding="utf-8"))
    assert mf["schema_version"] == RING2_STATE_CHARTERS_MANIFEST_SCHEMA_VERSION
    assert mf["linked_only_ring1"] is True
    assert mf["ring2_export_skipped"] is False
    assert mf["parquet_sha256"] == sha256(ring2_pq.read_bytes()).hexdigest()
    assert mf["total_dedup_charters"] == 16
    assert mf["ring1_preserved_total"] == 9
    assert mf["ring1_existing_in_base"] == 2
    assert mf["ring1_corroborated_gleif"] == 1
    assert mf["ring1_existing_cross_registry"] == 1
    assert mf["ring1_standing_edge_participants"] == 5
    assert mf["ring1_base_judged"] == 1
    assert mf["ring1_entity_obs_emitted"] == 6
    assert mf["ring2_unlinked_exported"] == 7
    assert (
        mf["ring1_existing_in_base"]
        + mf["ring1_corroborated_gleif"]
        + mf["ring1_entity_obs_emitted"]
        == mf["ring1_preserved_total"]
    )
    assert mf["ring1_preserved_total"] + mf["ring2_unlinked_exported"] == mf["total_dedup_charters"]

    # 5. ring2_export_dir=None explicitly skips writing Ring-2 Parquet (NEVER writes to ephemeral scratch_dir!)
    sc_skip = tmp_path / "scratch_skip_ring2"
    conn_skip = StateChartersConnector(linked_only_ring1=True, ring2_export_dir=None)
    assert conn_skip.external_sidecar_targets() == ()
    out_skip = conn_skip.extract(
        ConnectorContext(
            as_of=AS_OF,
            base_tables=base_tables,
            scratch_dir=sc_skip,
            allow_tier2_mint=True,
            input_pins=pins,
        )
    )
    assert out_skip.entity_obs.num_rows == 6
    assert list(sc_skip.rglob("*.parquet")) == []
    skip_stats = json.loads(
        (sc_skip / RING2_STATE_CHARTERS_STATS_FILENAME).read_text(encoding="utf-8")
    )
    assert skip_stats["ring2_export_skipped"] is True
    assert skip_stats["ring1_preserved_total"] == 9
    assert skip_stats["ring2_unlinked_skipped"] == 7


def test_state_charters_ring2_allow_tier2_mint_false_exact_accounting(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """When allow_tier2_mint=False, ring1_kept_cids intersects admitted_cids so 0 charters fall into any crack."""
    _patch_stream_4a_registries(monkeypatch)
    base_dir = tmp_path / "base_nomint"
    base_tables = _write_base_with_gleif_ra(base_dir)
    base_rels_p = base_dir / "entity-relationships.parquet"
    pq.write_table(
        pa.Table.from_pylist(
            [
                {
                    "relationship_type": "state_corporate_manager_of",
                    "subject_system": "state_charter",
                    "subject_identifier": "US-IA|4000001",
                    "object_system": "state_charter",
                    "object_identifier": "US-IA|4000099",
                }
            ]
        ),
        base_rels_p,
    )
    base_tables["linked/entity-relationships"] = base_rels_p

    charters_pin = _write_pin(
        tmp_path / "charters.parquet",
        pa.Table.from_pylist(
            [
                # GLEIF RA exact match -> corroborated in Ring-1 even with allow_tier2_mint=False!
                {
                    "state_charter_id": "US-CT|0001001",
                    "jurisdiction": "US-CT",
                    "charter_number_raw": "0001001",
                    "legal_name": "Nutmeg Precision Holdings LLC",
                    "status_norm": "active",
                    "formation_date": date(2019, 1, 10),
                    "dissolution_date": None,
                    "release_date": AS_OF,
                    "source_locator_json": "{}",
                },
                # Base edge participant NOT in b_existing_charters -> cannot mint with allow_tier2_mint=False -> Ring-2!
                {
                    "state_charter_id": "US-IA|4000001",
                    "jurisdiction": "US-IA",
                    "charter_number_raw": "4000001",
                    "legal_name": "Hawkeye Unminted LLC",
                    "status_norm": "active",
                    "formation_date": date(2020, 1, 1),
                    "dissolution_date": None,
                    "release_date": AS_OF,
                    "source_locator_json": "{}",
                },
                # Isolated charter -> Ring-2!
                {
                    "state_charter_id": "US-CT|0009001",
                    "jurisdiction": "US-CT",
                    "charter_number_raw": "0009001",
                    "legal_name": "Cold Isolated LLC",
                    "status_norm": "active",
                    "formation_date": date(2021, 1, 1),
                    "dissolution_date": None,
                    "release_date": AS_OF,
                    "source_locator_json": "{}",
                },
            ]
        ),
    )

    ring2_dir = tmp_path / "ring2_nomint"
    conn = StateChartersConnector(linked_only_ring1=True, ring2_export_dir=ring2_dir)
    out = conn.extract(
        ConnectorContext(
            as_of=AS_OF,
            base_tables=base_tables,
            scratch_dir=tmp_path / "sc_nomint",
            allow_tier2_mint=False,
            input_pins={"state_business_charters": charters_pin},
        )
    )
    connector_engine._validate_connector_output_duckdb(
        conn,
        out,
        allowed_source_shas=frozenset(p.sha256 for p in out.source_pins),
        allow_tier2_mint=False,
    )
    _assert_no_open_held_collision(out)

    assert out.entity_obs.num_rows == 0
    assert out.id_claim.num_rows == 1
    ring2_tbl = pq.read_table(ring2_dir / RING2_STATE_CHARTERS_REF_FILENAME)
    assert {r["state_charter_id"] for r in ring2_tbl.to_pylist()} == {
        "US-IA|4000001",
        "US-CT|0009001",
    }
    mf = json.loads(
        (ring2_dir / RING2_STATE_CHARTERS_MANIFEST_FILENAME).read_text(encoding="utf-8")
    )
    assert mf["total_dedup_charters"] == 3
    assert mf["ring1_preserved_total"] == 1
    assert mf["ring1_corroborated_gleif"] == 1
    assert mf["ring1_entity_obs_emitted"] == 0
    assert mf["ring2_unlinked_exported"] == 2
    assert mf["ring1_preserved_total"] + mf["ring2_unlinked_exported"] == 3


def test_state_charters_ring2_full_stage1_to_4_run_connectors(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Full Stage 1-4 run_connectors() with linked_only_ring1=True keeps Ring-1 slim, preserves edges/GLEIF, and clears ALL guards."""
    _patch_stream_4a_registries(monkeypatch)
    project = write_catalog_declarations(tmp_path / "datamap")
    ledger_tail = write_fixture_ledger(tmp_path / "ledger")
    ledger_bytes_before = ledger_tail.read_bytes()
    fake_docspec = tmp_path / "mock-docspec"
    fake_docspec.write_text("#!/bin/sh\nexit 0\n", encoding="utf-8")
    fake_docspec.chmod(0o700)

    res = build_seed_release(
        tmp_path / "catalog",
        backend=_OfflineDdkBackend(),
        docspec=fake_docspec,
        project_path=project,
        first_release=True,
        fixture_only=True,
    )
    snap_dir = tmp_path / "base-snapshot"
    manifest = freeze_base_snapshot(
        catalog_dir=res.catalog_dir,
        data_dir=res.data_dir,
        output_dir=snap_dir,
        ledger_path=ledger_tail,
    )
    base = load_base_snapshot(snap_dir, expected_lock_sha256=manifest.lock_sha256)

    probe_con = duckdb.connect(":memory:")
    try:
        probe_con.register(
            "orgs", probe_con.read_parquet(str(base.tables["linked/organizations"]))
        )
        probe_con.register(
            "ids",
            probe_con.read_parquet(str(base.tables["linked/entity-identifiers"])),
        )
        target_org, target_name = probe_con.execute(
            """
            SELECT o.org_id, o.canonical_name
            FROM orgs AS o
            JOIN ids AS i ON i.org_id = o.org_id AND i.is_primary = TRUE
            WHERE o.status = 'active' AND o.audience = 'publishable' AND o.org_id LIKE 'org:%'
            ORDER BY o.org_id ASC
            LIMIT 1
            """
        ).fetchone()
    finally:
        probe_con.close()

    base_ids_tbl = pq.read_table(base.tables["linked/entity-identifiers"])
    aug_ids_path = tmp_path / "aug-ids.parquet"
    pq.write_table(
        pa.concat_tables(
            [
                base_ids_tbl,
                pa.Table.from_pylist(
                    [
                        {
                            "entity_kind": "organization",
                            "source_system": "gleif_ra_entity",
                            "source_identifier": "RA000600|US-CT|0008800",
                            "person_id": None,
                            "org_id": str(target_org),
                            "is_primary": False,
                            "valid_from": None,
                            "valid_through": None,
                            "audience": "publishable",
                        }
                    ],
                    schema=base_ids_tbl.schema,
                ),
            ]
        ),
        aug_ids_path,
    )
    base_with_gleif = replace(
        base, tables={**base.tables, "linked/entity-identifiers": aug_ids_path}
    )

    in_dir = tmp_path / "inputs"
    charters_pin = _write_pin(
        in_dir / "charters.parquet",
        pa.Table.from_pylist(
            [
                {
                    "state_charter_id": "US-CT|0008800",
                    "jurisdiction": "US-CT",
                    "charter_number_raw": "0008800",
                    "legal_name": str(target_name),
                    "status_norm": "active",
                    "formation_date": date(2018, 1, 1),
                    "dissolution_date": None,
                    "release_date": AS_OF,
                    "source_locator_json": "{}",
                },
                {
                    "state_charter_id": "US-CT|0008801",
                    "jurisdiction": "US-CT",
                    "charter_number_raw": "0008801",
                    "legal_name": "Hartford Edge Parent LLC",
                    "status_norm": "active",
                    "formation_date": date(2019, 1, 1),
                    "dissolution_date": None,
                    "release_date": AS_OF,
                    "source_locator_json": "{}",
                },
                {
                    "state_charter_id": "US-CT|0008802",
                    "jurisdiction": "US-CT",
                    "charter_number_raw": "0008802",
                    "legal_name": "Hartford Edge Child LLC",
                    "status_norm": "active",
                    "formation_date": date(2020, 1, 1),
                    "dissolution_date": None,
                    "release_date": AS_OF,
                    "source_locator_json": "{}",
                },
                {
                    "state_charter_id": "US-CT|0009991",
                    "jurisdiction": "US-CT",
                    "charter_number_raw": "0009991",
                    "legal_name": "Isolated Ring Two Cafe LLC",
                    "status_norm": "active",
                    "formation_date": date(2021, 1, 1),
                    "dissolution_date": None,
                    "release_date": AS_OF,
                    "source_locator_json": "{}",
                },
            ]
        ),
    )
    managers_pin = _write_pin(
        in_dir / "managers.parquet",
        pa.Table.from_pylist(
            [
                {
                    "charter_id": "US-CT|0008802",
                    "manager_name_raw": "Hartford Edge Parent LLC",
                    "manager_role_raw": "Managing Member",
                    "manager_charter_id_optional": "US-CT|0008801",
                    "source_locator_json": "{}",
                }
            ]
        ),
    )
    ring2_dir = tmp_path / "ring2_stage4"
    build_res = run_connectors(
        base_with_gleif,
        [StateChartersConnector(linked_only_ring1=True, ring2_export_dir=ring2_dir)],
        output_dir=tmp_path / "stage4-out",
        ledger=ledger_tail,
        options=EngineOptions(
            as_of=AS_OF,
            allow_tier2_mint=True,
            input_pins={
                "state_business_charters": charters_pin,
                "state_corporate_managers": managers_pin,
            },
        ),
    )

    assert ledger_tail.read_bytes() == ledger_bytes_before

    ids_out = pq.read_table(
        build_res.tables_dir / "linked/entity-identifiers.parquet"
    ).to_pylist()
    sc_ids_in_ring1 = {
        r["source_identifier"]
        for r in ids_out
        if r["source_system"] == "state_charter"
    }
    assert sc_ids_in_ring1 == {"US-CT|0008800", "US-CT|0008801", "US-CT|0008802"}
    assert "US-CT|0009991" not in sc_ids_in_ring1

    rels_out = pq.read_table(
        build_res.tables_dir / "linked/entity-relationships.parquet"
    ).to_pylist()
    mgr_rels = [
        (r["subject_identifier"], r["object_identifier"])
        for r in rels_out
        if r["relationship_type"] == "state_corporate_manager_of"
    ]
    assert mgr_rels == [("US-CT|0008801", "US-CT|0008802")]

    ring2_tbl = pq.read_table(ring2_dir / RING2_STATE_CHARTERS_REF_FILENAME)
    assert [r["state_charter_id"] for r in ring2_tbl.to_pylist()] == ["US-CT|0009991"]

    # Verify ALL live entity_resolution_guards() and relationship_guards() report 0 violations!
    _assert_all_live_entity_resolution_and_relationship_guards_zero(
        build_res, as_of=AS_OF
    )
