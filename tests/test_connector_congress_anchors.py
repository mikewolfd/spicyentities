"""Tests for Wave 2A CongressAnchorsConnector and permanent catch-all exclusions."""

from __future__ import annotations

import json
import os
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from spicyentities import connector_engine, connector_spec, guards, rulings
from spicyentities.base_snapshot import freeze_base_snapshot, load_base_snapshot
from spicyentities.build import build_seed_release, write_catalog_declarations
from spicyentities.connector_engine import EngineOptions, run_connectors
from spicyentities.connector_spec import (
    ENTITY_OBS_SCHEMA,
    ID_CLAIM_SCHEMA,
    JUDGEMENT_OR_QUEUE_SCHEMA,
    LABEL_CLAIM_SCHEMA,
    REL_CLAIM_SCHEMA,
    ConnectorContext,
    ConnectorInputPin,
    ConnectorSpec,
    stream_file_sha256_and_size,
    validate_arrow_table_schema,
    validate_connector_registration,
)
from spicyentities.connectors.congress_anchors import (
    CATCHALL_PAC_COLLISION_COMMITTEE_ID,
    CATCHALL_PAC_COLLISION_MENTION_ID,
    CATCHALL_REVIEW_CATEGORY,
    CATCHALL_REVIEW_RULING,
    CONGRESS_ANCHOR_ID,
    CONGRESS_MENTION_ID,
    EXCLUDED_CONGRESS_CATCHALL_MENTIONS,
    HOUSE_ANCHOR_ID,
    HOUSE_FEDERAL_AGENCY_SLUG,
    LCNAF_US_CONGRESS,
    LCNAF_US_SENATE,
    SCOTUS_COURTLISTENER_ID,
    SCOTUS_MENTION_ID,
    SENATE_ANCHOR_ID,
    SENATE_MENTION_ID,
    CongressAnchorsConnector,
    assert_no_catchall_congress_links,
)
from spicyentities.ddk_backend import DdkSeedCatalogBackend
from spicyentities.fixtures import write_fixture_ledger
from spicyentities.ledger import issue, load_ledger

AS_OF = date(2026, 12, 23)


def _write_mentions_pin(directory: Path, rows: list[dict[str, Any]]) -> ConnectorInputPin:
    directory.mkdir(parents=True, exist_ok=True)
    table = pa.Table.from_pylist(
        rows,
        schema=pa.schema([
            ("mention_system", pa.string()),
            ("mention_identifier", pa.string()),
            ("mention_family", pa.string()),
            ("mention_text", pa.string()),
            ("normalized_text", pa.string()),
            ("rule_version", pa.string()),
            ("edge_count", pa.int64()),
            ("locator", pa.string()),
        ]),
    )
    path = directory / "former_official_mentions.parquet"
    pq.write_table(table, path)
    digest, _ = stream_file_sha256_and_size(path)
    return ConnectorInputPin(
        system="lda_former_official_mentions",
        provenance="retained",
        path=path,
        sha256=digest,
        observed_at="2026-12-23T00:00:00Z",
        scope="Synthetic former_official_mentions test pin.",
        source_url=None,
    )


def _full_8_mention_rows() -> list[dict[str, Any]]:
    return [
        {
            "mention_system": "org_mention",
            "mention_identifier": SENATE_MENTION_ID,
            "mention_family": "lda-covered-office",
            "mention_text": "United States Senate",
            "normalized_text": "united states senate",
            "rule_version": "name-normalize@2",
            "edge_count": 2756,
            "locator": "spicy-regs:lobbying_activity_lobbyists@sha256:" + "9" * 64 + "#125",
        },
        {
            "mention_system": "org_mention",
            "mention_identifier": CONGRESS_MENTION_ID,
            "mention_family": "lda-covered-office",
            "mention_text": "United States Congress",
            "normalized_text": "united states congress",
            "rule_version": "name-normalize@2",
            "edge_count": 1737,
            "locator": "spicy-regs:lobbying_activity_lobbyists@sha256:" + "9" * 64 + "#7",
        },
        {
            "mention_system": "org_mention",
            "mention_identifier": SCOTUS_MENTION_ID,
            "mention_family": "lda-covered-office",
            "mention_text": "Supreme Court of the United States",
            "normalized_text": "supreme court of the united states",
            "rule_version": "name-normalize@2",
            "edge_count": 1,
            "locator": "spicy-regs:lobbying_activity_lobbyists@sha256:" + "9" * 64 + "#151606",
        },
        *[
            {
                "mention_system": "org_mention",
                "mention_identifier": mid,
                "mention_family": "lda-covered-office",
                "mention_text": label,
                "normalized_text": label.lower(),
                "rule_version": "name-normalize@2",
                "edge_count": count,
                "locator": "spicy-regs:lobbying_activity_lobbyists@sha256:" + "9" * 64 + f"#{idx}",
            }
            for idx, (mid, label, count) in enumerate(
                [
                    ("lda-covered-office:51bd0c34fab2999c", "United States House Committee", 580),
                    ("lda-covered-office:8148af07d183d05c", "United States Senate Committee", 545),
                    ("lda-covered-office:4d30c6073cfbff13", "United States Congressional Committee", 155),
                    ("lda-covered-office:67ed3cdbe0b8005f", "United States Executive Branch", 114),
                    ("lda-covered-office:e593ebddb2dcfdbb", "United States Federal Judiciary", 4),
                ],
                start=1,
            )
        ],
    ]


def _make_base_ids_table(base_dir: Path, pairs: list[tuple[str, str]]) -> dict[str, Path]:
    base_dir.mkdir(parents=True, exist_ok=True)
    rows = [
        {
            "entity_kind": "organization",
            "source_system": sys_name,
            "source_identifier": ident,
            "person_id": None,
            "org_id": f"org:{idx:016x}",
            "is_primary": True,
            "valid_from": None,
            "valid_through": None,
            "audience": "publishable",
        }
        for idx, (sys_name, ident) in enumerate(pairs, start=1)
    ]
    tbl = pa.Table.from_pylist(
        rows,
        schema=pa.schema([
            ("entity_kind", pa.string()),
            ("source_system", pa.string()),
            ("source_identifier", pa.string()),
            ("person_id", pa.string()),
            ("org_id", pa.string()),
            ("is_primary", pa.bool_()),
            ("valid_from", pa.date32()),
            ("valid_through", pa.date32()),
            ("audience", pa.string()),
        ]),
    )
    path = base_dir / "entity-identifiers.parquet"
    pq.write_table(tbl, path)
    return {"linked/entity-identifiers": path}


def test_congress_anchors_registration_with_2int_system(monkeypatch: pytest.MonkeyPatch) -> None:
    connector = CongressAnchorsConnector()
    assert isinstance(connector, ConnectorSpec)
    assert connector.export_tier == "public_clean"
    assert connector.mint_tier == "tier1_minted"

    # Simulate 2-INT registering congressional_institution in SYSTEM_DEFINITIONS
    monkeypatch.setattr(
        connector_spec,
        "SYSTEM_DEFINITIONS",
        {**guards.SYSTEM_DEFINITIONS, "congressional_institution": "congressional-institution-id"},
    )
    assert validate_connector_registration(connector) == []


def test_congress_anchors_extract_with_house_scotus_and_pac_guard(tmp_path: Path) -> None:
    # Include glob metacharacters in path to verify glob-safe reading
    pin = _write_mentions_pin(tmp_path / "mentions[2]*?", _full_8_mention_rows())
    base_tables = _make_base_ids_table(
        tmp_path / "base",
        [
            ("federal_agencies", HOUSE_FEDERAL_AGENCY_SLUG),
            ("courtlistener_court", SCOTUS_COURTLISTENER_ID),
            ("fec_committee", CATCHALL_PAC_COLLISION_COMMITTEE_ID),
        ],
    )
    out = CongressAnchorsConnector().extract(
        ConnectorContext(
            as_of=AS_OF,
            base_tables=base_tables,
            scratch_dir=tmp_path / "scratch",
            input_pins={"former_official_mentions": pin},
        )
    )

    # Validate all 5 Arrow schemas strictly
    validate_arrow_table_schema(out.entity_obs, ENTITY_OBS_SCHEMA, label="entity_obs")
    validate_arrow_table_schema(out.id_claim, ID_CLAIM_SCHEMA, label="id_claim")
    validate_arrow_table_schema(out.rel_claim, REL_CLAIM_SCHEMA, label="rel_claim")
    validate_arrow_table_schema(out.label_claim, LABEL_CLAIM_SCHEMA, label="label_claim")
    validate_arrow_table_schema(out.judgement_or_queue, JUDGEMENT_OR_QUEUE_SCHEMA, label="judgement_or_queue")

    # 1. Exactly 2 new Tier-1 entity_obs rows: us-congress (root) and us-senate (parent=us-congress)
    obs = {r["anchor_identifier"]: r for r in out.entity_obs.to_pylist()}
    assert set(obs) == {CONGRESS_ANCHOR_ID, SENATE_ANCHOR_ID}
    assert obs[CONGRESS_ANCHOR_ID]["canonical_name"] == "United States Congress"
    assert obs[CONGRESS_ANCHOR_ID]["parent_anchor_system"] is None
    assert obs[CONGRESS_ANCHOR_ID]["role_or_kind"] == "legislative_body"
    assert obs[CONGRESS_ANCHOR_ID]["mint_tier"] == "tier1_minted"
    assert obs[CONGRESS_ANCHOR_ID]["audience"] == "publishable"

    assert obs[SENATE_ANCHOR_ID]["canonical_name"] == "United States Senate"
    assert obs[SENATE_ANCHOR_ID]["parent_anchor_system"] == "congressional_institution"
    assert obs[SENATE_ANCHOR_ID]["parent_anchor_identifier"] == CONGRESS_ANCHOR_ID
    assert obs[SENATE_ANCHOR_ID]["role_or_kind"] == "legislative_body"
    assert obs[SENATE_ANCHOR_ID]["mint_tier"] == "tier1_minted"
    assert obs[SENATE_ANCHOR_ID]["audience"] == "publishable"
    # House NEVER duplicated in entity_obs
    assert HOUSE_ANCHOR_ID not in obs

    # 2. Secondary id_claims: LCNAF for Congress/Senate + House secondary ID attached onto federal_agencies (all E4)
    id_claims_list = out.id_claim.to_pylist()
    assert all(r["evidence_grade"] == "E4" for r in id_claims_list)
    id_claims = {
        (r["anchor_system"], r["anchor_identifier"], r["source_system"], r["source_identifier"])
        for r in id_claims_list
    }
    assert ("congressional_institution", CONGRESS_ANCHOR_ID, "lcnaf", LCNAF_US_CONGRESS) in id_claims
    assert ("congressional_institution", SENATE_ANCHOR_ID, "lcnaf", LCNAF_US_SENATE) in id_claims
    assert ("federal_agencies", HOUSE_FEDERAL_AGENCY_SLUG, "congressional_institution", HOUSE_ANCHOR_ID) in id_claims

    # 3. Positive mention resolutions: Senate, Congress, SCOTUS
    jq = out.judgement_or_queue.to_pylist()
    positives = {
        (r["left_source_system"], r["left_source_identifier"], r["right_source_system"], r["right_source_identifier"])
        for r in jq
        if r["record_kind"] == "judgement" and r["verdict_or_proposed"] == "positive"
    }
    assert positives == {
        ("congressional_institution", SENATE_ANCHOR_ID, "org_mention", SENATE_MENTION_ID),
        ("congressional_institution", CONGRESS_ANCHOR_ID, "org_mention", CONGRESS_MENTION_ID),
        ("courtlistener_court", SCOTUS_COURTLISTENER_ID, "org_mention", SCOTUS_MENTION_ID),
    }

    # 4. ALL 5 catch-all bucket mentions permanently excluded in review_queue + standing negative against C00084749!
    excluded_queue = {
        r["left_source_identifier"]
        for r in jq
        if r["record_kind"] == "review_queue"
        and r["category"] == CATCHALL_REVIEW_CATEGORY
        and r["ruling"] == CATCHALL_REVIEW_RULING
        and r["disposition"] == "closed"
        and r["verdict_or_proposed"] == "negative"
    }
    assert excluded_queue == set(EXCLUDED_CONGRESS_CATCHALL_MENTIONS)

    negatives = {
        (r["left_source_system"], r["left_source_identifier"], r["right_source_system"], r["right_source_identifier"])
        for r in jq
        if r["record_kind"] == "judgement" and r["verdict_or_proposed"] == "negative"
    }
    assert (
        "fec_committee",
        CATCHALL_PAC_COLLISION_COMMITTEE_ID,
        "org_mention",
        CATCHALL_PAC_COLLISION_MENTION_ID,
    ) in negatives


def test_congress_anchors_skips_house_and_scotus_when_absent_from_base(tmp_path: Path) -> None:
    pin = _write_mentions_pin(tmp_path, _full_8_mention_rows())
    base_tables = _make_base_ids_table(tmp_path / "base", [("sam", "YLQMY5SGNE55")])
    out = CongressAnchorsConnector().extract(
        ConnectorContext(
            as_of=AS_OF,
            base_tables=base_tables,
            scratch_dir=tmp_path / "scratch",
            input_pins={"former_official_mentions": pin},
        )
    )
    id_claims = out.id_claim.to_pylist()
    assert not any(r["source_identifier"] == HOUSE_ANCHOR_ID for r in id_claims)
    positives = [
        r for r in out.judgement_or_queue.to_pylist()
        if r["record_kind"] == "judgement" and r["verdict_or_proposed"] == "positive"
    ]
    assert len(positives) == 2  # Senate + Congress only (SCOTUS absent from base)


def test_assert_no_catchall_congress_links_refuses_every_violation() -> None:
    now = datetime(2026, 12, 23, 0, 0, tzinfo=UTC)
    sha = "a" * 64
    empty_obs = ENTITY_OBS_SCHEMA.empty_table()
    empty_id = ID_CLAIM_SCHEMA.empty_table()
    empty_rel = REL_CLAIM_SCHEMA.empty_table()
    empty_jq = JUDGEMENT_OR_QUEUE_SCHEMA.empty_table()

    # 1. Catch-all bucket minted in entity_obs MUST raise
    bad_obs = pa.Table.from_pylist(
        [{
            "obs_key": "bad-catchall",
            "entity_kind": "organization",
            "anchor_system": "congressional_institution",
            "anchor_identifier": "us-senate-committee",
            "canonical_name": "United States Senate Committee",
            "normalized_name": "united states senate committee",
            "role_or_kind": "legislative_body",
            "parent_anchor_system": None,
            "parent_anchor_identifier": None,
            "state": "DC",
            "country": "US",
            "birth_year": None,
            "status": "active",
            "audience": "publishable",
            "mint_tier": "tier1_minted",
            "source_sha256": sha,
            "evidence_locator": f"spicy-regs:former_official_mentions@sha256:{sha}#bad",
        }],
        schema=ENTITY_OBS_SCHEMA,
    )
    with pytest.raises(ValueError, match="guard:congress-catchall-excluded"):
        assert_no_catchall_congress_links(bad_obs, empty_id, empty_rel, empty_jq)

    # 2. Non-negative ('positive' OR 'unsure') judgement on ANY of the 5 excluded catch-all mentions MUST raise
    for verdict in ("positive", "unsure"):
        for excluded_mention in EXCLUDED_CONGRESS_CATCHALL_MENTIONS:
            bad_jq = pa.Table.from_pylist(
                [{
                    "record_kind": "judgement",
                    "entity_kind": "organization",
                    "left_source_system": "congressional_institution",
                    "left_source_identifier": "us-congress",
                    "right_source_system": "org_mention",
                    "right_source_identifier": excluded_mention,
                    "verdict_or_proposed": verdict,
                    "evidence_grade": "E4",
                    "method_version": "congress-anchors@v1",
                    "actor": "test",
                    "created_at": now,
                    "retracted_at": None,
                    "rationale_or_detail": "bad",
                    "audience": "internal_evidence_only",
                    "category": None,
                    "reason": None,
                    "locator": f"spicy-regs:former_official_mentions@sha256:{sha}#bad",
                    "disposition": None,
                    "ruling": None,
                    "source_sha256": sha,
                }],
                schema=JUDGEMENT_OR_QUEUE_SCHEMA,
            )
            with pytest.raises(ValueError, match="guard:congress-catchall-excluded"):
                assert_no_catchall_congress_links(empty_obs, empty_id, empty_rel, bad_jq)

    # 3. Non-negative judgement linking Congressional Committee bucket to FEC PAC C00084749 MUST raise
    bad_pac_jq = pa.Table.from_pylist(
        [{
            "record_kind": "judgement",
            "entity_kind": "organization",
            "left_source_system": "fec_committee",
            "left_source_identifier": CATCHALL_PAC_COLLISION_COMMITTEE_ID,
            "right_source_system": "org_mention",
            "right_source_identifier": CATCHALL_PAC_COLLISION_MENTION_ID,
            "verdict_or_proposed": "unsure",
            "evidence_grade": "E4",
            "method_version": "congress-anchors@v1",
            "actor": "test",
            "created_at": now,
            "retracted_at": None,
            "rationale_or_detail": "bad pac collision",
            "audience": "internal_evidence_only",
            "category": None,
            "reason": None,
            "locator": f"spicy-regs:former_official_mentions@sha256:{sha}#bad-pac",
            "disposition": None,
            "ruling": None,
            "source_sha256": sha,
        }],
        schema=JUDGEMENT_OR_QUEUE_SCHEMA,
    )
    with pytest.raises(ValueError, match="C00084749"):
        assert_no_catchall_congress_links(empty_obs, empty_id, empty_rel, bad_pac_jq)


class _OfflineDdkBackend(DdkSeedCatalogBackend):
    def compile_quality_counters(self, schema: Any, table_name: str) -> dict[str, Any]:
        return {"queries": [], "rules": []}

    def execute_job(self, docspec_bin: str, limits: Any, **kwargs: Any) -> dict[str, Any]:
        for out in kwargs["job_spec"]["outputs"]:
            cols = out["settings"]["columns"]
            out_path = Path(out["path"])
            out_path.parent.mkdir(parents=True, exist_ok=True)
            pq.write_table(pa.table({c: pa.array([], type=pa.string()) for c in cols}), out_path)
        return {"status": "succeeded", "queries": []}

    def build_catalog(self, project_path: Path, **kwargs: Any) -> Any:
        from ddk.catalog import build_catalog as ddk_build_catalog

        return ddk_build_catalog(
            project_path,
            metadata=kwargs["metadata"],
            metadata_adapter=kwargs["metadata_adapter"],
            required_groups=(),
            exports=kwargs["exports"],
            output=kwargs["output"],
            current_selection=kwargs["current_selection"],
            permitted_roots=kwargs["permitted_roots"],
        )


def test_congress_anchors_runs_through_connector_engine(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """End-to-end connector_engine run simulating 2-INT registration of congressional_institution."""
    ext_sys_defs = {**guards.SYSTEM_DEFINITIONS, "congressional_institution": None}
    ext_sys_kinds = {**guards.SYSTEM_KINDS, "congressional_institution": "organization"}
    ext_local_grammars = {
        **guards.LOCAL_GRAMMARS,
        "congressional_institution": r"^(?:us-congress|us-senate|us-house-of-representatives)$",
    }
    ext_rulings = {
        **rulings.RULINGS,
        CATCHALL_REVIEW_RULING: rulings.Ruling(0, "closed", "catch-all excluded"),
    }
    monkeypatch.setattr(guards, "SYSTEM_DEFINITIONS", ext_sys_defs)
    monkeypatch.setattr(guards, "SYSTEM_KINDS", ext_sys_kinds)
    monkeypatch.setattr(guards, "LOCAL_GRAMMARS", ext_local_grammars)
    monkeypatch.setattr(connector_spec, "SYSTEM_DEFINITIONS", ext_sys_defs)
    monkeypatch.setattr(connector_engine, "SYSTEM_DEFINITIONS", ext_sys_defs)
    monkeypatch.setattr(connector_engine, "SYSTEM_KINDS", ext_sys_kinds)
    monkeypatch.setattr(connector_engine, "RULINGS", ext_rulings)
    monkeypatch.setattr(connector_engine, "once_per_entity_systems", lambda: (*guards.once_per_entity_systems(), "congressional_institution"))

    project = write_catalog_declarations(tmp_path / "datamap")
    ledger_tail = write_fixture_ledger(tmp_path / "ledger")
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

    # Pre-issue Tier-1 ledger IDs for us-congress and us-senate
    issue(
        [
            ("organization", "congressional_institution", CONGRESS_ANCHOR_ID),
            ("organization", "congressional_institution", SENATE_ANCHOR_ID),
        ],
        path=ledger_tail,
    )
    ledger = load_ledger(ledger_tail)
    pin = _write_mentions_pin(tmp_path / "pins", _full_8_mention_rows())

    build_out = run_connectors(
        base,
        [CongressAnchorsConnector(input_pins={"former_official_mentions": pin})],
        output_dir=tmp_path / "engine_out",
        ledger=ledger,
        options=EngineOptions(as_of=AS_OF, include_enclave_sources=False, allow_tier2_mint=True),
    )

    with duckdb.connect() as db:
        orgs = db.read_parquet(str(build_out.tables_dir / "linked/organizations.parquet"))
        ids = db.read_parquet(str(build_out.tables_dir / "linked/entity-identifiers.parquet"))
        jdgs = db.read_parquet(str(build_out.tables_dir / "linked/entity-judgements.parquet"))
        rq = db.read_parquet(str(build_out.tables_dir / "linked/review-queue.parquet"))
        db.register("orgs", orgs)
        db.register("ids", ids)
        db.register("jdgs", jdgs)
        db.register("rq", rq)

        assert db.sql("SELECT count(*) FROM orgs WHERE org_kind = 'legislative_body'").fetchone() == (2,)
        congress_id = db.sql(
            "SELECT org_id FROM ids WHERE source_system = 'congressional_institution' AND source_identifier = 'us-congress'"
        ).fetchone()[0]
        senate_parent = db.sql(
            "SELECT o.parent_org_id FROM orgs o JOIN ids i USING (org_id) "
            "WHERE i.source_system = 'congressional_institution' AND i.source_identifier = 'us-senate'"
        ).fetchone()[0]
        assert senate_parent == congress_id
        # Senate & Congress positive mention judgements admitted
        assert db.execute(
            "SELECT count(*) FROM jdgs WHERE judgement = 'positive' AND right_source_system = 'org_mention' "
            "AND right_source_identifier IN (?, ?)",
            [SENATE_MENTION_ID, CONGRESS_MENTION_ID],
        ).fetchone() == (2,)
        # All 5 catch-all exclusions closed in review_queue
        assert db.execute(
            "SELECT count(*) FROM rq WHERE category = ? AND disposition = 'closed'",
            [CATCHALL_REVIEW_CATEGORY],
        ).fetchone() == (5,)


# ---------------------------------------------------------------------------
# Read-Only Smoke Check Against Local LDA-LOBBYISTS/out/former_official_mentions.parquet
# ---------------------------------------------------------------------------


def _local_mentions_path() -> Path | None:
    env_root = os.environ.get("SPICYENTITIES_BUNDLES_ROOT")
    if env_root:
        candidate = Path(env_root) / "LDA-LOBBYISTS/out/former_official_mentions.parquet"
        if candidate.is_file():
            return candidate
    repo_root = Path(__file__).resolve().parents[1]
    for parent in (repo_root.parent, repo_root.parent.parent):
        candidate = parent / "artifacts/spicyentities-phase2-20261204/acquisitions/LDA-LOBBYISTS/out/former_official_mentions.parquet"
        if candidate.is_file():
            return candidate
    return None


def test_congress_anchors_local_mentions_smoke(tmp_path: Path) -> None:
    """Read-only smoke check against local LDA-LOBBYISTS former_official_mentions.parquet."""
    mentions_path = _local_mentions_path()
    if mentions_path is None:
        pytest.skip("Local LDA-LOBBYISTS/out/former_official_mentions.parquet not present")

    digest, _ = stream_file_sha256_and_size(mentions_path)
    pin = ConnectorInputPin(
        system="lda_former_official_mentions",
        provenance="retained",
        path=mentions_path,
        sha256=digest,
        observed_at="2026-12-08T11:17:37Z",
        scope="Local read-only smoke pin for former_official_mentions.parquet.",
        source_url=None,
    )
    out = CongressAnchorsConnector().extract(
        ConnectorContext(
            as_of=AS_OF,
            base_tables={},
            scratch_dir=tmp_path / "scratch",
            input_pins={"former_official_mentions": pin},
        )
    )
    validate_arrow_table_schema(out.entity_obs, ENTITY_OBS_SCHEMA, label="smoke.entity_obs")
    validate_arrow_table_schema(out.id_claim, ID_CLAIM_SCHEMA, label="smoke.id_claim")
    validate_arrow_table_schema(out.rel_claim, REL_CLAIM_SCHEMA, label="smoke.rel_claim")
    validate_arrow_table_schema(out.label_claim, LABEL_CLAIM_SCHEMA, label="smoke.label_claim")
    validate_arrow_table_schema(out.judgement_or_queue, JUDGEMENT_OR_QUEUE_SCHEMA, label="smoke.judgement_or_queue")

    # Verify exact live edge counts unlocked (+4,493 Congressional + 1 SCOTUS) and excluded (1,398 catch-all)
    jq = out.judgement_or_queue.to_pylist()
    unlocked_counts: dict[str, int] = {}
    for row in jq:
        if row["record_kind"] == "judgement" and row["verdict_or_proposed"] == "positive":
            frag = json.loads(row["locator"].split("#", 1)[1])
            unlocked_counts[frag["mention_identifier"]] = int(frag["edge_count"])
    assert unlocked_counts[SENATE_MENTION_ID] == 2756
    assert unlocked_counts[CONGRESS_MENTION_ID] == 1737
    assert unlocked_counts[SENATE_MENTION_ID] + unlocked_counts[CONGRESS_MENTION_ID] == 4493
    assert unlocked_counts[SCOTUS_MENTION_ID] == 1

    excluded_total = 0
    for row in jq:
        if row["record_kind"] == "review_queue" and row["category"] == CATCHALL_REVIEW_CATEGORY:
            detail = json.loads(row["rationale_or_detail"])
            excluded_total += int(detail["edge_count"])
    assert excluded_total == 580 + 545 + 155 + 114 + 4


def test_j0_8_congress_anchors_promotes_lda_covered_office_and_rebinds_house_committees(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """J0-8 / P0-5: Promote admitted LDA covered-office edges (`us-senate`, `us-congress`) AND
    internal_evidence_only `house-committee-code:*` mention rows in-place to publishable, re-bind
    directly onto active publishable lowercase `house_committee` orgs preserving original
    `source_sha256`, honor standing negative judgements, keep all 5 catch-all buckets excluded,
    and validate cleanly through real `_validate_connector_output_duckdb()`."""
    ext_sys_defs = {**guards.SYSTEM_DEFINITIONS, "congressional_institution": None}
    ext_sys_kinds = {**guards.SYSTEM_KINDS, "congressional_institution": "organization"}
    ext_local_grammars = {
        **guards.LOCAL_GRAMMARS,
        "congressional_institution": r"^(?:us-congress|us-senate|us-house-of-representatives)$",
    }
    ext_rulings = {
        **rulings.RULINGS,
        CATCHALL_REVIEW_RULING: rulings.Ruling(0, "closed", "catch-all excluded"),
    }
    monkeypatch.setattr(guards, "SYSTEM_DEFINITIONS", ext_sys_defs)
    monkeypatch.setattr(guards, "SYSTEM_KINDS", ext_sys_kinds)
    monkeypatch.setattr(guards, "LOCAL_GRAMMARS", ext_local_grammars)
    monkeypatch.setattr(connector_spec, "SYSTEM_DEFINITIONS", ext_sys_defs)
    monkeypatch.setattr(connector_engine, "SYSTEM_DEFINITIONS", ext_sys_defs)
    monkeypatch.setattr(connector_engine, "SYSTEM_KINDS", ext_sys_kinds)
    monkeypatch.setattr(connector_engine, "RULINGS", ext_rulings)

    pin = _write_mentions_pin(tmp_path / "pins_j08", _full_8_mention_rows())
    base_dir = tmp_path / "base_j08"
    base_dir.mkdir(parents=True, exist_ok=True)
    base_rel_sha = "b" * 64

    orgs_p = base_dir / "organizations.parquet"
    ids_p = base_dir / "entity-identifiers.parquet"
    rels_p = base_dir / "entity-relationships.parquet"
    rm_p = base_dir / "relationship-mentions.parquet"
    jdg_p = base_dir / "entity-judgements.parquet"

    pq.write_table(
        pa.Table.from_pylist(
            [
                {"org_id": "org:house00000000001", "canonical_name": "U.S. House of Representatives", "org_kind": "federal_agency", "status": "active", "audience": "publishable"},
                {"org_id": "org:hsag150000000001", "canonical_name": "House Agriculture Subcommittee", "org_kind": "congressional_committee", "status": "active", "audience": "publishable"},
                {"org_id": "org:hsed140000000001", "canonical_name": "House Education Subcommittee", "org_kind": "congressional_committee", "status": "active", "audience": "publishable"},
                {"org_id": "org:pac0000000000001", "canonical_name": "United States Congressional Committee PAC", "org_kind": "political_committee", "status": "active", "audience": "publishable"},
            ]
        ),
        orgs_p,
    )
    pq.write_table(
        pa.Table.from_pylist(
            [
                {"entity_kind": "organization", "source_system": "federal_agencies", "source_identifier": HOUSE_FEDERAL_AGENCY_SLUG, "person_id": None, "org_id": "org:house00000000001", "is_primary": True, "valid_from": None, "valid_through": None, "audience": "publishable"},
                {"entity_kind": "organization", "source_system": "house_committee", "source_identifier": "hsag15", "person_id": None, "org_id": "org:hsag150000000001", "is_primary": True, "valid_from": None, "valid_through": None, "audience": "publishable"},
                {"entity_kind": "organization", "source_system": "house_committee", "source_identifier": "hsed14", "person_id": None, "org_id": "org:hsed140000000001", "is_primary": True, "valid_from": None, "valid_through": None, "audience": "publishable"},
                {"entity_kind": "organization", "source_system": "fec_committee", "source_identifier": CATCHALL_PAC_COLLISION_COMMITTEE_ID, "person_id": None, "org_id": "org:pac0000000000001", "is_primary": True, "valid_from": None, "valid_through": None, "audience": "publishable"},
            ],
            schema=pa.schema([
                ("entity_kind", pa.string()),
                ("source_system", pa.string()),
                ("source_identifier", pa.string()),
                ("person_id", pa.string()),
                ("org_id", pa.string()),
                ("is_primary", pa.bool_()),
                ("valid_from", pa.date32()),
                ("valid_through", pa.date32()),
                ("audience", pa.string()),
            ]),
        ),
        ids_p,
    )
    pq.write_table(
        pa.Table.from_pylist(
            [
                {"mention_system": "org_mention", "mention_identifier": "house-committee-code:aaa1111111111111", "mention_text": "hsag15"},
                {"mention_system": "org_mention", "mention_identifier": "house-committee-code:bbb2222222222222", "mention_text": "hsec00"},
                {"mention_system": "org_mention", "mention_identifier": "house-committee-code:ccc3333333333333", "mention_text": "hsed14"},
            ]
        ),
        rm_p,
    )
    # Planted standing active negative judgement on house-committee-code:ccc3333333333333 -> MUST NOT re-bind!
    pq.write_table(
        pa.Table.from_pylist(
            [
                {
                    "left_source_system": "house_committee",
                    "left_source_identifier": "hsed14",
                    "right_source_system": "org_mention",
                    "right_source_identifier": "house-committee-code:ccc3333333333333",
                    "judgement": "negative",
                    "retracted_at": None,
                }
            ],
            schema=pa.schema([
                ("left_source_system", pa.string()),
                ("left_source_identifier", pa.string()),
                ("right_source_system", pa.string()),
                ("right_source_identifier", pa.string()),
                ("judgement", pa.string()),
                ("retracted_at", pa.timestamp("us", tz="UTC")),
            ]),
        ),
        jdg_p,
    )
    pq.write_table(
        pa.Table.from_pylist(
            [
                # 1) Admitted Senate covered-position edge (internal -> promote to publishable preserving SHA!)
                {
                    "relationship_type": "former_official_of",
                    "subject_kind": "person",
                    "subject_system": "lda_lobbyist",
                    "subject_identifier": "12345",
                    "object_kind": "organization",
                    "object_system": "org_mention",
                    "object_identifier": SENATE_MENTION_ID,
                    "valid_from": date(2023, 1, 1),
                    "valid_through": date(2024, 12, 31),
                    "validity_basis": "observed_span",
                    "first_observed_on": date(2023, 1, 1),
                    "last_observed_on": date(2024, 12, 31),
                    "observation_count": 3,
                    "role_detail": "Legislative Director",
                    "asserted_by": "lda:covered-position",
                    "method_version": "lda-covered-position@1",
                    "evidence_locator": f"spicy-regs:lobbying_activity_lobbyists@sha256:{base_rel_sha}#1",
                    "assertion_basis": "publisher_stated",
                    "audience": "internal_evidence_only",
                    "source_sha256": base_rel_sha,
                },
                # 2) Admitted Congress covered-position edge (internal -> promote to publishable preserving SHA!)
                {
                    "relationship_type": "former_official_of",
                    "subject_kind": "person",
                    "subject_system": "lda_lobbyist",
                    "subject_identifier": "12346",
                    "object_kind": "organization",
                    "object_system": "org_mention",
                    "object_identifier": CONGRESS_MENTION_ID,
                    "valid_from": date(2022, 1, 1),
                    "valid_through": None,
                    "validity_basis": "observed_span",
                    "first_observed_on": date(2022, 1, 1),
                    "last_observed_on": date(2024, 1, 1),
                    "observation_count": 1,
                    "role_detail": "Counsel",
                    "asserted_by": "lda:covered-position",
                    "method_version": "lda-covered-position@1",
                    "evidence_locator": f"spicy-regs:lobbying_activity_lobbyists@sha256:{base_rel_sha}#2",
                    "assertion_basis": "publisher_stated",
                    "audience": "internal_evidence_only",
                    "source_sha256": base_rel_sha,
                },
                # 3) Planted negative: catch-all bucket in base_rels -> MUST NEVER BE PROMOTED!
                {
                    "relationship_type": "former_official_of",
                    "subject_kind": "person",
                    "subject_system": "lda_lobbyist",
                    "subject_identifier": "12347",
                    "object_kind": "organization",
                    "object_system": "org_mention",
                    "object_identifier": CATCHALL_PAC_COLLISION_MENTION_ID,
                    "valid_from": date(2022, 1, 1),
                    "valid_through": None,
                    "validity_basis": "observed_span",
                    "first_observed_on": date(2022, 1, 1),
                    "last_observed_on": date(2024, 1, 1),
                    "observation_count": 1,
                    "role_detail": "Staff",
                    "asserted_by": "lda:covered-position",
                    "method_version": "lda-covered-position@1",
                    "evidence_locator": f"spicy-regs:lobbying_activity_lobbyists@sha256:{base_rel_sha}#3",
                    "assertion_basis": "publisher_stated_name_endpoint",
                    "audience": "internal_evidence_only",
                    "source_sha256": base_rel_sha,
                },
                # 4) Matching house-committee-code mention with internal_evidence_only -> emits BOTH
                #    direct house_committee:hsag15 edge AND promoted org_mention row (P0-5 episode fix)!
                {
                    "relationship_type": "committee_member",
                    "subject_kind": "person",
                    "subject_system": "bioguide",
                    "subject_identifier": "A000055",
                    "object_kind": "organization",
                    "object_system": "org_mention",
                    "object_identifier": "house-committee-code:aaa1111111111111",
                    "valid_from": date(2025, 1, 3),
                    "valid_through": None,
                    "validity_basis": "stated",
                    "first_observed_on": date(2025, 1, 3),
                    "last_observed_on": date(2025, 1, 3),
                    "observation_count": 1,
                    "role_detail": "member",
                    "asserted_by": "congress:committee-assignments",
                    "method_version": "congress-committees@1",
                    "evidence_locator": f"spicy-regs:committee_assignments@sha256:{base_rel_sha}#4",
                    "assertion_basis": "publisher_stated_name_endpoint",
                    "audience": "internal_evidence_only",
                    "source_sha256": base_rel_sha,
                },
                # 5) Planted negative: unmatched house-committee-code (hsec00 absent from active_hc) -> NOT re-bound!
                {
                    "relationship_type": "committee_member",
                    "subject_kind": "person",
                    "subject_system": "bioguide",
                    "subject_identifier": "A000055",
                    "object_kind": "organization",
                    "object_system": "org_mention",
                    "object_identifier": "house-committee-code:bbb2222222222222",
                    "valid_from": date(2025, 1, 3),
                    "valid_through": None,
                    "validity_basis": "stated",
                    "first_observed_on": date(2025, 1, 3),
                    "last_observed_on": date(2025, 1, 3),
                    "observation_count": 1,
                    "role_detail": "member",
                    "asserted_by": "congress:committee-assignments",
                    "method_version": "congress-committees@1",
                    "evidence_locator": f"spicy-regs:committee_assignments@sha256:{base_rel_sha}#5",
                    "assertion_basis": "publisher_stated_name_endpoint",
                    "audience": "publishable",
                    "source_sha256": base_rel_sha,
                },
                # 6) Planted negative (P0-5): standing active negative judgement -> MUST NOT re-bind or promote!
                {
                    "relationship_type": "committee_member",
                    "subject_kind": "person",
                    "subject_system": "bioguide",
                    "subject_identifier": "A000055",
                    "object_kind": "organization",
                    "object_system": "org_mention",
                    "object_identifier": "house-committee-code:ccc3333333333333",
                    "valid_from": date(2025, 1, 3),
                    "valid_through": None,
                    "validity_basis": "stated",
                    "first_observed_on": date(2025, 1, 3),
                    "last_observed_on": date(2025, 1, 3),
                    "observation_count": 1,
                    "role_detail": "member",
                    "asserted_by": "congress:committee-assignments",
                    "method_version": "congress-committees@1",
                    "evidence_locator": f"spicy-regs:committee_assignments@sha256:{base_rel_sha}#6",
                    "assertion_basis": "publisher_stated_name_endpoint",
                    "audience": "internal_evidence_only",
                    "source_sha256": base_rel_sha,
                },
            ],
            schema=pa.schema([
                ("relationship_type", pa.string()),
                ("subject_kind", pa.string()),
                ("subject_system", pa.string()),
                ("subject_identifier", pa.string()),
                ("object_kind", pa.string()),
                ("object_system", pa.string()),
                ("object_identifier", pa.string()),
                ("valid_from", pa.date32()),
                ("valid_through", pa.date32()),
                ("validity_basis", pa.string()),
                ("first_observed_on", pa.date32()),
                ("last_observed_on", pa.date32()),
                ("observation_count", pa.int64()),
                ("role_detail", pa.string()),
                ("asserted_by", pa.string()),
                ("method_version", pa.string()),
                ("evidence_locator", pa.string()),
                ("assertion_basis", pa.string()),
                ("audience", pa.string()),
                ("source_sha256", pa.string()),
            ]),
        ),
        rels_p,
    )

    conn = CongressAnchorsConnector()
    out = conn.extract(
        ConnectorContext(
            as_of=AS_OF,
            base_tables={
                "linked/organizations": orgs_p,
                "linked/entity-identifiers": ids_p,
                "linked/entity-relationships": rels_p,
                "source/relationship-mentions": rm_p,
                "linked/entity-judgements": jdg_p,
            },
            scratch_dir=tmp_path / "scratch_j08",
            input_pins={"former_official_mentions": pin},
        )
    )
    assert_no_catchall_congress_links(out.entity_obs, out.id_claim, out.rel_claim, out.judgement_or_queue)
    connector_engine._validate_connector_output_duckdb(
        conn,
        out,
        allowed_source_shas=frozenset({p.sha256 for p in out.source_pins} | {base_rel_sha}),
        allow_tier2_mint=True,
    )

    rels = out.rel_claim.to_pylist()
    # 2 promoted LDA covered-office rows + 1 direct house_committee:hsag15 + 1 promoted org_mention row!
    assert len(rels) == 4
    assert all(r["source_sha256"] == base_rel_sha for r in rels)

    promoted = {
        (r["subject_identifier"], r["object_system"], r["object_identifier"], r["audience"])
        for r in rels
        if r["relationship_type"] == "former_official_of"
    }
    assert promoted == {
        ("12345", "org_mention", SENATE_MENTION_ID, "publishable"),
        ("12346", "org_mention", CONGRESS_MENTION_ID, "publishable"),
    }
    assert all(r["object_identifier"] != CATCHALL_PAC_COLLISION_MENTION_ID for r in rels)

    cm_targets = {
        (r["object_system"], r["object_identifier"], r["audience"])
        for r in rels
        if r["relationship_type"] == "committee_member"
    }
    assert cm_targets == {
        ("house_committee", "hsag15", "publishable"),
        ("org_mention", "house-committee-code:aaa1111111111111", "publishable"),
    }

    # Missing E4 positive judgement emitted ONLY for hsag15 (NOT unmatched hsec00, NOT negative-judged hsed14)!
    hc_judgements = {
        (r["left_source_system"], r["left_source_identifier"], r["right_source_system"], r["right_source_identifier"])
        for r in out.judgement_or_queue.to_pylist()
        if r["record_kind"] == "judgement"
        and r["verdict_or_proposed"] == "positive"
        and "house_committee" in {r["left_source_system"], r["right_source_system"]}
    }
    assert hc_judgements == {
        ("house_committee", "hsag15", "org_mention", "house-committee-code:aaa1111111111111")
    }
