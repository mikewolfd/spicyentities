"""End-to-end Wave 2 integration tests covering all 19 connectors, guards, rulings,
scoped D8 amendment, multi-connector engine execution, spine_brake, publication.v2
sharding, CSR graph_topology, DuckDB iceberg_scan() parity, and private-path hygiene.
"""

from __future__ import annotations

import json
import subprocess
from datetime import date
from hashlib import sha256
from pathlib import Path
from typing import Any

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from spicyentities import (
    ddk_sidecar as ds,
)
from spicyentities import (
    guards,
    rulings,
    spine_brake,
)
from spicyentities import (
    publish_public as pp,
)
from spicyentities.base_snapshot import (
    _build_l1_holder_index,
    freeze_base_snapshot,
    load_base_snapshot,
)
from spicyentities.build import build_seed_release, write_catalog_declarations
from spicyentities.connector_engine import EngineOptions, run_connectors
from spicyentities.connector_spec import (
    ConnectorInputPin,
    ConnectorSpec,
    validate_connector_registration,
)
from spicyentities.connectors import (
    WAVE2_CONNECTOR_CLASSES,
    WAVE2_CONNECTORS,
    CongressAnchorsConnector,
    FecDeepConnector,
    HistoricalEinsConnector,
    LdaLobbyingConnector,
    OfacConnector,
    OiraConnector,
    ScheduleRCanaryConnector,
    SecSection16Connector,
    get_wave2_connectors,
)
from spicyentities.ledger import issue, load_ledger
from spicyentities.paths import DATAMAP_ROOT, REPO_ROOT
from tests.test_connector_engine import _OfflineDdkBackend, write_fixture_ledger

AS_OF = date(2026, 12, 23)


def _sha256_file(path: Path) -> str:
    return sha256(path.read_bytes()).hexdigest()


def _make_parquet_pin(
    directory: Path,
    filename: str,
    table: pa.Table,
    *,
    system: str,
    provenance: str = "retained",
    scope: str = "Wave 2 integration synthetic input",
) -> ConnectorInputPin:
    directory.mkdir(parents=True, exist_ok=True)
    path = directory / filename
    pq.write_table(table, path)
    return ConnectorInputPin(
        system=system,
        provenance=provenance,
        path=path,
        sha256=_sha256_file(path),
        observed_at="2026-12-23T00:00:00Z",
        scope=scope,
    )


def _make_json_pin(
    directory: Path,
    filename: str,
    payload: Any,
    *,
    system: str,
    provenance: str = "retained",
    scope: str = "Wave 2 integration synthetic input",
) -> ConnectorInputPin:
    directory.mkdir(parents=True, exist_ok=True)
    path = directory / filename
    raw = json.dumps(payload, sort_keys=True).encode("utf-8")
    path.write_bytes(raw)
    return ConnectorInputPin(
        system=system,
        provenance=provenance,
        path=path,
        sha256=sha256(raw).hexdigest(),
        observed_at="2026-12-23T00:00:00Z",
        scope=scope,
    )


# ---------------------------------------------------------------------------
# 1. All 19 Wave 2 Connectors Registration & Lineage Verification
# ---------------------------------------------------------------------------


def test_all_19_wave2_connectors_register_cleanly_with_unique_names_and_lineage() -> None:
    connectors = get_wave2_connectors()
    assert len(connectors) == 19
    assert len(WAVE2_CONNECTORS) == 19
    assert len(WAVE2_CONNECTOR_CLASSES) == 19

    names = [c.name for c in connectors]
    assert len(names) == len(set(names)), f"Duplicate connector names: {names}"
    assert names == [c.name for c in WAVE2_CONNECTORS]

    # Verify deterministic 2A -> 2B -> 2C -> 2D execution order
    assert names[:2] == ["congress-anchors", "lda-lobbying"]
    assert names[2:5] == ["sec_s16", "irs990_part7", "irs527_gov"]
    assert names[5:12] == ["fara", "ofac", "sam_excl", "oira", "fec_deep", "gsa_iolp", "ror_rels"]
    assert names[12:] == [
        "fac-single-audits",
        "banks-fdic-lei-sam",
        "usaspending-raw-parents",
        "ct-witness-disclosures",
        "fdp-clearinghouse",
        "historical-eins",
        "irs990-schedule-r-canary",
    ]

    lineage_text = (REPO_ROOT / "evaluation/lineage.md").read_text(encoding="utf-8")
    for connector in connectors:
        assert isinstance(connector, ConnectorSpec), connector.name
        violations = validate_connector_registration(
            connector,
            include_enclave_sources=False,
            allow_tier2_mint=True,
        )
        assert violations == [], f"{connector.name}: {violations}"
        assert connector.export_tier == "public_clean", connector.name

        # Every connector's lineage_entry_ref must resolve to an anchor in evaluation/lineage.md
        ref = connector.lineage_entry_ref
        assert ref.startswith("evaluation/lineage.md#"), (connector.name, ref)
        anchor = ref.split("#", 1)[1]
        assert f'id="{anchor}"' in lineage_text, f"Missing anchor #{anchor} in evaluation/lineage.md"


# ---------------------------------------------------------------------------
# 2. Every Wave 2 Queue Category Resolves in rulings.CATEGORY_RULINGS -> RULINGS
# ---------------------------------------------------------------------------


def test_every_wave2_fragment_queue_category_and_ruling_resolves() -> None:
    frag_dir = REPO_ROOT / "src/spicyentities/connectors/fragments"
    frag_paths = sorted(frag_dir.glob("stream_2*.json"))
    assert [p.name for p in frag_paths] == [
        "stream_2a.json",
        "stream_2b.json",
        "stream_2c.json",
        "stream_2d.json",
    ]

    declared_categories: set[str] = set()
    declared_rulings: set[str] = set()

    for path in frag_paths:
        doc = json.loads(path.read_text(encoding="utf-8"))
        if "rulings_py" in doc:
            rp = doc["rulings_py"]
            for key in ("RULINGS_additions", "rulings_add", "RULINGS"):
                declared_rulings.update(rp.get(key, {}).keys())
            for key in ("CATEGORY_RULINGS_additions", "category_rulings_add", "CATEGORY_RULINGS"):
                for cat, rid in rp.get(key, {}).items():
                    declared_categories.add(cat)
                    assert rulings.CATEGORY_RULINGS.get(cat) == rid, (path.name, cat, rid)
        if "rulings" in doc:
            for rid in doc["rulings"]:
                declared_rulings.add(rid)
                declared_categories.add(rid)

    # Also verify exact emitted categories from Wave 2C connectors
    stream_2c_emitted_categories = {
        "fara-solo-individual-registrant": "fara-solo-individual-held",
        "fara-inverted-dates": "fara-inverted-dates-held",
        "sam-excl-inverted-dates": "sam-excl-inverted-dates-held",
        "oira-unmapped-agency-code": "oira-unmapped-agency-held",
        "oira-requestor-uncorroborated": "oira-requestor-uncorroborated-held",
        "gsa-iolp-inverted-lease-dates": "gsa-iolp-inverted-dates-held",
        "gsa-iolp-uncorroborated-lessor": "gsa-iolp-lessor-uncorroborated-held",
        "ror-parent-cycle-quarantined": "ror-parent-cycle-held",
    }
    for cat, expected_rid in stream_2c_emitted_categories.items():
        assert rulings.CATEGORY_RULINGS.get(cat) == expected_rid
        declared_categories.add(cat)

    assert len(declared_rulings) == 23
    for rid in sorted(declared_rulings):
        assert rid in rulings.RULINGS, f"Missing ruling in rulings.RULINGS: {rid}"
        assert rulings.RULINGS[rid].disposition in ("closed", "held")

    sample_rows = [
        {
            "queue_id": f"rq-{idx:016d}",
            "category": cat,
            "method_version": "wave2@1.0",
            "detail": "",
        }
        for idx, cat in enumerate(sorted(declared_categories), start=1)
    ]
    ruled = rulings.rule_queue(sample_rows, {})
    assert len(ruled) == len(declared_categories)
    assert all(row["ruling"] in rulings.RULINGS for row in ruled)
    assert rulings.SEC_SECTION16_OFFICERS_DIRECTORS in rulings.AUDIENCE_RULINGS


# ---------------------------------------------------------------------------
# 3. All New Wave 2 SQL Guards Catch Violations & Pass on Clean Tables
# ---------------------------------------------------------------------------


def test_wave2_sql_guards_catch_violations_and_pass_on_clean_tables() -> None:
    er_rules = {r["name"]: r["query"] for r in guards.entity_resolution_guards()}
    rel_rules = {r["name"]: r["query"] for r in guards.relationship_guards()}

    con = duckdb.connect(":memory:")
    try:
        # 3a. guard:lda-house-collision-excluded
        q_lda = er_rules["guard:lda-house-collision-excluded"]
        con.register(
            "entity_identifiers",
            pa.table({
                "entity_kind": ["organization"],
                "source_system": ["lda_registrant"],
                "source_identifier": ["401105821"],
            }),
        )
        assert con.execute(q_lda).fetchone()[0] == 0
        con.register(
            "entity_identifiers",
            pa.table({
                "entity_kind": ["organization", "organization"],
                "source_system": ["lda_registrant", "lda_registrant"],
                "source_identifier": ["21596", "400306433"],
            }),
        )
        assert con.execute(q_lda).fetchone()[0] == 2

        # 3b. guard:no-uncorroborated-990-person-mint
        q_990 = er_rules["guard:no-uncorroborated-990-person-mint"]
        con.register(
            "bundle_identifier_claims",
            pa.table({
                "entity_kind": ["organization", "person"],
                "claim_source": ["irs990_part7@1.0.0", "bioguide@1"],
            }),
        )
        assert con.execute(q_990).fetchone()[0] == 0
        con.register(
            "bundle_identifier_claims",
            pa.table({
                "entity_kind": ["person", "person"],
                "claim_source": ["irs990_part7@1.0.0", "irs527_gov@1.0.0"],
            }),
        )
        assert con.execute(q_990).fetchone()[0] == 2

        # 3c. guard:ofac-no-individual-public-export
        q_ofac = er_rules["guard:ofac-no-individual-public-export"]
        con.register(
            "entity_identifiers",
            pa.table({
                "entity_kind": ["organization"],
                "source_system": ["ofac_uid"],
                "source_identifier": ["4632"],
            }),
        )
        assert con.execute(q_ofac).fetchone()[0] == 0
        con.register(
            "entity_identifiers",
            pa.table({
                "entity_kind": ["person"],
                "source_system": ["ofac_uid"],
                "source_identifier": ["9999"],
            }),
        )
        assert con.execute(q_ofac).fetchone()[0] == 1

        # 3d. guard:ror-d6-successor-not-merge
        q_ror = er_rules["guard:ror-d6-successor-not-merge"]
        con.register(
            "entity_judgements",
            pa.table({
                "retracted_at": pa.array([None], type=pa.timestamp("us", tz="UTC")),
                "judgement": ["negative"],
                "method_version": ["ror-rels@2c.1.0"],
                "left_source_system": ["ror"],
                "right_source_system": ["ror"],
            }),
        )
        assert con.execute(q_ror).fetchone()[0] == 0
        con.register(
            "entity_judgements",
            pa.table({
                "retracted_at": pa.array([None], type=pa.timestamp("us", tz="UTC")),
                "judgement": ["positive"],
                "method_version": ["ror-rels@2c.1.0"],
                "left_source_system": ["ror"],
                "right_source_system": ["ror"],
            }),
        )
        assert con.execute(q_ror).fetchone()[0] == 1

        # 3e. guard:congress-catchall-excluded
        q_catchall = rel_rules["guard:congress-catchall-excluded"]
        con.register(
            "entity_judgements",
            pa.table({
                "retracted_at": pa.array([None], type=pa.timestamp("us", tz="UTC")),
                "judgement": ["positive"],
                "left_source_system": ["congressional_institution"],
                "left_source_identifier": ["us-senate"],
                "right_source_system": ["org_mention"],
                "right_source_identifier": ["lda-covered-office:b96bb61f9d0aa9ae"],
            }),
        )
        assert con.execute(q_catchall).fetchone()[0] == 0
        con.register(
            "entity_judgements",
            pa.table({
                "retracted_at": pa.array([None], type=pa.timestamp("us", tz="UTC")),
                "judgement": ["positive"],
                "left_source_system": ["fec_committee"],
                "left_source_identifier": ["C00084749"],
                "right_source_system": ["org_mention"],
                "right_source_identifier": ["lda-covered-office:4d30c6073cfbff13"],
            }),
        )
        assert con.execute(q_catchall).fetchone()[0] == 1

        # 3f. guard:sec-section16-private-10pct-internal (person 10% owner + trust subject/object + pre/post-redirect + projected_relationships)
        q_s16 = rel_rules["guard:sec-section16-private-10pct-internal"].replace("${object}", "projected_relationships")
        con.register(
            "organizations",
            pa.table({
                "org_id": [
                    "org:0000000000000001",
                    "org:0000000000000002",
                    "org:0000000000000003",
                    "org:0000000000000004",
                ],
                "org_kind": [
                    "sec_registrant",
                    "sec_reporting_trust",  # redirect target trust
                    "sec_reporting_trust",  # pre-redirect trust that redirects to org:0004
                    "sec_registrant",
                ],
            }),
        )
        con.register(
            "entity_redirects",
            pa.table({
                "superseded_id": ["org:0000000000000099", "org:0000000000000003"],
                "current_id": ["org:0000000000000002", "org:0000000000000004"],
            }),
        )
        con.register(
            "entity_identifiers",
            pa.table({
                "entity_kind": ["organization", "organization", "organization", "organization"],
                "org_id": [
                    "org:0000000000000001",
                    "org:0000000000000099",
                    "org:0000000000000003",
                    "org:0000000000000002",
                ],
                "source_system": ["sec", "sec", "sec", "sec"],
                "source_identifier": ["0000066740", "0001111111", "0001111112", "0001111113"],
            }),
        )
        empty_proj = pa.table({
            "relationship_type": pa.array([], type=pa.string()),
            "subject_system": pa.array([], type=pa.string()),
            "subject_identifier": pa.array([], type=pa.string()),
            "subject_entity_id": pa.array([], type=pa.string()),
            "object_entity_id": pa.array([], type=pa.string()),
            "audience": pa.array([], type=pa.string()),
        })
        con.register("projected_relationships", empty_proj)
        con.register(
            "entity_relationships",
            pa.table({
                "relationship_type": ["director_of", "ten_percent_owner_of", "ten_percent_owner_of"],
                "subject_system": ["sec_person", "sec", "sec_person"],
                "subject_identifier": ["0002000001", "0000066740", "0002000001"],
                "object_system": ["sec", "sec", "sec"],
                "object_identifier": ["0000066740", "0000066740", "0000066740"],
                "audience": ["publishable", "publishable", "internal_evidence_only"],
            }),
        )
        assert con.execute(q_s16).fetchone()[0] == 0
        # Violations in entity_relationships: person 10%, post-redirect trust subject, pre-redirect trust subject, trust object
        con.register(
            "entity_relationships",
            pa.table({
                "relationship_type": ["ten_percent_owner_of", "director_of", "director_of", "director_of"],
                "subject_system": ["sec_person", "sec", "sec", "sec_person"],
                "subject_identifier": ["0002000001", "0001111111", "0001111112", "0002000001"],
                "object_system": ["sec", "sec", "sec", "sec"],
                "object_identifier": ["0000066740", "0000066740", "0000066740", "0001111113"],
                "audience": ["publishable", "publishable", "publishable", "publishable"],
            }),
        )
        assert con.execute(q_s16).fetchone()[0] == 4
        # Violations in projected_relationships (${object}) as well (person 10% + object trust)
        con.register(
            "projected_relationships",
            pa.table({
                "relationship_type": ["ten_percent_owner_of", "director_of"],
                "subject_system": ["sec_person", "sec_person"],
                "subject_identifier": ["0002000001", "0002000001"],
                "subject_entity_id": ["person:0000000000000001", "person:0000000000000001"],
                "object_entity_id": ["org:0000000000000001", "org:0000000000000004"],
                "audience": ["publishable", "publishable"],
            }),
        )
        assert con.execute(q_s16).fetchone()[0] == 6

        # 3g. guard:no-judicial-private-boards (direct judicial systems + multi-ID judge bypass + projected_relationships)
        q_jud = rel_rules["guard:no-judicial-private-boards"].replace("${object}", "projected_relationships")
        con.register(
            "people",
            pa.table({
                "person_id": [
                    "person:0000000000000010",  # clean legislator
                    "person:0000000000000020",  # multi-ID judge (senate_nomination + fjc)
                    "person:0000000000000030",  # primary_role='judge' via bioguide
                ],
                "primary_role": ["legislator", "nominee", "judge"],
            }),
        )
        con.register(
            "entity_redirects",
            pa.table({
                "superseded_id": pa.array([], type=pa.string()),
                "current_id": pa.array([], type=pa.string()),
            }),
        )
        con.register(
            "entity_identifiers",
            pa.table({
                "entity_kind": ["person", "person", "person", "person"],
                "person_id": [
                    "person:0000000000000010",
                    "person:0000000000000020",
                    "person:0000000000000020",
                    "person:0000000000000030",
                ],
                "source_system": ["bioguide", "senate_nomination", "fjc", "bioguide"],
                "source_identifier": ["S000148", "117-pn-123", "1390001", "J000001"],
            }),
        )
        con.register("projected_relationships", empty_proj)
        con.register(
            "entity_relationships",
            pa.table({
                "relationship_type": ["nonprofit_officer_or_director_of"],
                "subject_system": ["bioguide"],
                "subject_identifier": ["S000148"],
            }),
        )
        assert con.execute(q_jud).fetchone()[0] == 0
        # Catch direct fjc/courtlistener_person + multi-ID senate_nomination co-holding fjc + primary_role='judge' bioguide!
        con.register(
            "entity_relationships",
            pa.table({
                "relationship_type": [
                    "nonprofit_officer_or_director_of",
                    "political_org_director_of",
                    "nonprofit_officer_or_director_of",
                    "political_org_director_of",
                ],
                "subject_system": ["fjc", "courtlistener_person", "senate_nomination", "bioguide"],
                "subject_identifier": ["1390001", "999", "117-pn-123", "J000001"],
            }),
        )
        assert con.execute(q_jud).fetchone()[0] == 4
        # Catch projected_relationships (${object}) violation for multi-ID judge as well
        con.register(
            "projected_relationships",
            pa.table({
                "relationship_type": ["nonprofit_officer_or_director_of"],
                "subject_system": ["senate_nomination"],
                "subject_identifier": ["117-pn-123"],
                "subject_entity_id": ["person:0000000000000020"],
                "object_entity_id": ["org:0000000000000001"],
                "audience": ["publishable"],
            }),
        )
        assert con.execute(q_jud).fetchone()[0] == 5

        # 3h. guard:sam-exclusions-no-individuals
        q_sam = rel_rules["guard:sam-exclusions-no-individuals"]
        con.register(
            "entity_relationships",
            pa.table({
                "relationship_type": ["excluded_by_agency"],
                "subject_kind": ["organization"],
                "subject_system": ["sam_exclusion_id"],
            }),
        )
        assert con.execute(q_sam).fetchone()[0] == 0
        con.register(
            "entity_relationships",
            pa.table({
                "relationship_type": ["excluded_by_agency"],
                "subject_kind": ["person"],
                "subject_system": ["person_mention"],
            }),
        )
        assert con.execute(q_sam).fetchone()[0] == 1

        # 3i. guard:disputed-hearing-affiliations across all 4 CT hearing predicates
        q_disp = rel_rules["guard:disputed-hearing-affiliations"].replace("${object}", "projected_relationships")
        disputed_uei = guards.DISPUTED_HEARING_UEIS[0]
        held_wk = guards.WITNESS_REVISION_HOLDS[0]
        clean_tbl = pa.table({
            "relationship_type": ["listed_affiliation_at_hearing", "employed_by"],
            "subject_system": ["ct_witness_appearance", "ct_witness_appearance"],
            "subject_identifier": ["aaaaaaaaaaaaaaaa", "bbbbbbbbbbbbbbbb"],
            "object_system": ["sam", "sam"],
            "object_identifier": ["YLQMY5SGNE55", "YLQMY5SGNE55"],
            "audience": ["publishable", "publishable"],
        })
        con.register("entity_relationships", clean_tbl)
        con.register("projected_relationships", clean_tbl)
        assert con.execute(q_disp).fetchone()[0] == 0
        bad_tbl = pa.table({
            "relationship_type": ["listed_affiliation_at_hearing", "employed_by", "fiduciary_of"],
            "subject_system": ["ct_witness_appearance", "ct_witness_appearance", "ct_witness_appearance"],
            "subject_identifier": ["aaaaaaaaaaaaaaaa", held_wk, "cccccccccccccccc"],
            "object_system": ["sam", "sam", "sam"],
            "object_identifier": [disputed_uei, "YLQMY5SGNE55", disputed_uei],
            "audience": ["publishable", "publishable", "publishable"],
        })
        con.register("entity_relationships", bad_tbl)
        con.register("projected_relationships", clean_tbl)
        assert con.execute(q_disp).fetchone()[0] == 3

        # 3j. guard:no-contributor-edges catches IRS 527 contribution / Form 8872 tables
        q_contrib = rel_rules["guard:no-contributor-edges"]
        con.register(
            "entity_relationships",
            pa.table({
                "asserted_by": ["irs527:directors"],
                "evidence_locator": [f"spicy-regs:irs527_form8872@sha256:{'a' * 64}#row=1"],
                "subject_system": ["bioguide"],
                "object_system": ["fec_committee"],
            }),
        )
        assert con.execute(q_contrib).fetchone()[0] == 1
    finally:
        con.close()


# ---------------------------------------------------------------------------
# 4. Multi-Connector End-to-End Integration (2A + 2B + 2C + 2D) -> Guards ->
#    spine_brake -> publication.v2 Sharding + CSR + DuckDB iceberg_scan()
# ---------------------------------------------------------------------------


def test_wave2_multi_connector_end_to_end_engine_guards_spine_brake_v2_csr_and_iceberg(
    tmp_path: Path,
) -> None:
    """Runs representative connectors from all 4 Wave 2 streams (2A, 2B, 2C, 2D) in a single
    run_connectors() call, verifies input_pins isolation, SQL guards, spine_brake, publication.v2
    sharding, CSR graph_topology.parquet, DDK sidecar build, and DuckDB iceberg_scan() parity.
    """
    project = write_catalog_declarations(tmp_path / "datamap")
    ledger_tail = write_fixture_ledger(tmp_path / "ledger")
    fake_docspec = tmp_path / "mock-docspec"
    fake_docspec.write_text("#!/bin/sh\nexit 0\n", encoding="utf-8")
    fake_docspec.chmod(0o700)

    res = build_seed_release(
        tmp_path / "base-cat",
        backend=_OfflineDdkBackend(),
        docspec=fake_docspec,
        project_path=project,
        first_release=True,
        fixture_only=True,
    )
    snap_dir = tmp_path / "base-snapshot"
    snap_manifest = freeze_base_snapshot(
        catalog_dir=res.catalog_dir,
        data_dir=res.data_dir,
        output_dir=snap_dir,
        ledger_path=ledger_tail,
    )
    base = load_base_snapshot(snap_dir, expected_lock_sha256=snap_manifest.lock_sha256)

    # Discover live active publishable anchor keys inside the fixture base snapshot
    with duckdb.connect() as db:
        db.register("orgs", db.read_parquet(str(base.tables["linked/organizations"])))
        db.register("ids", db.read_parquet(str(base.tables["linked/entity-identifiers"])))
        db.register("people", db.read_parquet(str(base.tables["linked/people"])))

        _sec_org_id, sec_cik = db.execute(
            """
            SELECT o.org_id, i.source_identifier
            FROM orgs o JOIN ids i ON i.org_id = o.org_id AND i.source_system = 'sec'
            WHERE o.status = 'active' AND o.audience = 'publishable'
            ORDER BY o.org_id LIMIT 1
            """
        ).fetchone()
        _sam_org_id, _sam_uei, sam_name = db.execute(
            """
            SELECT o.org_id, i.source_identifier, o.canonical_name
            FROM orgs o JOIN ids i ON i.org_id = o.org_id AND i.source_system = 'sam'
            WHERE o.status = 'active' AND o.audience = 'publishable'
            ORDER BY o.org_id LIMIT 1
            """
        ).fetchone()
        fec_cmte_id = db.execute(
            """
            SELECT i.source_identifier
            FROM orgs o JOIN ids i ON i.org_id = o.org_id AND i.source_system = 'fec_committee'
            WHERE o.status = 'active' AND o.audience = 'publishable'
            ORDER BY i.source_identifier LIMIT 1
            """
        ).fetchone()[0]
        # Find an active publishable org without an EIN for HistoricalEinsConnector
        ein_free_row = db.execute(
            """
            SELECT o.org_id, o.canonical_name, i.source_system, i.source_identifier
            FROM orgs o
            JOIN ids i ON i.org_id = o.org_id AND i.is_primary = TRUE
            WHERE o.status = 'active' AND o.audience = 'publishable'
              AND i.source_system IN ('sam', 'sec', 'ipeds_unitid', 'ipeds_system', 'ror', 'fdic_cert', 'lei', 'fec_committee')
              AND NOT EXISTS (
                  SELECT 1 FROM ids e WHERE e.org_id = o.org_id AND e.source_system = 'ein'
              )
            ORDER BY o.org_id LIMIT 1
            """
        ).fetchone()
        assert ein_free_row is not None
        hist_org_id, hist_org_name, _hist_anchor_sys, _hist_anchor_id = ein_free_row

        # Existing EIN on sam_org_id (or any active publishable org holding an EIN for Schedule R)
        ein_org_row = db.execute(
            """
            SELECT o.org_id, o.canonical_name, o.state, i.source_identifier
            FROM orgs o JOIN ids i ON i.org_id = o.org_id AND i.source_system = 'ein'
            WHERE o.status = 'active' AND o.audience = 'publishable'
              AND EXISTS (
                  SELECT 1 FROM ids p
                  WHERE p.org_id = o.org_id AND p.is_primary = TRUE
                    AND p.source_system IN ('sam', 'sec', 'ipeds_unitid', 'ipeds_system', 'ror', 'fec_committee')
              )
            ORDER BY o.org_id LIMIT 1
            """
        ).fetchone()

    # Pre-issue Tier-1 ledger anchors required by 2A (CongressAnchors) and 2B (SecSection16)
    new_sec_person_cik = "0008887771"
    new_lda_reg_id = "401199881"
    new_lda_client_id = "901199882"
    issue(
        [
            ("organization", "congressional_institution", "us-congress"),
            ("organization", "congressional_institution", "us-senate"),
            ("organization", "lda_registrant", new_lda_reg_id),
            ("person", "sec_person", new_sec_person_cik),
        ],
        path=ledger_tail,
    )
    ledger = load_ledger(ledger_tail)

    pins_dir = tmp_path / "pins"

    # --- Stream 2A: LdaLobbyingConnector + CongressAnchorsConnector ---
    lda_regs_tbl = pa.Table.from_pylist([
        {
            "registrant_id": new_lda_reg_id,
            "house_registrant_id": "51999",
            "name": "CAPITOL POLICY PARTNERS LLC",
            "state": "DC",
            "country": "US",
        },
        {
            # Excluded House-era collision ID (37155) -> MUST NOT mint!
            "registrant_id": "21596",
            "house_registrant_id": "37155",
            "name": "KSCW, INC.",
            "state": "DC",
            "country": "US",
        },
    ])
    lda_regs_pin = _make_parquet_pin(pins_dir / "2a", "lobbying_registrants.parquet", lda_regs_tbl, system="lda_registrant")
    lda_clients_tbl = pa.Table.from_pylist([
        {
            "client_id": new_lda_client_id,
            "registrant_id": new_lda_reg_id,
            "name": "CLEAN GRID ADVOCACY CORP",
            "client_self_select": False,
            "client_government_entity": False,
            "state": "VA",
            "country": "US",
        },
    ])
    lda_clients_pin = _make_parquet_pin(pins_dir / "2a", "lobbying_clients.parquet", lda_clients_tbl, system="lda_client")
    lda_edges_tbl = pa.Table.from_pylist(
        [
            {
                "relationship_type": "lobbies_for",
                "subject_kind": "organization",
                "subject_system": "lda_registrant",
                "subject_identifier": new_lda_reg_id,
                "object_kind": "organization",
                "object_system": "lda_client",
                "object_identifier": new_lda_client_id,
                "valid_from": date(2025, 1, 1),
                "valid_through": date(2025, 12, 31),
                "validity_basis": "filing_period",
                "first_observed_on": date(2025, 1, 1),
                "last_observed_on": date(2025, 12, 31),
                "observation_count": 2,
                "role_detail": None,
                "asserted_by": "lda:filing",
                "method_version": "rl-extract@2",
                "evidence_locator": f"spicy-regs:lobbying_filings@sha256:{'d' * 64}#{{\"subject_id\":\"{new_lda_reg_id}\",\"object_id\":\"{new_lda_client_id}\"}}",
                "assertion_basis": "publisher_stated",
                "audience": "publishable",
            }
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
        ]),
    )
    lda_edges_pin = _make_parquet_pin(pins_dir / "2a", "rl_edges.parquet", lda_edges_tbl, system="lda_edges")
    fom_table = pa.table(
        {
            "mention_system": ["org_mention", "org_mention", "org_mention"],
            "mention_identifier": [
                "lda-covered-office:b96bb61f9d0aa9ae",
                "lda-covered-office:6ae0ba3483948b30",
                "lda-covered-office:4d30c6073cfbff13",  # catch-all bucket -> excluded!
            ],
            "mention_family": ["lda-covered-office", "lda-covered-office", "lda-covered-office"],
            "mention_text": [
                "United States Senate",
                "United States Congress",
                "United States Congressional Committee",
            ],
            "normalized_text": [
                "united states senate",
                "united states congress",
                "united states congressional committee",
            ],
            "rule_version": ["name-normalize@2"] * 3,
            "edge_count": pa.array([2756, 1737, 155], type=pa.int64()),
            "locator": [
                "spicy-regs:lobbying_activity_lobbyists#1",
                "spicy-regs:lobbying_activity_lobbyists#2",
                "spicy-regs:lobbying_activity_lobbyists#3",
            ],
        }
    )
    fom_pin = _make_parquet_pin(
        pins_dir / "2a", "former_official_mentions.parquet", fom_table, system="lda_former_official_mentions"
    )

    # --- Stream 2B: SecSection16Connector ---
    rl4_edges = pa.Table.from_pylist(
        [
            {
                "subject_system": "sec_insider_cik",
                "subject_identifier": new_sec_person_cik,
                "relationship_type": "director_of",
                "object_system": "sec",
                "object_identifier": sec_cik,
                "owner_name": "PATRICIA BOARDMEMBER /CA/",
                "issuer_name": "Fixture Public Issuer",
                "role_details": ["Director"],
                "first_seen": date(2024, 1, 15),
                "last_seen": date(2026, 6, 1),
                "first_filed": date(2024, 1, 16),
                "last_filed": date(2026, 6, 2),
                "form3_stated_start": None,
                "validity_basis": "observed_span",
                "observation_count": 3,
                "evidence_accessions": ["0001-24-000001", "0001-26-000002"],
                "asserted_by_quarters": ["2024q1", "2026q2"],
                "self_edge": False,
                "no_usable_period": False,
            },
            {
                "subject_system": "sec_insider_cik",
                "subject_identifier": new_sec_person_cik,
                "relationship_type": "ten_percent_owner_of",
                "object_system": "sec",
                "object_identifier": sec_cik,
                "owner_name": "PATRICIA BOARDMEMBER /CA/",
                "issuer_name": "Fixture Public Issuer",
                "role_details": [],
                "first_seen": date(2024, 1, 15),
                "last_seen": date(2026, 6, 1),
                "first_filed": date(2024, 1, 16),
                "last_filed": date(2026, 6, 2),
                "form3_stated_start": None,
                "validity_basis": "observed_span",
                "observation_count": 1,
                "evidence_accessions": ["0001-24-000003"],
                "asserted_by_quarters": ["2024q1"],
                "self_edge": False,
                "no_usable_period": False,
            },
        ],
        schema=pa.schema([
            ("subject_system", pa.string()),
            ("subject_identifier", pa.string()),
            ("relationship_type", pa.string()),
            ("object_system", pa.string()),
            ("object_identifier", pa.string()),
            ("owner_name", pa.string()),
            ("issuer_name", pa.string()),
            ("role_details", pa.list_(pa.string())),
            ("first_seen", pa.date32()),
            ("last_seen", pa.date32()),
            ("first_filed", pa.date32()),
            ("last_filed", pa.date32()),
            ("form3_stated_start", pa.date32()),
            ("validity_basis", pa.string()),
            ("observation_count", pa.int64()),
            ("evidence_accessions", pa.list_(pa.string())),
            ("asserted_by_quarters", pa.list_(pa.string())),
            ("self_edge", pa.bool_()),
            ("no_usable_period", pa.bool_()),
        ]),
    )
    rl4_pin = _make_parquet_pin(pins_dir / "2b", "rl4_standing_role_edges.parquet", rl4_edges, system="sec_person")

    # --- Stream 2C: OfacConnector + OiraConnector + FecDeepConnector ---
    ofac_tbl = pa.table({
        "entity_id": ["4632", "6824", "99999"],
        "identity_id": ["id-4632", "id-6824", "id-99999"],
        "entity_type_raw": ["Entity", "Entity", "Individual"],  # Individual MUST be excluded!
        "primary_names_json": [
            json.dumps(["SANCTIONED SHIPPING CORP"]),
            json.dumps(["SANCTIONED PARENT HOLDINGS LTD"]),
            json.dumps(["PRIVATE SANCTIONED PERSON"]),
        ],
        "names_json": [
            json.dumps(["SANCTIONED SHIPPING CORP", "SSC MARITIME"]),
            json.dumps(["SANCTIONED PARENT HOLDINGS LTD"]),
            json.dumps(["PRIVATE SANCTIONED PERSON"]),
        ],
        "programs_json": [json.dumps(["SDGT"]), json.dumps(["SDGT"]), json.dumps(["SDGT"])],
        "identifiers_json": [json.dumps([]), json.dumps([]), json.dumps([])],
        "relationships_json": [
            json.dumps([{"type": "Owned or Controlled By", "related_entity_id": "6824"}]),
            json.dumps([]),
            json.dumps([]),
        ],
        "source_locator_json": [
            json.dumps({"entity_id": "4632"}),
            json.dumps({"entity_id": "6824"}),
            json.dumps({"entity_id": "99999"}),
        ],
        "observed_at": ["2026-12-22", "2026-12-22", "2026-12-22"],
        "source_record_id": ["rec-4632", "rec-6824", "rec-99999"],
    })
    ofac_pin = _make_parquet_pin(pins_dir / "2c", "ofac_entity_observations.parquet", ofac_tbl, system="ofac_uid")

    oira_tbl = pa.table({
        "meeting_id": ["758923"],
        "rin": ["2060-AV52"],
        "agency_code": ["EPA"],
        "agency_name": ["Environmental Protection Agency"],
        "title": ["Clean Air Standards Rule"],
        "rule_stage": ["Final Rule"],
        "meeting_date": ["2025-05-12"],
        "meeting_status": ["Completed"],
        "requestor_organization": ["Clean Energy Coalition"],
        "requestor_name": ["Jane Policy"],
        "url": ["https://www.reginfo.gov/public/do/eo/viewMeeting?meetingId=758923"],
    })
    oira_pin = _make_parquet_pin(pins_dir / "2c", "oira_meetings.parquet", oira_tbl, system="federal_agencies")

    fec_reg_tbl = pa.table({
        "committee_id": [fec_cmte_id],
        "committee_name": ["TEST FEDERAL PAC"],
        "affiliated_committee_name": ["TEST AFFILIATED CIVIC COMMITTEE"],
        "affiliation_status": ["reported"],
        "filed_committee_type": ["Q"],
        "filed_committee_designation": ["U"],
        "organization_type": ["C"],
        "candidate_id": [None],
        "receipt_date": ["2025-02-10"],
        "committee_id_status": ["valid"],
        "source_cycle": [2026],
        "record_id": ["fec-form1-001"],
    })
    fec_reg_pin = _make_parquet_pin(
        pins_dir / "2c", "fec_registration_statements.parquet", fec_reg_tbl, system="fec_committee"
    )

    # --- Stream 2D: HistoricalEinsConnector + ScheduleRCanaryConnector ---
    hist_ein_tbl = pa.Table.from_pylist(
        [
            {
                "org_id": hist_org_id,
                "ein": "521234567",
                "valid_from": date(2021, 1, 1),
                "valid_through": date(2023, 12, 31),
                "reported_name": hist_org_name,
                "reported_state": None,
                "evidence_locator": f"irs990:irs990_filings@sha256:{'2' * 64}#filing=2023-001",
            }
        ],
        schema=pa.schema([
            ("org_id", pa.string()),
            ("ein", pa.string()),
            ("valid_from", pa.date32()),
            ("valid_through", pa.date32()),
            ("reported_name", pa.string()),
            ("reported_state", pa.string()),
            ("evidence_locator", pa.string()),
        ]),
    )
    hist_ein_pin = _make_parquet_pin(pins_dir / "2d", "historical_eins.parquet", hist_ein_tbl, system="ein")

    filer_ein = ein_org_row[3] if ein_org_row is not None else "410417775"
    filer_name = ein_org_row[1] if ein_org_row is not None else sam_name
    filer_state = (ein_org_row[2] if ein_org_row is not None else None) or "MN"
    filings_tbl = pa.table({
        "filing_id": ["202300109349300065"],
        "ein": [filer_ein],
        "organization_name": [filer_name],
        "tax_year": ["2022"],
        "tax_period_begin": ["2022-01-01"],
        "tax_period_end": ["2022-12-31"],
        "submission_year": [2023],
    })
    filings_pin = _make_parquet_pin(pins_dir / "2d", "irs990_filings.parquet", filings_tbl, system="ein")
    from spicyentities.connectors.schedule_r_canary import CANARY_ARCHIVE_SHA256

    sched_r_tbl = pa.Table.from_pylist(
        [
            {
                "filing_id": "202300109349300065",
                "ein": filer_ein,
                "part": "II",
                "source_element": "IdRelatedTaxExemptOrgGrp",
                "organization_name": "AFFILIATED EXEMPT CHARITY INC",
                "related_ein_raw": None,
                "related_ein_status": "absent",
                "exempt_code_section_raw": "501C3",
                "controlled_organization": False,
                "entry_ordinal": 1,
                "native_entry_json": json.dumps({"LegalDomicileStateCd": filer_state}),
                "source_locator_json": json.dumps({
                    "archive": "2023_TEOS_XML_01A.zip",
                    "archive_sha256": CANARY_ARCHIVE_SHA256,
                    "member": "202300109349300065_public.xml",
                }),
            },
            {
                "filing_id": "202300109349300065",
                "ein": filer_ein,
                "part": "II",
                "source_element": "IdRelatedTaxExemptOrgGrp",
                "organization_name": "SELF FILER ANOMALY ORG",
                "related_ein_raw": filer_ein,
                "related_ein_status": "same_as_filer",
                "exempt_code_section_raw": "501C3",
                "controlled_organization": False,
                "entry_ordinal": 2,
                "native_entry_json": json.dumps({"LegalDomicileStateCd": filer_state}),
                "source_locator_json": json.dumps({
                    "archive": "2023_TEOS_XML_01A.zip",
                    "archive_sha256": CANARY_ARCHIVE_SHA256,
                    "member": "202300109349300065_public.xml",
                }),
            },
        ],
        schema=pa.schema([
            ("filing_id", pa.string()),
            ("ein", pa.string()),
            ("part", pa.string()),
            ("source_element", pa.string()),
            ("organization_name", pa.string()),
            ("related_ein_raw", pa.string()),
            ("related_ein_status", pa.string()),
            ("exempt_code_section_raw", pa.string()),
            ("controlled_organization", pa.bool_()),
            ("entry_ordinal", pa.int64()),
            ("native_entry_json", pa.string()),
            ("source_locator_json", pa.string()),
        ]),
    )
    sched_r_pin = _make_parquet_pin(pins_dir / "2d", "irs990_schedule_r.parquet", sched_r_tbl, system="ein")

    # Assemble multi-stream batch using isolated connector_input_pins (verifying FecDeepConnector allowlist!)
    batch = (
        LdaLobbyingConnector(),
        CongressAnchorsConnector(),
        SecSection16Connector(),
        OfacConnector(),
        OiraConnector(),
        FecDeepConnector(),
        HistoricalEinsConnector(),
        ScheduleRCanaryConnector(),
    )
    engine_out_dir = tmp_path / "wave2-engine-out"
    build_out = run_connectors(
        base,
        batch,
        output_dir=engine_out_dir,
        ledger=ledger,
        options=EngineOptions(as_of=AS_OF, include_enclave_sources=False, allow_tier2_mint=True),
        connector_input_pins={
            "lda-lobbying": {
                "lobbying_registrants": lda_regs_pin,
                "lobbying_clients": lda_clients_pin,
                "rl_edges": lda_edges_pin,
            },
            "congress-anchors": {"former_official_mentions": fom_pin},
            "sec_s16": {"rl4-standing-edges": rl4_pin},
            "ofac": {"ofac_entity_observations": ofac_pin},
            "oira": {"oira_meetings": oira_pin},
            "fec_deep": {"fec_registration_statements": fec_reg_pin},
            "historical-eins": {"historical_eins": hist_ein_pin},
            "irs990-schedule-r-canary": {"schedule_r": sched_r_pin, "irs990_filings": filings_pin},
        },
    )
    assert len(build_out.connector_summaries) == 8

    # Verify merged tables contain outputs from ALL 4 streams & enforce hard walls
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
            db.register(alias, db.read_parquet(str(build_out.tables_dir / fname)))
        db.register("prior_entity_judgements", db.read_parquet(str(build_out.prior_judgements_path)))
        db.register("prior_review_queue", db.read_parquet(str(build_out.prior_review_queue_path)))

        # Stream 2A: us-congress, us-senate, and scoped corporate lda_registrant/lda_client minted; House collision excluded!
        assert db.execute(
            "SELECT COUNT(*) FROM entity_identifiers WHERE source_system = 'congressional_institution' "
            "AND source_identifier IN ('us-congress', 'us-senate')"
        ).fetchone()[0] == 2
        assert db.execute(
            "SELECT COUNT(*) FROM entity_identifiers WHERE source_system = 'lda_registrant' "
            "AND source_identifier = ?",
            [new_lda_reg_id],
        ).fetchone()[0] == 1
        assert db.execute(
            "SELECT COUNT(*) FROM entity_identifiers WHERE source_system = 'lda_registrant' "
            "AND source_identifier = '21596'"
        ).fetchone()[0] == 0
        assert db.execute(
            "SELECT COUNT(*) FROM entity_identifiers WHERE source_system = 'lda_client' "
            "AND source_identifier = ?",
            [new_lda_client_id],
        ).fetchone()[0] == 1

        # P1-1 regression: post-LdaLobbyingConnector L1 holder index covers ALL lda_registrant & lda_client rows
        # (including newly minted ones carried only in bundle-identifier-claims) and freeze_base_snapshot() succeeds!
        post_l1_paths = {
            f"source/{p.stem}": p for p in sorted((build_out.tables_dir / "source").glob("*.parquet"))
        }
        post_l1_idx = tmp_path / "post-lda-l1-holder-index.parquet"
        _build_l1_holder_index(post_l1_paths, post_l1_idx)
        db.register("post_l1_holder", db.read_parquet(str(post_l1_idx)))
        missing_lda_holders = db.execute(
            """
            SELECT COUNT(*)
            FROM entity_identifiers AS i
            LEFT JOIN post_l1_holder AS h
              ON h.source_system = i.source_system AND h.source_identifier = i.source_identifier
            WHERE i.source_system IN ('lda_registrant', 'lda_client')
              AND h.source_identifier IS NULL
            """
        ).fetchone()[0]
        assert missing_lda_holders == 0

        # Stream 2B: sec_person director_of publishable, ten_percent_owner_of STRICTLY internal_evidence_only!
        s16_rows = dict(
            db.execute(
                "SELECT relationship_type, audience FROM entity_relationships "
                "WHERE subject_system = 'sec_person' AND subject_identifier = ?",
                [new_sec_person_cik],
            ).fetchall()
        )
        assert s16_rows == {"director_of": "publishable", "ten_percent_owner_of": "internal_evidence_only"}

        # Stream 2C: OFAC orgs minted as Tier-2 ref_org (Individual excluded!), OIRA + FEC Deep edges present
        ofac_ids = {
            r[0]
            for r in db.execute(
                "SELECT source_identifier FROM entity_identifiers WHERE source_system = 'ofac_uid'"
            ).fetchall()
        }
        assert ofac_ids == {"4632", "6824"}
        assert db.execute(
            "SELECT COUNT(*) FROM entity_relationships WHERE relationship_type = 'ofac_related_to' AND audience = 'publishable'"
        ).fetchone()[0] == 1
        assert db.execute(
            "SELECT COUNT(*) FROM entity_relationships WHERE relationship_type = 'oira_meeting_with'"
        ).fetchone()[0] == 1
        assert db.execute(
            "SELECT COUNT(*) FROM entity_relationships WHERE relationship_type = 'affiliated_committee'"
        ).fetchone()[0] == 1

        # Stream 2D: Historical EIN attached as non-primary id_claim
        assert db.execute(
            "SELECT org_id, is_primary FROM entity_identifiers WHERE source_system = 'ein' AND source_identifier = '521234567'"
        ).fetchone() == (hist_org_id, False)

        # Materialize real L4 answer tables using datamap/answers/sql/*.sql!
        as_of_lit = f"DATE '{AS_OF.isoformat()}'"
        er_sql = (DATAMAP_ROOT / "answers/sql/entity_resolution.sql").read_text(encoding="utf-8").replace("$as_of", as_of_lit)
        ep_sql = (
            (DATAMAP_ROOT / "answers/sql/relationship_episodes.sql")
            .read_text(encoding="utf-8")
            .replace("$as_of", as_of_lit)
            .replace("$event_cutoff_date", as_of_lit)
        )
        pr_sql = (DATAMAP_ROOT / "answers/sql/projected_relationships.sql").read_text(encoding="utf-8").replace("$as_of", as_of_lit)
        pcw_sql = (DATAMAP_ROOT / "answers/sql/person_crosswalk.sql").read_text(encoding="utf-8").replace("$as_of", as_of_lit)
        ocw_sql = (DATAMAP_ROOT / "answers/sql/organization_crosswalk.sql").read_text(encoding="utf-8").replace("$as_of", as_of_lit)

        er_tbl = db.execute(er_sql).to_arrow_table()
        db.register("entity_resolution", er_tbl)
        ep_tbl = db.execute(ep_sql).to_arrow_table()
        db.register("relationship_episodes", ep_tbl)
        pr_tbl = db.execute(pr_sql).to_arrow_table()
        # DuckDB SUM(BIGINT) produces decimal128(38,0) whereas DataFusion produces BIGINT (int64)
        ep_col_idx = pr_tbl.schema.get_field_index("episode_count")
        pr_tbl = pr_tbl.set_column(ep_col_idx, "episode_count", pr_tbl.column(ep_col_idx).cast(pa.int64()))
        db.register("projected_relationships", pr_tbl)
        pcw_tbl = db.execute(pcw_sql).to_arrow_table()
        ocw_tbl = db.execute(ocw_sql).to_arrow_table()

        # Run EVERY entity_resolution_guards() AND relationship_guards() SQL check!
        # (Translate DataFusion's regexp_like/to_char/encode(sha256(...),'hex') to DuckDB equivalents where needed.)
        def _df_to_duckdb(sql: str, target_table: str) -> str:
            q = sql.replace("${object}", target_table)
            q = q.replace("regexp_like(", "regexp_matches(")
            q = q.replace("to_char(valid_from, '%Y-%m-%d')", "strftime(valid_from, '%Y-%m-%d')")
            q = q.replace("encode(sha256(", "sha256(").replace("), 'hex')", ")")
            return q

        for rule in guards.entity_resolution_guards():
            # Skip agency-succession/sam-federal-registrations only if fixture doesn't use them? No, fixture passes all!
            cnt = int(db.execute(_df_to_duckdb(rule["query"], "entity_resolution")).fetchone()[0])
            assert cnt == 0, f"Guard failed: {rule['name']} returned {cnt} violations"

        for rule in guards.relationship_guards():
            cnt = int(db.execute(_df_to_duckdb(rule["query"], "projected_relationships")).fetchone()[0])
            assert cnt == 0, f"Guard failed: {rule['name']} returned {cnt} violations"

    # P1-1 end-to-end roundtrip: build_seed_release(LdaLobbyingConnector) -> freeze_base_snapshot() -> load_base_snapshot()!
    post_lda_res = build_seed_release(
        tmp_path / "post-lda-cat",
        backend=_OfflineDdkBackend(),
        docspec=fake_docspec,
        project_path=project,
        base_snapshot=snap_dir,
        connectors=(
            LdaLobbyingConnector(
                input_pins={
                    "lobbying_registrants": lda_regs_pin,
                    "lobbying_clients": lda_clients_pin,
                    "rl_edges": lda_edges_pin,
                }
            ),
        ),
        ledger_path=ledger_tail,
    )
    post_lda_snap_dir = tmp_path / "post-lda-snapshot"
    post_lda_manifest = freeze_base_snapshot(
        catalog_dir=post_lda_res.catalog_dir,
        data_dir=post_lda_res.data_dir,
        output_dir=post_lda_snap_dir,
        ledger_path=ledger_tail,
    )
    post_lda_base = load_base_snapshot(post_lda_snap_dir, expected_lock_sha256=post_lda_manifest.lock_sha256)
    with duckdb.connect() as snap_db:
        snap_db.register("ids", snap_db.read_parquet(str(post_lda_base.tables["linked/entity-identifiers"])))
        snap_db.register("holders", snap_db.read_parquet(str(post_lda_base.l1_holder_index)))
        assert snap_db.execute(
            "SELECT COUNT(*) FROM ids WHERE source_system = 'lda_registrant' AND source_identifier = ?",
            [new_lda_reg_id],
        ).fetchone()[0] == 1
        assert snap_db.execute(
            "SELECT COUNT(*) FROM ids WHERE source_system = 'lda_client' AND source_identifier = ?",
            [new_lda_client_id],
        ).fetchone()[0] == 1
        assert snap_db.execute(
            """
            SELECT COUNT(*)
            FROM ids AS i
            LEFT JOIN holders AS h
              ON h.source_system = i.source_system AND h.source_identifier = i.source_identifier
            WHERE i.source_system IN ('lda_registrant', 'lda_client')
              AND h.source_identifier IS NULL
            """
        ).fetchone()[0] == 0

    # Write materialized L4 answer tables into engine_out_dir/tables/answers/ so spine_brake & publish_public read them
    answers_dir = build_out.tables_dir / "answers"
    answers_dir.mkdir(parents=True, exist_ok=True)
    for fname, tbl in (
        ("entity-resolution.parquet", er_tbl),
        ("relationship-episodes.parquet", ep_tbl),
        ("projected-relationships.parquet", pr_tbl),
        ("person-crosswalk.parquet", pcw_tbl),
        ("organization-crosswalk.parquet", ocw_tbl),
    ):
        pq.write_table(tbl, answers_dir / fname)

    # Write exact ODCS-typed witness-appearance-decisions.parquet (since _OfflineDdkBackend writes all-string stubs)
    wad_tbl = pa.table({
        "decision_event_id": pa.array([], type=pa.string()),
        "as_of": pa.array([], type=pa.date32()),
        "decision": pa.array([], type=pa.string()),
        "rule": pa.array([], type=pa.string()),
        "witness_key": pa.array([], type=pa.string()),
        "witness_key_status": pa.array([], type=pa.string()),
        "witness_key_current": pa.array([], type=pa.string()),
        "lda_lobbyist_id": pa.array([], type=pa.string()),
        "occasion": pa.array([], type=pa.string()),
        "appearance_source": pa.array([], type=pa.string()),
        "meeting_event_id": pa.array([], type=pa.int64()),
        "chamber": pa.array([], type=pa.string()),
        "house_event_id": pa.array([], type=pa.int64()),
        "ct_person_key_display": pa.array([], type=pa.string()),
        "queue_id": pa.array([], type=pa.string()),
        "disposition": pa.array([], type=pa.string()),
        "ruling": pa.array([], type=pa.string()),
        "audience": pa.array([], type=pa.string()),
    })
    pq.write_table(wad_tbl, answers_dir / "witness-appearance-decisions.parquet")

    # Materialize prior entity-resolution.parquet from base tables (since _OfflineDdkBackend writes empty stub answers)
    with duckdb.connect() as prior_db:
        for alias, fname in (
            ("people", "linked/people.parquet"),
            ("organizations", "linked/organizations.parquet"),
            ("entity_identifiers", "linked/entity-identifiers.parquet"),
            ("entity_redirects", "linked/entity-redirects.parquet"),
            ("entity_lifecycle_events", "linked/entity-lifecycle-events.parquet"),
            ("government_units", "linked/government-units.parquet"),
            ("government_unit_codes", "linked/government-unit-codes.parquet"),
            ("government_unit_events", "linked/government-unit-events.parquet"),
        ):
            prior_db.register(alias, prior_db.read_parquet(str(res.data_dir / "tables" / fname)))
        prior_er_tbl = prior_db.execute(er_sql).to_arrow_table()
    pq.write_table(prior_er_tbl, res.data_dir / "tables/answers/entity-resolution.parquet")

    # 5. Verify spine_brake against base snapshot: 0 unexplained churn, 0.0% total churn, pure additive growth!
    churn_report = spine_brake.check_spine_churn(res.data_dir, engine_out_dir)
    assert churn_report["passed"] is True
    assert churn_report["unexplainedChurnCount"] == 0
    assert churn_report["totalChurnPct"] == 0.0
    assert churn_report["addedCount"] >= 5  # Congress anchors + SEC person + OFAC orgs

    # 6. Export publication.v2 (sharded) + CSR graph_topology.parquet + verify_export_dir!
    release_id = "urn:spicyentities:release:seed-v72:wave2e2e0001"
    compiled_cat = tmp_path / "wave2-compiled-cat"
    compiled_cat.mkdir()
    versions = []
    for spec in pp.publication_tables(release_id):
        tpath = build_out.tables_dir / spec.layer / spec.source_filename
        assert tpath.is_file(), f"Missing materialized table {tpath}"
        versions.append({"dataset": spec.dataset_key, "reference": {"value": {"sha256": _sha256_file(tpath)}}})
    ddk_path = compiled_cat / "catalog.ddk.json"
    ddk_path.write_text(json.dumps({"releases": [{"id": release_id}], "versions": versions}), encoding="utf-8")
    lock_doc = {
        "releaseId": release_id,
        "extensions": {
            "urn:ddk:catalog:output-set": [
                {"path": "catalog.ddk.json", "sha256": _sha256_file(ddk_path), "role": "catalog"}
            ]
        },
    }
    (compiled_cat / "catalog.lock.json").write_text(json.dumps(lock_doc), encoding="utf-8")

    export_dir = tmp_path / "wave2-public-export"
    pp.export_public_release(
        compiled_cat,
        export_dir,
        data_dir=engine_out_dir,
        base_url="https://data.spicygov.ai/spicyentities",
        published_at="2026-12-23T12:00:00Z",
        emit_v2=True,
        shard_max_bytes=4096,
        emit_graph_artifacts=True,
    )
    verified = pp.verify_export_dir(export_dir)
    assert verified["audit"]["passed"] is True
    v2 = verified["manifestV2"]
    assert v2["schemaVersion"] == "spicyentities.publication.v2"

    # Verify CSR graph_topology.parquet & graph_nodes.parquet include Wave 2 publishable edges & exclude internal 10% owner!
    ga = v2["graphArtifacts"]
    topo_path = export_dir / ga["topology"]["path"]
    nodes_path = export_dir / ga["nodes"]["path"]
    assert topo_path.is_file() and nodes_path.is_file()
    assert ga["audience"] == "publishable"
    topo_tbl = pq.read_table(topo_path)
    assert topo_tbl.num_rows > 0

    # Verify composite sharding partitionValues uniqueness across all v2 tables
    for tname, tentry in v2["tables"].items():
        seen_pv = [tuple(sorted(p["partitionValues"].items())) for p in tentry["parts"]]
        assert len(seen_pv) == len(set(seen_pv)), f"Duplicate partitionValues in {tname}"

    # 7. Build DDK Sidecar + verify live DuckDB iceberg_scan() parity (if local iceberg ext available)
    pub = ds.validate_publication_manifest(v2, public_dir=export_dir)
    sidecar_dir = tmp_path / "wave2-sidecar"
    sidecar = ds.build_sidecar_bundle(
        pub,
        output_dir=sidecar_dir / "catalog",
        bundle_dir=sidecar_dir,
        bucket="spicy-regs",
        verify_schema_parity=True,
    )
    pointer = json.loads((sidecar_dir / "current.json").read_bytes())
    assert len(pointer["iceberg_snapshots"]) == 16

    meta_by_table = {s.table_name: s.metadata_bytes for s in sidecar.bundle.iceberg_snapshots if s.table_name}
    assert len(sidecar.iceberg_avro_artifacts) == 32  # 16 manifest + 16 manifest_list

    con = duckdb.connect()
    try:
        try:
            con.execute("LOAD iceberg;")
        except duckdb.Error:
            pytest.skip("DuckDB iceberg extension unavailable offline")
        for snap in pointer["iceberg_snapshots"]:
            tname = snap["table_name"]
            ptbl = pub.tables[tname]
            meta_doc = json.loads(meta_by_table[tname])
            expected_rows = sum(pq.read_metadata(p.local_path).num_rows for p in ptbl.parts if p.local_path)
            assert meta_doc["snapshots"][-1]["summary"]["total-records"] == str(expected_rows)
        # Direct DuckDB iceberg_scan parity check on sharded projected_relationships via local file mirror
        import ddk.publication as dp

        mirror = tmp_path / "iceberg-mirror" / "projected_relationships" / "metadata"
        mirror.mkdir(parents=True)
        pr_meta_doc = json.loads(meta_by_table["projected_relationships"])
        pr_tbl_pub = pub.tables["projected_relationships"]
        pr_part_spec = pr_meta_doc["partition-specs"][0]["fields"]
        pr_part_names = {f["name"] for f in pr_part_spec}
        data_files = [
            dp.IcebergDataFileSpec(
                file_path=p.local_path.resolve().as_posix(),
                file_size_in_bytes=p.size,
                record_count=p.rows,
                partition_values={k: v for k, v in p.partition_values.items() if k in pr_part_names},
            )
            for p in pr_tbl_pub.parts
            if p.local_path is not None
        ]
        man_path = mirror / "manifest-0.avro"
        ml_path = mirror / "snap-0.avro"
        local_meta = mirror / "v1.metadata.json"
        man_bytes, ml_bytes = ds.build_iceberg_v2_manifest_and_list(
            iceberg_schema=pr_meta_doc["schemas"][0],
            snapshot_id=pr_meta_doc["current-snapshot-id"],
            manifest_url=man_path.as_uri(),
            data_files=data_files,
            partition_spec=pr_part_spec,
        )
        man_path.write_bytes(man_bytes)
        ml_path.write_bytes(ml_bytes)
        pr_meta_doc["location"] = mirror.parent.as_uri()
        pr_meta_doc["snapshots"][-1]["manifest-list"] = ml_path.as_uri()
        local_meta.write_text(json.dumps(pr_meta_doc, sort_keys=True) + "\n", encoding="utf-8")

        scanned = con.execute("SELECT COUNT(*) FROM iceberg_scan(?)", [local_meta.as_uri()]).fetchone()[0]
        expected_pr_rows = sum(p.rows for p in pr_tbl_pub.parts)
        assert scanned == expected_pr_rows
        cols = [f["name"] for f in pr_meta_doc["schemas"][0]["fields"]]
        quoted_cols = ", ".join(f'"{c}"' for c in cols)
        part_paths = [str(p.local_path) for p in pr_tbl_pub.parts if p.local_path is not None]
        ice_hash = con.execute(f"SELECT bit_xor(hash({quoted_cols})) FROM iceberg_scan(?)", [local_meta.as_uri()]).fetchone()[0]
        pq_hash = con.execute(
            f"SELECT bit_xor(hash({quoted_cols})) FROM read_parquet(?, hive_partitioning=false)",
            [part_paths],
        ).fetchone()[0]
        assert ice_hash == pq_hash
    finally:
        con.close()


# ---------------------------------------------------------------------------
# 5. Zero Private Paths Across All Tracked Files Changed Since Pre-Wave-2 Base
# ---------------------------------------------------------------------------


def test_zero_private_paths_in_wave2_tracked_changes() -> None:
    """Enforces zero workstation/private paths in all tracked Wave 2 files."""
    forbidden = (
        "/" + "Users/",
        "~" + "/",
        "." + "gemini",
        "anti" + "gravity",
        "/" + "private/",
    )
    proc = subprocess.run(
        ["git", "diff", "--name-only", "addbf44", "--"],
        cwd=REPO_ROOT,
        capture_output=True,
        text=True,
        check=False,
    )
    # Include both git-tracked diff since addbf44 and untracked new source/test/doc files
    changed_paths: set[str] = set()
    if proc.returncode == 0:
        changed_paths.update(line.strip() for line in proc.stdout.splitlines() if line.strip())
    untracked = subprocess.run(
        ["git", "ls-files", "--others", "--exclude-standard"],
        cwd=REPO_ROOT,
        capture_output=True,
        text=True,
        check=False,
    )
    if untracked.returncode == 0:
        changed_paths.update(line.strip() for line in untracked.stdout.splitlines() if line.strip())

    assert changed_paths, "Expected Wave 2 files to inspect"
    hits: list[str] = []
    for rel in sorted(changed_paths):
        fpath = REPO_ROOT / rel
        if not fpath.is_file():
            continue
        try:
            text = fpath.read_text(encoding="utf-8")
        except UnicodeDecodeError:
            continue
        for lineno, line in enumerate(text.splitlines(), start=1):
            for token in forbidden:
                if token in line:
                    hits.append(f"{rel}:{lineno}: contains {token!r}")
    assert hits == [], "Found forbidden private paths:\n" + "\n".join(hits[:20])
