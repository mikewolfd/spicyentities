"""Tests for Wave 2A LdaLobbyingConnector and salvaged filing_evidence invariants."""

from __future__ import annotations

import json
import os
from datetime import date
from decimal import Decimal
from hashlib import sha256
from pathlib import Path
from typing import Any

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from spicyentities import connector_engine, rulings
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
from spicyentities.connectors.lda import (
    CATEGORY_FUTURE_TYPO,
    CATEGORY_HOUSE_COLLISION,
    CATEGORY_SOLO_PERSON,
    EXCLUDED_HOUSE_COLLISION_IDS,
    EXCLUDED_LDA_REGISTRANT_IDS,
    FILING_EVIDENCE_TABLES,
    FUTURE_CLAMP_REASON,
    RULING_FUTURE_TYPO,
    RULING_HOUSE_COLLISION,
    RULING_SOLO_PERSON,
    SELF_FILER_METHOD_VERSION,
    LdaLobbyingConnector,
    check_filing_episode_pins,
    future_typo_cutoff,
    prepare_filing_evidence,
    tier2_client_ref_id,
    trace_filing_observations,
    verify_filing_inputs,
)
from spicyentities.ddk_backend import DdkSeedCatalogBackend
from spicyentities.fixtures import write_fixture_ledger
from spicyentities.guards import LOBBYING_DISALLOWED_MERGE_BASES
from spicyentities.ledger import issue, load_ledger
from spicyentities.names import normalize_name
from spicyentities.relationships import mention_identifier

AS_OF = date(2026, 12, 23)
FILING_SHA = "d" * 64
LOBBYIST_SHA = "b" * 64
AFFILIATED_SHA = "c" * 64
FOREIGN_SHA = "e" * 64


def _write_parquet_pin(
    directory: Path,
    filename: str,
    table: pa.Table,
    *,
    system: str,
) -> ConnectorInputPin:
    directory.mkdir(parents=True, exist_ok=True)
    path = directory / filename
    pq.write_table(table, path)
    digest, _ = stream_file_sha256_and_size(path)
    return ConnectorInputPin(
        system=system,
        provenance="retained",
        path=path,
        sha256=digest,
        observed_at="2026-12-23T00:00:00Z",
        scope=f"Synthetic test pin for {system}.",
        source_url=None,
    )


def _edge_row(
    *,
    relationship_type: str,
    subject_kind: str,
    subject_system: str,
    subject_identifier: str,
    object_kind: str,
    object_system: str,
    object_identifier: str,
    valid_from: date,
    valid_through: date | None,
    first_observed_on: date | None = None,
    last_observed_on: date | None = None,
    observation_count: int = 1,
    role_detail: str | None = None,
    asserted_by: str = "lda:filing",
    method_version: str = "rl-extract@2",
    evidence_locator: str | None = None,
    assertion_basis: str = "publisher_stated",
    audience: str = "internal_evidence_only",
) -> dict[str, Any]:
    if evidence_locator is None:
        table_sha = {
            "lda:filing": ("lobbying_filings", FILING_SHA),
            "lda:filing-lobbyists": ("lobbying_activity_lobbyists", LOBBYIST_SHA),
            "lda:affiliated-organizations": ("lobbying_affiliated_organizations", AFFILIATED_SHA),
            "lda:foreign-entities": ("lobbying_foreign_entities", FOREIGN_SHA),
        }[asserted_by]
        frag = json.dumps(
            {"subject_id": subject_identifier, "object_id": object_identifier},
            separators=(",", ":"),
        )
        evidence_locator = f"spicy-regs:{table_sha[0]}@sha256:{table_sha[1]}#{frag}"
    return {
        "relationship_type": relationship_type,
        "subject_kind": subject_kind,
        "subject_system": subject_system,
        "subject_identifier": subject_identifier,
        "object_kind": object_kind,
        "object_system": object_system,
        "object_identifier": object_identifier,
        "valid_from": valid_from,
        "valid_through": valid_through,
        "validity_basis": "filing_period",
        "first_observed_on": first_observed_on or valid_from,
        "last_observed_on": last_observed_on or valid_from,
        "observation_count": observation_count,
        "role_detail": role_detail,
        "asserted_by": asserted_by,
        "method_version": method_version,
        "evidence_locator": evidence_locator,
        "assertion_basis": assertion_basis,
        "audience": audience,
    }


def _edges_table(rows: list[dict[str, Any]]) -> pa.Table:
    schema = pa.schema([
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
    ])
    return pa.Table.from_pylist(rows, schema=schema) if rows else schema.empty_table()


def _make_base_tables(base_dir: Path) -> dict[str, Path]:
    base_dir.mkdir(parents=True, exist_ok=True)
    orgs = pa.Table.from_pylist(
        [
            {
                "org_id": "org:1111111111111111",
                "canonical_name": "EXISTING SPINE CORP",
                "org_kind": "sam_registrant",
                "status": "active",
                "audience": "publishable",
            },
            {
                "org_id": "org:2222222222222222",
                "canonical_name": "SEC CORROBORATED CLIENT INC",
                "org_kind": "sec_registrant",
                "status": "active",
                "audience": "publishable",
            },
            {
                "org_id": "org:3333333333333333",
                "canonical_name": "ALREADY OWNED REGISTRANT LLC",
                "org_kind": "sam_registrant",
                "status": "active",
                "audience": "publishable",
            },
            {
                "org_id": "org:4444444444444444",
                "canonical_name": "SELF CLIENT BRIDGE CO",
                "org_kind": "sam_registrant",
                "status": "active",
                "audience": "publishable",
            },
        ],
        schema=pa.schema([
            ("org_id", pa.string()),
            ("canonical_name", pa.string()),
            ("org_kind", pa.string()),
            ("status", pa.string()),
            ("audience", pa.string()),
        ]),
    )
    people = pa.Table.from_pylist(
        [
            {
                "person_id": "person:aaaaaaaaaaaaaaaa",
                "canonical_name": "Mark Schauer",
                "status": "active",
                "audience": "publishable",
            },
            {
                "person_id": "person:bbbbbbbbbbbbbbbb",
                "canonical_name": "Alice Lobbyist",
                "status": "active",
                "audience": "publishable",
            },
            {
                "person_id": "person:cccccccccccccccc",
                "canonical_name": "Bob Lobbyist",
                "status": "active",
                "audience": "publishable",
            },
        ],
        schema=pa.schema([
            ("person_id", pa.string()),
            ("canonical_name", pa.string()),
            ("status", pa.string()),
            ("audience", pa.string()),
        ]),
    )
    ids = pa.Table.from_pylist(
        [
            {
                "entity_kind": "organization",
                "source_system": "sam",
                "source_identifier": "YLQMY5SGNE55",
                "person_id": None,
                "org_id": "org:1111111111111111",
                "is_primary": True,
                "valid_from": None,
                "valid_through": None,
                "audience": "publishable",
            },
            {
                "entity_kind": "organization",
                "source_system": "sec",
                "source_identifier": "0000320193",
                "person_id": None,
                "org_id": "org:2222222222222222",
                "is_primary": True,
                "valid_from": None,
                "valid_through": None,
                "audience": "publishable",
            },
            {
                "entity_kind": "organization",
                "source_system": "sam",
                "source_identifier": "K34YCGSE9JS3",
                "person_id": None,
                "org_id": "org:3333333333333333",
                "is_primary": True,
                "valid_from": None,
                "valid_through": None,
                "audience": "publishable",
            },
            {
                "entity_kind": "organization",
                "source_system": "lda_registrant",
                "source_identifier": "700003",
                "person_id": None,
                "org_id": "org:3333333333333333",
                "is_primary": False,
                "valid_from": None,
                "valid_through": None,
                "audience": "publishable",
            },
            {
                "entity_kind": "organization",
                "source_system": "sam",
                "source_identifier": "PPXHLQSBV353",
                "person_id": None,
                "org_id": "org:4444444444444444",
                "is_primary": True,
                "valid_from": None,
                "valid_through": None,
                "audience": "publishable",
            },
            {
                "entity_kind": "organization",
                "source_system": "lda_client",
                "source_identifier": "900044",
                "person_id": None,
                "org_id": "org:4444444444444444",
                "is_primary": False,
                "valid_from": None,
                "valid_through": None,
                "audience": "publishable",
            },
            {
                "entity_kind": "person",
                "source_system": "lda_lobbyist",
                "source_identifier": "5001",
                "person_id": "person:aaaaaaaaaaaaaaaa",
                "org_id": None,
                "is_primary": True,
                "valid_from": None,
                "valid_through": None,
                "audience": "publishable",
            },
            {
                "entity_kind": "person",
                "source_system": "lda_lobbyist",
                "source_identifier": "5002",
                "person_id": "person:bbbbbbbbbbbbbbbb",
                "org_id": None,
                "is_primary": True,
                "valid_from": None,
                "valid_through": None,
                "audience": "publishable",
            },
            {
                "entity_kind": "person",
                "source_system": "lda_lobbyist",
                "source_identifier": "5003",
                "person_id": "person:cccccccccccccccc",
                "org_id": None,
                "is_primary": True,
                "valid_from": None,
                "valid_through": None,
                "audience": "publishable",
            },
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
    )
    labels = pa.Table.from_pylist(
        [
            {
                "entity_id": "person:aaaaaaaaaaaaaaaa",
                "entity_kind": "person",
                "label_kind": "canonical",
                "label": "Schauer, Mark",
            },
            {
                "entity_id": "person:bbbbbbbbbbbbbbbb",
                "entity_kind": "person",
                "label_kind": "canonical",
                "label": "Alice Lobbyist",
            },
            {
                "entity_id": "person:cccccccccccccccc",
                "entity_kind": "person",
                "label_kind": "canonical",
                "label": "Bob Lobbyist",
            },
        ],
        schema=pa.schema([
            ("entity_id", pa.string()),
            ("entity_kind", pa.string()),
            ("label_kind", pa.string()),
            ("label", pa.string()),
        ]),
    )
    judgements = pa.Table.from_pylist(
        [
            {
                "judgement_id": "jdg-0000000000000001",
                "entity_kind": "organization",
                "left_source_system": "lda_client",
                "left_source_identifier": "900099",
                "right_source_system": "lda_registrant",
                "right_source_identifier": "700001",
                "judgement": "negative",
                "retracted_at": None,
            },
        ],
        schema=pa.schema([
            ("judgement_id", pa.string()),
            ("entity_kind", pa.string()),
            ("left_source_system", pa.string()),
            ("left_source_identifier", pa.string()),
            ("right_source_system", pa.string()),
            ("right_source_identifier", pa.string()),
            ("judgement", pa.string()),
            ("retracted_at", pa.timestamp("us", tz="UTC")),
        ]),
    )
    redirects = pa.schema([
        ("superseded_id", pa.string()),
        ("current_id", pa.string()),
    ]).empty_table()

    paths = {
        "linked/organizations": base_dir / "organizations.parquet",
        "linked/people": base_dir / "people.parquet",
        "linked/entity-identifiers": base_dir / "entity-identifiers.parquet",
        "linked/entity-labels": base_dir / "entity-labels.parquet",
        "linked/entity-judgements": base_dir / "entity-judgements.parquet",
        "linked/entity-redirects": base_dir / "entity-redirects.parquet",
    }
    pq.write_table(orgs, paths["linked/organizations"])
    pq.write_table(people, paths["linked/people"])
    pq.write_table(ids, paths["linked/entity-identifiers"])
    pq.write_table(labels, paths["linked/entity-labels"])
    pq.write_table(judgements, paths["linked/entity-judgements"])
    pq.write_table(redirects, paths["linked/entity-redirects"])
    return paths


def test_lda_connector_registration_and_fragment_manifest() -> None:
    connector = LdaLobbyingConnector()
    assert isinstance(connector, ConnectorSpec)
    assert connector.export_tier == "public_clean"
    assert connector.mint_tier == "hybrid"
    assert validate_connector_registration(connector) == []

    fragment_path = (
        Path(__file__).resolve().parents[1]
        / "src/spicyentities/connectors/fragments/stream_2a.json"
    )
    doc = json.loads(fragment_path.read_text(encoding="utf-8"))
    assert doc["stream"] == "2A"
    assert set(doc["guards_py"]["constants"]["EXCLUDED_HOUSE_COLLISION_IDS"]) == EXCLUDED_HOUSE_COLLISION_IDS
    assert set(doc["guards_py"]["constants"]["EXCLUDED_LDA_REGISTRANT_IDS"]) == EXCLUDED_LDA_REGISTRANT_IDS
    assert "e3-s4-future-typo-clamped" in doc["rulings_py"]["RULINGS_additions"]
    assert "lda-registrant-solo-person-held" in doc["rulings_py"]["RULINGS_additions"]
    assert "lda-registrant-house-collision-held" in doc["rulings_py"]["RULINGS_additions"]
    assert "congressional_institution" in doc["guards_py"]["SYSTEM_DEFINITIONS_additions"]
    # P2-3: RefSpec definitions.py and test_definitions.py additions declared for 2-INT
    assert doc["refspec"]["definitions_py_additions"]["EXPECTED_DEFINITION_NAMES_add"] == [
        "congressional-institution-id"
    ]
    assert "congressional-institution-id" in (
        doc["refspec"]["definitions_py_additions"]["test_definitions_py_notes"]["once_per_entity_safe_add"]
    )


def test_lda_house_collisions_solo_persons_and_corporate_admission(tmp_path: Path) -> None:
    base_tables = _make_base_tables(tmp_path / "base")

    # Include ALL 8 hard-coded colliding registrants + 2 dynamic colliding registrants (house 99999)
    # + solo lobbyists (token match, LAST/FIRST, honorific, insufficient evidence)
    # + admitted corporate registrants (suffix, >=2 lobbyists, law partnership, existing spine, external attach, self-client bridge).
    registrants = pa.Table.from_pylist([
        # All 4 hard-coded House collision IDs (8 registrants)
        {"registrant_id": "21596", "house_registrant_id": "37155", "name": "KSCW, INC.", "state": "DC", "country": "US"},
        {"registrant_id": "289911", "house_registrant_id": "37155", "name": "ADVANCED NAVIGATION & POSITIONING CORP", "state": "DC", "country": "US"},
        {"registrant_id": "320452", "house_registrant_id": "39431", "name": "CATHERINE R.NOLAN LLC", "state": "MD", "country": "US"},
        {"registrant_id": "84217", "house_registrant_id": "39431", "name": "CARD & ASSOCIATES, LLC", "state": "DC", "country": "US"},
        {"registrant_id": "324332", "house_registrant_id": "39636", "name": "UNIVERSITY OF MASSACHUSETTS", "state": "MA", "country": "US"},
        {"registrant_id": "39440", "house_registrant_id": "39636", "name": "UNIVERSITY OF MASSACHUSETTS AMHERST", "state": "MA", "country": "US"},
        {"registrant_id": "400305429", "house_registrant_id": "40030", "name": "MANZANO STRATEGIES LLC BUSINESS DEVELOPMENT UNIT", "state": "NM", "country": "US"},
        {"registrant_id": "400306433", "house_registrant_id": "40030", "name": "BRUCE W. DONISTHORPE", "state": "NM", "country": "US"},
        # Dynamic SQL collision guard (future colliding House ID 99999)
        {"registrant_id": "800001", "house_registrant_id": "99999", "name": "DYNAMIC COLLIDE ONE LLC", "state": "DC", "country": "US"},
        {"registrant_id": "800002", "house_registrant_id": "99999", "name": "DYNAMIC COLLIDE TWO INC.", "state": "VA", "country": "US"},
        # Solo-lobbyist individuals (must NEVER be minted as org:)
        {"registrant_id": "710001", "house_registrant_id": None, "name": "MARK SCHAUER", "state": "MI", "country": "US"},
        {"registrant_id": "710002", "house_registrant_id": None, "name": "SULLIVAN, MICHAEL J.", "state": "MN", "country": "US"},
        {"registrant_id": "710003", "house_registrant_id": None, "name": "MR. PETER CHANDLER", "state": "DC", "country": "US"},
        {"registrant_id": "710004", "house_registrant_id": None, "name": "ALFRED CORTESE", "state": "VA", "country": "US"},
        # Admitted corporate registrants
        {"registrant_id": "700001", "house_registrant_id": "51001", "name": "ACME STRATEGIES LLC", "state": "DC", "country": "US"},
        {"registrant_id": "700002", "house_registrant_id": "51002", "name": "MANATT, PHELPS, AND PHILLIPS", "state": "DC", "country": "US"},
        {"registrant_id": "700003", "house_registrant_id": "51003", "name": "ALREADY OWNED REGISTRANT LLC", "state": "NY", "country": "US"},
        {"registrant_id": "700004", "house_registrant_id": "51004", "name": "EXISTING SPINE LOBBYING ARM LLC", "state": "VA", "country": "US"},
        {"registrant_id": "700005", "house_registrant_id": None, "name": "SELF CLIENT BRIDGE", "state": "CA", "country": "US"},
        {"registrant_id": "700006", "house_registrant_id": "51006", "name": "PATHWARD, N.A.", "state": "SD", "country": "US"},
    ])

    clients = pa.Table.from_pylist([
        # Self-filer on admitted corporate registrant 700001 -> E2 lda-self-filer@1
        {"client_id": "900001", "registrant_id": "700001", "name": "Acme Strategies, LLC", "client_self_select": True, "client_government_entity": False, "state": "DC", "country": "US"},
        # Self-filer blocked by prior negative judgement in base -> NOT proposed
        {"client_id": "900099", "registrant_id": "700001", "name": "ACME STRATEGIES LLC", "client_self_select": True, "client_government_entity": False, "state": "DC", "country": "US"},
        # Self-filer with differing name -> NOT merged, NOT Tier-2
        {"client_id": "900002", "registrant_id": "700001", "name": "ACME PARENT HOLDINGS INC", "client_self_select": True, "client_government_entity": False, "state": "DC", "country": "US"},
        # Self-filer on excluded colliding registrant 21596 -> NOT admitted!
        {"client_id": "900003", "registrant_id": "21596", "name": "KSCW, INC.", "client_self_select": True, "client_government_entity": False, "state": "DC", "country": "US"},
        # External-corroborated client -> attaches via id_claim to sec:0000320193
        {"client_id": "900010", "registrant_id": "700001", "name": "SEC CORROBORATED CLIENT INC", "client_self_select": False, "client_government_entity": False, "state": "CA", "country": "US"},
        # Two distinct uncorroborated clients with IDENTICAL name across two registrants -> TWO distinct Tier-2 ref_org IDs (0 cross-client merges!)
        {"client_id": "900020", "registrant_id": "700001", "name": "SHARED NAME WIDGET CORP", "client_self_select": False, "client_government_entity": False, "state": "TX", "country": "US"},
        {"client_id": "900021", "registrant_id": "700002", "name": "SHARED NAME WIDGET CORP", "client_self_select": False, "client_government_entity": False, "state": "TX", "country": "US"},
        # Individual client -> NOT minted as Tier-2 ref_org
        {"client_id": "900030", "registrant_id": "700001", "name": "DOE, JANE M.", "client_self_select": False, "client_government_entity": False, "state": "VA", "country": "US"},
        # Client already owned in base + self-select for registrant 700005 -> bridges 700005 to existing spine org
        {"client_id": "900044", "registrant_id": "700005", "name": "SELF CLIENT BRIDGE", "client_self_select": True, "client_government_entity": False, "state": "CA", "country": "US"},
    ])

    aff_mention = mention_identifier("lda-affiliated-org", normalize_name("AFFILIATED POLICY ALLIANCE"))
    edges = _edges_table([
        # Mark Schauer is own lobbyist of 710001 -> triggers lp_person_registrants token-set match
        _edge_row(
            relationship_type="lobbyist_at",
            subject_kind="person",
            subject_system="lda_lobbyist",
            subject_identifier="5001",
            object_kind="organization",
            object_system="lda_registrant",
            object_identifier="710001",
            valid_from=date(2020, 1, 1),
            valid_through=date(2022, 12, 31),
            asserted_by="lda:filing-lobbyists",
        ),
        # Two distinct lobbyists at law partnership 700002 (admits via >=2 lobbyists!)
        _edge_row(
            relationship_type="lobbyist_at",
            subject_kind="person",
            subject_system="lda_lobbyist",
            subject_identifier="5002",
            object_kind="organization",
            object_system="lda_registrant",
            object_identifier="700002",
            valid_from=date(2020, 1, 1),
            valid_through=date(2024, 12, 31),
            asserted_by="lda:filing-lobbyists",
        ),
        _edge_row(
            relationship_type="lobbyist_at",
            subject_kind="person",
            subject_system="lda_lobbyist",
            subject_identifier="5003",
            object_kind="organization",
            object_system="lda_registrant",
            object_identifier="700002",
            valid_from=date(2021, 1, 1),
            valid_through=date(2024, 12, 31),
            asserted_by="lda:filing-lobbyists",
        ),
        # lobbies_for edges
        _edge_row(
            relationship_type="lobbies_for",
            subject_kind="organization",
            subject_system="lda_registrant",
            subject_identifier="700001",
            object_kind="organization",
            object_system="lda_client",
            object_identifier="900001",
            valid_from=date(2020, 1, 1),
            valid_through=date(2025, 12, 31),
            role_detail="in_house",
        ),
        _edge_row(
            relationship_type="lobbies_for",
            subject_kind="organization",
            subject_system="lda_registrant",
            subject_identifier="700001",
            object_kind="organization",
            object_system="lda_client",
            object_identifier="900020",
            valid_from=date(2021, 1, 1),
            valid_through=date(2024, 12, 31),
        ),
        _edge_row(
            relationship_type="lobbies_for",
            subject_kind="organization",
            subject_system="lda_registrant",
            subject_identifier="700002",
            object_kind="organization",
            object_system="lda_client",
            object_identifier="900021",
            valid_from=date(2022, 1, 1),
            valid_through=date(2025, 12, 31),
        ),
        _edge_row(
            relationship_type="lobbies_for",
            subject_kind="organization",
            subject_system="lda_registrant",
            subject_identifier="700001",
            object_kind="organization",
            object_system="lda_client",
            object_identifier="900030",
            valid_from=date(2022, 1, 1),
            valid_through=date(2023, 12, 31),
        ),
        _edge_row(
            relationship_type="lobbies_for",
            subject_kind="organization",
            subject_system="lda_registrant",
            subject_identifier="21596",
            object_kind="organization",
            object_system="lda_client",
            object_identifier="900003",
            valid_from=date(2015, 1, 1),
            valid_through=date(2018, 12, 31),
        ),
        # Affiliated organization mention edge
        _edge_row(
            relationship_type="affiliated_organization",
            subject_kind="organization",
            subject_system="lda_client",
            subject_identifier="900020",
            object_kind="organization",
            object_system="org_mention",
            object_identifier=aff_mention,
            valid_from=date(2022, 1, 1),
            valid_through=date(2022, 3, 31),
            asserted_by="lda:affiliated-organizations",
            assertion_basis="publisher_stated_name_endpoint",
        ),
    ])

    mentions = pa.Table.from_pylist([
        {
            "mention_system": "org_mention",
            "mention_identifier": aff_mention,
            "mention_text": "AFFILIATED POLICY ALLIANCE",
        },
    ])

    # External corroborations: valid UEI & SEC CIK links PLUS forbidden Kill #5 standalone bases!
    ext_rows = [
        {
            "source_system": "lda_registrant",
            "source_identifier": "700004",
            "target_anchor_system": "sam",
            "target_anchor_identifier": "YLQMY5SGNE55",
            "corroboration_basis": "uei_registry",
            "evidence_grade": "E3",
            "method_version": "lda-external-corrob@v1",
            "evidence_locator": f"spicy-regs:lobbying_registrants@sha256:{FILING_SHA}#ext-700004",
        },
        {
            "source_system": "lda_client",
            "source_identifier": "900010",
            "target_anchor_system": "sec",
            "target_anchor_identifier": "0000320193",
            "corroboration_basis": "sec_cik_edgar",
            "evidence_grade": "E3",
            "method_version": "lda-external-corrob@v1",
            "evidence_locator": f"spicy-regs:lobbying_clients@sha256:{FILING_SHA}#ext-900010",
        },
    ]
    # Every disallowed Kill #5 merge basis MUST be ignored / refused!
    for idx, bad_basis in enumerate(LOBBYING_DISALLOWED_MERGE_BASES):
        ext_rows.append({
            "source_system": "lda_client",
            "source_identifier": "900020",
            "target_anchor_system": "sam",
            "target_anchor_identifier": "YLQMY5SGNE55",
            "corroboration_basis": bad_basis,
            "evidence_grade": "E3",
            "method_version": "lda-external-corrob@v1",
            "evidence_locator": f"spicy-regs:lobbying_clients@sha256:{FILING_SHA}#bad-{idx}",
        })
    ext_corrob = pa.Table.from_pylist(ext_rows)

    # Put files inside a directory with glob metacharacters to verify glob-safe Parquet reading!
    pin_dir = tmp_path / "inputs[1]*?glob"
    pins = {
        "lobbying_registrants": _write_parquet_pin(pin_dir, "lobbying_registrants.parquet", registrants, system="lda_registrant"),
        "lobbying_clients": _write_parquet_pin(pin_dir, "lobbying_clients.parquet", clients, system="lda_client"),
        "rl_edges": _write_parquet_pin(pin_dir, "relationship_edges.parquet", edges, system="lda_edges"),
        "rl_mentions": _write_parquet_pin(pin_dir, "relationship_mentions.parquet", mentions, system="lda_mentions"),
        "external_corroborations": _write_parquet_pin(pin_dir, "ext_corrob.parquet", ext_corrob, system="lda_ext"),
    }

    ctx = ConnectorContext(
        as_of=AS_OF,
        base_tables=base_tables,
        scratch_dir=tmp_path / "scratch",
        allow_tier2_mint=True,
        input_pins=pins,
    )
    out = LdaLobbyingConnector().extract(ctx)

    # Validate all 5 Arrow schemas strictly.
    validate_arrow_table_schema(out.entity_obs, ENTITY_OBS_SCHEMA, label="entity_obs")
    validate_arrow_table_schema(out.id_claim, ID_CLAIM_SCHEMA, label="id_claim")
    validate_arrow_table_schema(out.rel_claim, REL_CLAIM_SCHEMA, label="rel_claim")
    validate_arrow_table_schema(out.label_claim, LABEL_CLAIM_SCHEMA, label="label_claim")
    validate_arrow_table_schema(out.judgement_or_queue, JUDGEMENT_OR_QUEUE_SCHEMA, label="judgement_or_queue")

    obs_rows = out.entity_obs.to_pylist()
    obs_by_anchor = {(r["anchor_system"], r["anchor_identifier"]): r for r in obs_rows}

    # 1. NONE of the 8 static colliding IDs or 2 dynamic colliding IDs may be minted or attached!
    all_colliding = EXCLUDED_LDA_REGISTRANT_IDS | {"800001", "800002"}
    for cid in all_colliding:
        assert ("lda_registrant", cid) not in obs_by_anchor
    id_rows = out.id_claim.to_pylist()
    assert not any(r["source_system"] == "lda_registrant" and r["source_identifier"] in all_colliding for r in id_rows)

    jq_rows = out.judgement_or_queue.to_pylist()
    collision_held = {
        r["left_source_identifier"]
        for r in jq_rows
        if r["record_kind"] == "review_queue"
        and r["category"] == CATEGORY_HOUSE_COLLISION
        and r["disposition"] == "held"
        and r["ruling"] == RULING_HOUSE_COLLISION
    }
    assert collision_held == all_colliding

    # 2. Solo lobbyists & insufficient-evidence registrants MUST be held, NEVER minted as org:!
    solo_ids = {"710001", "710002", "710003", "710004"}
    for sid in solo_ids:
        assert ("lda_registrant", sid) not in obs_by_anchor
    solo_held = {
        r["left_source_identifier"]
        for r in jq_rows
        if r["record_kind"] == "review_queue"
        and r["category"] == CATEGORY_SOLO_PERSON
        and r["disposition"] == "held"
        and r["ruling"] == RULING_SOLO_PERSON
    }
    assert solo_held == solo_ids

    # 3. Admitted corporate registrants minted as Tier-1 vs attached to existing spine org:
    assert obs_by_anchor[("lda_registrant", "700001")]["mint_tier"] == "tier1_minted"
    assert obs_by_anchor[("lda_registrant", "700001")]["role_or_kind"] == "lobbying_registrant"
    assert obs_by_anchor[("lda_registrant", "700002")]["mint_tier"] == "tier1_minted"
    assert obs_by_anchor[("lda_registrant", "700006")]["mint_tier"] == "tier1_minted"
    # Existing spine org 700003 NOT duplicated; external-corroborated 700004 & self-client bridged 700005 attached via id_claim!
    assert ("lda_registrant", "700003") not in obs_by_anchor
    assert ("lda_registrant", "700004") not in obs_by_anchor
    assert ("lda_registrant", "700005") not in obs_by_anchor
    id_map = {(r["source_system"], r["source_identifier"]): (r["anchor_system"], r["anchor_identifier"], r["evidence_grade"], r["method_version"]) for r in id_rows}
    assert id_map[("lda_registrant", "700004")][:2] == ("sam", "YLQMY5SGNE55")
    assert id_map[("lda_registrant", "700005")][:2] == ("sam", "PPXHLQSBV353")
    # Alias label emitted when attached LDA name differs from spine canonical name
    lbl_rows = out.label_claim.to_pylist()
    assert any(
        r["anchor_system"] == "sam"
        and r["anchor_identifier"] == "YLQMY5SGNE55"
        and r["label_kind"] == "alias"
        and r["label"] == "EXISTING SPINE LOBBYING ARM LLC"
        for r in lbl_rows
    )

    # 4. Self-filer E2 judgement for 900001 <-> 700001 ONLY (900099 negated, 900002 name differs, 900003 on excluded reg)
    assert id_map[("lda_client", "900001")] == ("lda_registrant", "700001", "E2", SELF_FILER_METHOD_VERSION)
    pos_judgements = [
        r for r in jq_rows if r["record_kind"] == "judgement" and r["verdict_or_proposed"] == "positive"
    ]
    assert len(pos_judgements) == 1
    assert (pos_judgements[0]["left_source_system"], pos_judgements[0]["left_source_identifier"]) == ("lda_client", "900001")
    assert (pos_judgements[0]["right_source_system"], pos_judgements[0]["right_source_identifier"]) == ("lda_registrant", "700001")
    assert pos_judgements[0]["evidence_grade"] == "E2"
    assert pos_judgements[0]["method_version"] == SELF_FILER_METHOD_VERSION

    # 5. External corroboration accepted for 900010 (sec_cik_edgar), REJECTED for ALL Kill #5 disallowed bases on 900020!
    assert id_map[("lda_client", "900010")][:2] == ("sec", "0000320193")
    assert ("lda_client", "900020") not in id_map

    # 6. Clean uncorroborated clients 900020 & 900021 emit TWO separate 1:1 Tier-2 ref_org entries (0 cross-client merges!)
    assert obs_by_anchor[("lda_client", "900020")]["mint_tier"] == "tier2_ref"
    assert obs_by_anchor[("lda_client", "900020")]["role_or_kind"] == "lobbying_client"
    assert obs_by_anchor[("lda_client", "900021")]["mint_tier"] == "tier2_ref"
    assert tier2_client_ref_id("900020") != tier2_client_ref_id("900021")
    assert tier2_client_ref_id("900020").startswith("ref_org:")
    # Individual client 900030 and self-filer/differing-name clients NOT minted as Tier-2
    assert ("lda_client", "900030") not in obs_by_anchor
    assert ("lda_client", "900001") not in obs_by_anchor
    assert ("lda_client", "900002") not in obs_by_anchor
    assert ("lda_client", "900003") not in obs_by_anchor

    # 7. allow_tier2_mint=False suppresses all tier2_ref entity_obs cleanly
    ctx_no_t2 = ConnectorContext(
        as_of=AS_OF,
        base_tables=base_tables,
        scratch_dir=tmp_path / "scratch_no_t2",
        allow_tier2_mint=False,
        input_pins=pins,
    )
    out_no_t2 = LdaLobbyingConnector().extract(ctx_no_t2)
    assert all(r["mint_tier"] == "tier1_minted" for r in out_no_t2.entity_obs.to_pylist())


def test_lda_future_date_typo_clamp_all_7_rl0_cases(tmp_path: Path) -> None:
    """Verify exact future-date clamping on all 7 RL0 typo rows + boundary control + GREATEST fallback."""
    seven_typos = [
        ("313715", "184505", date(2013, 7, 1), date(3014, 6, 30), date(2013, 10, 8), date(2014, 7, 21)),
        ("8453", "112131", date(2001, 1, 1), date(3013, 7, 1), date(2002, 1, 22), date(2013, 10, 15)),
        ("308811", "183072", date(2010, 10, 1), date(3011, 3, 31), date(2011, 1, 18), date(2011, 4, 15)),
        ("304895", "181336", date(2008, 7, 1), date(3009, 3, 30), date(2008, 10, 29), date(2009, 5, 28)),
        ("70175", "164693", date(1999, 1, 1), date(2031, 1, 1), date(2000, 2, 2), date(2013, 7, 24)),
        ("33374", "141562", date(2007, 7, 1), date(2030, 9, 8), date(2007, 11, 21), date(2008, 10, 15)),
        ("5357", "106573", date(2010, 7, 1), date(2030, 4, 1), date(2010, 10, 20), date(2012, 7, 20)),
    ]
    registrants = pa.Table.from_pylist([
        {"registrant_id": r, "house_registrant_id": None, "name": f"CORP {r} LLC", "state": "DC", "country": "US"}
        for r, *_ in seven_typos
    ] + [
        {"registrant_id": "999001", "house_registrant_id": None, "name": "BOUNDARY CORP LLC", "state": "DC", "country": "US"},
        {"registrant_id": "999002", "house_registrant_id": None, "name": "NULL OBS CORP LLC", "state": "DC", "country": "US"},
    ])
    clients = pa.Table.from_pylist([
        {"client_id": c, "registrant_id": r, "name": f"CLIENT {c} INC", "client_self_select": False, "client_government_entity": False, "state": "DC", "country": "US"}
        for r, c, *_ in seven_typos
    ] + [
        {"client_id": "999101", "registrant_id": "999001", "name": "BOUNDARY CLIENT INC", "client_self_select": False, "client_government_entity": False, "state": "DC", "country": "US"},
        {"client_id": "999102", "registrant_id": "999002", "name": "NULL OBS CLIENT INC", "client_self_select": False, "client_government_entity": False, "state": "DC", "country": "US"},
    ])
    edge_rows = [
        _edge_row(
            relationship_type="lobbies_for",
            subject_kind="organization",
            subject_system="lda_registrant",
            subject_identifier=r,
            object_kind="organization",
            object_system="lda_client",
            object_identifier=c,
            valid_from=vf,
            valid_through=vt,
            first_observed_on=fo,
            last_observed_on=lo,
            evidence_locator=f"spicy-regs:lobbying_filings@sha256:{FILING_SHA}#"
            + json.dumps({"registrant_id": r, "client_id": c}, separators=(",", ":")),
        )
        for r, c, vf, vt, fo, lo in seven_typos
    ]
    # Exact boundary date (2027-12-31 for as_of=2026-12-23): MUST NOT be clamped!
    edge_rows.append(
        _edge_row(
            relationship_type="lobbies_for",
            subject_kind="organization",
            subject_system="lda_registrant",
            subject_identifier="999001",
            object_kind="organization",
            object_system="lda_client",
            object_identifier="999101",
            valid_from=date(2025, 1, 1),
            valid_through=future_typo_cutoff(AS_OF),
            first_observed_on=date(2025, 4, 15),
            last_observed_on=date(2026, 10, 15),
        )
    )
    # Typo with last_observed_on < valid_from: GREATEST(valid_from, last_observed_on) keeps valid_from!
    edge_rows.append(
        _edge_row(
            relationship_type="lobbies_for",
            subject_kind="organization",
            subject_system="lda_registrant",
            subject_identifier="999002",
            object_kind="organization",
            object_system="lda_client",
            object_identifier="999102",
            valid_from=date(2024, 7, 1),
            valid_through=date(2099, 12, 31),
            first_observed_on=date(2024, 1, 10),
            last_observed_on=date(2024, 6, 15),
        )
    )

    pins = {
        "lobbying_registrants": _write_parquet_pin(tmp_path, "reg.parquet", registrants, system="lda_registrant"),
        "lobbying_clients": _write_parquet_pin(tmp_path, "cli.parquet", clients, system="lda_client"),
        "rl_edges": _write_parquet_pin(tmp_path, "edges.parquet", _edges_table(edge_rows), system="lda_edges"),
    }
    out = LdaLobbyingConnector().extract(
        ConnectorContext(as_of=AS_OF, base_tables={}, scratch_dir=tmp_path / "scratch", input_pins=pins)
    )

    rel_by_pair = {(r["subject_identifier"], r["object_identifier"]): r for r in out.rel_claim.to_pylist()}
    for r, c, vf, raw_vt, _, lo in seven_typos:
        row = rel_by_pair[(r, c)]
        assert row["valid_through"] == max(vf, lo)
        assert row["valid_through"] <= future_typo_cutoff(AS_OF)
        prefix, frag = row["evidence_locator"].split("#", 1)
        assert prefix == f"spicy-regs:lobbying_filings@sha256:{FILING_SHA}"
        payload = json.loads(frag)
        assert payload["raw_termination_date"] == raw_vt.isoformat()
        assert payload["clamped_reason"] == FUTURE_CLAMP_REASON
        assert payload["registrant_id"] == r and payload["client_id"] == c

    # Boundary row untouched
    assert rel_by_pair[("999001", "999101")]["valid_through"] == date(2027, 12, 31)
    assert "raw_termination_date" not in rel_by_pair[("999001", "999101")]["evidence_locator"]

    # GREATEST(valid_from, last_observed_on) clamped to valid_from when last_observed_on < valid_from
    assert rel_by_pair[("999002", "999102")]["valid_through"] == date(2024, 7, 1)

    # Audit rows in judgement_or_queue
    audit_rows = [
        row
        for row in out.judgement_or_queue.to_pylist()
        if row["record_kind"] == "review_queue" and row["category"] == CATEGORY_FUTURE_TYPO
    ]
    assert len(audit_rows) == 8  # 7 RL0 rows + 999002/999102
    assert all(row["disposition"] == "closed" and row["ruling"] == RULING_FUTURE_TYPO for row in audit_rows)


def test_lda_p1_1_solo_person_and_client_geo_honorific_regressions(tmp_path: Path) -> None:
    """P1-1 regression: live P4/RL0 solo-person leaks held; real orgs/counties/international clients admitted."""
    registrants = pa.Table.from_pylist([
        # Solo persons that MUST be held (NOT minted as tier1_minted org:)
        {"registrant_id": "401103360", "house_registrant_id": None, "name": "MR. EDOLPHUS TOWNS (ON BEHALF OF GRAY GLOBAL ADVISORS)", "state": "DC", "country": "US"},
        {"registrant_id": "297897", "house_registrant_id": None, "name": "MR. BARRY STRUMPF CONSULTING", "state": "DC", "country": "US"},
        {"registrant_id": "22928", "house_registrant_id": None, "name": "ZEL E. LIPSEN, ESQUIRE", "state": "DC", "country": "US"},
        # True legal-entity firms & institutions that MUST be admitted as tier1_minted org:
        {"registrant_id": "85311", "house_registrant_id": None, "name": "MR. DON B. MILLER, PC", "state": "CO", "country": "US"},
        {"registrant_id": "400977795", "house_registrant_id": None, "name": "MR. RALPH E. BURNS, JR., PA", "state": "FL", "country": "US"},
        {"registrant_id": "33077", "house_registrant_id": None, "name": "REPRESENTATIVE OF GERMAN INDUSTRY AND TRADE", "state": "DC", "country": "US"},
        {"registrant_id": "61972", "house_registrant_id": None, "name": "LARSON-JACKSON, LAW FIRM OF", "state": "DC", "country": "US"},
    ])
    clients_spec = [
        # Real companies / counties / international legal entities (client_government_entity=False) -> MUST be Tier-2!
        ("101288", "GEN X ENERGY", True),
        ("211774", "GEN DIGITAL", True),
        ("140888", "HON INDUSTRIES", True),
        ("180112", "REPRESENTATIVE OF GERMAN INDUSTRY AND TRADE", True),
        ("126519", "DR JOHNSON LUMBER", True),
        ("101800", "FLAGLER COUNTY, FL", True),
        ("109402", "HARRIS COUNTY, TX", True),
        ("122580", "LOUDOUN COUNTY, VIRGINIA", True),
        ("125180", "MULTNOMAH COUNTY, OREGON", True),
        ("114658", "NATIONAL GRID, USA", True),
        ("110128", "EMAAR, USA", True),
        ("120688", "ROMARK LABORATORIES, LC", True),
        ("70642", "ANTHROPIC, PBC", True),
        ("164178", "DR. ING. H.C.F. PORSCHE AG", True),
        # True individual clients -> MUST NOT be minted as Tier-2 org!
        ("106313", "MR RAY RUDDY", False),
        ("199410", "DR. RACHEL EHRENFELD", False),
        ("168672", "JOHN DOLKART, ESQ", False),
        ("212610", "HEBERT, STEPHEN", False),
    ]
    clients = pa.Table.from_pylist([
        {
            "client_id": cid,
            "registrant_id": "85311",
            "name": name,
            "client_self_select": False,
            "client_government_entity": False,
            "state": "DC",
            "country": "US",
        }
        for cid, name, _ in clients_spec
    ])
    edge_rows = [
        # Give 22928, 33077, and 61972 >= 2 lobbyists to prove 22928 is STILL held while 33077/61972 admit!
        *[
            _edge_row(
                relationship_type="lobbyist_at",
                subject_kind="person",
                subject_system="lda_lobbyist",
                subject_identifier=str(6000 + idx),
                object_kind="organization",
                object_system="lda_registrant",
                object_identifier=rid,
                valid_from=date(2020, 1, 1),
                valid_through=date(2024, 12, 31),
                asserted_by="lda:filing-lobbyists",
            )
            for rid in ("22928", "33077", "61972")
            for idx in (1, 2)
        ],
        *[
            _edge_row(
                relationship_type="lobbies_for",
                subject_kind="organization",
                subject_system="lda_registrant",
                subject_identifier="85311",
                object_kind="organization",
                object_system="lda_client",
                object_identifier=cid,
                valid_from=date(2022, 1, 1),
                valid_through=date(2024, 12, 31),
            )
            for cid, _, _ in clients_spec
        ],
    ]
    pins = {
        "lobbying_registrants": _write_parquet_pin(tmp_path, "reg.parquet", registrants, system="lda_registrant"),
        "lobbying_clients": _write_parquet_pin(tmp_path, "cli.parquet", clients, system="lda_client"),
        "rl_edges": _write_parquet_pin(tmp_path, "edges.parquet", _edges_table(edge_rows), system="lda_edges"),
    }
    out = LdaLobbyingConnector().extract(
        ConnectorContext(as_of=AS_OF, base_tables={}, scratch_dir=tmp_path / "scratch", input_pins=pins)
    )
    obs_anchors = {(r["anchor_system"], r["anchor_identifier"]) for r in out.entity_obs.to_pylist()}
    solo_held = {
        r["left_source_identifier"]
        for r in out.judgement_or_queue.to_pylist()
        if r["record_kind"] == "review_queue" and r["category"] == CATEGORY_SOLO_PERSON
    }

    # Solo-person registrants MUST be held and NEVER minted
    for rid in ("401103360", "297897", "22928"):
        assert ("lda_registrant", rid) not in obs_anchors, rid
        assert rid in solo_held, rid
    # Legitimate firms & institutions MUST be admitted as Tier-1
    for rid in ("85311", "400977795", "33077", "61972"):
        assert ("lda_registrant", rid) in obs_anchors, rid
        assert rid not in solo_held, rid
    # Client classification checks
    for cid, _, expect_admitted in clients_spec:
        if expect_admitted:
            assert ("lda_client", cid) in obs_anchors, f"Expected client {cid} admitted as Tier-2"
        else:
            assert ("lda_client", cid) not in obs_anchors, f"Expected individual client {cid} excluded from Tier-2"


def test_lda_p2_1_and_p2_2_future_clamp_and_non_json_locator_edge_cases(tmp_path: Path) -> None:
    """P2-1 & P2-2 regressions: person entity_kind, future last_observed_on cap, non-object/no-hash locators."""
    registrants = pa.Table.from_pylist([
        {"registrant_id": "700100", "house_registrant_id": None, "name": "EDGE CASE CORP LLC", "state": "DC", "country": "US"},
    ])
    clients = pa.Table.from_pylist([
        {"client_id": "900100", "registrant_id": "700100", "name": "EDGE CASE CLIENT INC", "client_self_select": False, "client_government_entity": False, "state": "DC", "country": "US"},
        {"client_id": "900101", "registrant_id": "700100", "name": "EDGE CASE CLIENT TWO INC", "client_self_select": False, "client_government_entity": False, "state": "DC", "country": "US"},
    ])
    aff_mention = mention_identifier("lda-affiliated-org", normalize_name("NON JSON MENTION ORG"))
    edge_rows = [
        # (a) Person-subject edge with future valid_through AND corrupt future last_observed_on (3099-05-01)
        _edge_row(
            relationship_type="lobbyist_at",
            subject_kind="person",
            subject_system="lda_lobbyist",
            subject_identifier="55501",
            object_kind="organization",
            object_system="lda_registrant",
            object_identifier="700100",
            valid_from=date(2020, 1, 1),
            valid_through=date(3020, 6, 30),
            first_observed_on=date(2020, 2, 1),
            last_observed_on=date(3099, 5, 1),
            asserted_by="lda:filing-lobbyists",
            evidence_locator=f"spicy-regs:lobbying_activity_lobbyists@sha256:{LOBBYIST_SHA}#[\"not-an-object\"]",
        ),
        # (b) Typo edge whose locator lacks a '#' fragment completely
        _edge_row(
            relationship_type="lobbies_for",
            subject_kind="organization",
            subject_system="lda_registrant",
            subject_identifier="700100",
            object_kind="organization",
            object_system="lda_client",
            object_identifier="900100",
            valid_from=date(2021, 1, 1),
            valid_through=date(3015, 12, 31),
            first_observed_on=date(2021, 3, 1),
            last_observed_on=date(2022, 4, 15),
            evidence_locator=f"spicy-regs:lobbying_filings@sha256:{FILING_SHA}",
        ),
        # (c) org_mention edge WITHOUT rl_mentions pin and non-JSON fragment -> must NOT crash json_extract_string!
        _edge_row(
            relationship_type="affiliated_organization",
            subject_kind="organization",
            subject_system="lda_client",
            subject_identifier="900101",
            object_kind="organization",
            object_system="org_mention",
            object_identifier=aff_mention,
            valid_from=date(2022, 1, 1),
            valid_through=date(2022, 3, 31),
            asserted_by="lda:affiliated-organizations",
            assertion_basis="publisher_stated_name_endpoint",
            evidence_locator=f"spicy-regs:lobbying_affiliated_organizations@sha256:{AFFILIATED_SHA}#plain-non-json",
        ),
    ]
    pins = {
        "lobbying_registrants": _write_parquet_pin(tmp_path, "reg.parquet", registrants, system="lda_registrant"),
        "lobbying_clients": _write_parquet_pin(tmp_path, "cli.parquet", clients, system="lda_client"),
        "rl_edges": _write_parquet_pin(tmp_path, "edges.parquet", _edges_table(edge_rows), system="lda_edges"),
    }
    # Deliberately omit rl_mentions to exercise P2-2 fallback path!
    out = LdaLobbyingConnector().extract(
        ConnectorContext(as_of=AS_OF, base_tables={}, scratch_dir=tmp_path / "scratch", input_pins=pins)
    )
    validate_arrow_table_schema(out.rel_claim, REL_CLAIM_SCHEMA, label="p2.rel_claim")
    validate_arrow_table_schema(out.judgement_or_queue, JUDGEMENT_OR_QUEUE_SCHEMA, label="p2.jq")

    rel_by_type = {r["relationship_type"]: r for r in out.rel_claim.to_pylist()}
    # Corrupt future last_observed_on ignored -> valid_through clamped cleanly to valid_from (2020-01-01 <= cutoff)!
    lob_edge = rel_by_type["lobbyist_at"]
    assert lob_edge["valid_through"] == date(2020, 1, 1)
    lob_frag = json.loads(lob_edge["evidence_locator"].split("#", 1)[1])
    assert lob_frag["raw_locator_fragment"] == '["not-an-object"]'
    assert lob_frag["raw_termination_date"] == "3020-06-30"

    # Locator without '#' does NOT copy entire locator into raw_locator_fragment
    no_hash_edge = rel_by_type["lobbies_for"]
    assert no_hash_edge["valid_through"] == date(2022, 4, 15)
    no_hash_frag = json.loads(no_hash_edge["evidence_locator"].split("#", 1)[1])
    assert "raw_locator_fragment" not in no_hash_frag
    assert no_hash_frag["raw_termination_date"] == "3015-12-31"

    # Non-JSON org_mention edge cleanly skipped instead of crashing
    assert "affiliated_organization" not in rel_by_type

    # Audit row preserves subject_kind ('person' for lobbyist_at, 'organization' for lobbies_for)
    audits = {
        r["left_source_system"]: r
        for r in out.judgement_or_queue.to_pylist()
        if r["record_kind"] == "review_queue" and r["category"] == CATEGORY_FUTURE_TYPO
    }
    assert audits["lda_lobbyist"]["entity_kind"] == "person"
    assert audits["lda_registrant"]["entity_kind"] == "organization"


# ---------------------------------------------------------------------------
# Salvaged filing_evidence.py (1a8e727 / e5cba34) Invariant Tests
# ---------------------------------------------------------------------------


def _filing_evidence_fixture() -> duckdb.DuckDBPyConnection:
    db = duckdb.connect()
    db.execute("""
    CREATE TABLE episodes AS
    SELECT 'C' relationship_id, 'key:C' relationship_key, 'lobbies_for' relationship_type,
      'lda_registrant' subject_system, '123' subject_identifier, 'lda_client' object_system,
      '01' object_identifier, DATE '2020-01-01' valid_from, DATE '2021-03-31' valid_through,
      'lda:filing' asserted_by, 3 observation_count, 'source#period' evidence_locator;
    INSERT INTO episodes VALUES
      ('A','key:A','affiliated_organization','lda_client','01','org_mention',
       'lda-affiliated-org:'||sha256('lake')[:16],'2020-01-01','2020-03-31','lda:affiliated-organizations',1,'source#A'),
      ('B','key:B','foreign_entity_interest','lda_client','01','org_mention',
       'lda-foreign-entity:'||sha256('lake')[:16],'2020-01-01','2020-03-31','lda:foreign-entities',1,'source#B'),
      ('S','key:S','lobbies_for','lda_registrant','999','lda_client','01',
       '2020-01-01','2020-03-31','seed:constructed',1,'seed:x');
    CREATE TABLE lobbying_filings AS
      SELECT 'f1' filing_uuid, '123' registrant_id, '01' client_id, 'Q1' filing_type,
        2020 filing_year, 'first_quarter' filing_period, 'Report' filing_type_display,
        '2020-04-02' dt_posted, 'sha256:'||sha256('f1') source_sha256;
    CREATE TABLE lobbying_affiliated_organizations AS
      SELECT 'f1' filing_uuid, 0 affiliated_organization_index, 'Lake' AS name, 'sha256:'||sha256('f1') source_sha256;
    CREATE TABLE lobbying_foreign_entities AS
      SELECT 'f1' filing_uuid, 0 foreign_entity_index, 'Lake' AS name,
             'sha256:'||sha256('f1') source_sha256, 7.50::DECIMAL(10,2) ownership_percentage;
    """)
    return db


def test_salvaged_filing_evidence_unique_key_and_client_episode_dates() -> None:
    with _filing_evidence_fixture() as db:
        db.execute("UPDATE episodes SET valid_through = '2020-03-01' WHERE relationship_id = 'C'")
        prepare_filing_evidence(db, "LDA-1")
        assert db.sql(
            "SELECT count(*), count(distinct mention_identifier), count(distinct relationship_type) "
            "FROM filing_observations"
        ).fetchone() == (2, 2, 2)
        assert db.sql(
            "SELECT relationship_id, ownership_percentage, client_relationship_id, "
            "valid_from, valid_through, client_valid_from, client_valid_through, exact_witness "
            "FROM filing_observations ORDER BY 1"
        ).fetchall() == [
            ("A", None, "C", date(2020, 1, 1), date(2020, 3, 31), date(2020, 1, 1), date(2020, 3, 1), True),
            ("B", Decimal("7.50"), "C", date(2020, 1, 1), date(2020, 3, 31), date(2020, 1, 1), date(2020, 3, 1), True),
        ]
        # Duplicate (filing_uuid, entry_index, relationship_type) MUST fail unique index!
        db.execute(
            "INSERT INTO lobbying_affiliated_organizations "
            "SELECT 'f1', 0, 'Duplicate Lake', 'sha256:'||sha256('f1')"
        )
        with pytest.raises(duckdb.ConstraintException):
            prepare_filing_evidence(db, "LDA-1")


@pytest.mark.parametrize(("change", "overlap", "scoped", "exact"), [
    ("DELETE FROM lobbying_filings", "single_overlap", "undecidable", False),
    ("UPDATE lobbying_filings SET registrant_id='other'", "single_overlap", "missing_key", True),
    ("DELETE FROM episodes WHERE relationship_id='C'", "missing_key", "missing_key", True),
    ("UPDATE episodes SET valid_from='2021-01-01' WHERE relationship_id='C'", "disjoint", "disjoint", True),
    (
        "INSERT INTO episodes SELECT * REPLACE('D' AS relationship_id, NULL AS valid_through) "
        "FROM episodes WHERE relationship_id='C'",
        "undecidable",
        "undecidable",
        True,
    ),
    (
        "INSERT INTO episodes SELECT * REPLACE('D' AS relationship_id, 'other' AS subject_identifier) "
        "FROM episodes WHERE relationship_id='C'",
        "multiple_overlaps",
        "single_overlap",
        True,
    ),
])
def test_salvaged_filing_evidence_episode_overlap_classification(
    change: str,
    overlap: str,
    scoped: str,
    exact: bool,
) -> None:
    with _filing_evidence_fixture() as db:
        db.execute(change)
        prepare_filing_evidence(db, "LDA-1")
        assert db.sql("SELECT DISTINCT period_status FROM interest_coverage").fetchall() == [(overlap,)]
        assert db.sql("SELECT DISTINCT period_status, exact_witness FROM filing_observations").fetchall() == [
            (scoped, exact)
        ]


def test_salvaged_filing_evidence_pins_trace_and_verify_inputs(tmp_path: Path) -> None:
    with _filing_evidence_fixture() as db:
        hashes = dict.fromkeys(FILING_EVIDENCE_TABLES, "a" * 64)
        with pytest.raises(ValueError, match="mixed_release"):
            check_filing_episode_pins(db, hashes)
        for key, table in zip("CAB", FILING_EVIDENCE_TABLES, strict=True):
            db.execute(
                "UPDATE episodes SET evidence_locator=? WHERE relationship_id=?",
                [f"spicy-regs:{table}@sha256:{hashes[table]}#entry", key],
            )
        check_filing_episode_pins(db, hashes)

        prepare_filing_evidence(db, "LDA-1")
        forward = trace_filing_observations(db, registrant_id="123", client_id="01")
        assert forward == trace_filing_observations(db, filing_uuid="f1")
        assert len(forward) == 2
        with pytest.raises(ValueError, match="registrant_id"):
            trace_filing_observations(db, client_id="01")

    # Test verify_filing_inputs single-generation & source_available_on invariant
    raw_dir = tmp_path / "raw_filings"
    raw_dir.mkdir()
    gen_prefix = "generations/lobbying-filings/gen1"
    tables_index: dict[str, dict[str, str]] = {}
    receipts: list[dict[str, Any]] = []
    for idx, tbl_name in enumerate(FILING_EVIDENCE_TABLES):
        pq_path = raw_dir / f"{tbl_name}.parquet"
        pq.write_table(pa.table({"filing_uuid": ["f1"]}), pq_path)
        file_sha = sha256(pq_path.read_bytes()).hexdigest()
        tables_index[f"{tbl_name}.parquet"] = {"sha256": f"sha256:{file_sha}"}
        receipts.append({
            "file": f"{tbl_name}.parquet",
            "family": "lobbying-filings",
            "generation_prefix": gen_prefix,
            "index": "publication.v2.json",
            "sha256": file_sha,
            "bytes": pq_path.stat().st_size,
            "fetched_at": f"2026-12-0{idx + 1}T12:00:00Z",
        })
    pub_index_bytes = json.dumps(
        {"families": {"lobbying-filings": {"prefix": gen_prefix, "tables": tables_index}}}
    ).encode("utf-8")
    (raw_dir / "publication.v2.json").write_bytes(pub_index_bytes)
    index_sha = sha256(pub_index_bytes).hexdigest()
    for r in receipts:
        r["index_sha256"] = index_sha
    (raw_dir / "receipts.jsonl").write_text(
        "\n".join(json.dumps(r) for r in receipts) + "\n",
        encoding="utf-8",
    )
    with duckdb.connect() as db:
        meta = verify_filing_inputs(db, raw_dir, expected_index_sha256=index_sha)
        assert meta["generation_prefix"] == gen_prefix
        assert meta["source_available_on"] == "2026-12-03"
        assert set(meta["filing_inputs"]) == set(FILING_EVIDENCE_TABLES)

    # Missing table from receipts MUST fail closed as mixed_release
    (raw_dir / "receipts.jsonl").write_text(
        "\n".join(json.dumps(r) for r in receipts[:2]) + "\n",
        encoding="utf-8",
    )
    with duckdb.connect() as db, pytest.raises(ValueError, match="mixed_release"):
        verify_filing_inputs(db, raw_dir, expected_index_sha256=index_sha)


# ---------------------------------------------------------------------------
# End-to-End connector_engine Integration Test (Simulating 2-INT Rulings)
# ---------------------------------------------------------------------------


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


def test_lda_connector_runs_through_connector_engine(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify LdaLobbyingConnector runs cleanly end-to-end through connector_engine.run_connectors."""
    extended_rulings = {
        **rulings.RULINGS,
        RULING_FUTURE_TYPO: rulings.Ruling(4, "closed", "future typo clamped"),
        RULING_SOLO_PERSON: rulings.Ruling(0, "held", "solo lobbyist held"),
        RULING_HOUSE_COLLISION: rulings.Ruling(0, "held", "house collision held"),
    }
    monkeypatch.setattr(connector_engine, "RULINGS", extended_rulings)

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

    # Pre-issue Tier-1 ledger anchor for admitted corporate registrant 700001
    issue([("organization", "lda_registrant", "700001")], path=ledger_tail)
    ledger = load_ledger(ledger_tail)

    registrants = pa.Table.from_pylist([
        {"registrant_id": "700001", "house_registrant_id": "51001", "name": "ACME STRATEGIES LLC", "state": "DC", "country": "US"},
        {"registrant_id": "21596", "house_registrant_id": "37155", "name": "KSCW, INC.", "state": "DC", "country": "US"},
        {"registrant_id": "710002", "house_registrant_id": None, "name": "SULLIVAN, MICHAEL J.", "state": "MN", "country": "US"},
    ])
    clients = pa.Table.from_pylist([
        {"client_id": "900001", "registrant_id": "700001", "name": "ACME STRATEGIES LLC", "client_self_select": True, "client_government_entity": False, "state": "DC", "country": "US"},
        {"client_id": "900020", "registrant_id": "700001", "name": "CLEAN WIDGET CORP", "client_self_select": False, "client_government_entity": False, "state": "VA", "country": "US"},
    ])
    edges = _edges_table([
        _edge_row(
            relationship_type="lobbies_for",
            subject_kind="organization",
            subject_system="lda_registrant",
            subject_identifier="700001",
            object_kind="organization",
            object_system="lda_client",
            object_identifier="900001",
            valid_from=date(2020, 1, 1),
            valid_through=date(3014, 6, 30),
            first_observed_on=date(2020, 4, 15),
            last_observed_on=date(2024, 7, 20),
            role_detail="in_house",
        ),
        _edge_row(
            relationship_type="lobbies_for",
            subject_kind="organization",
            subject_system="lda_registrant",
            subject_identifier="700001",
            object_kind="organization",
            object_system="lda_client",
            object_identifier="900020",
            valid_from=date(2022, 1, 1),
            valid_through=date(2025, 12, 31),
        ),
    ])
    pins = {
        "lobbying_registrants": _write_parquet_pin(tmp_path / "pins", "reg.parquet", registrants, system="lda_registrant"),
        "lobbying_clients": _write_parquet_pin(tmp_path / "pins", "cli.parquet", clients, system="lda_client"),
        "rl_edges": _write_parquet_pin(tmp_path / "pins", "edges.parquet", edges, system="lda_edges"),
    }

    build_out = run_connectors(
        base,
        [LdaLobbyingConnector(input_pins=pins)],
        output_dir=tmp_path / "engine_out",
        ledger=ledger,
        options=EngineOptions(as_of=AS_OF, include_enclave_sources=False, allow_tier2_mint=True),
    )

    with duckdb.connect() as db:
        orgs_t = db.read_parquet(str(build_out.tables_dir / "linked/organizations.parquet"))
        rels_t = db.read_parquet(str(build_out.tables_dir / "linked/entity-relationships.parquet"))
        jdgs_t = db.read_parquet(str(build_out.tables_dir / "linked/entity-judgements.parquet"))
        db.register("orgs", orgs_t)
        db.register("rels", rels_t)
        db.register("jdgs", jdgs_t)

        # Tier-1 corporate registrant + Tier-2 client both materialized in organizations
        assert db.sql("SELECT count(*) FROM orgs WHERE org_kind = 'lobbying_registrant'").fetchone() == (1,)
        assert db.sql("SELECT org_id FROM orgs WHERE org_kind = 'lobbying_client'").fetchone() == (
            tier2_client_ref_id("900020"),
        )
        # Clamped lobbies_for edge published with valid_through = 2024-07-20
        assert db.sql(
            "SELECT valid_through, audience FROM rels WHERE subject_identifier = '700001' AND object_identifier = '900001'"
        ).fetchone() == (date(2024, 7, 20), "publishable")
        # Self-filer E2 judgement admitted
        assert db.sql(
            "SELECT evidence_grade, method_version FROM jdgs "
            "WHERE left_source_system = 'lda_client' AND left_source_identifier = '900001'"
        ).fetchone() == ("E2", SELF_FILER_METHOD_VERSION)


def test_lda_p1_2_direct_negative_does_not_poison_corroborated_client(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """P1-2 regression: direct active negative (lda_registrant, lda_client) must NOT poison valid external client claim."""
    from datetime import UTC, datetime

    extended_rulings = {
        **rulings.RULINGS,
        RULING_FUTURE_TYPO: rulings.Ruling(4, "closed", "future typo clamped"),
        RULING_SOLO_PERSON: rulings.Ruling(0, "held", "solo lobbyist held"),
        RULING_HOUSE_COLLISION: rulings.Ruling(0, "held", "house collision held"),
    }
    monkeypatch.setattr(connector_engine, "RULINGS", extended_rulings)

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

    # Pick an active publishable SAM org from base and inject a direct active negative judgement
    # (lda_client:900555, lda_registrant:700555) into a patched base judgements file for extraction + engine test.
    with duckdb.connect() as db:
        db.register("orgs", db.read_parquet(str(base.tables["linked/organizations"])))
        db.register("ids", db.read_parquet(str(base.tables["linked/entity-identifiers"])))
        target_org_id, target_uei = db.execute(
            """
            SELECT o.org_id, i.source_identifier
            FROM orgs o JOIN ids i ON i.org_id = o.org_id AND i.source_system = 'sam'
            WHERE o.status = 'active' AND o.audience = 'publishable'
            ORDER BY o.org_id LIMIT 1
            """
        ).fetchone()
        # Find a secondary identifier on target_org_id (injecting one deterministically if absent)
        # so the secondary-negative sub-test always executes.
        sec_id_row = db.execute(
            """
            SELECT source_system, source_identifier
            FROM ids WHERE org_id = ? AND source_system <> 'sam' LIMIT 1
            """,
            [target_org_id],
        ).fetchone()

    base_ids_tbl = pq.read_table(base.tables["linked/entity-identifiers"])
    patched_ids_path = base.tables["linked/entity-identifiers"]
    if sec_id_row is None:
        sec_id_row = ("sec", "0009999991")
        injected_sec_row = {
            "entity_kind": "organization",
            "source_system": sec_id_row[0],
            "source_identifier": sec_id_row[1],
            "person_id": None,
            "org_id": target_org_id,
            "is_primary": False,
            "valid_from": None,
            "valid_through": None,
            "audience": "publishable",
        }
        patched_ids_path = tmp_path / "augmented-identifiers.parquet"
        pq.write_table(
            pa.concat_tables([base_ids_tbl, pa.Table.from_pylist([injected_sec_row], schema=base_ids_tbl.schema)]),
            patched_ids_path,
        )
    assert sec_id_row is not None

    base_jdgs_tbl = pq.read_table(base.tables["linked/entity-judgements"])
    neg_rows = [
        {
            "judgement_id": "jdg-feedface00000001",
            "entity_kind": "organization",
            "left_source_system": "lda_client",
            "left_source_identifier": "900555",
            "right_source_system": "lda_registrant",
            "right_source_identifier": "700555",
            "judgement": "negative",
            "evidence_grade": "E4",
            "method_version": "owner-adjudication@v1",
            "actor": "owner:test",
            "created_at": datetime(2026, 12, 1, 0, 0, tzinfo=UTC),
            "retracted_at": None,
            "rationale": "Direct negative between registrant 700555 and client 900555.",
            "audience": "internal_evidence_only",
        },
        {
            "judgement_id": "jdg-feedface00000002",
            "entity_kind": "organization",
            "left_source_system": "lda_client",
            "left_source_identifier": "900556",
            "right_source_system": sec_id_row[0],
            "right_source_identifier": sec_id_row[1],
            "judgement": "negative",
            "evidence_grade": "E4",
            "method_version": "owner-adjudication@v1",
            "actor": "owner:test",
            "created_at": datetime(2026, 12, 1, 0, 0, tzinfo=UTC),
            "retracted_at": None,
            "rationale": "Negative against secondary identifier of spine org.",
            "audience": "internal_evidence_only",
        },
    ]
    augmented_jdgs_path = tmp_path / "augmented-judgements.parquet"
    pq.write_table(
        pa.concat_tables([base_jdgs_tbl, pa.Table.from_pylist(neg_rows, schema=base_jdgs_tbl.schema)]),
        augmented_jdgs_path,
    )
    patched_tables = {
        **base.tables,
        "linked/entity-identifiers": patched_ids_path,
        "linked/entity-judgements": augmented_jdgs_path,
    }
    patched_base = type(base)(
        snapshot_dir=base.snapshot_dir,
        manifest=base.manifest,
        catalog_dir=base.catalog_dir,
        tables=patched_tables,
        prior_judgements=base.prior_judgements,
        prior_review_queue=base.prior_review_queue,
        l1_holder_index=base.l1_holder_index,
        seed_manifest=base.seed_manifest,
    )

    # Pre-issue Tier-1 anchor for 700555 (since it must NOT attach to target_uei via poisoned self-client bridge!)
    issue([("organization", "lda_registrant", "700555")], path=ledger_tail)
    ledger = load_ledger(ledger_tail)

    registrants = pa.Table.from_pylist([
        {"registrant_id": "700555", "house_registrant_id": None, "name": "NEGATIVE BRIDGE GUARD LLC", "state": "DC", "country": "US"},
    ])
    clients = pa.Table.from_pylist([
        # Self-select matches 700555 by name AND externally corroborated to target_uei,
        # while active direct negative exists between (lda_client:900555, lda_registrant:700555)!
        {"client_id": "900555", "registrant_id": "700555", "name": "NEGATIVE BRIDGE GUARD LLC", "client_self_select": True, "client_government_entity": False, "state": "DC", "country": "US"},
    ])
    edges = _edges_table([
        _edge_row(
            relationship_type="lobbies_for",
            subject_kind="organization",
            subject_system="lda_registrant",
            subject_identifier="700555",
            object_kind="organization",
            object_system="lda_client",
            object_identifier="900555",
            valid_from=date(2023, 1, 1),
            valid_through=date(2025, 12, 31),
        ),
    ])
    ext_corrob = pa.Table.from_pylist([
        {
            "source_system": "lda_client",
            "source_identifier": "900555",
            "target_anchor_system": "sam",
            "target_anchor_identifier": target_uei,
            "corroboration_basis": "uei_registry",
            "evidence_grade": "E3",
            "method_version": "lda-external-corrob@v1",
            "evidence_locator": f"spicy-regs:lobbying_clients@sha256:{FILING_SHA}#ext-900555",
        },
    ])
    pins = {
        "lobbying_registrants": _write_parquet_pin(tmp_path / "pins", "reg.parquet", registrants, system="lda_registrant"),
        "lobbying_clients": _write_parquet_pin(tmp_path / "pins", "cli.parquet", clients, system="lda_client"),
        "rl_edges": _write_parquet_pin(tmp_path / "pins", "edges.parquet", edges, system="lda_edges"),
        "external_corroborations": _write_parquet_pin(tmp_path / "pins", "ext.parquet", ext_corrob, system="lda_ext"),
    }

    build_out = run_connectors(
        patched_base,
        [LdaLobbyingConnector(input_pins=pins)],
        output_dir=tmp_path / "engine_out_p1_2",
        ledger=ledger,
        options=EngineOptions(as_of=AS_OF, include_enclave_sources=False, allow_tier2_mint=True),
    )

    with duckdb.connect() as db:
        db.register("ids", db.read_parquet(str(build_out.tables_dir / "linked/entity-identifiers.parquet")))
        db.register("rq", db.read_parquet(str(build_out.tables_dir / "linked/review-queue.parquet")))
        # Valid externally corroborated lda_client:900555 MUST land cleanly on target_org_id (NOT poisoned!)
        assert db.execute(
            "SELECT org_id FROM ids WHERE source_system = 'lda_client' AND source_identifier = '900555'"
        ).fetchone() == (target_org_id,)
        # Registrant 700555 MUST NOT land on target_org_id (stays separate Tier-1 org)
        reg_org_id = db.execute(
            "SELECT org_id FROM ids WHERE source_system = 'lda_registrant' AND source_identifier = '700555'"
        ).fetchone()[0]
        assert reg_org_id != target_org_id
        # Zero identifier-conflict quarantine rows for lda_client:900555
        assert db.execute(
            "SELECT count(*) FROM rq WHERE category = 'identifier-conflict' AND left_source_identifier = '900555'"
        ).fetchone() == (0,)

    # Also verify cli_decisions.has_self_negative blocks self-filer when negative targets a SECONDARY
    # identifier of the registrant's spine org (not only primary anchor).
    assert sec_id_row is not None
    sec_reg = pa.Table.from_pylist([
        {"registrant_id": "700556", "house_registrant_id": None, "name": "SECONDARY NEG GUARD LLC", "state": "DC", "country": "US"},
    ])
    sec_cli = pa.Table.from_pylist([
        {"client_id": "900556", "registrant_id": "700556", "name": "SECONDARY NEG GUARD LLC", "client_self_select": True, "client_government_entity": False, "state": "DC", "country": "US"},
    ])
    sec_edges = _edges_table([
        _edge_row(
            relationship_type="lobbies_for",
            subject_kind="organization",
            subject_system="lda_registrant",
            subject_identifier="700556",
            object_kind="organization",
            object_system="lda_client",
            object_identifier="900556",
            valid_from=date(2023, 1, 1),
            valid_through=date(2025, 12, 31),
        ),
    ])
    sec_ext = pa.Table.from_pylist([
        {
            "source_system": "lda_registrant",
            "source_identifier": "700556",
            "target_anchor_system": "sam",
            "target_anchor_identifier": target_uei,
            "corroboration_basis": "uei_registry",
            "evidence_grade": "E3",
            "method_version": "lda-external-corrob@v1",
            "evidence_locator": f"spicy-regs:lobbying_registrants@sha256:{FILING_SHA}#ext-700556",
        },
    ])
    sec_pins = {
        "lobbying_registrants": _write_parquet_pin(tmp_path / "sec_pins", "reg.parquet", sec_reg, system="lda_registrant"),
        "lobbying_clients": _write_parquet_pin(tmp_path / "sec_pins", "cli.parquet", sec_cli, system="lda_client"),
        "rl_edges": _write_parquet_pin(tmp_path / "sec_pins", "edges.parquet", sec_edges, system="lda_edges"),
        "external_corroborations": _write_parquet_pin(tmp_path / "sec_pins", "ext.parquet", sec_ext, system="lda_ext"),
    }
    sec_out = LdaLobbyingConnector().extract(
        ConnectorContext(
            as_of=AS_OF,
            base_tables=patched_tables,
            scratch_dir=tmp_path / "scratch_sec_neg",
            allow_tier2_mint=True,
            input_pins=sec_pins,
        )
    )
    # Self-filer E2 judgement & id_claim for 900556 MUST be blocked by the negative against target_org's secondary ID!
    assert not any(
        r["source_system"] == "lda_client" and r["source_identifier"] == "900556"
        for r in sec_out.id_claim.to_pylist()
    )
    assert not any(
        r["record_kind"] == "judgement" and r["left_source_identifier"] == "900556"
        for r in sec_out.judgement_or_queue.to_pylist()
    )


# ---------------------------------------------------------------------------
# Bounded Read-Only Smoke Test Against Local RL0 / P4 / LDA-LOBBYISTS Artifacts
# ---------------------------------------------------------------------------


def _local_bundles_root() -> Path | None:
    env_root = os.environ.get("SPICYENTITIES_BUNDLES_ROOT")
    if env_root:
        candidate = Path(env_root)
        if candidate.is_dir():
            return candidate
    repo_root = Path(__file__).resolve().parents[1]
    for parent in (repo_root.parent, repo_root.parent.parent):
        candidate = parent / "artifacts/spicyentities-phase2-20261204/acquisitions"
        if candidate.is_dir():
            return candidate
    return None


def test_lda_connector_local_rl0_smoke(tmp_path: Path) -> None:
    """Read-only smoke check against local RL0/P4/LDA-LOBBYISTS Parquets (skips when absent)."""
    bundles_root = _local_bundles_root()
    if bundles_root is None:
        pytest.skip("Local phase2 acquisitions bundle not present")

    reg_path = bundles_root / "P4/raw/spicyregs-parquet-20261204/lobbying_registrants.parquet"
    cli_path = bundles_root / "P4/raw/spicyregs-parquet-20261204/lobbying_clients.parquet"
    edges_path = bundles_root / "RL0/out-land3/relationship_edges.parquet"
    mentions_path = bundles_root / "RL0/out-land3/relationship_mentions.parquet"
    lob_people_path = bundles_root / "LDA-LOBBYISTS/out/lda_lobbyist_people.parquet"
    lob_memb_path = bundles_root / "LDA-LOBBYISTS/out/lda_lobbyist_memberships.parquet"

    required_files = (reg_path, cli_path, edges_path, mentions_path, lob_people_path, lob_memb_path)
    if not all(p.is_file() for p in required_files):
        pytest.skip("Required local RL0/P4/LDA-LOBBYISTS Parquet files not present")

    def _pin_existing(path: Path, system: str) -> ConnectorInputPin:
        digest, _ = stream_file_sha256_and_size(path)
        return ConnectorInputPin(
            system=system,
            provenance="retained",
            path=path,
            sha256=digest,
            observed_at="2026-12-05T00:00:00Z",
            scope=f"Local read-only smoke pin for {system}.",
            source_url=None,
        )

    pins = {
        "lobbying_registrants": _pin_existing(reg_path, "lda_registrant"),
        "lobbying_clients": _pin_existing(cli_path, "lda_client"),
        "rl_edges": _pin_existing(edges_path, "lda_edges"),
        "rl_mentions": _pin_existing(mentions_path, "lda_mentions"),
        "lda_lobbyist_people": _pin_existing(lob_people_path, "lda_lobbyist"),
        "lda_lobbyist_memberships": _pin_existing(lob_memb_path, "lda_lobbyist_memberships"),
    }

    out = LdaLobbyingConnector().extract(
        ConnectorContext(
            as_of=AS_OF,
            base_tables={},
            scratch_dir=tmp_path / "scratch",
            allow_tier2_mint=True,
            input_pins=pins,
        )
    )

    validate_arrow_table_schema(out.entity_obs, ENTITY_OBS_SCHEMA, label="smoke.entity_obs")
    validate_arrow_table_schema(out.id_claim, ID_CLAIM_SCHEMA, label="smoke.id_claim")
    validate_arrow_table_schema(out.rel_claim, REL_CLAIM_SCHEMA, label="smoke.rel_claim")
    validate_arrow_table_schema(out.label_claim, LABEL_CLAIM_SCHEMA, label="smoke.label_claim")
    validate_arrow_table_schema(out.judgement_or_queue, JUDGEMENT_OR_QUEUE_SCHEMA, label="smoke.judgement_or_queue")

    # Exact 907,057 RL0 LDA edges preserved with ZERO remaining future-date typos (> 2027-12-31)
    assert out.rel_claim.num_rows == 907_057
    with duckdb.connect() as db:
        db.register("obs", out.entity_obs)
        db.register("rel", out.rel_claim)
        db.register("jq", out.judgement_or_queue)

        assert db.execute("SELECT count(*) FROM rel WHERE valid_through > DATE '2027-12-31'").fetchone() == (0,)
        assert db.execute(
            "SELECT count(*) FROM jq WHERE record_kind = 'review_queue' AND category = ?",
            [CATEGORY_FUTURE_TYPO],
        ).fetchone() == (7,)
        assert db.execute(
            "SELECT count(*) FROM jq WHERE record_kind = 'review_queue' AND category = ?",
            [CATEGORY_HOUSE_COLLISION],
        ).fetchone() == (8,)
        # Zero excluded House-collision IDs in entity_obs
        excl_csv = ", ".join(f"'{x}'" for x in sorted(EXCLUDED_LDA_REGISTRANT_IDS))
        assert db.execute(
            f"SELECT count(*) FROM obs WHERE anchor_system = 'lda_registrant' AND anchor_identifier IN ({excl_csv})"
        ).fetchone() == (0,)
        # Verify healthy corporate registrant, Tier-2 client, self-filer, and solo-hold scales
        tier1_regs = db.execute(
            "SELECT count(*) FROM obs WHERE anchor_system = 'lda_registrant' AND mint_tier = 'tier1_minted'"
        ).fetchone()[0]
        tier2_clis = db.execute(
            "SELECT count(*) FROM obs WHERE anchor_system = 'lda_client' AND mint_tier = 'tier2_ref'"
        ).fetchone()[0]
        solo_held = db.execute(
            "SELECT count(*) FROM jq WHERE record_kind = 'review_queue' AND category = ?",
            [CATEGORY_SOLO_PERSON],
        ).fetchone()[0]
        self_filers = db.execute(
            "SELECT count(*) FROM jq WHERE record_kind = 'judgement' AND verdict_or_proposed = 'positive'"
        ).fetchone()[0]
        assert tier1_regs >= 10_000
        assert tier2_clis >= 100_000
        assert solo_held >= 1_500
        assert self_filers >= 4_000
        # P1-1 live regressions verified on real P4/RL0:
        # Solo persons held (NOT in entity_obs), legitimate PC/PA/institutional registrants admitted
        assert db.execute(
            "SELECT count(*) FROM obs WHERE anchor_system = 'lda_registrant' "
            "AND anchor_identifier IN ('401103360', '297897', '22928')"
        ).fetchone() == (0,)
        assert db.execute(
            "SELECT count(*) FROM obs WHERE anchor_system = 'lda_registrant' "
            "AND anchor_identifier IN ('85311', '400977795', '33077', '61972')"
        ).fetchone() == (4,)
        assert db.execute(
            "SELECT count(*) FROM obs WHERE anchor_system = 'lda_client' "
            "AND anchor_identifier IN ('101288', '211774', '180112', '126519', '101800', '109402', '120688')"
        ).fetchone() == (7,)
