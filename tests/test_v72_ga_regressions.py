"""Targeted regressions for live-scale seed-v72 GA build fixes."""

from __future__ import annotations

import hashlib
from datetime import date
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from spicyentities.build import SEED_JOB_LIMITS, SEED_JOB_TIMEOUT, SEED_VERSION
from spicyentities.connector_engine import _PHASE1B_CONNECTOR_NAMES, connector_phase
from spicyentities.connector_spec import ConnectorContext, ConnectorInputPin
from spicyentities.connectors._wavec_common import (
    JUDICIAL_PII_OUTPUT_RE,
    probe_base_orgs,
    probe_base_system_ids,
)
from spicyentities.connectors.plum import OpmPlumConnector
from spicyentities.connectors.pudl_ex21 import PUDL_EX21_SUB_SYSTEM, PudlEx21Connector
from spicyentities.connectors.state_lobbying_and_travel import (
    StateLobbyingAndTravelConnector,
    _is_valid_state_lobbying_org,
    _probe_base_openstates_people,
)
from spicyentities.er_cascade.features import SeedStoplistProvider
from spicyentities.names import normalize_name


def _pin(path: Path, system: str) -> ConnectorInputPin:
    data = path.read_bytes()
    return ConnectorInputPin(
        system=system,
        provenance="retained",
        path=path,
        sha256=hashlib.sha256(data).hexdigest(),
        observed_at="2026-12-24T00:00:00Z",
        scope="test",
    )


def test_seed_v72_version_and_production_docspec_limits() -> None:
    from spicyentities import entity_graph, publish_public

    assert SEED_VERSION == "seed-v72"
    assert SEED_JOB_LIMITS["memory_bytes"] >= 24 << 30
    assert SEED_JOB_LIMITS["scratch_bytes"] >= 32 << 30
    assert SEED_JOB_LIMITS["max_metadata_bytes"] >= 64 << 20
    assert SEED_JOB_TIMEOUT >= 1200
    assert entity_graph.FAMILY_SHARD_MAX_BYTES == publish_public.GRAPH_FAMILY_SHARD_MAX_BYTES == 64 * 1024 * 1024


def test_two_phase_ordering_runs_sec_capital_and_wavec_after_spine() -> None:
    assert connector_phase("sec_edgar_spine") == 0
    assert connector_phase("gleif_rr") == 0
    for name in (
        "sec-capital-markets",
        "pudl_ex21",
        "state_charters",
        "irs990_grants",
        "lobbying_targets",
        "rulemaking_comments",
        "cms_open_payments",
        "fec_institutional",
        "courtlistener_institutional",
        "civic_oversight_and_vendors",
        "state_lobbying_and_travel",
    ):
        assert name in _PHASE1B_CONNECTOR_NAMES
        assert connector_phase(name) == 1
    assert connector_phase("cross-connector-reconcile") == 2
    assert connector_phase("er-cascade") == 2


def test_judicial_pii_regex_allows_social_security_administration_while_blocking_pii() -> None:
    assert JUDICIAL_PII_OUTPUT_RE.search("Social Security Administration") is None
    assert JUDICIAL_PII_OUTPUT_RE.search("Commissioner of Social Security") is None
    for blocked in (
        "Social Security No. 123-45-6789",
        "Social Security Number: 123456789",
        "Social Security # 123",
        "Social Security Card",
        "SSN 123-45-6789",
        "judge.home@example.com",
        "home address: 123 Maple St",
        "date of birth: 1960-01-01",
    ):
        assert JUDICIAL_PII_OUTPUT_RE.search(blocked) is not None, blocked


def test_probe_base_orgs_and_system_ids_scope_to_allowed_systems_and_candidates(tmp_path: Path) -> None:
    orgs_p = tmp_path / "orgs.parquet"
    ids_p = tmp_path / "ids.parquet"
    pq.write_table(
        pa.Table.from_pylist(
            [
                {
                    "org_id": "org:sam1",
                    "canonical_name": "Acme Federal Corp",
                    "org_kind": "company",
                    "state": "VA",
                    "status": "active",
                    "audience": "publishable",
                },
                {
                    "org_id": "ref_org:ch1",
                    "canonical_name": "Tiny Local Shop LLC",
                    "org_kind": "state_business_entity",
                    "state": "PA",
                    "status": "active",
                    "audience": "publishable",
                },
            ]
        ),
        orgs_p,
    )
    pq.write_table(
        pa.Table.from_pylist(
            [
                {
                    "entity_kind": "organization",
                    "source_system": "sam",
                    "source_identifier": "UEI000000001",
                    "org_id": "org:sam1",
                    "person_id": None,
                    "is_primary": True,
                    "valid_from": None,
                    "valid_through": None,
                    "audience": "publishable",
                },
                {
                    "entity_kind": "organization",
                    "source_system": "state_charter",
                    "source_identifier": "US-PA|12345",
                    "org_id": "ref_org:ch1",
                    "person_id": None,
                    "is_primary": True,
                    "valid_from": None,
                    "valid_through": None,
                    "audience": "publishable",
                },
            ],
            schema=pa.schema(
                [
                    ("entity_kind", pa.string()),
                    ("source_system", pa.string()),
                    ("source_identifier", pa.string()),
                    ("org_id", pa.string()),
                    ("person_id", pa.string()),
                    ("is_primary", pa.bool_()),
                    ("valid_from", pa.date32()),
                    ("valid_through", pa.date32()),
                    ("audience", pa.string()),
                ]
            ),
        ),
        ids_p,
    )
    base = {"linked/organizations": orgs_p, "linked/entity-identifiers": ids_p}
    by_ein, _by_norm_st, by_norm = probe_base_orgs(
        base,
        allowed_systems=("sam",),
        include_ein=False,
        scratch_dir=tmp_path,
    )
    assert by_ein == {}
    all_oids = {row[0] for rows in by_norm.values() for row in rows}
    assert all_oids == {"org:sam1"}
    assert "ref_org:ch1" not in all_oids

    scoped = probe_base_system_ids(
        base,
        entity_kind="organization",
        source_systems=("state_charter",),
        candidate_ids={"US-PA|12345"},
        scratch_dir=tmp_path,
    )
    assert ("state_charter", "US-PA|12345") in scoped
    assert scoped[("state_charter", "US-PA|12345")][0] == "ref_org:ch1"
    assert (
        probe_base_system_ids(
            base,
            entity_kind="organization",
            source_systems=("state_charter",),
            candidate_ids={"US-PA|99999"},
            scratch_dir=tmp_path,
        )
        == {}
    )


def test_seed_stoplist_token_index_matches_naive_scan_and_is_hashable() -> None:
    agents = frozenset(
        {
            "ct corporation system",
            "northwest registered agent",
            "corp agents",
            "incfile",
            "legalzoom",
            "short",  # len < 6: exact match only, not token-substring
        }
    )
    stop = SeedStoplistProvider(agent_names=agents)
    assert isinstance(hash(stop), int)

    def _naive(raw: str) -> bool:
        norm = normalize_name(raw)
        if not norm:
            return False
        if norm in agents:
            return True
        for seed in agents:
            if len(seed) >= 6 and (seed == norm or f" {seed} " in f" {norm} "):
                return True
        return False

    cases = [
        "CT Corporation System",
        "Acme c/o CT Corporation System LLC",
        "Northwest Registered Agent LLC",
        "Alpha Corp Agents Holdings",
        "Incfile",
        "Beta Incfile Ventures",
        "Notincfile Holdings LLC",
        "Short",
        "Alpha Short Holdings LLC",
        "Acme Manufacturing Corporation",
        "Federal Reserve Bank of New York",
    ]
    for name in cases:
        assert stop.is_statutory_agent_name(name) == _naive(name), name


def test_state_lobbying_org_filter_and_missing_people_state_derivation(tmp_path: Path) -> None:
    assert _is_valid_state_lobbying_org("Acme Consulting LLC")
    assert _is_valid_state_lobbying_org("American Cancer Society")
    assert not _is_valid_state_lobbying_org("Jane Q. Smith")
    assert not _is_valid_state_lobbying_org("SELF")

    # linked/people.parquet WITHOUT a `state` column -> derive state via ocd_organization relationship.
    ppl_p = tmp_path / "people.parquet"
    orgs_p = tmp_path / "orgs.parquet"
    ids_p = tmp_path / "ids.parquet"
    rels_p = tmp_path / "rels.parquet"
    pq.write_table(
        pa.Table.from_pylist(
            [
                {
                    "person_id": "person:os1",
                    "canonical_name": "Elena Vance",
                    "primary_role": "state_legislator",
                    "status": "active",
                    "audience": "publishable",
                }
            ]
        ),
        ppl_p,
    )
    pq.write_table(
        pa.Table.from_pylist(
            [
                {
                    "org_id": "org:ca-sen",
                    "canonical_name": "California State Senate",
                    "state": "CA",
                    "status": "active",
                    "audience": "publishable",
                }
            ]
        ),
        orgs_p,
    )
    pq.write_table(
        pa.Table.from_pylist(
            [
                {
                    "entity_kind": "person",
                    "source_system": "ocd_person",
                    "source_identifier": "ocd-person/11111111-1111-1111-1111-111111111111",
                    "person_id": "person:os1",
                    "org_id": None,
                    "is_primary": True,
                    "valid_from": None,
                    "valid_through": None,
                    "audience": "publishable",
                },
                {
                    "entity_kind": "organization",
                    "source_system": "ocd_organization",
                    "source_identifier": "ocd-organization/ca-senate",
                    "person_id": None,
                    "org_id": "org:ca-sen",
                    "is_primary": True,
                    "valid_from": None,
                    "valid_through": None,
                    "audience": "publishable",
                },
            ],
            schema=pa.schema(
                [
                    ("entity_kind", pa.string()),
                    ("source_system", pa.string()),
                    ("source_identifier", pa.string()),
                    ("person_id", pa.string()),
                    ("org_id", pa.string()),
                    ("is_primary", pa.bool_()),
                    ("valid_from", pa.date32()),
                    ("valid_through", pa.date32()),
                    ("audience", pa.string()),
                ]
            ),
        ),
        ids_p,
    )
    pq.write_table(
        pa.Table.from_pylist(
            [
                {
                    "subject_system": "ocd_person",
                    "subject_identifier": "ocd-person/11111111-1111-1111-1111-111111111111",
                    "object_system": "ocd_organization",
                    "object_identifier": "ocd-organization/ca-senate",
                    "evidence_locator": "openstates:ca",
                    "audience": "publishable",
                }
            ]
        ),
        rels_p,
    )
    _by_id, idx = _probe_base_openstates_people(
        {
            "linked/people": ppl_p,
            "linked/organizations": orgs_p,
            "linked/entity-identifiers": ids_p,
            "linked/entity-relationships": rels_p,
        },
        scratch_dir=tmp_path,
    )
    assert idx.get(("elena vance", "CA")) == ["ocd-person/11111111-1111-1111-1111-111111111111"]


def test_state_lobbying_f1_schema_extracts_clean_org_and_bill_edges(tmp_path: Path) -> None:
    f1_pq = tmp_path / "state_lobbying_registrations_f1.parquet"
    pq.write_table(
        pa.Table.from_pylist(
            [
                {
                    "jurisdiction": "US-CA",
                    "reporting_year": "2025-2026",
                    "registration_id": "CA-REG-1",
                    "client_or_employer_name": "Pacific Clean Grid Association",
                    "client_or_employer_id": "CL100",
                    "lobbyist_or_firm_name": "Capitol Advocates LLC",
                    "filer_type": "firm",
                    "filer_name": "Capitol Advocates LLC",
                    "bill_or_subject_id": "SB 101",
                    "position_norm": "support",
                    "total_amount": 25000.0,
                    "compensation_amount": None,
                    "official_or_employee_name": None,
                    "public_office_or_description": None,
                },
                {
                    "jurisdiction": "US-CA",
                    "reporting_year": "2025-2026",
                    "registration_id": "CA-REG-2",
                    "client_or_employer_name": "Pacific Clean Grid Association",
                    "client_or_employer_id": "CL100",
                    "lobbyist_or_firm_name": "Capitol Advocates LLC",
                    "filer_type": "lobbyist",
                    "filer_name": "Marcus Sterling",
                    "bill_or_subject_id": None,
                    "position_norm": None,
                    "total_amount": None,
                    "compensation_amount": None,
                    "official_or_employee_name": None,
                    "public_office_or_description": None,
                },
            ]
        ),
        f1_pq,
    )
    ctx = ConnectorContext(
        as_of=date(2026, 11, 22),
        input_pins={"state_lobbying:registrations": _pin(f1_pq, "state_lobbying_registrations")},
        base_tables={},
        scratch_dir=tmp_path / "scratch",
        allow_tier2_mint=True,
    )
    out = StateLobbyingAndTravelConnector().extract(ctx)
    rel_types = set(out.rel_claim["relationship_type"].to_pylist())
    assert "state_lobbies_for" in rel_types
    assert "state_lobbied_bill" in rel_types
    # Solo lobbyist person MUST NOT be minted as an organization!
    org_names = set(
        r["canonical_name"]
        for r in out.entity_obs.to_pylist()
        if r["entity_kind"] == "organization"
    )
    assert "Marcus Sterling" not in org_names
    assert "Pacific Clean Grid Association" in org_names


def test_pudl_ex21_existing_base_sub_emits_alias_not_competing_canonical(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from tests.test_connector_pudl_ex21 import _patch_stream_3b_registries

    _patch_stream_3b_registries(monkeypatch)
    ex21_p = tmp_path / "ex21.parquet"
    pq.write_table(
        pa.Table.from_pylist(
            [
                {
                    "filename_sec10k": "0001326801-24-000010.txt",
                    "report_date": date(2024, 12, 31),
                    "parent_company_cik": "1326801",
                    "parent_company_name": "Meta Platforms, Inc.",
                    "subsidiary_company_name": "Instagram Holdings LLC",
                    "subsidiary_company_location": "Delaware",
                    "fraction_owned": 1.0,
                    "subsidiary_cik": None,
                }
            ]
        ),
        ex21_p,
    )
    # First run without base sub -> emits canonical label.
    base_dir = tmp_path / "base"
    base_dir.mkdir()
    orgs_p = base_dir / "orgs.parquet"
    ids_p = base_dir / "ids.parquet"
    pq.write_table(
        pa.Table.from_pylist(
            [{"org_id": "org:meta", "canonical_name": "Meta Platforms, Inc.", "status": "active", "audience": "publishable"}]
        ),
        orgs_p,
    )
    pq.write_table(
        pa.Table.from_pylist(
            [
                {
                    "entity_kind": "organization",
                    "source_system": "sec",
                    "source_identifier": "0001326801",
                    "org_id": "org:meta",
                    "audience": "publishable",
                    "valid_from": None,
                    "valid_through": None,
                }
            ]
        ),
        ids_p,
    )
    ctx1 = ConnectorContext(
        as_of=date(2026, 11, 22),
        input_pins={"pudl_ex21": _pin(ex21_p, "pudl_ex21")},
        base_tables={"linked/organizations": orgs_p, "linked/entity-identifiers": ids_p},
        scratch_dir=tmp_path / "s1",
        allow_tier2_mint=True,
    )
    out1 = PudlEx21Connector().extract(ctx1)
    assert out1.label_claim.num_rows == 1
    sub_key = out1.label_claim["anchor_identifier"].to_pylist()[0]
    assert out1.label_claim["label_kind"].to_pylist() == ["canonical"]

    # Now add that pudl_ex21_sub into base_tables with a slightly different canonical_name ->
    # re-running MUST emit label_kind='alias', NEVER a competing 'canonical'!
    pq.write_table(
        pa.Table.from_pylist(
            [
                {"org_id": "org:meta", "canonical_name": "Meta Platforms, Inc.", "status": "active", "audience": "publishable"},
                {"org_id": "ref_org:insta", "canonical_name": "INSTAGRAM HOLDINGS LLC", "status": "active", "audience": "publishable"},
            ]
        ),
        orgs_p,
    )
    pq.write_table(
        pa.Table.from_pylist(
            [
                {
                    "entity_kind": "organization",
                    "source_system": "sec",
                    "source_identifier": "0001326801",
                    "org_id": "org:meta",
                    "audience": "publishable",
                    "valid_from": None,
                    "valid_through": None,
                },
                {
                    "entity_kind": "organization",
                    "source_system": PUDL_EX21_SUB_SYSTEM,
                    "source_identifier": sub_key,
                    "org_id": "ref_org:insta",
                    "audience": "publishable",
                    "valid_from": None,
                    "valid_through": None,
                },
            ]
        ),
        ids_p,
    )
    ctx2 = ConnectorContext(
        as_of=date(2026, 11, 22),
        input_pins={"pudl_ex21": _pin(ex21_p, "pudl_ex21")},
        base_tables={"linked/organizations": orgs_p, "linked/entity-identifiers": ids_p},
        scratch_dir=tmp_path / "s2",
        allow_tier2_mint=True,
    )
    out2 = PudlEx21Connector().extract(ctx2)
    assert out2.label_claim["label_kind"].to_pylist() == ["alias"]


def test_plum_reuses_parent_department_person_anchor_when_subagency_resolves(tmp_path: Path) -> None:
    from spicyentities.connectors.plum import _plum_person_anchor

    plum_p = tmp_path / "plum.parquet"
    pq.write_table(
        pa.Table.from_pylist(
            [
                {
                    "position_record_id": "plum-2026-0001",
                    "agency_name": "Department of Energy",
                    "organization_name": "Office of Science",
                    "position_title": "Director",
                    "incumbent_name": "Ada Lovelace",
                    "appointment_type": "PAS",
                    "incumbent_start_date": date(2025, 2, 1),
                    "expiration_date": None,
                    "publication_date": date(2026, 1, 15),
                    "source_locator_json": '{"row": 1}',
                    "vacate_date": None,
                    "position_status": "filled",
                }
            ],
            schema=pa.schema(
                [
                    ("position_record_id", pa.string()),
                    ("agency_name", pa.string()),
                    ("organization_name", pa.string()),
                    ("position_title", pa.string()),
                    ("incumbent_name", pa.string()),
                    ("appointment_type", pa.string()),
                    ("incumbent_start_date", pa.date32()),
                    ("expiration_date", pa.date32()),
                    ("publication_date", pa.date32()),
                    ("source_locator_json", pa.string()),
                    ("vacate_date", pa.date32()),
                    ("position_status", pa.string()),
                ]
            ),
        ),
        plum_p,
    )
    orgs_p = tmp_path / "orgs.parquet"
    ppl_p = tmp_path / "people.parquet"
    ids_p = tmp_path / "ids.parquet"
    fa_p = tmp_path / "federal_agencies.parquet"
    pq.write_table(
        pa.Table.from_pylist(
            [
                {
                    "agency_id": "energy-department",
                    "canonical_name": "Department of Energy",
                    "abbreviation": "DOE",
                },
                {
                    "agency_id": "doe-osc",
                    "canonical_name": "Office of Science",
                    "abbreviation": "SC",
                },
            ]
        ),
        fa_p,
    )
    pq.write_table(
        pa.Table.from_pylist(
            [
                {"org_id": "org:doe", "canonical_name": "Department of Energy", "org_kind": "federal_agency", "status": "active", "audience": "publishable"},
                {"org_id": "org:osc", "canonical_name": "Office of Science", "org_kind": "federal_agency", "status": "active", "audience": "publishable"},
            ]
        ),
        orgs_p,
    )
    pq.write_table(
        pa.Table.from_pylist(
            [
                {
                    "person_id": "person:ada",
                    "canonical_name": "Ada Lovelace",
                    "normalized_name": "ada lovelace",
                    "primary_role": "appointed_official",
                    "status": "active",
                    "audience": "publishable",
                }
            ]
        ),
        ppl_p,
    )
    # Existing base person anchor was keyed on parent agency federal_agencies:energy-department (prior release),
    # while Office of Science now resolves more specifically to federal_agencies:doe-osc!
    existing_anchor = _plum_person_anchor(2026, "ada lovelace", ("federal_agencies", "energy-department"))
    pq.write_table(
        pa.Table.from_pylist(
            [
                {
                    "entity_kind": "organization",
                    "source_system": "federal_agencies",
                    "source_identifier": "energy-department",
                    "org_id": "org:doe",
                    "person_id": None,
                    "is_primary": True,
                    "valid_from": None,
                    "valid_through": None,
                    "audience": "publishable",
                },
                {
                    "entity_kind": "organization",
                    "source_system": "federal_agencies",
                    "source_identifier": "doe-osc",
                    "org_id": "org:osc",
                    "person_id": None,
                    "is_primary": True,
                    "valid_from": None,
                    "valid_through": None,
                    "audience": "publishable",
                },
                {
                    "entity_kind": "person",
                    "source_system": "opm_plum_appointee",
                    "source_identifier": existing_anchor,
                    "org_id": None,
                    "person_id": "person:ada",
                    "is_primary": True,
                    "valid_from": None,
                    "valid_through": None,
                    "audience": "publishable",
                },
            ],
            schema=pa.schema(
                [
                    ("entity_kind", pa.string()),
                    ("source_system", pa.string()),
                    ("source_identifier", pa.string()),
                    ("org_id", pa.string()),
                    ("person_id", pa.string()),
                    ("is_primary", pa.bool_()),
                    ("valid_from", pa.date32()),
                    ("valid_through", pa.date32()),
                    ("audience", pa.string()),
                ]
            ),
        ),
        ids_p,
    )
    ctx = ConnectorContext(
        as_of=date(2026, 11, 22),
        input_pins={"opm_plum_positions": _pin(plum_p, "opm_plum_positions")},
        base_tables={
            "linked/organizations": orgs_p,
            "linked/people": ppl_p,
            "linked/entity-identifiers": ids_p,
            "source/federal-agencies": fa_p,
        },
        scratch_dir=tmp_path / "plum_scratch",
        allow_tier2_mint=True,
    )
    out = OpmPlumConnector().extract(ctx)
    assert out.entity_obs.num_rows == 0
    assert out.rel_claim["subject_identifier"].to_pylist() == [existing_anchor]
    assert out.rel_claim["object_identifier"].to_pylist() == ["doe-osc"]

    # Schedule C (SC) row sharing the exact same name & agency as an existing opm_plum_appointee
    # MUST be held in review_queue and NEVER published onto opm_plum_appointee!
    sc_plum_p = tmp_path / "plum_sc.parquet"
    pq.write_table(
        pa.Table.from_pylist(
            [
                {
                    "position_record_id": "plum-2026-0002",
                    "agency_name": "Department of Energy",
                    "organization_name": "Office of Science",
                    "position_title": "Confidential Assistant",
                    "incumbent_name": "Ada Lovelace",
                    "appointment_type": "SC",
                    "incumbent_start_date": date(2025, 2, 1),
                    "expiration_date": None,
                    "publication_date": date(2026, 1, 15),
                    "source_locator_json": '{"row": 2}',
                    "vacate_date": None,
                    "position_status": "filled",
                }
            ],
            schema=pa.schema(
                [
                    ("position_record_id", pa.string()),
                    ("agency_name", pa.string()),
                    ("organization_name", pa.string()),
                    ("position_title", pa.string()),
                    ("incumbent_name", pa.string()),
                    ("appointment_type", pa.string()),
                    ("incumbent_start_date", pa.date32()),
                    ("expiration_date", pa.date32()),
                    ("publication_date", pa.date32()),
                    ("source_locator_json", pa.string()),
                    ("vacate_date", pa.date32()),
                    ("position_status", pa.string()),
                ]
            ),
        ),
        sc_plum_p,
    )
    sc_ctx = ConnectorContext(
        as_of=date(2026, 11, 22),
        input_pins={"opm_plum_positions": _pin(sc_plum_p, "opm_plum_positions")},
        base_tables={
            "linked/organizations": orgs_p,
            "linked/people": ppl_p,
            "linked/entity-identifiers": ids_p,
            "source/federal-agencies": fa_p,
        },
        scratch_dir=tmp_path / "plum_sc_scratch",
        allow_tier2_mint=True,
    )
    sc_out = OpmPlumConnector().extract(sc_ctx)
    assert sc_out.rel_claim.num_rows == 0
    assert sc_out.judgement_or_queue.num_rows == 1
    assert sc_out.judgement_or_queue["category"].to_pylist() == ["opm-plum-schedule-c"]


def test_p0_1_sec_adv_blocks_mis_coded_de_fe_humans_estates_and_disclaimers() -> None:
    """P0-1 planted negative & positive controls for SEC Form ADV Schedule A/B DE/FE owners."""
    from spicyentities.connectors.sec_capital import (
        _is_adv_disguised_individual_or_disclaimer,
        _is_adv_trust_or_estate,
        _is_confirmed_adv_institution_name,
    )

    # Planted negative controls: mis-coded humans, honorifics (incl. glued/embedded), estates, disclaimers.
    human_negatives = [
        ("HETU, DANIEL", "OWNER"),
        ("MARSDEN, JOHN R.", "DIRECTOR"),
        ("DORSEY, MARY D", "SHAREHOLDER"),
        ("MCGOWAN, NEIL, CIARAN", "MANAGING DIRECTOR"),
        ("MR. BANOMYONG, SMITH", "OWNER"),
        ("MS.SAIKEO, PINKEO", "SHAREHOLDER"),
        ("KWUNCHAITHUNYA MR. SURABHON", "DIRECTOR"),
        ("DANNY CALVIN HILLIARD", "CEO"),
        ("CHRISTOPHER HEINZ", "TRUSTEE"),
        ("DEVON ARCHER", "MANAGING DIRECTOR"),
        ("STACEY BLANCHARD RICKS", "OWNER"),
        ("SCOT L. HUNTER", "OWNER"),
        ("LT GEN BOBBY BOSWELL", "DIRECTOR"),
        ("BELDIN, ANDREW, E.", 'PRINCIPAL (NOTE, "ENTITY" IS AN INDIVIDUAL - ONLINE FORM DID NOT PROVIDE "INDIVIDUAL" OPTION)'),
        ("MINORITY SHARE HOLDERS (60 SENIOR EMPLOYEES OF CANDRIAM-NAMES CAN NOT BE DISCLOSED FOR CONFIDENTIALITY & DATA PROTECTION REASONS", "SHAREHOLDER"),
        ("GRAY, ELDRIDGE, FULLER AND BASTANI, ALI, KEVIN AS MANAGING MEMBERS OF BLACKOAK, GP LLC", "MANAGING MEMBER"),
    ]
    for name, title in human_negatives:
        assert not _is_confirmed_adv_institution_name(name), f"Must NOT confirm as institution: {name!r}"
        assert _is_adv_disguised_individual_or_disclaimer(name, title_or_status=title), (
            f"Must catch as disguised individual/disclaimer: {name!r}"
        )

    # Planted estate/trust negative controls: NEVER publishable!
    for estate_name in (
        "SUCCESSION OF PHILIP J DORSEY, MARY D DORSEY INDEPENDENT EXECUTRIX",
        "ALFRED G. BISSET ESTATE",
        "ANDREW S. OSBORNE, TTE ANDREW STEVEN OSBORNE AND LINDSEY DEANN OSBORNE REV TR U/A 7-1-10",
        "GABRIEL M. AND MARTA C. BUSTAMANTE, AS TENANTS BY THE ENTIRETY",
    ):
        assert _is_adv_trust_or_estate(estate_name), estate_name
        assert not _is_confirmed_adv_institution_name(estate_name), estate_name

    # Planted positive controls: real corporate/LP/LLC/foreign institutional owners MUST pass!
    for inst_name in (
        "APOLLO ADVISORS IX, L.P.",
        "ADREM Y, LLC",
        "AEGON INTERNATIONAL B.V.",
        "ABU DHABI INVESTMENT AUTHORITY",
        "ALERUS FINANCIAL, N.A.",
        "62 INVERNESS PARTICIPACIONES, S.L.",
        "AZOR S.À R.L.",
        "BAILLIE GIFFORD & CO",
    ):
        assert _is_confirmed_adv_institution_name(inst_name), f"Should confirm institution: {inst_name!r}"
        assert not _is_adv_disguised_individual_or_disclaimer(inst_name, title_or_status="OWNER"), inst_name


def test_p0_2_state_lobbying_blocks_ca_corruption_self_loops_orgs_in_people_and_bad_dates(
    tmp_path: Path,
) -> None:
    """P0-2 planted negative controls: CA F615/F635/F602 corruption, self-loops, orgs in people, CO parens, bad dates."""
    from spicyentities.connectors.state_lobbying_and_travel import (
        _clean_lobbyist_person_name,
        _is_valid_lobbyist_person_name,
        _self_loop_org_key,
    )

    # CO/TX/CA trailing & pre-comma parenthetical stripping
    assert _clean_lobbyist_person_name("Gerber, Lynn (Americans For Prosperity)") == "Gerber, Lynn"
    assert _clean_lobbyist_person_name("Martin, James M. (Mr.)") == "Martin, James M."
    assert _clean_lobbyist_person_name("Willens (Vice President), Todd") == "Willens, Todd"
    assert _clean_lobbyist_person_name("BROADHURST (ECI), AMY Z") == "BROADHURST, AMY Z"
    assert _clean_lobbyist_person_name("Green Turner, Joan Andrew (J. Andrew Green & Assoc., Inc.)") == "Green Turner, Joan Andrew"
    assert _self_loop_org_key("C.N.P.A. SERVICES, INC.") == _self_loop_org_key("C.N.P.A SERVICES INC.")
    assert _self_loop_org_key("AMERICAN CANCER SOCIETY CANCER ACTION NETWORK, INC.") == _self_loop_org_key(
        "AMERICAN CANCER SOCIETY CANCER ACTION NETWORK, INC"
    )

    # Planted non-person orgs/cities/firms/digits that MUST NOT enter people.parquet!
    for non_person in (
        "Tejon Ranchcorp",
        "MODESTO, CITY OF",
        "ALAMEDA COUNTY",
        "S.C. JOHNSON & SON",
        "BOEHRINGER INGELHEIM",
        "WYETH",
        "YES ON 1A COALITION",
        "PNW Public Affairs, L.L.C.",
        "Dewey Square Group",
        "GORDON THOMAS HONEYWELL GOVERNMENTAL AFFAIRS",
        "BRANDEBERRY MCKENNA PUBLIC AFFAIRS",
        "Abdul0786",
        "89881 FORD",
    ):
        assert not _is_valid_lobbyist_person_name(non_person), f"Org leaked into lobbyist person check: {non_person!r}"

    # Positive controls: real human lobbyists MUST pass!
    for real_person in ("Gerber, Lynn (Americans For Prosperity)", "Stanley O. Van Vleck", "Elena Vance"):
        assert _is_valid_lobbyist_person_name(real_person), f"Real lobbyist rejected: {real_person!r}"

    # Full connector extract negative controls:
    # 1. CA F615 with client_or_employer_id == lobbyist_id -> MUST emit state_lobbyist_at ONLY, ZERO state_lobbies_for!
    # 2. CA F635 employer form -> MUST NOT mint org as state_lobbyist person or emit state_lobbies_for!
    # 3. Exact-same-name self-loop across slob-firm / slob-client -> MUST be suppressed!
    # 4. Impossible dates (0007-04-25 / 6465-05-01) -> MUST be clamped to reporting_year [1970, as_of+5]!
    reg_pq = tmp_path / "state_lobbying_registrations.parquet"
    pq.write_table(
        pa.Table.from_pylist(
            [
                {
                    "jurisdiction": "US-CA",
                    "reporting_year": "2024",
                    "registration_id": "CA-1",
                    "level_or_type": "F615",
                    "lobbyist_id": "1436863",
                    "lobbyist_name": "Kenneth Fahrman",
                    "firm_name": "Monroe Capital Management Advisors, LLC",
                    "client_or_employer_id": "1436863",
                    "client_or_employer_name": "Cerberus Capital Management, L.P.",
                    "filing_date": "0007-04-25",
                },
                {
                    "jurisdiction": "US-CA",
                    "reporting_year": "2024",
                    "registration_id": "CA-2",
                    "level_or_type": "F635",
                    "lobbyist_id": "E12345",
                    "lobbyist_name": "MODESTO, CITY OF",
                    "firm_name": "0.00",
                    "client_or_employer_id": "E12345",
                    "client_or_employer_name": "0.00",
                    "filing_date": "6465-05-01",
                },
                {
                    "jurisdiction": "US-WA",
                    "reporting_year": "2024",
                    "registration_id": "WA-SELF",
                    "level_or_type": "employment_registration",
                    "lobbyist_id": "55501",
                    "lobbyist_name": "Jane Doe",
                    "firm_name": "Acme Advocacy Group LLC",
                    "client_or_employer_id": "99901",
                    "client_or_employer_name": "Acme Advocacy Group, LLC",
                    "filing_date": "2024-03-01",
                },
                {
                    "jurisdiction": "US-CO",
                    "reporting_year": "2025",
                    "registration_id": "CO-1",
                    "level_or_type": "Professional",
                    "lobbyist_id": "2025001",
                    "lobbyist_name": "Gerber, Lynn (Americans For Prosperity)",
                    "firm_name": "Americans For Prosperity Foundation",
                    "client_or_employer_id": "",
                    "client_or_employer_name": "",
                    "filing_date": "2025-01-15",
                },
            ]
        ),
        reg_pq,
    )
    ctx = ConnectorContext(
        as_of=date(2026, 12, 24),
        input_pins={"state_lobbying:reg": _pin(reg_pq, "state_lobbying_registrations")},
        base_tables={},
        scratch_dir=tmp_path / "scratch_p02",
        allow_tier2_mint=True,
    )
    out = StateLobbyingAndTravelConnector().extract(ctx)
    rels = out.rel_claim.to_pylist()
    obs = out.entity_obs.to_pylist()

    # Zero fabricated CA F615 or WA self-loop state_lobbies_for edges!
    assert [r for r in rels if r["relationship_type"] == "state_lobbies_for"] == []
    # People minted strictly exclude MODESTO, CITY OF, and strip CO parentheticals!
    people_names = {r["canonical_name"] for r in obs if r["entity_kind"] == "person"}
    assert "MODESTO, CITY OF" not in people_names
    assert "Gerber, Lynn" in people_names
    assert "Gerber, Lynn (Americans For Prosperity)" not in people_names
    assert "Kenneth Fahrman" in people_names
    # Every emitted date is strictly within [1970-01-01, 2031-12-31]!
    for r in rels:
        assert date(1970, 1, 1) <= r["valid_from"] <= date(2031, 12, 31)
        if r["valid_through"] is not None:
            assert date(1970, 1, 1) <= r["valid_through"] <= date(2031, 12, 31)


def test_p1_2_courtlistener_real_cluster_dates_and_no_dump_date_fabrication(tmp_path: Path) -> None:
    """P1-2: panel_colleague_of uses real cluster date_filed; undated educated_at/panels NEVER stamp dump_date or leave valid_through=NULL."""
    from spicyentities.connectors.courtlistener_institutional import CourtListenerInstitutionalConnector

    sch_p = tmp_path / "schools.parquet"
    edu_p = tmp_path / "edus.parquet"
    pan_p = tmp_path / "panels.parquet"
    clu_p = tmp_path / "clusters.parquet"

    pq.write_table(
        pa.Table.from_pylist(
            [{"school_id": "10", "name": "Yale Law School", "ein": None, "is_alias_of_id": None}]
        ),
        sch_p,
    )
    pq.write_table(
        pa.Table.from_pylist(
            [
                # Undated education for judge deceased in 1906 with dump_date 2026-09-30!
                {
                    "education_id": "e1",
                    "person_id": "1001",
                    "school_id": "10",
                    "degree_year": None,
                    "degree_level": "llb",
                    "degree_detail": "LL.B.",
                    "dump_date": date(2026, 9, 30),
                },
                # Judge with BOTH dated (1970) and undated duplicate row at same school -> merged into dated row!
                {
                    "education_id": "e2",
                    "person_id": "1002",
                    "school_id": "10",
                    "degree_year": 1970,
                    "degree_level": "jd",
                    "degree_detail": "J.D.",
                    "dump_date": date(2026, 9, 30),
                },
                {
                    "education_id": "e3",
                    "person_id": "1002",
                    "school_id": "10",
                    "degree_year": None,
                    "degree_level": "ba",
                    "degree_detail": "B.A.",
                    "dump_date": date(2026, 9, 30),
                },
            ]
        ),
        edu_p,
    )
    pq.write_table(
        pa.Table.from_pylist(
            [
                {"cluster_id": "500", "person_id": "1001", "dump_date": date(2026, 9, 30)},
                {"cluster_id": "500", "person_id": "1002", "dump_date": date(2026, 9, 30)},
                {"cluster_id": "501", "person_id": "1001", "dump_date": date(2026, 9, 30)},
                {"cluster_id": "501", "person_id": "1002", "dump_date": date(2026, 9, 30)},
            ]
        ),
        pan_p,
    )
    pq.write_table(
        pa.Table.from_pylist(
            [
                {"cluster_id": "500", "date_filed": date(1962, 4, 15)},
                {"cluster_id": "501", "date_filed": date(1971, 11, 2)},
            ]
        ),
        clu_p,
    )

    conn = CourtListenerInstitutionalConnector()
    # 1. With court_opinion_clusters -> exact min..max date_filed!
    out = conn.extract(
        ConnectorContext(
            as_of=date(2026, 12, 24),
            base_tables={},
            scratch_dir=tmp_path / "cl_s1",
            input_pins={
                "court_people_schools": _pin(sch_p, "court_people_schools"),
                "court_people_educations": _pin(edu_p, "court_people_educations"),
                "court_opinion_cluster_panels": _pin(pan_p, "court_opinion_cluster_panels"),
                "court_opinion_clusters": _pin(clu_p, "court_opinion_clusters"),
            },
        )
    )
    rels = out.rel_claim.to_pylist()
    pan = [r for r in rels if r["relationship_type"] == "panel_colleague_of"][0]
    assert pan["valid_from"] == date(1962, 4, 15)
    assert pan["valid_through"] == date(1971, 11, 2)
    assert pan["validity_basis"] == "observed_span"

    edus = {r["subject_identifier"]: r for r in rels if r["relationship_type"] == "educated_at"}
    assert len(edus) == 2
    # Undated judge 1001 NEVER gets dump_date (2026-09-30) and NEVER gets valid_through=None!
    assert edus["1001"]["valid_from"] != date(2026, 9, 30)
    assert edus["1001"]["valid_through"] is not None
    assert edus["1001"]["validity_basis"] == "snapshot"
    assert "date_unknown=true" in (edus["1001"]["role_detail"] or "")
    # Multi-degree judge 1002 merged undated B.A. into dated 1970 J.D. row!
    assert edus["1002"]["valid_from"] == date(1970, 1, 1)
    assert edus["1002"]["valid_through"] == date(1970, 12, 31)
    assert edus["1002"]["observation_count"] == 2

    # 2. Without court_opinion_clusters -> panel_colleague_of NEVER stamps dump_date 2026-09-30!
    out_no_clu = conn.extract(
        ConnectorContext(
            as_of=date(2026, 12, 24),
            base_tables={},
            scratch_dir=tmp_path / "cl_s2",
            input_pins={"court_opinion_cluster_panels": _pin(pan_p, "court_opinion_cluster_panels")},
        )
    )
    pan_fb = out_no_clu.rel_claim.to_pylist()[0]
    assert pan_fb["valid_from"] != date(2026, 9, 30)
    assert pan_fb["validity_basis"] == "snapshot"
    assert "date_unknown=true" in (pan_fb["role_detail"] or "")


def test_p1_3_search_entities_excludes_matching_alias_in_both_builders_and_audit(tmp_path: Path) -> None:
    """P1-3 (P5 D6): matching_alias labels must NEVER enter public search_entities."""
    from spicyentities.publish_public import build_search_entities_table
    from spicyentities.search_export import write_search_entities_duckdb

    orgs = pa.Table.from_pylist(
        [
            {
                "org_id": "org:0000000000000001",
                "canonical_name": "Acme Corp",
                "org_kind": "company",
                "state": "VA",
                "status": "active",
                "audience": "publishable",
            }
        ]
    )
    ppl = pa.Table.from_pylist(
        [],
        schema=pa.schema(
            [
                ("person_id", pa.string()),
                ("canonical_name", pa.string()),
                ("primary_role", pa.string()),
                ("status", pa.string()),
                ("audience", pa.string()),
            ]
        ),
    )
    labels = pa.Table.from_pylist(
        [
            {
                "entity_id": "org:0000000000000001",
                "entity_kind": "organization",
                "label_kind": "canonical",
                "label": "Acme Corp",
                "tenure": 0,
            },
            {
                "entity_id": "org:0000000000000001",
                "entity_kind": "organization",
                "label_kind": "alias",
                "label": "Acme Corporation",
                "tenure": 0,
            },
            {
                "entity_id": "org:0000000000000001",
                "entity_kind": "organization",
                "label_kind": "matching_alias",
                "label": "acme_internal_token",
                "tenure": 0,
            },
        ]
    )
    py_tbl, py_stats = build_search_entities_table(orgs, labels, ppl)
    py_lkinds = [r["label_kind"] for r in py_tbl.to_pylist() if r["source_id"] == "entity_labels"]
    assert "matching_alias" not in py_lkinds
    assert set(py_lkinds) == {"canonical", "alias"}

    from spicyentities.publish_public import _audit_search_entities_parquet

    duck_dir = tmp_path / "search_duck"
    duck_meta = write_search_entities_duckdb(orgs, labels, ppl, duck_dir)
    duck_tbl = pq.read_table(duck_meta["path"])
    duck_lkinds = [r["label_kind"] for r in duck_tbl.to_pylist() if r["source_id"] == "entity_labels"]
    assert "matching_alias" not in duck_lkinds
    assert set(duck_lkinds) == {"canonical", "alias"}
    assert duck_meta["rows"] == py_stats["rowsTotal"]

    # Fail-closed audit must flag a Parquet file containing a planted matching_alias row.
    bad_rows = duck_tbl.to_pylist()
    planted = dict(next(r for r in bad_rows if r["source_id"] == "entity_labels"))
    planted["member_key"] = "org:0000000000000001@matching_alias@acme_internal_token"
    planted["label_kind"] = "matching_alias"
    planted["label"] = "acme_internal_token"
    bad_path = tmp_path / "bad_search.parquet"
    pq.write_table(pa.Table.from_pylist([*bad_rows, planted], schema=duck_tbl.schema), bad_path)
    _, violations = _audit_search_entities_parquet(
        bad_path,
        pub_orgs_set=frozenset({"org:0000000000000001"}),
        pub_people_set=frozenset(),
        orgs_rows=1,
        people_rows=0,
        labels_rows=3,
        require_zstd_and_sort=False,
    )
    assert any("matching_alias" in v for v in violations), f"Expected matching_alias violation, got: {violations}"


def test_p2_1_gleif_rr_rejects_bogus_pre_1900_fund_dates() -> None:
    """P2-1: GLEIF RR date parser rejects bogus year-0010 / 1010 / 1500 fund dates."""
    from spicyentities.connectors.gleif_rr import _parse_iso_date

    assert _parse_iso_date("0010-12-06", min_year=1900) is None
    assert _parse_iso_date("1010-12-06", min_year=1900) is None
    assert _parse_iso_date("1500-01-01", min_year=1900) is None
    assert _parse_iso_date("2021-05-14", min_year=1900) == date(2021, 5, 14)
    assert _parse_iso_date("1824-01-01", min_year=1800) == date(1824, 1, 1)
    assert _parse_iso_date("2027-06-01", min_year=1900, max_date=date(2026, 12, 24)) is None


def test_resolver_pack_two_pass_spill_reproducible_under_tight_memory(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Gate 8 scale regression: resolver_pack splits JOIN and ORDER BY across spilled Parquet passes."""
    from spicyentities.resolver import Resolver
    from spicyentities.resolver_pack import build as build_resolver_pack
    from tests.test_resolver import export as build_public_fixture

    pub_dir = tmp_path / "public"
    pin = build_public_fixture(pub_dir)

    pack_default = tmp_path / "pack_default"
    res_default = build_resolver_pack(pub_dir, pack_default, publication_sha256=pin)

    monkeypatch.setenv("SPICYENTITIES_RESOLVER_DUCKDB_MEMORY_LIMIT", "256MB")
    monkeypatch.setenv("SPICYENTITIES_RESOLVER_DUCKDB_MAX_TEMP", "4GB")
    pack_tight = tmp_path / "pack_tight"
    res_tight = build_resolver_pack(pub_dir, pack_tight, publication_sha256=pin)

    assert res_tight["sealSha256"] == res_default["sealSha256"]
    assert res_tight["sha256"] == res_default["sha256"]
    with Resolver(pack_tight, seal_sha256=res_tight["sealSha256"]) as r:
        assert r.resolve("Hart InterCivic")["entity_id"] == "org:a"
        assert r.resolve(source_system="sam", source_identifier="ACTIVE")["entity_id"] == "org:b"
