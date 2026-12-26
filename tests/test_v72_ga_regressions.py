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
    import inspect

    from spicyentities import build, entity_graph, publish_public

    assert SEED_VERSION == "seed-v73"
    assert "phase_cache_dir" in inspect.signature(build.build_seed_release).parameters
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


def test_gate_a_sec_capital_end_to_end_extract_privacy_and_corporate_preservation(
    tmp_path: Path,
) -> None:
    """Gate A Findings 1, 2 & 9: end-to-end SecCapitalConnector().extract() blocks ALL disguised-person/couple
    bypasses while preserving matched base corps, Mr./Dr. corporate brands, commercial real estate, and DACs."""
    from decimal import Decimal

    from spicyentities.connectors.sec_capital import SecCapitalConnector

    base_dir = tmp_path / "base"
    base_dir.mkdir(parents=True, exist_ok=True)
    orgs_p = base_dir / "organizations.parquet"
    ids_p = base_dir / "entity-identifiers.parquet"
    pq.write_table(
        pa.Table.from_pylist(
            [
                {
                    "org_id": "org:0000000000000101",
                    "canonical_name": "Goldman Sachs",
                    "normalized_name": "goldman sachs",
                    "org_kind": "sec_registrant",
                    "state": "NY",
                    "country": "US",
                    "status": "active",
                    "audience": "publishable",
                },
                {
                    "org_id": "org:0000000000000102",
                    "canonical_name": "Acme Target Adviser LLC",
                    "normalized_name": "acme target adviser llc",
                    "org_kind": "investment_adviser",
                    "state": "NY",
                    "country": "US",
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
                    "org_id": "org:0000000000000101",
                    "person_id": None,
                    "source_system": "sec",
                    "source_identifier": "0000886982",
                    "valid_from": date(2000, 1, 1),
                    "valid_through": None,
                    "is_primary": True,
                    "audience": "publishable",
                },
                {
                    "entity_kind": "organization",
                    "org_id": "org:0000000000000102",
                    "person_id": None,
                    "source_system": "sec_crd",
                    "source_identifier": "401001",
                    "valid_from": date(2020, 1, 1),
                    "valid_through": None,
                    "is_primary": True,
                    "audience": "publishable",
                },
            ]
        ),
        ids_p,
    )

    firms_p = tmp_path / "sec_adv_firms.parquet"
    pq.write_table(
        pa.Table.from_pylist(
            [
                {
                    "crd_number": "401001",
                    "adv_file_number": "801-401001",
                    "adviser_type": "RIA",
                    "legal_name": "Acme Target Adviser LLC",
                    "dba_name": None,
                    "cik": None,
                    "lei": None,
                    "state": "NY",
                    "country": "US",
                }
            ]
        ),
        firms_p,
    )

    blocked_names = [
        "SMITH, JOHN AS OWNER",
        "SA, THOMAS A",
        "KIM, SE",
        "JONES, JOHN NV",
        "BANK, ROBERT",
        "BOARD, JOHN",
        "A.B. JONES",
        "S.A. SMITH",
        "L.P. WILLIAMS",
        "JOHN & MARY SMITH",
        "ROBERT & SUSAN WILLIAMS",
        "ANNUAL REPORT",
    ]
    preserved_t2_names = [
        ("DE", "MR. COOPER GROUP INC."),
        ("DE", "DR. PEPPER SNAPPLE GROUP, INC."),
        ("FE", "DR. REDDY'S LABORATORIES LTD."),
        ("DE", "BLACKSTONE REAL ESTATE PARTNERS IX, L.P."),
        ("DE", "HINES REAL ESTATE HOLDINGS LLC"),
        ("FE", "BLACKROCK IRELAND DAC"),
    ]
    trust_names = [
        "ALFRED G. BISSET ESTATE",
        "JOHN DOE REAL ESTATE FAMILY TRUST",
    ]

    sched_rows: list[dict[str, object]] = []
    idx = 0
    for nm in blocked_names:
        idx += 1
        sched_rows.append(
            {
                "crd_number": "401001",
                "owner_type_code": "DE",
                "owner_org_name": nm,
                "owner_crd_number": None,
                "owner_record_sha256": f"{idx:064x}",
                "ownership_code_raw": "C",
                "ownership_range": "25%-50%",
                "ownership_min_pct": Decimal("25.00"),
                "ownership_max_pct": Decimal("50.00"),
                "control_person": True,
                "is_natural_person": False,
                "title_or_status": "OWNER",
                "observed_at": "2026-12-20T00:00:00Z",
            }
        )
    # Base corporation match (bare well-known name with OWNER title -> must resolve to base sec:0000886982!)
    idx += 1
    sched_rows.append(
        {
            "crd_number": "401001",
            "owner_type_code": "DE",
            "owner_org_name": "GOLDMAN SACHS",
            "owner_crd_number": None,
            "owner_record_sha256": f"{idx:064x}",
            "ownership_code_raw": "E",
            "ownership_range": ">=75%",
            "ownership_min_pct": Decimal("75.00"),
            "ownership_max_pct": Decimal("100.00"),
            "control_person": True,
            "is_natural_person": False,
            "title_or_status": "OWNER",
            # Future observed_at to verify clamp to ctx.as_of!
            "observed_at": "2027-06-15T00:00:00Z",
        }
    )
    for otype, nm in preserved_t2_names:
        idx += 1
        sched_rows.append(
            {
                "crd_number": "401001",
                "owner_type_code": otype,
                "owner_org_name": nm,
                "owner_crd_number": None,
                "owner_record_sha256": f"{idx:064x}",
                "ownership_code_raw": "D",
                "ownership_range": "50%-75%",
                "ownership_min_pct": Decimal("50.00"),
                "ownership_max_pct": Decimal("75.00"),
                "control_person": True,
                "is_natural_person": False,
                "title_or_status": "OWNER",
                "observed_at": "2027-03-01T00:00:00Z",
            }
        )
    for nm in trust_names:
        idx += 1
        sched_rows.append(
            {
                "crd_number": "401001",
                "owner_type_code": "DE",
                "owner_org_name": nm,
                "owner_crd_number": None,
                "owner_record_sha256": f"{idx:064x}",
                "ownership_code_raw": "C",
                "ownership_range": "25%-50%",
                "ownership_min_pct": Decimal("25.00"),
                "ownership_max_pct": Decimal("50.00"),
                "control_person": True,
                "is_natural_person": False,
                "title_or_status": "TRUSTEE",
                "observed_at": "2026-12-20T00:00:00Z",
            }
        )

    sched_p = tmp_path / "sec_adv_schedule_a.parquet"
    pq.write_table(pa.Table.from_pylist(sched_rows), sched_p)

    as_of = date(2026, 12, 24)
    conn = SecCapitalConnector()
    out = conn.extract(
        ConnectorContext(
            as_of=as_of,
            base_tables={"linked/organizations": orgs_p, "linked/entity-identifiers": ids_p},
            scratch_dir=tmp_path / "sec_cap_s",
            input_pins={
                "sec_adv_firms": _pin(firms_p, "sec_crd"),
                "sec_adv_schedule_a": _pin(sched_p, "sec_crd"),
            },
            allow_tier2_mint=True,
        )
    )

    obs = out.entity_obs.to_pylist()
    rels = out.rel_claim.to_pylist()
    jq = out.judgement_or_queue.to_pylist()

    pub_owner_names = {
        r["canonical_name"] for r in obs if r["role_or_kind"] == "sec_adv_owner" and r["audience"] == "publishable"
    }
    trust_obs_names = {
        r["canonical_name"]
        for r in obs
        if r["role_or_kind"] == "sec_reporting_trust" and r["audience"] == "internal_evidence_only"
    }
    all_obs_names = {r["canonical_name"] for r in obs}

    # 1. ALL blocked disguised-person / couple / bare-2-letter bypasses stay OUT of entity_obs and route to held queue!
    for bad in blocked_names:
        assert bad not in all_obs_names, f"Blocked name leaked to entity_obs: {bad!r}"
    held_indiv = [r for r in jq if r["category"] == "sec-adv-individual-owner-held"]
    assert len(held_indiv) == len(blocked_names)

    # 2. ALL preserved corporate brands / commercial real estate / DACs mint publishable sec_adv_owner!
    for _otype, good in preserved_t2_names:
        assert good in pub_owner_names, f"Legitimate institution misrouted: {good!r}"

    # 3. GOLDMAN SACHS resolved BEFORE uncorroborated individual hold -> publishable edge on sec:0000886982!
    assert any(
        r["relationship_type"] == "sec_adv_direct_owner_of"
        and r["subject_system"] == "sec"
        and r["subject_identifier"] == "0000886982"
        and r["audience"] == "publishable"
        for r in rels
    )

    # 4. Personal estate & real-estate family trust stay strictly internal_evidence_only!
    for tr in trust_names:
        assert tr in trust_obs_names, f"Expected internal sec_reporting_trust for {tr!r}"
        assert tr not in pub_owner_names

    # 5. Future observed_at timestamps clamped to ctx.as_of (2026-12-24)!
    assert all(r["valid_from"] <= as_of for r in rels if r["valid_from"] is not None)


def test_gate_a_state_lobbying_allowlist_surnames_acronyms_and_no_orphan_self_loops(
    tmp_path: Path,
) -> None:
    """Gate A Findings 3 & 8: surname allow, P.A./P.C. initials, ANNUAL REPORT rejection, acronym-only folding,
    CA F602 allowlist, zero orphan self-loop orgs, and cleaned lob_nm in state_official_dual_employment."""
    from spicyentities.connectors.state_lobbying_and_travel import (
        StateLobbyingAndTravelConnector,
        _is_valid_lobbyist_person_name,
        _is_valid_state_lobbying_org,
        _self_loop_org_key,
    )

    # Common personal names/surnames & middle initials MUST remain valid human lobbyists!
    for valid_person in (
        "Austin, John",
        "Washington, George",
        "Smith, P. A.",
        "Johnson, P. C.",
        "John P. A. Smith",
        "House, Rebecca",
        "Law, Sarah",
        "Power, Michael",
        "Bank, David",
        "Dewey, Thomas",
        "Denver, John",
        "Press, Rachel",
        "Son, Min",
    ):
        assert _is_valid_lobbyist_person_name(valid_person), f"Valid person falsely blocked: {valid_person!r}"

    # Document titles like ANNUAL REPORT must not mint as orgs.
    assert not _is_valid_state_lobbying_org("ANNUAL REPORT", is_client=True)
    # Geographic parentheticals must NOT fold together, while uppercase acronyms do.
    assert _self_loop_org_key("Acme Corp (California)") != _self_loop_org_key("Acme Corp (Texas)")
    assert _self_loop_org_key("American Widget Association (AWA)") == _self_loop_org_key(
        "American Widget Association"
    )

    # Build minimal base tables with an OpenStates official for dual-employment check.
    base_dir = tmp_path / "base"
    base_dir.mkdir(parents=True, exist_ok=True)
    ppl_p = base_dir / "people.parquet"
    ids_p = base_dir / "entity-identifiers.parquet"
    pq.write_table(
        pa.Table.from_pylist(
            [
                {
                    "person_id": "person:0000000000000701",
                    "canonical_name": "Jane Official",
                    "primary_role": "state_legislator",
                    "state": "CO",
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
                    "entity_kind": "person",
                    "person_id": "person:0000000000000701",
                    "org_id": None,
                    "source_system": "ocd_person",
                    "source_identifier": "ocd-person/11111111-2222-3333-4444-555555555555",
                    "valid_from": date(2020, 1, 1),
                    "valid_through": None,
                    "audience": "publishable",
                }
            ]
        ),
        ids_p,
    )

    slob_p = tmp_path / "state_lobbying_gate_a.parquet"
    pq.write_table(
        pa.Table.from_pylist(
            [
                # 1) CA unknown form F999 -> rejected by F602 allowlist!
                {
                    "record_id": "r1",
                    "level_or_type": "F999",
                    "state_code": "CA",
                    "filing_year": 2024,
                    "period_start": date(2024, 1, 1),
                    "period_end": date(2024, 12, 31),
                    "lobbyist_id": None,
                    "lobbyist_name": None,
                    "firm_id": "f1",
                    "firm_name": "Alpha Lobbying Group LLC",
                    "client_or_employer_id": "c1",
                    "client_or_employer_name": "Beta Widgets Inc",
                    "official_dual_role": None,
                    "ocd_person_id": None,
                },
                # 2) CA F602 legitimate firm->client authorization -> admitted!
                {
                    "record_id": "r2",
                    "level_or_type": "F602",
                    "state_code": "CA",
                    "filing_year": 2024,
                    "period_start": date(2024, 1, 1),
                    "period_end": date(2024, 12, 31),
                    "lobbyist_id": None,
                    "lobbyist_name": None,
                    "firm_id": "f2",
                    "firm_name": "Capitol Advocates LLC",
                    "client_or_employer_id": "c2",
                    "client_or_employer_name": "Pacific Energy Corp",
                    "official_dual_role": None,
                    "ocd_person_id": None,
                },
                # 3) Suppressed self-loop via identical firm & client normalized key -> ZERO orphan entity_obs!
                {
                    "record_id": "r3",
                    "level_or_type": "F602",
                    "state_code": "CA",
                    "filing_year": 2024,
                    "period_start": date(2024, 1, 1),
                    "period_end": date(2024, 12, 31),
                    "lobbyist_id": None,
                    "lobbyist_name": None,
                    "firm_id": "f3",
                    "firm_name": "Orphan Self Loop Holdings, Inc.",
                    "client_or_employer_id": "c3",
                    "client_or_employer_name": "Orphan Self Loop Holdings Inc (OSLH)",
                    "official_dual_role": None,
                    "ocd_person_id": None,
                },
                # 4) Dual-employment row with parenthetical employer tag in lobbyist_name -> cleaned & matched!
                {
                    "record_id": "r4",
                    "level_or_type": "REG",
                    "state_code": "CO",
                    "filing_year": 2024,
                    "period_start": date(2024, 1, 1),
                    "period_end": date(2024, 12, 31),
                    "lobbyist_id": "l4",
                    "lobbyist_name": "Jane Official (Mountain Policy LLC)",
                    "firm_id": "f4",
                    "firm_name": "Mountain Policy LLC",
                    "client_or_employer_id": None,
                    "client_or_employer_name": None,
                    "official_dual_role": "State Representative",
                    "ocd_person_id": None,
                },
            ]
        ),
        slob_p,
    )

    conn = StateLobbyingAndTravelConnector()
    out = conn.extract(
        ConnectorContext(
            as_of=date(2026, 12, 24),
            base_tables={"linked/people": ppl_p, "linked/entity-identifiers": ids_p},
            scratch_dir=tmp_path / "slob_s",
            input_pins={"state_lobbying": _pin(slob_p, "state_lobbying")},
            allow_tier2_mint=True,
        )
    )
    obs_names = {r["canonical_name"] for r in out.entity_obs.to_pylist()}
    rels = out.rel_claim.to_pylist()
    slob_for = [r for r in rels if r["relationship_type"] == "state_lobbies_for"]
    dual_rels = [r for r in rels if r["relationship_type"] == "state_official_dual_employment"]

    assert len(slob_for) == 1
    assert "Alpha Lobbying Group LLC" not in obs_names
    assert "Orphan Self Loop Holdings, Inc." not in obs_names
    assert "Orphan Self Loop Holdings Inc (OSLH)" not in obs_names
    assert len(dual_rels) == 1
    assert dual_rels[0]["subject_identifier"] == "ocd-person/11111111-2222-3333-4444-555555555555"


def test_gate_a_as_of_validation_event_cutoff_and_stage4d_reissued_match_retirement(
    tmp_path: Path,
) -> None:
    """Gate A Finding 4: as_of strict validation, event_cutoff_date preservation, and Stage 4D retiring
    stale base_matches when a time-scoped identifier expires or is re-issued to another entity."""
    from datetime import datetime

    from spicyentities.base_snapshot import freeze_base_snapshot, load_base_snapshot
    from spicyentities.build import build_seed_release, write_catalog_declarations
    from spicyentities.connector_engine import EngineOptions, run_connectors
    from spicyentities.fixtures import write_fixture_ledger
    from tests.test_connector_engine import _OfflineDdkBackend

    root = tmp_path.resolve()
    project = write_catalog_declarations(root / "datamap")
    write_fixture_ledger(root / "ledger")
    fake_docspec = root / "mock-docspec"
    fake_docspec.write_text("#!/bin/sh\nexit 0\n", encoding="utf-8")
    fake_docspec.chmod(0o755)
    class _CapturingBackend(_OfflineDdkBackend):
        def __init__(self) -> None:
            self.recorded_parameters: list[dict[str, object]] = []

        def execute_job(
            self,
            docspec_bin: str,
            limits: object,
            *,
            evidence_dir: Path,
            timeout: int,
            job_spec: dict[str, object],
            input_digests: object,
            spec_path: Path,
        ) -> dict[str, object]:
            for step in job_spec.get("steps", ()):  # type: ignore[union-attr]
                params = step.get("parameters") if isinstance(step, dict) else None
                if isinstance(params, dict) and params:
                    self.recorded_parameters.append(dict(params))
            return super().execute_job(
                docspec_bin,
                limits,
                evidence_dir=evidence_dir,
                timeout=timeout,
                job_spec=job_spec,
                input_digests=input_digests,
                spec_path=spec_path,
            )

    backend = _CapturingBackend()

    # 1. as_of without base_snapshot MUST refuse!
    with pytest.raises(ValueError, match="requires --base-snapshot"):
        build_seed_release(
            root / "bad_no_base",
            backend=backend,
            docspec=fake_docspec,
            project_path=project,
            first_release=True,
            fixture_only=True,
            as_of=date(2026, 12, 24),
        )

    # Build a small fixture release and freeze its base_snapshot.
    base_cat = root / "base_cat"
    base_res = build_seed_release(
        base_cat,
        backend=backend,
        docspec=fake_docspec,
        project_path=project,
        first_release=True,
        fixture_only=True,
    )
    snap_dir = root / "snap"
    freeze_base_snapshot(
        catalog_dir=base_res.catalog_dir,
        data_dir=base_res.data_dir,
        output_dir=snap_dir,
        ledger_path=root / "ledger/entity-ids.jsonl",
    )
    snap = load_base_snapshot(snap_dir)
    base_as_of = date.fromisoformat(snap.manifest.as_of[:10])

    # 2. Invalid as_of forms MUST refuse (datetime, timestamp string, earlier date)!
    with pytest.raises(TypeError, match="not datetime"):
        build_seed_release(
            root / "bad_dt",
            backend=backend,
            docspec=fake_docspec,
            project_path=project,
            base_snapshot=snap_dir,
            as_of=datetime(2026, 12, 24, 12, 0),  # type: ignore[arg-type]
        )
    with pytest.raises(ValueError, match="exact YYYY-MM-DD"):
        build_seed_release(
            root / "bad_ts",
            backend=backend,
            docspec=fake_docspec,
            project_path=project,
            base_snapshot=snap_dir,
            as_of="2026-12-24T00:00:00Z",
        )
    with pytest.raises(ValueError, match="cannot be earlier than base snapshot"):
        build_seed_release(
            root / "bad_early",
            backend=backend,
            docspec=fake_docspec,
            project_path=project,
            base_snapshot=snap_dir,
            as_of=date(base_as_of.year - 1, 1, 1),
        )

    # 2b. Valid later as_of advances `as_of` & `capture_date` while preserving `event_cutoff_date = base_as_of`!
    backend.recorded_parameters.clear()
    build_seed_release(
        root / "adv_cat",
        backend=backend,
        docspec=fake_docspec,
        project_path=project,
        base_snapshot=snap_dir,
        as_of="2026-12-24",
    )
    assert backend.recorded_parameters, "Expected captured DocSpec job parameters"
    seen_keys: set[str] = set()
    for params in backend.recorded_parameters:
        seen_keys.update(params.keys())
        if "as_of" in params:
            assert params["as_of"] == "2026-12-24"
        if "capture_date" in params:
            assert params["capture_date"] == "2026-12-24"
        if "event_cutoff_date" in params:
            assert params["event_cutoff_date"] == base_as_of.isoformat()
    assert {"as_of", "event_cutoff_date"} <= seen_keys

    # 3. Stage 4D re-issued time-scoped identifier test: holder A's expired match MUST retire even when
    #    the same source_identifier is re-issued to holder B and active at options.as_of!
    ids_tbl = pq.read_table(snap.tables["linked/entity-identifiers"])
    matches_tbl = pq.read_table(snap.tables["linked/entity-matches"])
    people_tbl = pq.read_table(snap.tables["linked/people"])
    p_rows = people_tbl.to_pylist()
    assert len(p_rows) >= 2
    holder_a = p_rows[0]["person_id"]
    holder_b = p_rows[1]["person_id"]

    # Append a re-issued bioguide identifier (holder_a expired 2026-11-30, holder_b active from 2026-12-01)
    # and matching base_matches rows for both holders into a cloned in-memory VerifiedBaseSnapshot!
    from dataclasses import replace

    mod_dir = root / "mod_reissued"
    mod_dir.mkdir(parents=True, exist_ok=True)
    id_row_template = dict(ids_tbl.to_pylist()[0])
    extra_ids = [
        {
            **id_row_template,
            "entity_kind": "person",
            "person_id": holder_a,
            "org_id": None,
            "source_system": "bioguide",
            "source_identifier": "Z999999",
            "valid_from": date(2020, 1, 1),
            "valid_through": date(2026, 11, 30),
            "is_primary": False,
            "audience": "publishable",
        },
        {
            **id_row_template,
            "entity_kind": "person",
            "person_id": holder_b,
            "org_id": None,
            "source_system": "bioguide",
            "source_identifier": "Z999999",
            "valid_from": date(2026, 12, 1),
            "valid_through": None,
            "is_primary": False,
            "audience": "publishable",
        },
    ]
    mod_ids_p = mod_dir / "entity-identifiers.parquet"
    pq.write_table(
        pa.concat_tables([ids_tbl, pa.Table.from_pylist(extra_ids, schema=ids_tbl.schema)]),
        mod_ids_p,
    )
    m_template = dict(matches_tbl.to_pylist()[0])
    extra_matches = [
        {
            **m_template,
            "match_id": "match:reissued-holder-a",
            "entity_id": holder_a,
            "entity_kind": "person",
            "source_system": "bioguide",
            "source_key": "Z999999",
        },
        {
            **m_template,
            "match_id": "match:reissued-holder-b",
            "entity_id": holder_b,
            "entity_kind": "person",
            "source_system": "bioguide",
            "source_key": "Z999999",
        },
    ]
    mod_matches_p = mod_dir / "entity-matches.parquet"
    pq.write_table(
        pa.concat_tables([matches_tbl, pa.Table.from_pylist(extra_matches, schema=matches_tbl.schema)]),
        mod_matches_p,
    )
    snap_r = replace(
        snap,
        tables={
            **snap.tables,
            "linked/entity-identifiers": mod_ids_p,
            "linked/entity-matches": mod_matches_p,
        },
    )
    eng_out = run_connectors(
        snap_r,
        (),
        output_dir=root / "engine_reissued",
        ledger=root / "ledger/entity-ids.jsonl",
        options=EngineOptions(as_of=date(2026, 12, 24), run_precision_gate=False),
    )
    out_matches = pq.read_table(eng_out.tables_dir / "linked/entity-matches.parquet").to_pylist()
    z_ids = {r["match_id"] for r in out_matches if r["source_key"] == "Z999999"}
    assert "match:reissued-holder-a" not in z_ids, "Expired prior holder match was NOT retired!"
    assert "match:reissued-holder-b" in z_ids, "Active re-issued holder match was wrongly dropped!"


def test_gate_a_courtlistener_dedup_1900_year_and_sql_projection_unknown_precision(
    tmp_path: Path,
) -> None:
    """Gate A Finding 5: duplicate cluster_id dedup, degree_year==1900 non-collision, and real DuckDB
    SQL execution of relationship_episodes.sql + projected_relationships.sql verifying date_precision='unknown' & is_current=False."""
    from spicyentities.connectors.courtlistener_institutional import CourtListenerInstitutionalConnector

    sch_p = tmp_path / "schools.parquet"
    edu_p = tmp_path / "edus.parquet"
    pan_p = tmp_path / "panels.parquet"
    clu_p = tmp_path / "clusters.parquet"

    pq.write_table(
        pa.Table.from_pylist([{"school_id": "10", "name": "Harvard Law School", "ein": None, "is_alias_of_id": None}]),
        sch_p,
    )
    pq.write_table(
        pa.Table.from_pylist(
            [
                # Judge with REAL degree_year == 1900 AND another undated degree at same school!
                {
                    "education_id": "e1",
                    "person_id": "2001",
                    "school_id": "10",
                    "degree_year": 1900,
                    "degree_level": "llb",
                    "degree_detail": "LL.B.",
                    "dump_date": date(2026, 9, 30),
                },
                {
                    "education_id": "e2",
                    "person_id": "2001",
                    "school_id": "10",
                    "degree_year": None,
                    "degree_level": "ba",
                    "degree_detail": "B.A.",
                    "dump_date": date(2026, 9, 30),
                },
                # Judge with ONLY undated degree -> stays snapshot / unknown!
                {
                    "education_id": "e3",
                    "person_id": "2002",
                    "school_id": "10",
                    "degree_year": None,
                    "degree_level": "jd",
                    "degree_detail": "J.D.",
                    "dump_date": date(2026, 9, 30),
                },
            ]
        ),
        edu_p,
    )
    pq.write_table(
        pa.Table.from_pylist(
            [
                {"cluster_id": "900", "person_id": "2001", "dump_date": date(2026, 9, 30)},
                {"cluster_id": "900", "person_id": "2002", "dump_date": date(2026, 9, 30)},
                {"cluster_id": "901", "person_id": "2001", "dump_date": date(2026, 9, 30)},
                {"cluster_id": "901", "person_id": "2002", "dump_date": date(2026, 9, 30)},
            ]
        ),
        pan_p,
    )
    # Plant DUPLICATE cluster_id rows in court_opinion_clusters!
    pq.write_table(
        pa.Table.from_pylist(
            [
                {"cluster_id": "900", "date_filed": date(1920, 3, 10)},
                {"cluster_id": "900", "date_filed": date(1920, 3, 12)},
                {"cluster_id": "901", "date_filed": date(1925, 6, 15)},
                {"cluster_id": "901", "date_filed": date(1925, 6, 15)},
            ]
        ),
        clu_p,
    )

    conn = CourtListenerInstitutionalConnector()
    out = conn.extract(
        ConnectorContext(
            as_of=date(2026, 12, 24),
            base_tables={},
            scratch_dir=tmp_path / "cl_gate_a",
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
    # Duplicate cluster rows must NOT double shared_clusters count!
    assert pan["observation_count"] == 2
    assert pan["valid_from"] == date(1920, 3, 10)
    assert pan["valid_through"] == date(1925, 6, 15)

    edus = {r["subject_identifier"]: r for r in rels if r["relationship_type"] == "educated_at"}
    assert edus["2001"]["validity_basis"] == "stated"
    assert edus["2001"]["valid_from"] == date(1900, 1, 1)
    assert edus["2001"]["valid_through"] == date(1900, 12, 31)
    assert "degree_year=1900" in (edus["2001"]["role_detail"] or "")
    assert "date_unknown=true" not in (edus["2001"]["role_detail"] or "")
    assert edus["2002"]["validity_basis"] == "snapshot"
    assert "date_unknown=true" in (edus["2002"]["role_detail"] or "")

    # Execute real DocSpec SQL (`relationship_episodes.sql` + `projected_relationships.sql`) in DuckDB!
    import duckdb

    repo_root = Path(__file__).resolve().parents[1]
    ep_sql = (repo_root / "datamap/answers/sql/relationship_episodes.sql").read_text(encoding="utf-8")
    pr_sql = (repo_root / "datamap/answers/sql/projected_relationships.sql").read_text(encoding="utf-8")
    con = duckdb.connect()
    try:
        con.execute(
            """
            CREATE TABLE entity_relationships AS
            SELECT * FROM (VALUES
                ('r1', 'cl:2002|educated_at|sch:10', 'educated_at', 'person', 'courtlistener_person', '2002',
                 'organization', 'courtlistener_school', '10', DATE '1900-01-01', DATE '1900-12-31', 'snapshot',
                 CAST(NULL AS DATE), CAST(NULL AS DATE), 1, 'date_unknown=true', 'courtlistener:educations',
                 'm@1', 'loc1', 'publisher_stated', 'publishable', 'a'),
                ('r2', 'cl:2001|panel_colleague_of|cl:2002', 'panel_colleague_of', 'person', 'courtlistener_person', '2001',
                 'person', 'courtlistener_person', '2002', DATE '1900-01-01', DATE '1900-12-31', 'snapshot',
                 CAST(NULL AS DATE), CAST(NULL AS DATE), 2, 'shared_clusters=2;date_unknown=true', 'courtlistener:panels',
                 'm@1', 'loc2', 'publisher_stated', 'publishable', 'a'),
                ('r3', 'cl:2001|panel_colleague_of|cl:2003', 'panel_colleague_of', 'person', 'courtlistener_person', '2001',
                 'person', 'courtlistener_person', '2003', DATE '1920-03-10', DATE '1925-06-15', 'observed_span',
                 DATE '1920-03-10', DATE '1925-06-15', 2, 'shared_clusters=2', 'courtlistener:panels',
                 'm@1', 'loc3', 'publisher_stated', 'publishable', 'a')
            ) AS t(
                relationship_id, relationship_key, relationship_type, subject_kind, subject_system, subject_identifier,
                object_kind, object_system, object_identifier, valid_from, valid_through, validity_basis,
                first_observed_on, last_observed_on, observation_count, role_detail, asserted_by,
                method_version, evidence_locator, assertion_basis, audience, source_sha256
            );
            CREATE TABLE entity_identifiers AS
            SELECT * FROM (VALUES
                ('person', 'person:2001', CAST(NULL AS VARCHAR), 'courtlistener_person', '2001', DATE '1900-01-01', CAST(NULL AS DATE), 'publishable'),
                ('person', 'person:2002', CAST(NULL AS VARCHAR), 'courtlistener_person', '2002', DATE '1900-01-01', CAST(NULL AS DATE), 'publishable'),
                ('person', 'person:2003', CAST(NULL AS VARCHAR), 'courtlistener_person', '2003', DATE '1900-01-01', CAST(NULL AS DATE), 'publishable'),
                ('organization', CAST(NULL AS VARCHAR), 'ref_org:10', 'courtlistener_school', '10', DATE '1900-01-01', CAST(NULL AS DATE), 'publishable')
            ) AS t(entity_kind, person_id, org_id, source_system, source_identifier, valid_from, valid_through, audience);
            CREATE TABLE entity_redirects (superseded_id VARCHAR, current_id VARCHAR);
            CREATE TABLE entity_judgements (
                left_source_system VARCHAR,
                left_source_identifier VARCHAR,
                right_source_system VARCHAR,
                right_source_identifier VARCHAR,
                judgement VARCHAR,
                retracted_at TIMESTAMP
            );
            CREATE TABLE people AS
            SELECT * FROM (VALUES
                ('person:2001', 'active', 'publishable'),
                ('person:2002', 'active', 'publishable'),
                ('person:2003', 'active', 'publishable')
            ) AS t(person_id, status, audience);
            CREATE TABLE organizations AS
            SELECT * FROM (VALUES ('ref_org:10', 'active', 'publishable')) AS t(org_id, status, audience);
            """
        )
        as_of_lit = "DATE '2026-12-24'"
        con.execute(
            "CREATE TABLE relationship_episodes AS " + ep_sql.replace("$as_of", as_of_lit).replace("$event_cutoff_date", as_of_lit)
        )
        rows = con.execute(
            "SELECT relationship_key, date_precision, is_current FROM ("
            + pr_sql.replace("$as_of", as_of_lit).replace("$event_cutoff_date", as_of_lit)
            + ") ORDER BY relationship_key"
        ).fetchall()
    finally:
        con.close()

    by_key = {k: (dp, ic) for k, dp, ic in rows}
    assert by_key["cl:2002|educated_at|sch:10"] == ("unknown", False)
    assert by_key["cl:2001|panel_colleague_of|cl:2002"] == ("unknown", False)
    assert by_key["cl:2001|panel_colleague_of|cl:2003"] == ("exact_day", False)


def test_gate_a_assert_org_only_output_fails_closed_on_null_and_resolver_env_validation(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Gate A Findings 6 & 7: assert_org_only_output fails closed on NULL kinds, and resolver_pack
    validates DuckDB byte-size environment variables strictly."""
    from spicyentities.connector_engine import StatutoryWallViolationError
    from spicyentities.connector_spec import CONNECTOR_SCHEMAS, ConnectorOutput
    from spicyentities.connectors._wavec_common import assert_org_only_output
    from spicyentities.resolver_pack import _read_duckdb_size_env

    def _empty_out() -> ConnectorOutput:
        return ConnectorOutput(
            entity_obs=pa.Table.from_pylist([], schema=CONNECTOR_SCHEMAS["entity_obs"]),
            id_claim=pa.Table.from_pylist([], schema=CONNECTOR_SCHEMAS["id_claim"]),
            rel_claim=pa.Table.from_pylist([], schema=CONNECTOR_SCHEMAS["rel_claim"]),
            label_claim=pa.Table.from_pylist([], schema=CONNECTOR_SCHEMAS["label_claim"]),
            judgement_or_queue=pa.Table.from_pylist([], schema=CONNECTOR_SCHEMAS["judgement_or_queue"]),
            source_pins=(),
        )

    # Finding 6: NULL entity_kind / subject_kind MUST trigger StatutoryWallViolationError (fail closed)!
    null_obs = pa.table({"entity_kind": pa.array([None], type=pa.string())})
    out_null_obs = ConnectorOutput(
        entity_obs=null_obs,
        id_claim=_empty_out().id_claim,
        rel_claim=_empty_out().rel_claim,
        label_claim=_empty_out().label_claim,
        judgement_or_queue=_empty_out().judgement_or_queue,
        source_pins=(),
    )
    with pytest.raises(StatutoryWallViolationError, match="person entity_obs"):
        assert_org_only_output(out_null_obs, connector_name="test_null_obs")

    null_rel = pa.table(
        {
            "subject_kind": pa.array([None], type=pa.string()),
            "object_kind": pa.array(["organization"], type=pa.string()),
            "subject_system": pa.array(["sam"], type=pa.string()),
            "object_system": pa.array(["sam"], type=pa.string()),
        }
    )
    out_null_rel = ConnectorOutput(
        entity_obs=_empty_out().entity_obs,
        id_claim=_empty_out().id_claim,
        rel_claim=null_rel,
        label_claim=_empty_out().label_claim,
        judgement_or_queue=_empty_out().judgement_or_queue,
        source_pins=(),
    )
    with pytest.raises(StatutoryWallViolationError, match="person rel_claim"):
        assert_org_only_output(out_null_rel, connector_name="test_null_rel")

    # Finding 7: blank/whitespace env falls back to default; invalid sizes raise ValueError!
    monkeypatch.setenv("SPICYENTITIES_RESOLVER_DUCKDB_MEMORY_LIMIT", "   ")
    assert _read_duckdb_size_env("SPICYENTITIES_RESOLVER_DUCKDB_MEMORY_LIMIT", "8GB") == "8GB"
    monkeypatch.setenv("SPICYENTITIES_RESOLVER_DUCKDB_MEMORY_LIMIT", "4.5GiB")
    assert _read_duckdb_size_env("SPICYENTITIES_RESOLVER_DUCKDB_MEMORY_LIMIT", "8GB") == "4.5GiB"
    for bad in ("0GB", "-4GB", "4G", "unlimited", "8GB; DROP TABLE x"):
        monkeypatch.setenv("SPICYENTITIES_RESOLVER_DUCKDB_MEMORY_LIMIT", bad)
        with pytest.raises(ValueError, match="valid DuckDB byte size"):
            _read_duckdb_size_env("SPICYENTITIES_RESOLVER_DUCKDB_MEMORY_LIMIT", "8GB")
