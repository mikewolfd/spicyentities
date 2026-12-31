"""Unit, engine validator, and full Stage 1-4 run_connectors() E2E tests for Wave 3D OPM Plum & all 5 Stream 3D connectors."""

from __future__ import annotations

import json
from datetime import date
from hashlib import sha256
from pathlib import Path
from typing import Any

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from ddk.catalog import build_catalog as ddk_build_catalog

from spicyentities import connector_engine
from spicyentities.base_snapshot import freeze_base_snapshot, load_base_snapshot
from spicyentities.build import build_seed_release, write_catalog_declarations
from spicyentities.connector_engine import EngineOptions, run_connectors
from spicyentities.connector_spec import (
    ConnectorContext,
    ConnectorInputPin,
    ConnectorSpec,
)
from spicyentities.connectors.cisa_gov import CisaGovConnector
from spicyentities.connectors.epa_tri import EpaTriConnector
from spicyentities.connectors.openstates import OpenStatesConnector
from spicyentities.connectors.plum import (
    CURATED_PLUM_AGENCIES,
    OpmPlumConnector,
    _plum_person_anchor,
)
from spicyentities.connectors.usac_erate import UsacErateConnector
from spicyentities.ddk_backend import DdkSeedCatalogBackend
from spicyentities.fixtures import write_fixture_ledger
from spicyentities.ledger import copy_ledger, issue, load_ledger
from tests.test_connector_cisa_gov import (
    _assert_no_open_held_collision,
    _patch_stream_3d_registries,
)

AS_OF = date(2026, 12, 23)


class _OfflineDdkBackend(DdkSeedCatalogBackend):
    def compile_quality_counters(self, schema: Any, table_name: str) -> dict[str, Any]:
        return {"queries": [], "rules": []}

    def execute_job(
        self,
        docspec_bin,
        limits,
        *,
        evidence_dir,
        timeout,
        job_spec,
        input_digests,
        spec_path,
    ):
        for out in job_spec["outputs"]:
            cols = out["settings"]["columns"]
            out_path = Path(out["path"])
            out_path.parent.mkdir(parents=True, exist_ok=True)
            pq.write_table(
                pa.table({c: pa.array([], type=pa.string()) for c in cols}), out_path
            )
        return {"status": "succeeded", "queries": []}

    def build_catalog(
        self,
        project_path,
        *,
        metadata,
        metadata_adapter,
        required_groups,
        exports,
        output,
        current_selection,
        permitted_roots,
        docspec,
        docspec_limits,
        docspec_evidence_dir,
    ):
        return ddk_build_catalog(
            project_path,
            metadata=metadata,
            metadata_adapter=metadata_adapter,
            required_groups=(),
            exports=exports,
            output=output,
            current_selection=current_selection,
            permitted_roots=permitted_roots,
        )


def _write_pin(path: Path, table: pa.Table, system: str) -> ConnectorInputPin:
    path.parent.mkdir(parents=True, exist_ok=True)
    pq.write_table(table, path)
    return ConnectorInputPin(
        system=system,
        provenance="catalog",
        path=path,
        sha256=sha256(path.read_bytes()).hexdigest(),
        observed_at="2026-12-23T12:00:00Z",
        scope=f"test:{system}",
    )


def _write_base_plum_tables(base_dir: Path) -> dict[str, Path]:
    base_dir.mkdir(parents=True, exist_ok=True)
    orgs_p = base_dir / "organizations.parquet"
    people_p = base_dir / "people.parquet"
    ids_p = base_dir / "entity-identifiers.parquet"
    rels_p = base_dir / "entity-relationships.parquet"
    pq.write_table(
        pa.Table.from_pylist(
            [
                {
                    "org_id": "org:doe0000000000001",
                    "canonical_name": "Department of Energy",
                    "org_kind": "federal_agency",
                    "parent_org_id": None,
                    "state": "DC",
                    "country": "US",
                    "status": "active",
                    "audience": "publishable",
                },
                {
                    "org_id": "org:fed4a8fb97e99821",
                    "canonical_name": "Cybersecurity and Infrastructure Security Agency",
                    "org_kind": "federal_agency",
                    "parent_org_id": None,
                    "state": "VA",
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
                    "person_id": "person:pubsc00000000001",
                    "canonical_name": "Known Former Official",
                    "normalized_name": "known former official",
                    "birth_year": 1970,
                    "primary_role": "legislator",
                    "status": "active",
                    "audience": "publishable",
                },
                # Finding 2 reproducer: unrelated LDA lobbyist "John Smith" with ZERO DOE relationship!
                {
                    "person_id": "person:smith00000000001",
                    "canonical_name": "John Smith",
                    "normalized_name": "john smith",
                    "birth_year": 1975,
                    "primary_role": "lobbyist",
                    "status": "active",
                    "audience": "publishable",
                },
                {
                    "person_id": "person:judge00000000001",
                    "canonical_name": "Morgan Judicial",
                    "normalized_name": "morgan judicial",
                    "birth_year": 1962,
                    "primary_role": "judge",
                    "status": "active",
                    "audience": "publishable",
                },
                # Finding 3 reproducer: legislator primary_role co-holding secondary fjc ID AND DOE link -> STILL excluded!
                {
                    "person_id": "person:multijudge000001",
                    "canonical_name": "Casey Dualjudge",
                    "normalized_name": "casey dualjudge",
                    "birth_year": 1961,
                    "primary_role": "legislator",
                    "status": "active",
                    "audience": "publishable",
                },
            ]
        ),
        people_p,
    )
    pq.write_table(
        pa.Table.from_pylist(
            [
                {
                    "entity_kind": "organization",
                    "source_system": "federal_agencies",
                    "source_identifier": "energy-department",
                    "person_id": None,
                    "org_id": "org:doe0000000000001",
                    "is_primary": True,
                    "valid_from": None,
                    "valid_through": None,
                    "audience": "publishable",
                },
                {
                    "entity_kind": "organization",
                    "source_system": "federal_hierarchy_org",
                    "source_identifier": "500044551",
                    "person_id": None,
                    "org_id": "org:fed4a8fb97e99821",
                    "is_primary": True,
                    "valid_from": None,
                    "valid_through": None,
                    "audience": "publishable",
                },
                {
                    "entity_kind": "person",
                    "source_system": "bioguide",
                    "source_identifier": "K000999",
                    "person_id": "person:pubsc00000000001",
                    "org_id": None,
                    "is_primary": True,
                    "valid_from": None,
                    "valid_through": None,
                    "audience": "publishable",
                },
                {
                    "entity_kind": "person",
                    "source_system": "lda_lobbyist",
                    "source_identifier": "15922",
                    "person_id": "person:smith00000000001",
                    "org_id": None,
                    "is_primary": True,
                    "valid_from": None,
                    "valid_through": None,
                    "audience": "publishable",
                },
                {
                    "entity_kind": "person",
                    "source_system": "fjc",
                    "source_identifier": "1234567",
                    "person_id": "person:judge00000000001",
                    "org_id": None,
                    "is_primary": True,
                    "valid_from": None,
                    "valid_through": None,
                    "audience": "publishable",
                },
                {
                    "entity_kind": "person",
                    "source_system": "bioguide",
                    "source_identifier": "C000555",
                    "person_id": "person:multijudge000001",
                    "org_id": None,
                    "is_primary": True,
                    "valid_from": None,
                    "valid_through": None,
                    "audience": "publishable",
                },
                {
                    "entity_kind": "person",
                    "source_system": "fjc",
                    "source_identifier": "7654321",
                    "person_id": "person:multijudge000001",
                    "org_id": None,
                    "is_primary": False,
                    "valid_from": None,
                    "valid_through": None,
                    "audience": "publishable",
                },
            ]
        ),
        ids_p,
    )
    # Agency corroboration table: Known Former Official & Casey Dualjudge have DOE links; John Smith does NOT!
    pq.write_table(
        pa.Table.from_pylist(
            [
                {
                    "relationship_type": "former_official_of",
                    "subject_kind": "person",
                    "subject_system": "bioguide",
                    "subject_identifier": "K000999",
                    "object_kind": "organization",
                    "object_system": "federal_agencies",
                    "object_identifier": "energy-department",
                },
                {
                    "relationship_type": "former_official_of",
                    "subject_kind": "person",
                    "subject_system": "bioguide",
                    "subject_identifier": "C000555",
                    "object_kind": "organization",
                    "object_system": "federal_agencies",
                    "object_identifier": "energy-department",
                },
            ]
        ),
        rels_p,
    )
    return {
        "linked/organizations": orgs_p,
        "linked/people": people_p,
        "linked/entity-identifiers": ids_p,
        "linked/entity-relationships": rels_p,
    }


def test_plum_connector_senior_publishable_sc_held_and_career_vacant_excluded(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _patch_stream_3d_registries(monkeypatch)
    conn = OpmPlumConnector()
    assert isinstance(conn, ConnectorSpec)

    data_dir = tmp_path / "plum[2024]?data"
    plum_pin = _write_pin(
        data_dir / "opm_plum_positions.parquet",
        pa.Table.from_pylist(
            [
                {
                    "position_record_id": "plum-1",
                    "agency_name": "Department of Energy",
                    "organization_name": "Office of the Secretary",
                    "position_title": "Secretary of Energy",
                    "incumbent_name": "Jennifer Granholm",
                    "appointment_type": "PAS",
                    "is_senior_publishable": True,
                    "incumbent_start_date": "2021-02-25",
                    "expiration_date": None,
                    "publication_date": "2024-12-01",
                    "source_format": "opm_spa_csv",
                    "position_status": "Filled",
                    "source_locator_json": "{}",
                },
                {
                    "position_record_id": "plum-2",
                    "agency_name": "Department of Homeland Security",
                    "organization_name": "Cybersecurity & Infrastructure Security Agency",
                    "position_title": "Director",
                    "incumbent_name": "Jen Easterly",
                    "appointment_type": "PAS",
                    "is_senior_publishable": True,
                    "incumbent_start_date": "2025-02-03",  # Finding 4: start_date > pub_date (2024-12-01), exp=None!
                    "expiration_date": None,
                    "publication_date": "2024-12-01",
                    "source_format": "govinfo_pdf",
                    "position_status": None,
                    "source_locator_json": "{}",
                },
                # Finding 2 reproducer: DOE Schedule C "John Smith" shares bare name with unrelated lda_lobbyist "John Smith"!
                # MUST stay strictly held in review_queue (opm-plum-schedule-c-held), NEVER auto-linked onto lda_lobbyist:15922!
                {
                    "position_record_id": "plum-3",
                    "agency_name": "Department of Energy",
                    "organization_name": "Public Affairs",
                    "position_title": "Special Assistant",
                    "incumbent_name": "John Smith",
                    "appointment_type": "SC",
                    "is_senior_publishable": False,
                    "incumbent_start_date": "2024-01-10",
                    "expiration_date": None,
                    "publication_date": "2024-12-01",
                    "source_format": "opm_spa_csv",
                    "position_status": "Filled",
                    "source_locator_json": "{}",
                },
                # Agency-corroborated SC official (has verified DOE former_official_of edge in base!) -> links cleanly onto bioguide K000999!
                {
                    "position_record_id": "plum-4",
                    "agency_name": "Department of Energy",
                    "organization_name": "Congressional Affairs",
                    "position_title": "Senior Advisor",
                    "incumbent_name": "Known Former Official",
                    "appointment_type": "SC",
                    "is_senior_publishable": False,
                    "incumbent_start_date": "2023-06-01",
                    "expiration_date": None,
                    "publication_date": "2024-12-01",
                    "source_format": "opm_spa_csv",
                    "position_status": "Filled",
                    "source_locator_json": "{}",
                },
                {
                    "position_record_id": "plum-5",
                    "agency_name": "Department of Energy",
                    "organization_name": "Science",
                    "position_title": "Career Director",
                    "incumbent_name": "Pat Career",
                    "appointment_type": "CA",  # excluded!
                    "is_senior_publishable": False,
                    "incumbent_start_date": "2018-01-01",
                    "expiration_date": None,
                    "publication_date": "2024-12-01",
                    "source_format": "opm_spa_csv",
                    "position_status": "Filled",
                    "source_locator_json": "{}",
                },
                {
                    "position_record_id": "plum-6",
                    "agency_name": "Department of Energy",
                    "organization_name": "General Counsel",
                    "position_title": "General Counsel",
                    "incumbent_name": "Vacant",  # excluded!
                    "appointment_type": "PAS",
                    "is_senior_publishable": True,
                    "incumbent_start_date": None,
                    "expiration_date": None,
                    "publication_date": "2024-12-01",
                    "source_format": "opm_spa_csv",
                    "position_status": "Filled",
                    "source_locator_json": "{}",
                },
                # Finding 3 reproducer: shares name + DOE relationship with multi-ID judge (primary_role='legislator' + secondary fjc ID)!
                # Must NOT cross-link to bioguide C000555; mints cleanly as distinct opm_plum_appointee!
                {
                    "position_record_id": "plum-7",
                    "agency_name": "Department of Energy",
                    "organization_name": "Policy",
                    "position_title": "Deputy Assistant Secretary",
                    "incumbent_name": "Casey Dualjudge",
                    "appointment_type": "NA",
                    "is_senior_publishable": True,
                    "incumbent_start_date": "2024-02-01",
                    "expiration_date": None,
                    "publication_date": "2024-12-01",
                    "source_format": "opm_spa_csv",
                    "position_status": "Filled",
                    "source_locator_json": "{}",
                },
                # Finding 2 (senior PAS bare-name guard): senior PAS "John Smith" shares bare name with unrelated
                # lda_lobbyist:15922 -> MUST NOT bare-name merge! Queues opm-plum-crosslink-review AND mints on opm_plum_appointee!
                {
                    "position_record_id": "plum-8",
                    "agency_name": "Department of Energy",
                    "organization_name": "Under Secretary",
                    "position_title": "Assistant Secretary for Electricity",
                    "incumbent_name": "John Smith",
                    "appointment_type": "PAS",
                    "is_senior_publishable": True,
                    "incumbent_start_date": "2024-05-01",
                    "expiration_date": None,
                    "publication_date": "2024-12-01",
                    "source_format": "opm_spa_csv",
                    "position_status": "Filled",
                    "source_locator_json": "{}",
                },
            ]
        ),
        "opm_plum_appointee",
    )

    out = conn.extract(
        ConnectorContext(
            as_of=AS_OF,
            base_tables=_write_base_plum_tables(tmp_path / "base"),
            scratch_dir=tmp_path / "scratch",
            input_pins={"opm_plum_positions": plum_pin},
        )
    )

    # Minted senior appointees: Granholm (PAS), Easterly (PAS), Casey Dualjudge (NA, NEVER linked to multi-ID judge C000555!),
    # and senior PAS "John Smith" (minted on opm_plum_appointee, NEVER bare-name merged onto lda_lobbyist:15922!).
    # Uncorroborated SC "John Smith" is NEVER minted and NEVER bare-name merged onto lda_lobbyist:15922!
    # Agency-corroborated SC "Known Former Official" reuses existing bioguide K000999!
    obs_names = {r["canonical_name"] for r in out.entity_obs.to_pylist()}
    assert obs_names == {
        "Jennifer Granholm",
        "Jen Easterly",
        "Casey Dualjudge",
        "John Smith",
    }
    assert all(
        r["role_or_kind"] == "executive_official" for r in out.entity_obs.to_pylist()
    )

    # Verify appointed_to edges: CISA resolves strictly to federal_hierarchy_org:500044551, NOT DHS!
    rels = out.rel_claim.to_pylist()
    assert len(rels) == 5
    cisa_rel = next(r for r in rels if r["role_detail"] == "Director [PAS]")
    assert cisa_rel["object_system"] == "federal_hierarchy_org"
    assert cisa_rel["object_identifier"] == "500044551"
    # Finding 4 check: incumbent_start_date (2025-02-03) > publication_date (2024-12-01) -> monotonic observed dates!
    assert cisa_rel["first_observed_on"] == date(2025, 2, 3)
    assert cisa_rel["last_observed_on"] == date(2025, 2, 3)
    sc_base_rel = next(r for r in rels if r["role_detail"] == "Senior Advisor [SC]")
    assert sc_base_rel["subject_system"] == "bioguide"
    assert sc_base_rel["subject_identifier"] == "K000999"
    pas_smith_rel = next(
        r
        for r in rels
        if r["role_detail"] == "Assistant Secretary for Electricity [PAS]"
    )
    assert pas_smith_rel["subject_system"] == "opm_plum_appointee"
    # Verify NO edge targets lda_lobbyist:15922 (bare-name John Smith SC/PAS) OR multi-ID judge C000555 / FJC!
    assert all(r["subject_system"] not in {"fjc", "lda_lobbyist"} for r in rels)
    assert all(r["subject_identifier"] != "C000555" for r in rels)

    # Review queue contains BOTH uncorroborated SC "John Smith" (opm-plum-schedule-c-held)
    # AND senior PAS "John Smith" candidate cross-link (opm-plum-crosslink-review)!
    q_rows = out.judgement_or_queue.to_pylist()
    assert len(q_rows) == 2
    by_ruling = {r["ruling"]: r for r in q_rows}
    assert set(by_ruling) == {
        "opm-plum-schedule-c-held",
        "opm-plum-crosslink-review",
    }
    assert by_ruling["opm-plum-schedule-c-held"]["audience"] == "internal_evidence_only"
    assert (
        "person:smith00000000001"
        in by_ruling["opm-plum-schedule-c-held"]["rationale_or_detail"]
    )
    assert (
        "person:smith00000000001"
        in by_ruling["opm-plum-crosslink-review"]["rationale_or_detail"]
    )

    connector_engine._validate_connector_output_duckdb(
        conn,
        out,
        allowed_source_shas=frozenset(p.sha256 for p in out.source_pins),
        allow_tier2_mint=True,
    )
    _assert_no_open_held_collision(out)


def test_all_5_stream_3d_connectors_full_stage1_to_4_run_connectors_and_sql_guards(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """End-to-end Stage 1-4 run_connectors() over a real frozen DDK VerifiedBaseSnapshot for ALL 5 Wave 3D connectors."""
    frag = _patch_stream_3d_registries(monkeypatch)

    # 1. Build and freeze a real compact fixture catalog (identical to test_connector_engine.py).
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

    # Inspect real active publishable orgs & people from the frozen fixture snapshot so our inputs align cleanly.
    con = duckdb.connect(":memory:")
    try:
        con.register("orgs", con.read_parquet(str(base.tables["linked/organizations"])))
        con.register("people", con.read_parquet(str(base.tables["linked/people"])))
        con.register(
            "ids", con.read_parquet(str(base.tables["linked/entity-identifiers"]))
        )
        sam_row = con.execute(
            """
            SELECT o.canonical_name, COALESCE(o.state, 'VA'), i.source_identifier
            FROM orgs AS o
            JOIN ids AS i ON i.org_id = o.org_id AND i.is_primary = TRUE
            WHERE o.status = 'active' AND o.audience = 'publishable' AND i.source_system = 'sam'
            ORDER BY o.org_id LIMIT 1
            """
        ).fetchone()
        bioguide_row = con.execute(
            """
            SELECT p.canonical_name, i.source_identifier
            FROM people AS p
            JOIN ids AS i ON i.person_id = p.person_id AND i.is_primary = TRUE
            WHERE p.status = 'active' AND p.audience = 'publishable'
              AND p.primary_role NOT IN ('judge', 'non_article_iii_judge')
              AND i.source_system = 'bioguide'
            ORDER BY p.person_id LIMIT 1
            """
        ).fetchone()
        agency_rows = con.execute(
            """
            SELECT o.canonical_name, i.source_identifier
            FROM orgs AS o
            JOIN ids AS i ON i.org_id = o.org_id AND i.is_primary = TRUE
            WHERE o.status = 'active' AND o.audience = 'publishable' AND i.source_system = 'federal_agencies'
            ORDER BY o.org_id
            """
        ).fetchall()
    finally:
        con.close()
    assert sam_row is not None
    assert bioguide_row is not None
    sam_name, sam_state, sam_uei = sam_row
    bioguide_name, bioguide_id = bioguide_row
    # Pick a real agency from base present in CURATED_PLUM_AGENCIES so PAS senior appointee mints & links E2E!
    slug_to_curated_name = {
        slug: ag_name.title()
        for ag_name, (sys_n, slug) in CURATED_PLUM_AGENCIES.items()
        if sys_n == "federal_agencies"
    }
    matched_agency = next(
        (
            (slug_to_curated_name[r[1]], r[1])
            for r in agency_rows
            if r[1] in slug_to_curated_name
        ),
        None,
    )
    assert matched_agency is not None, (
        "Expected at least one curated federal agency in fixture catalog"
    )
    plum_agency_name, plum_agency_slug = matched_agency

    # 2. Build realistic pinned inputs for ALL 5 Wave 3D connectors.
    pins_dir = tmp_path / "pins"
    cisa_pin = _write_pin(
        pins_dir / "cisa_dotgov_domains.parquet",
        pa.Table.from_pylist(
            [
                {
                    "domain_name": "agency-test.gov",
                    "domain_status": "exact",
                    "domain_type_raw": "Federal - Executive",
                    "domain_type_group": "federal_executive",
                    "agency": plum_agency_name,
                    "organization_name": plum_agency_name,
                    "city": "Washington",
                    "state": "DC",
                    "has_security_contact_email": True,
                    "observed_at": "2026-12-23T12:00:00Z",
                    "source_locator_json": "{}",
                },
                {
                    "domain_name": "austintexas.gov",
                    "domain_status": "exact",
                    "domain_type_raw": "City",
                    "domain_type_group": "city",
                    "agency": "Non-Federal Agency",
                    "organization_name": "City of Austin",
                    "city": "Austin",
                    "state": "TX",
                    "has_security_contact_email": True,
                    "observed_at": "2026-12-23T12:00:00Z",
                    "source_locator_json": "{}",
                },
            ]
        ),
        "dotgov_domain",
    )

    os_pid = "ocd-person/00018a08-3a14-4d62-9214-2d845f5080f1"
    os_pid_cross = "ocd-person/22223333-4444-4555-8666-777788889999"
    os_oid_leg = "ocd-organization/f47ac10b-58cc-4372-a567-0e02b2c3d479"
    os_oid_house = "ocd-organization/11112222-3333-4444-8555-666677778888"
    os_oid_comm = "ocd-organization/01234567-89ab-4cde-8f01-23456789abcd"
    os_people_pin = _write_pin(
        pins_dir / "openstates_people.parquet",
        pa.Table.from_pylist(
            [
                {
                    "ocd_person_id": os_pid,
                    "name": "Elena Statehouse",
                    "given_name": "Elena",
                    "family_name": "Statehouse",
                    "birth_year": 1978,
                    "primary_party": "Democratic",
                    "other_names_json": json.dumps(["E. Statehouse"]),
                    "external_ids_json": json.dumps({}),
                    "state_code": "TX",
                    "record_status": "active",
                    "source_locator_json": "{}",
                },
                {
                    "ocd_person_id": os_pid_cross,
                    "name": bioguide_name,
                    "given_name": None,
                    "family_name": None,
                    "birth_year": None,
                    "primary_party": "Independent",
                    "other_names_json": json.dumps([f"{bioguide_name} (Statehouse)"]),
                    "external_ids_json": json.dumps({"bioguide": [bioguide_id]}),
                    "state_code": "TX",
                    "record_status": "retired",
                    "source_locator_json": "{}",
                },
            ]
        ),
        "ocd_person",
    )
    os_orgs_pin = _write_pin(
        pins_dir / "openstates_organizations.parquet",
        pa.Table.from_pylist(
            [
                {
                    "ocd_organization_id": os_oid_leg,
                    "name": "Texas Legislature",
                    "classification": "legislature",
                    "chamber": None,
                    "jurisdiction": "ocd-jurisdiction/country:us/state:tx/government",
                    "state_code": "TX",
                    "parent_organization_id": None,
                    "source_locator_json": "{}",
                },
                {
                    "ocd_organization_id": os_oid_house,
                    "name": "Texas House of Representatives",
                    "classification": "lower",
                    "chamber": "lower",
                    "jurisdiction": "ocd-jurisdiction/country:us/state:tx/government",
                    "state_code": "TX",
                    "parent_organization_id": os_oid_leg,
                    "source_locator_json": "{}",
                },
                {
                    "ocd_organization_id": os_oid_comm,
                    "name": "House Judiciary Committee",
                    "classification": "committee",
                    "chamber": "lower",
                    "jurisdiction": "ocd-jurisdiction/country:us/state:tx/government",
                    "state_code": "TX",
                    "parent_organization_id": os_oid_house,
                    "source_locator_json": "{}",
                },
            ]
        ),
        "ocd_organization",
    )
    os_roles_pin = _write_pin(
        pins_dir / "openstates_roles.parquet",
        pa.Table.from_pylist(
            [
                {
                    "role_record_id": "r-e2e-1",
                    "ocd_person_id": os_pid,
                    "role_kind": "legislator_role",
                    "role_type": "lower",
                    "ocd_organization_id": os_oid_house,
                    "jurisdiction": "ocd-jurisdiction/country:us/state:tx/government",
                    "state_code": "TX",
                    "district": "12",
                    "party": "Democratic",
                    "role_title": "lower",
                    "start_date": "2023-01-10",
                    "end_date": None,
                    "source_locator_json": "{}",
                },
                {
                    "role_record_id": "r-e2e-2",
                    "ocd_person_id": os_pid_cross,
                    "role_kind": "committee_member",
                    "role_type": "committee",
                    "ocd_organization_id": os_oid_comm,
                    "jurisdiction": "ocd-jurisdiction/country:us/state:tx/government",
                    "state_code": "TX",
                    "district": None,
                    "party": None,
                    "role_title": "chair",
                    "start_date": "2021-01-10",
                    "end_date": "2022-12-31",
                    "source_locator_json": "{}",
                },
            ]
        ),
        "ocd_person",
    )

    usac_pin = _write_pin(
        pins_dir / "usac_erate_service_providers.parquet",
        pa.Table.from_pylist(
            [
                {
                    "spin": "143009001",
                    "service_provider_name": "Civic Broadband Telecom LLC",
                    "dba_name": "CivicNet",
                    "fcc_frn": "0001234567",
                    "frn_status": "exact_10_digit",
                    "city": "Denver",
                    "state": "CO",
                    "zip5": "80202",
                    "status_raw": "Active",
                    "source_locator_json": "{}",
                },
                {
                    "spin": "143009002",
                    "service_provider_name": sam_name,
                    "dba_name": None,
                    "fcc_frn": "0007654321",
                    "frn_status": "exact_10_digit",
                    "city": "Arlington",
                    "state": sam_state or "VA",
                    "zip5": "22201",
                    "status_raw": "Active",
                    "source_locator_json": "{}",
                },
                {
                    "spin": "143009003",
                    "service_provider_name": "Bad Zero Carrier",
                    "dba_name": None,
                    "fcc_frn": "0000000000",
                    "frn_status": "all_zero_rejected",
                    "city": "Austin",
                    "state": "TX",
                    "zip5": "78701",
                    "status_raw": "Active",
                    "source_locator_json": "{}",
                },
            ]
        ),
        "fcc_frn",
    )

    tri_pin = _write_pin(
        pins_dir / "epa_tri_facilities.parquet",
        pa.Table.from_pylist(
            [
                {
                    "facility_year_id": "2024:77536DXNLL2401S",
                    "reporting_year": 2024,
                    "tri_facility_id": "77536DXNLL2401S",
                    "frs_id": "110000350174",
                    "frs_status": "valid",
                    "facility_name": "DEER PARK FACILITY",
                    "city": "DEER PARK",
                    "county": "HARRIS",
                    "state": sam_state or "VA",
                    "zip5": "77536",
                    "naics_primary": "325199",
                    "industry_sector": "Chemicals",
                    "parent_company_name": sam_name,
                    "standardized_parent_company_name": sam_name,
                    "parent_company_db_num": "001316561",
                    "source_locator_json": "{}",
                }
            ]
        ),
        "epa_tri_facility",
    )

    tri_duns_pin = _write_pin(
        pins_dir / "sam_duns_crosswalk.parquet",
        pa.Table.from_pylist(
            [
                {
                    "source_system": "sam",
                    "source_identifier": sam_uei,
                    "duns": "001316561",
                }
            ]
        ),
        "sam",
    )

    # Test BOTH a confirmed PAS senior appointee (minted + appointed_to) AND an uncorroborated SC staffer (held)!
    plum_pas_anchor = _plum_person_anchor(
        2024, "elena cabinet", ("federal_agencies", plum_agency_slug)
    )
    plum_rows = [
        {
            "position_record_id": "plum-e2e-pas",
            "agency_name": plum_agency_name,
            "organization_name": "Office of the Secretary",
            "position_title": "Deputy Secretary",
            "incumbent_name": "Elena Cabinet",
            "appointment_type": "PAS",
            "is_senior_publishable": True,
            "incumbent_start_date": "2024-02-01",
            "expiration_date": None,
            "publication_date": "2024-12-01",
            "source_format": "opm_spa_csv",
            "position_status": "Filled",
            "source_locator_json": "{}",
        },
        {
            "position_record_id": "plum-e2e-sc",
            "agency_name": plum_agency_name,
            "organization_name": "Public Affairs",
            "position_title": "Special Assistant",
            "incumbent_name": "Junior Schedule C",
            "appointment_type": "SC",
            "is_senior_publishable": False,
            "incumbent_start_date": "2024-03-01",
            "expiration_date": None,
            "publication_date": "2024-12-01",
            "source_format": "opm_spa_csv",
            "position_status": "Filled",
            "source_locator_json": "{}",
        },
    ]
    plum_pin = _write_pin(
        pins_dir / "opm_plum_positions.parquet",
        pa.Table.from_pylist(plum_rows),
        "opm_plum_appointee",
    )

    # 3. Issue Tier-1 anchors into a temporary copy of the ledger (mirrors Phase B ledger issue-seed!).
    work_ledger = copy_ledger(tmp_path / "work-ledger", path=ledger_tail)
    issue(
        [
            ("person", "ocd_person", os_pid),
            ("person", "opm_plum_appointee", plum_pas_anchor),
            ("organization", "ocd_organization", os_oid_leg),
            ("organization", "ocd_organization", os_oid_house),
            ("organization", "ocd_organization", os_oid_comm),
        ],
        path=work_ledger,
    )
    loaded_ledger = load_ledger(work_ledger)

    # 4. Run full Stage 1-4 connector_engine.run_connectors() across ALL 5 Stream 3D connectors!
    connectors = [
        CisaGovConnector(),
        OpenStatesConnector(),
        UsacErateConnector(),
        EpaTriConnector(),
        OpmPlumConnector(),
    ]
    out_dir = tmp_path / "engine-out"
    result = run_connectors(
        base,
        connectors,
        output_dir=out_dir,
        ledger=loaded_ledger,
        options=EngineOptions(as_of=AS_OF, allow_tier2_mint=True),
        connector_input_pins={
            "cisa_gov": {"cisa_dotgov_domains": cisa_pin},
            "openstates": {
                "openstates_people": os_people_pin,
                "openstates_organizations": os_orgs_pin,
                "openstates_roles": os_roles_pin,
            },
            "usac_erate": {"usac_erate_service_providers": usac_pin},
            "epa_tri": {
                "epa_tri_facilities": tri_pin,
                "sam_duns_crosswalk": tri_duns_pin,
            },
            "plum": {"opm_plum_positions": plum_pin},
        },
    )
    assert len(result.connector_summaries) == 5

    # 5. Execute ALL 4 hardened DataFusion SQL guards declared in stream_3d.json against merged output tables!
    con = duckdb.connect(":memory:")
    try:
        con.execute("CREATE MACRO regexp_like(s, p) AS regexp_matches(s, p)")
        con.register(
            "organizations",
            con.read_parquet(str(result.tables_dir / "linked/organizations.parquet")),
        )
        con.register(
            "entity_identifiers",
            con.read_parquet(
                str(result.tables_dir / "linked/entity-identifiers.parquet")
            ),
        )
        con.register(
            "entity_redirects",
            con.read_parquet(
                str(result.tables_dir / "linked/entity-redirects.parquet")
            ),
        )
        con.register(
            "entity_judgements",
            con.read_parquet(
                str(result.tables_dir / "linked/entity-judgements.parquet")
            ),
        )
        con.register(
            "entity_relationships",
            con.read_parquet(
                str(result.tables_dir / "linked/entity-relationships.parquet")
            ),
        )

        for sql_guard in frag["guards"]["sql_guards"]:
            query = sql_guard["query"].replace("${object}", "entity_relationships")
            violations = int(con.execute(query).fetchone()[0])
            assert violations == 0, (
                f"{sql_guard['name']} failed with {violations} violation(s)"
            )

        # Verify Tier-2 ref_orgs (CISA city, USAC FRN, EPA TRI facility) and Tier-1 OpenStates legislator landed!
        ref_kinds = {
            r[0]
            for r in con.execute(
                "SELECT DISTINCT org_kind FROM organizations WHERE org_id LIKE 'ref_org:%'"
            ).fetchall()
        }
        assert {
            "state_or_local_government",
            "telecom_provider",
            "epa_tri_facility",
        } <= ref_kinds

        rel_types_landed = {
            r[0]
            for r in con.execute(
                "SELECT DISTINCT relationship_type FROM entity_relationships"
            ).fetchall()
        }
        assert {
            "state_legislator_in",
            "state_chamber_of",
            "committee_member",
            "epa_tri_parent_of",
            "appointed_to",
        } <= rel_types_landed

        # Verify corroborated ocd_person attached to existing bioguide legislator & dotgov_domain attached to federal agency!
        attached_ocd = con.execute(
            "SELECT person_id FROM entity_identifiers WHERE source_system = 'ocd_person' AND source_identifier = ?",
            [os_pid_cross],
        ).fetchone()
        bioguide_pid = con.execute(
            "SELECT person_id FROM entity_identifiers WHERE source_system = 'bioguide' AND source_identifier = ?",
            [bioguide_id],
        ).fetchone()
        assert (
            attached_ocd is not None
            and bioguide_pid is not None
            and attached_ocd[0] == bioguide_pid[0]
        )

        attached_dotgov = con.execute(
            "SELECT COUNT(*) FROM entity_identifiers WHERE source_system = 'dotgov_domain' AND source_identifier IN ('agency-test.gov', 'austintexas.gov')"
        ).fetchone()[0]
        assert attached_dotgov == 2
    finally:
        con.close()


def test_plum_historical_vacate_date_sets_valid_through_never_open_ended(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """P0 regression: Historical departed appointees get valid_through=vacate_date (never open-ended None)."""
    _patch_stream_3d_registries(monkeypatch)
    conn = OpmPlumConnector()

    plum_pin = _write_pin(
        tmp_path / "opm_plum_historical.parquet",
        pa.Table.from_pylist(
            [
                # 1. Live OPM pattern: Historical with expiration_date=None and ISO vacate_date in source_locator_json
                {
                    "position_record_id": "plum-hist-iso",
                    "agency_name": "Department of Energy",
                    "organization_name": "Office of the Secretary",
                    "position_title": "Assistant Secretary",
                    "incumbent_name": "Andrew Fois",
                    "appointment_type": "PAS",
                    "is_senior_publishable": True,
                    "incumbent_start_date": "2022-01-15",
                    "expiration_date": None,
                    "publication_date": "2026-12-24",
                    "source_format": "opm_spa_csv",
                    "source_locator_json": json.dumps(
                        {"position_status": "Historical", "vacate_date": "2025-01-21"}
                    ),
                    "vacate_date": None,
                },
                # 2. MM/DD/YYYY vacate_date earlier than statutory expiration_date -> valid_through=vacate_date!
                {
                    "position_record_id": "plum-hist-usdate",
                    "agency_name": "Department of Energy",
                    "organization_name": "Office of Policy",
                    "position_title": "Senior Counsel",
                    "incumbent_name": "Charles Ward",
                    "appointment_type": "PA",
                    "is_senior_publishable": True,
                    "incumbent_start_date": "01/20/2023",
                    "expiration_date": "2028-01-20",
                    "publication_date": "2026-12-24",
                    "source_format": "opm_spa_csv",
                    "source_locator_json": json.dumps(
                        {"position_status": "Historical", "vacate_date": "09/25/2025"}
                    ),
                    "vacate_date": None,
                },
                # 3. Dedicated vacate_date column with NULL start_date -> valid_from=valid_through=vacate_date (never wiped!)
                {
                    "position_record_id": "plum-hist-col",
                    "agency_name": "Department of Energy",
                    "organization_name": "Office of Science",
                    "position_title": "Deputy Director",
                    "incumbent_name": "James Miller",
                    "appointment_type": "NA",
                    "is_senior_publishable": True,
                    "incumbent_start_date": None,
                    "expiration_date": None,
                    "publication_date": "2026-12-24",
                    "source_format": "opm_spa_csv",
                    "source_locator_json": json.dumps({"position_status": "Historical"}),
                    "vacate_date": "2025-11-19",
                },
                # 4. Historical missing BOTH vacate_date and expiration_date -> NEVER emitted as open-ended!
                {
                    "position_record_id": "plum-hist-missing-end",
                    "agency_name": "Department of Energy",
                    "organization_name": "Office of Science",
                    "position_title": "Former Chief of Staff",
                    "incumbent_name": "Ghost Departed",
                    "appointment_type": "PAS",
                    "is_senior_publishable": True,
                    "incumbent_start_date": "2021-05-01",
                    "expiration_date": None,
                    "publication_date": "2026-12-24",
                    "source_format": "opm_spa_csv",
                    "source_locator_json": json.dumps(
                        {"position_status": "Historical", "vacate_date": None}
                    ),
                    "vacate_date": None,
                },
                # 5. Currently Filled control row -> valid_through=None (is_current == True)
                {
                    "position_record_id": "plum-filled-ctrl",
                    "agency_name": "Department of Energy",
                    "organization_name": "Office of the Secretary",
                    "position_title": "Deputy Secretary",
                    "incumbent_name": "Current Serving",
                    "appointment_type": "PAS",
                    "is_senior_publishable": True,
                    "incumbent_start_date": "2025-02-01",
                    "expiration_date": None,
                    "publication_date": "2026-12-24",
                    "source_format": "opm_spa_csv",
                    "source_locator_json": json.dumps(
                        {"position_status": "Filled", "vacate_date": None}
                    ),
                    "vacate_date": None,
                },
            ]
        ),
        "opm_plum_appointee",
    )

    out = conn.extract(
        ConnectorContext(
            as_of=AS_OF,
            base_tables=_write_base_plum_tables(tmp_path / "base"),
            scratch_dir=tmp_path / "scratch",
            input_pins={"opm_plum_positions": plum_pin},
        )
    )

    obs_names = {r["canonical_name"] for r in out.entity_obs.to_pylist()}
    assert "Ghost Departed" not in obs_names
    assert obs_names == {"Andrew Fois", "Charles Ward", "James Miller", "Current Serving"}

    rels_by_role = {r["role_detail"]: r for r in out.rel_claim.to_pylist()}
    assert set(rels_by_role) == {
        "Assistant Secretary [PAS]",
        "Senior Counsel [PA]",
        "Deputy Director [NA]",
        "Deputy Secretary [PAS]",
    }

    # All Historical rows have closed valid_through < AS_OF (so is_current is False)!
    fois = rels_by_role["Assistant Secretary [PAS]"]
    assert fois["valid_from"] == date(2022, 1, 15)
    assert fois["valid_through"] == date(2025, 1, 21)
    assert fois["valid_through"] < AS_OF
    assert fois["validity_basis"] == "stated"

    ward = rels_by_role["Senior Counsel [PA]"]
    assert ward["valid_from"] == date(2023, 1, 20)
    assert ward["valid_through"] == date(2025, 9, 25)
    assert ward["valid_through"] < AS_OF

    miller = rels_by_role["Deputy Director [NA]"]
    assert miller["valid_from"] == date(2025, 11, 19)
    assert miller["valid_through"] == date(2025, 11, 19)
    assert miller["valid_through"] < AS_OF

    # Filled control row remains open-ended (valid_through=None -> currently serving)
    ctrl = rels_by_role["Deputy Secretary [PAS]"]
    assert ctrl["valid_from"] == date(2025, 2, 1)
    assert ctrl["valid_through"] is None

    connector_engine._validate_connector_output_duckdb(
        conn,
        out,
        allowed_source_shas=frozenset(p.sha256 for p in out.source_pins),
        allow_tier2_mint=True,
    )
    _assert_no_open_held_collision(out)


def test_j0_8_plum_secretary_of_war_eop_oig_html_entities_and_negative_controls(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """J0-8: Resolve 2026 Secretary of War, EOP sub-offices, military depts, OIG fallback,
    independent agencies, and HTML-escaped entities while keeping SC privacy wall & CISA lock intact."""
    _patch_stream_3d_registries(monkeypatch)
    conn = OpmPlumConnector()

    base_dir = tmp_path / "base_j08_plum"
    base_dir.mkdir(parents=True, exist_ok=True)
    orgs_p = base_dir / "organizations.parquet"
    people_p = base_dir / "people.parquet"
    ids_p = base_dir / "entity-identifiers.parquet"
    fa_p = base_dir / "federal-agencies.parquet"

    agencies = [
        ("org:dod0000000000001", "Department of Defense", "federal_agencies", "defense-department"),
        ("org:omb0000000000001", "Office of Management and Budget", "federal_agencies", "management-and-budget-office"),
        ("org:nvy0000000000001", "Department of the Navy", "federal_agencies", "navy-department"),
        ("org:dol0000000000001", "Department of Labor", "federal_agencies", "labor-department"),
        ("org:cftc000000000001", "Commodity Futures Trading Commission", "federal_agencies", "commodity-futures-trading-commission"),
        ("org:hhs0000000000001", "Department of Health and Human Services", "federal_agencies", "health-and-human-services-department"),
        ("org:her0000000000001", "Commission for the Preservation of America's Heritage Abroad", "federal_agencies", "commission-for-the-preservation-of-americas-heritage-abroad"),
        ("org:dhs0000000000001", "Department of Homeland Security", "federal_agencies", "homeland-security-department"),
        ("org:fed4a8fb97e99821", "Cybersecurity and Infrastructure Security Agency", "federal_hierarchy_org", "500044551"),
    ]
    pq.write_table(
        pa.Table.from_pylist(
            [
                {
                    "org_id": oid,
                    "canonical_name": cname,
                    "org_kind": "federal_agency",
                    "parent_org_id": None,
                    "state": "DC",
                    "country": "US",
                    "status": "active",
                    "audience": "publishable",
                }
                for oid, cname, _, _ in agencies
            ]
        ),
        orgs_p,
    )
    pq.write_table(
        pa.Table.from_pylist(
            [
                {
                    "entity_kind": "organization",
                    "source_system": sys_n,
                    "source_identifier": slug,
                    "person_id": None,
                    "org_id": oid,
                    "is_primary": True,
                    "valid_from": None,
                    "valid_through": None,
                    "audience": "publishable",
                }
                for oid, _, sys_n, slug in agencies
            ]
        ),
        ids_p,
    )
    pq.write_table(
        pa.Table.from_pylist(
            [
                {
                    "person_id": "person:empty00000000001",
                    "canonical_name": "Unused Placeholder",
                    "normalized_name": "unused placeholder",
                    "birth_year": 1970,
                    "primary_role": "legislator",
                    "status": "active",
                    "audience": "publishable",
                }
            ]
        ),
        people_p,
    )
    pq.write_table(
        pa.Table.from_pylist(
            [
                {
                    "agency_id": "commission-for-the-preservation-of-americas-heritage-abroad",
                    "canonical_name": "Commission for the Preservation of America's Heritage Abroad",
                    "short_name": None,
                    "parent_agency_id": None,
                    "status": None,
                },
                {
                    "agency_id": "inactive-board-slug",
                    "canonical_name": "Defunct Historical Advisory Board",
                    "short_name": "DHAB",
                    "parent_agency_id": None,
                    "status": "INACTIVE",
                },
            ]
        ),
        fa_p,
    )

    plum_pin = _write_pin(
        tmp_path / "plum_j08.parquet",
        pa.Table.from_pylist(
            [
                # 1) 2026 live alias: OFFICE OF THE SECRETARY OF WAR -> defense-department
                {
                    "position_record_id": "j08-1",
                    "agency_name": "OFFICE OF THE SECRETARY OF WAR",
                    "organization_name": "Office of the Secretary",
                    "position_title": "Deputy Secretary of War",
                    "incumbent_name": "Alex Warsec",
                    "appointment_type": "PAS",
                    "incumbent_start_date": "2025-03-01",
                    "expiration_date": None,
                    "publication_date": "2026-12-23",
                    "source_locator_json": "{}",
                },
                # 2) EOP sub-office strip: OMB -> management-and-budget-office
                {
                    "position_record_id": "j08-2",
                    "agency_name": "EXECUTIVE OFFICE OF THE PRESIDENT - OFFICE OF MANAGEMENT AND BUDGET",
                    "organization_name": "Office of the Director",
                    "position_title": "Deputy Director for Management",
                    "incumbent_name": "Morgan Budget",
                    "appointment_type": "PAS",
                    "incumbent_start_date": "2025-03-01",
                    "expiration_date": None,
                    "publication_date": "2026-12-23",
                    "source_locator_json": "{}",
                },
                # 3) Military department: DEPARTMENT OF THE NAVY -> navy-department
                {
                    "position_record_id": "j08-3",
                    "agency_name": "DEPARTMENT OF THE NAVY",
                    "organization_name": "Office of the Secretary",
                    "position_title": "Secretary of the Navy",
                    "incumbent_name": "Jordan Maritime",
                    "appointment_type": "PAS",
                    "incumbent_start_date": "2025-03-01",
                    "expiration_date": None,
                    "publication_date": "2026-12-23",
                    "source_locator_json": "{}",
                },
                # 4) OIG parent fallback: DEPARTMENT OF LABOR OFFICE OF INSPECTOR GENERAL -> labor-department
                {
                    "position_record_id": "j08-4",
                    "agency_name": "DEPARTMENT OF LABOR OFFICE OF INSPECTOR GENERAL",
                    "organization_name": "Inspector General",
                    "position_title": "Inspector General",
                    "incumbent_name": "Casey Auditor",
                    "appointment_type": "PAS",
                    "incumbent_start_date": "2025-03-01",
                    "expiration_date": None,
                    "publication_date": "2026-12-23",
                    "source_locator_json": "{}",
                },
                # 5) Independent agency: CFTC
                {
                    "position_record_id": "j08-5",
                    "agency_name": "COMMODITY FUTURES TRADING COMMISSION",
                    "organization_name": "Commission",
                    "position_title": "Chair",
                    "incumbent_name": "Taylor Futures",
                    "appointment_type": "PAS",
                    "incumbent_start_date": "2025-03-01",
                    "expiration_date": None,
                    "publication_date": "2026-12-23",
                    "source_locator_json": "{}",
                },
                # 6) HTML entity unescaping (&amp;) before normalization -> HHS
                {
                    "position_record_id": "j08-6",
                    "agency_name": "DEPARTMENT OF HEALTH &amp; HUMAN SERVICES",
                    "organization_name": "Immediate Office",
                    "position_title": "Deputy Secretary",
                    "incumbent_name": "Riley Health",
                    "appointment_type": "PAS",
                    "incumbent_start_date": "2025-03-01",
                    "expiration_date": None,
                    "publication_date": "2026-12-23",
                    "source_locator_json": "{}",
                },
                # 7) HTML entity unescaping (&#039; containing ';') -> live source/federal-agencies lookup!
                {
                    "position_record_id": "j08-7",
                    "agency_name": "COMMISSION FOR THE PRESERVATION OF AMERICA&#039;S HERITAGE ABROAD",
                    "organization_name": "Commission",
                    "position_title": "Commissioner",
                    "incumbent_name": "Avery Heritage",
                    "appointment_type": "PA",
                    "incumbent_start_date": "2025-03-01",
                    "expiration_date": None,
                    "publication_date": "2026-12-23",
                    "source_locator_json": "{}",
                },
                # 8) ss-dr3d lock: CISA inside DHS must STILL target federal_hierarchy_org:500044551, NEVER DHS!
                {
                    "position_record_id": "j08-8",
                    "agency_name": "DEPARTMENT OF HOMELAND SECURITY",
                    "organization_name": "Cybersecurity &amp; Infrastructure Security Agency",
                    "position_title": "Deputy Director",
                    "incumbent_name": "Quinn Cyber",
                    "appointment_type": "NA",
                    "incumbent_start_date": "2025-03-01",
                    "expiration_date": None,
                    "publication_date": "2026-12-23",
                    "source_locator_json": "{}",
                },
                # 9) Planted negative: truly unmapped / INACTIVE agency -> HELD (opm-plum-agency-unmapped-held)!
                {
                    "position_record_id": "j08-9",
                    "agency_name": "Defunct Historical Advisory Board",
                    "organization_name": "Board",
                    "position_title": "Chair",
                    "incumbent_name": "Pat Unmapped",
                    "appointment_type": "PAS",
                    "incumbent_start_date": "2025-03-01",
                    "expiration_date": None,
                    "publication_date": "2026-12-23",
                    "source_locator_json": "{}",
                },
                # 10) Planted negative: uncorroborated SC staffer at Secretary of War -> strictly HELD (privacy wall)!
                {
                    "position_record_id": "j08-10",
                    "agency_name": "OFFICE OF THE SECRETARY OF WAR",
                    "organization_name": "Public Affairs",
                    "position_title": "Confidential Assistant",
                    "incumbent_name": "Private Schedc Staffer",
                    "appointment_type": "SC",
                    "incumbent_start_date": "2025-03-01",
                    "expiration_date": None,
                    "publication_date": "2026-12-23",
                    "source_locator_json": "{}",
                },
            ]
        ),
        "opm_plum_appointee",
    )

    out = conn.extract(
        ConnectorContext(
            as_of=AS_OF,
            base_tables={
                "linked/organizations": orgs_p,
                "linked/people": people_p,
                "linked/entity-identifiers": ids_p,
                "source/federal-agencies": fa_p,
            },
            scratch_dir=tmp_path / "scratch_j08_plum",
            input_pins={"opm_plum_positions": plum_pin},
        )
    )
    connector_engine._validate_connector_output_duckdb(
        conn,
        out,
        allowed_source_shas=frozenset(p.sha256 for p in out.source_pins),
        allow_tier2_mint=True,
    )
    _assert_no_open_held_collision(out)

    # All 8 senior appointments resolve cleanly; unmapped board and SC staffer never minted!
    obs_names = {r["canonical_name"] for r in out.entity_obs.to_pylist()}
    assert obs_names == {
        "Alex Warsec",
        "Morgan Budget",
        "Jordan Maritime",
        "Casey Auditor",
        "Taylor Futures",
        "Riley Health",
        "Avery Heritage",
        "Quinn Cyber",
    }
    assert "Private Schedc Staffer" not in obs_names
    assert "Pat Unmapped" not in obs_names

    rel_targets = {
        r["role_detail"]: (r["object_system"], r["object_identifier"])
        for r in out.rel_claim.to_pylist()
    }
    assert rel_targets == {
        "Deputy Secretary of War [PAS]": ("federal_agencies", "defense-department"),
        "Deputy Director for Management [PAS]": ("federal_agencies", "management-and-budget-office"),
        "Secretary of the Navy [PAS]": ("federal_agencies", "navy-department"),
        "Inspector General [PAS]": ("federal_agencies", "labor-department"),
        "Chair [PAS]": ("federal_agencies", "commodity-futures-trading-commission"),
        "Deputy Secretary [PAS]": ("federal_agencies", "health-and-human-services-department"),
        "Commissioner [PA]": ("federal_agencies", "commission-for-the-preservation-of-americas-heritage-abroad"),
        "Deputy Director [NA]": ("federal_hierarchy_org", "500044551"),
    }

    q_by_ruling = {r["ruling"]: r for r in out.judgement_or_queue.to_pylist()}
    assert set(q_by_ruling) == {
        "opm-plum-agency-unmapped-held",
        "opm-plum-schedule-c-held",
    }
    assert q_by_ruling["opm-plum-schedule-c-held"]["audience"] == "internal_evidence_only"

    # P1-3 & P2-2 regression:
    # (a) When CISA anchor (federal_hierarchy_org:500044551) is ABSENT from base_anchors, CISA MUST NOT
    #     fall through to DHS (homeland-security-department) -> fails closed into opm-plum-agency-unmapped-held!
    # (b) Inverted OIG prefix ("OFFICE OF INSPECTOR GENERAL FOR DEPARTMENT OF LABOR") resolves cleanly!
    from spicyentities.connectors._federal_agencies import resolve_federal_agency_anchor

    dhs_only_anchors = frozenset({("federal_agencies", "homeland-security-department")})
    assert (
        resolve_federal_agency_anchor(
            ["Cybersecurity & Infrastructure Security Agency", "Department of Homeland Security"],
            base_anchors=dhs_only_anchors,
            has_base=True,
        )
        is None
    )
    assert resolve_federal_agency_anchor(
        ["OFFICE OF INSPECTOR GENERAL FOR DEPARTMENT OF LABOR"],
        base_anchors=frozenset({("federal_agencies", "labor-department")}),
        has_base=True,
    ) == ("federal_agencies", "labor-department")


def test_plum_refuses_an_opm_export_without_position_status(tmp_path: Path) -> None:
    """Without OPM's status a departed appointee looks current (Carla Hayden left on 2025-05-08)."""
    row = {
        "position_record_id": "plum-1", "agency_name": "Library of Congress", "organization_name": None,
        "position_title": "Librarian of Congress", "incumbent_name": "Carla Hayden", "appointment_type": "PAS",
        "incumbent_start_date": "2016-09-14", "expiration_date": None, "publication_date": "2026-12-24",
        "source_format": "opm_spa_csv", "source_locator_json": '{"csv_record": 2}',
    }
    pin = _write_pin(tmp_path / "plum.parquet", pa.Table.from_pylist([row]), "opm_plum_appointee")
    with pytest.raises(ValueError, match="no position_status"):
        OpmPlumConnector().extract(ConnectorContext(
            as_of=AS_OF, base_tables=_write_base_plum_tables(tmp_path / "base"), scratch_dir=tmp_path / "scratch",
            input_pins={"opm_plum_positions": pin},
        ))


def _plum_row(name: str, record: str, start: str, **extra: Any) -> dict[str, Any]:
    return {
        "position_record_id": record, "agency_name": "Department of Energy", "organization_name": None,
        "position_title": "Assistant Secretary", "incumbent_name": name, "appointment_type": "PAS",
        "incumbent_start_date": start, "expiration_date": None, "vacate_date": None, "position_status": "Filled",
        "publication_date": "2026-12-24", "source_format": "opm_spa_csv", "source_locator_json": "{}", **extra,
    }


def _extract_plum(tmp_path: Path, rows: list[dict[str, Any]], base: dict[str, Path]) -> Any:
    schema = pa.schema([(name, pa.string()) for name in rows[0]])
    pin = _write_pin(tmp_path / "plum.parquet", pa.Table.from_pylist(rows, schema=schema), "opm_plum_appointee")
    return OpmPlumConnector().extract(ConnectorContext(
        as_of=AS_OF, base_tables=base, scratch_dir=tmp_path / "scratch", input_pins={"opm_plum_positions": pin},
    ))


def _with_people(base: dict[str, Path], people: list[tuple[str, str, str, str]], rels: list[dict[str, Any]]) -> None:
    """Add (person ID, name, system, identifier) rows and relationships to the base tables."""
    from spicyentities.names import normalize_name

    additions = {
        "linked/people": [
            {"person_id": pid, "canonical_name": name, "normalized_name": normalize_name(name), "birth_year": None,
             "primary_role": "executive_official", "status": "active", "audience": "publishable"}
            for pid, name, _, _ in people
        ],
        "linked/entity-identifiers": [
            {"entity_kind": "person", "source_system": system, "source_identifier": identifier, "person_id": pid,
             "org_id": None, "is_primary": True, "valid_from": None, "valid_through": None, "audience": "publishable"}
            for pid, _, system, identifier in people
        ],
        "linked/entity-relationships": [
            {"subject_kind": "person", "object_kind": "organization", "object_system": "federal_agencies", **rel}
            for rel in rels
        ],
    }
    for alias, rows in additions.items():
        table = pq.read_table(base[alias])
        pq.write_table(
            pa.concat_tables([table, pa.Table.from_pylist(rows)], promote_options="permissive"), base[alias]
        )


def _stored_appointment(
    system: str, identifier: str, start: date, role: str, agency: str = "energy-department"
) -> dict[str, Any]:
    return {
        "relationship_type": "appointed_to", "subject_system": system, "subject_identifier": identifier,
        "object_identifier": agency, "asserted_by": "opm:plum-book",
        "method_version": "opm-plum-connector@1.0", "valid_from": start, "role_detail": role,
    }


def test_plum_excludes_placeholder_incumbents_even_when_marked_filled(tmp_path: Path) -> None:
    out = _extract_plum(tmp_path, [
        _plum_row("Open Seat", "p1", "2025-03-02"),
        _plum_row("Position To Be Filled", "p2", "2025-03-02", appointment_type="SC"),
        _plum_row("Vacancy", "p3", "2025-03-02"),
        _plum_row("Chief Judge", "p4", "2025-03-02"),
        _plum_row("Alex Vacancy", "p5", "2025-03-02"),
    ], _write_base_plum_tables(tmp_path / "base"))
    assert out.entity_obs["canonical_name"].to_pylist() == ["Alex Vacancy"]
    assert out.rel_claim["subject_identifier"].to_pylist() == out.entity_obs["anchor_identifier"].to_pylist()
    assert out.judgement_or_queue.num_rows == 0


def test_plum_namesake_elsewhere_does_not_make_a_new_person(tmp_path: Path) -> None:
    """Jeffrey Kessler: one of two namesakes is tied to the agency. Two tied to it stay unresolved."""
    base = _write_base_plum_tables(tmp_path / "base")
    tie = {"relationship_type": "former_official_of", "object_identifier": "energy-department"}
    _with_people(
        base,
        [("person:k1", "Jeffrey Kessler", "senate_nomination", "115-pn-1202"),
         ("person:k2", "Jeffrey Kessler", "opm_plum_appointee", "plum:2019:eb42e94aa7228dee"),
         ("person:t1", "Pat Twin", "senate_nomination", "115-pn-1"),
         ("person:t2", "Pat Twin", "senate_nomination", "115-pn-2")],
        [{**tie, "subject_system": "senate_nomination", "subject_identifier": pn}
         for pn in ("115-pn-1202", "115-pn-1", "115-pn-2")],
    )
    out = _extract_plum(tmp_path, [
        _plum_row("JEFFREY KESSLER", "p1", "2025-03-02"), _plum_row("PAT TWIN", "p2", "2025-03-03"),
        _plum_row("JEFFREY KESSLER", "p3", "2025-04-01", appointment_type="SC"),
    ], base)
    subjects = [(r["subject_system"], r["subject_identifier"]) for r in out.rel_claim.to_pylist()]
    assert subjects[0] == ("senate_nomination", "115-pn-1202") and len(subjects) == 2
    assert [r["canonical_name"] for r in out.entity_obs.to_pylist()] == ["PAT TWIN"]
    assert {r["category"] for r in out.judgement_or_queue.to_pylist()} == {"opm-plum-crosslink", "opm-plum-schedule-c"}


def test_plum_term_expiration_is_not_a_departure(tmp_path: Path) -> None:
    """A holdover member stays open past the term, and a departure before the term's end keeps its own day."""
    out = _extract_plum(tmp_path, [
        _plum_row("Holdover Member", "p1", "2010-05-05", expiration_date="2012-06-05"),
        _plum_row("Serving Member", "p2", "2025-10-20", expiration_date="2030-06-30"),
        _plum_row("Removed Member", "p3", "2023-08-28", expiration_date="2029-12-16", vacate_date="2025-01-27",
                  position_status="Historical"),
        _plum_row("Late Leaver", "p4", "2015-01-01", expiration_date="2020-01-01", vacate_date="2025-02-01",
                  position_status="Historical"),
    ], _write_base_plum_tables(tmp_path / "base"))
    ends = {r["valid_from"]: r["valid_through"] for r in out.rel_claim.to_pylist()}
    assert ends == {
        date(2010, 5, 5): None, date(2025, 10, 20): None,
        date(2023, 8, 28): date(2025, 1, 27), date(2015, 1, 1): date(2025, 2, 1),
    }


def test_plum_dates_every_stored_copy_of_an_appointment(tmp_path: Path) -> None:
    """The base can hold one appointment under two records of a person, one with its apostrophe stored as a code."""
    base = _write_base_plum_tables(tmp_path / "base")
    start = date(2025, 1, 27)
    _with_people(
        base,
        [("person:o1", "MARK O&amp;#039;NEILL", "opm_plum_appointee", "plum:2026:00000000000000a1"),
         ("person:o2", "MARK O'NEILL", "senate_nomination", "119-pn-9"),
         ("person:s1", "Sam Staffer", "opm_plum_appointee", "plum:2026:00000000000000b1")],
        [_stored_appointment("opm_plum_appointee", "plum:2026:00000000000000a1", start, "Chief of Staff [NA]"),
         _stored_appointment("senate_nomination", "119-pn-9", start, "Chief of Staff [NA]"),
         _stored_appointment("opm_plum_appointee", "plum:2026:00000000000000b1", start, "Counselor [NA]")],
    )
    left = {"vacate_date": "2025-08-09", "position_status": "Historical"}
    out = _extract_plum(tmp_path, [
        _plum_row("MARK O'NEILL", "p1", "2025-01-27", appointment_type="NA", **left),
        _plum_row("SAM STAFFER", "p2", "2025-01-27", appointment_type="SC", **left),
    ], base)
    assert {(r["subject_identifier"], r["valid_through"]) for r in out.rel_claim.to_pylist()} == {
        ("plum:2026:00000000000000a1", date(2025, 8, 9)), ("119-pn-9", date(2025, 8, 9)),
    }
    assert out.entity_obs.num_rows == 0
    assert [r["category"] for r in out.judgement_or_queue.to_pylist()] == ["opm-plum-schedule-c"]


def test_plum_dates_the_copy_filed_under_the_parent_department(tmp_path: Path) -> None:
    """An older extract filed a CISA job under Homeland Security. Both copies end together, and none is added."""
    base = _write_base_plum_tables(tmp_path / "base")
    start = date(2025, 1, 27)
    organizations = pq.read_table(base["linked/organizations"]).to_pylist()
    identifiers = pq.read_table(base["linked/entity-identifiers"]).to_pylist()
    department = {**organizations[0], "org_id": "org:dhs0000000000001", "canonical_name": "Department of Homeland Security"}
    anchor = {**identifiers[0], "source_identifier": "homeland-security-department", "org_id": department["org_id"]}
    pq.write_table(pa.Table.from_pylist([*organizations, department]), base["linked/organizations"])
    pq.write_table(pa.Table.from_pylist([*identifiers, anchor]), base["linked/entity-identifiers"])
    _with_people(
        base, [("person:m1", "Andre Both", "senate_nomination", "119-pn-1"),
               ("person:m2", "Dana Department", "senate_nomination", "119-pn-2")],
        [{**_stored_appointment("senate_nomination", "119-pn-1", start, "Counselor [NA]", "500044551"),
          "object_system": "federal_hierarchy_org"},
         _stored_appointment("senate_nomination", "119-pn-1", start, "Counselor [NA]", "homeland-security-department"),
         _stored_appointment("senate_nomination", "119-pn-2", start, "Counselor [NA]", "homeland-security-department")],
    )
    job = {"agency_name": "Department of Homeland Security", "appointment_type": "NA", "vacate_date": "2025-08-09",
           "organization_name": "Cybersecurity and Infrastructure Security Agency", "position_status": "Historical"}
    out = _extract_plum(tmp_path, [
        _plum_row("ANDRE BOTH", "p1", "2025-01-27", **job), _plum_row("DANA DEPARTMENT", "p2", "2025-01-27", **job),
    ], base)
    assert {(r["subject_identifier"], r["object_identifier"], r["valid_through"]) for r in out.rel_claim.to_pylist()} == {
        ("119-pn-1", "500044551", date(2025, 8, 9)),
        ("119-pn-1", "homeland-security-department", date(2025, 8, 9)),
        ("119-pn-2", "homeland-security-department", date(2025, 8, 9)),
    }
