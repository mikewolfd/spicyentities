"""Unit and Stage 1-4 connector_engine integration tests for Wave 3A CMS Owners connector."""

from __future__ import annotations

import json
from datetime import date
from decimal import Decimal
from hashlib import sha256
from pathlib import Path
from typing import Any

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from ddk.catalog import build_catalog as ddk_build_catalog

from spicyentities import connector_engine, connector_spec, guards
from spicyentities.base_snapshot import freeze_base_snapshot, load_base_snapshot
from spicyentities.build import build_seed_release, write_catalog_declarations
from spicyentities.connector_engine import (
    EngineOptions,
    UnissuedAnchorError,
    run_connectors,
)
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
from spicyentities.connectors.cms_owners import (
    CMS_ASSERTER_CHOW,
    CMS_ASSERTER_MA_PARENTS,
    CMS_ASSERTER_OWNERSHIP,
    CMS_RULING_CCN_MULTI_HOLDER,
    CMS_RULING_NPI_MULTI_PAC,
    CmsOwnersConnector,
    _compute_ccn_tenures,
    _connect_duckdb,
)
from spicyentities.ddk_backend import DdkSeedCatalogBackend
from spicyentities.fixtures import write_fixture_ledger
from spicyentities.ledger import Anchor, issue, load_ledger
from spicyentities.rulings import Ruling

AS_OF = date(2026, 12, 23)
REPO_ROOT = Path(__file__).resolve().parents[1]
FRAGMENT_PATH = (
    REPO_ROOT / "src" / "spicyentities" / "connectors" / "fragments" / "stream_3a.json"
)


class _OfflineDdkBackend(DdkSeedCatalogBackend):
    """Real DDK catalog builder using offline stub DocSpec jobs (zero external binary required)."""

    def compile_quality_counters(self, schema: Any, table_name: str) -> dict[str, Any]:
        return {"queries": [], "rules": []}

    def execute_job(
        self,
        docspec_bin: str,
        limits: Any,
        *,
        evidence_dir: Path,
        timeout: int,
        job_spec: Any,
        input_digests: Any,
        spec_path: Path,
    ) -> dict[str, Any]:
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
        project_path: Path,
        *,
        metadata: Path,
        metadata_adapter: str,
        required_groups: tuple[str, ...],
        exports: tuple[str, ...],
        output: Path,
        current_selection: tuple[str, str],
        permitted_roots: tuple[Path, ...],
        docspec: str,
        docspec_limits: Any,
        docspec_evidence_dir: Path,
    ) -> Any:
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


def _pin_parquet(path: Path, table: pa.Table, *, system: str) -> ConnectorInputPin:
    path.parent.mkdir(parents=True, exist_ok=True)
    pq.write_table(table, path)
    return ConnectorInputPin(
        system=system,
        provenance="catalog",
        path=path,
        sha256=sha256(path.read_bytes()).hexdigest(),
        observed_at="2026-12-23T00:00:00Z",
        scope=f"test:{system}",
    )


def _apply_stream_3a_fragment_in_memory(
    monkeypatch: pytest.MonkeyPatch,
    *,
    npi_multiplicity: str | None = None,
) -> dict[str, Any]:
    """Simulate 3-INT wiring of stream_3a.json in-memory without editing any shared file.

    When ``npi_multiplicity`` is omitted, keeps ``guards.MULTIPLICITY_OVERRIDES`` (production
    ``npi="multiple"``) so ``cms_owners.py`` and ``connector_engine.py`` stay 100% consistent.
    Pass ``npi_multiplicity="once_per_entity"`` to test legacy single-NPI holding consistently
    across both ``guards.MULTIPLICITY_OVERRIDES`` and ``connector_engine.once_per_entity_systems``.
    """
    frag = json.loads(FRAGMENT_PATH.read_text(encoding="utf-8"))
    g = frag["guards"]

    if npi_multiplicity is not None:
        if npi_multiplicity not in ("once_per_entity", "multiple"):
            raise ValueError(f"Unsupported npi_multiplicity={npi_multiplicity!r}")
        monkeypatch.setattr(
            guards,
            "MULTIPLICITY_OVERRIDES",
            {**guards.MULTIPLICITY_OVERRIDES, "npi": npi_multiplicity},
        )

    effective_npi_mult = (
        npi_multiplicity
        if npi_multiplicity is not None
        else guards.system_multiplicity("npi")
    )

    new_sys_defs = {**guards.SYSTEM_DEFINITIONS, **g["system_definitions"]}
    new_sys_kinds = {
        **guards.SYSTEM_KINDS,
        "cms_pac_id": "organization",
        "cms_ccn": "organization",
        "npi": "organization",
    }
    new_non_merge = (*guards.NON_MERGE_KEY_SYSTEMS, *g["non_merge_key_systems_add"])
    new_rel_types = {
        **guards.RELATIONSHIP_TYPES,
        **{
            rt: (tuple(pair[0]), tuple(pair[1]))
            for rt, pair in g["relationship_types"].items()
        },
    }
    new_asserters = {**guards.RELATIONSHIP_ASSERTERS, **g["relationship_asserters"]}
    new_aud_rules = {
        **guards.RELATIONSHIP_AUDIENCE_RULES,
        **g["relationship_audience_rules"],
    }
    new_rulings = {
        **connector_engine.RULINGS,
        **{
            rid: Ruling(int(r["section"]), str(r["disposition"]), str(r["text"]))
            for rid, r in frag["rulings"].items()
        },
    }
    patterns = {
        "cms_pac_id": "^[0-9]{10}$",
        "cms_ccn": "^[0-9A-Z]{6}$",
        "npi": "^[0-9]{10}$",
    }
    orig_system_pattern = connector_engine.system_pattern
    orig_once = connector_engine.once_per_entity_systems

    def _patched_pattern(sys_name: str) -> str | None:
        if sys_name in patterns:
            return patterns[sys_name]
        return orig_system_pattern(sys_name)

    def _patched_once() -> tuple[str, ...]:
        once = {*orig_once(), "cms_pac_id"}
        if effective_npi_mult == "once_per_entity":
            once.add("npi")
        else:
            once.discard("npi")
        return tuple(sorted(once))

    for mod in (connector_spec, connector_engine):
        if hasattr(mod, "SYSTEM_DEFINITIONS"):
            monkeypatch.setattr(mod, "SYSTEM_DEFINITIONS", new_sys_defs)
        if hasattr(mod, "RELATIONSHIP_TYPES"):
            monkeypatch.setattr(mod, "RELATIONSHIP_TYPES", new_rel_types)
        if hasattr(mod, "RELATIONSHIP_ASSERTERS"):
            monkeypatch.setattr(mod, "RELATIONSHIP_ASSERTERS", new_asserters)
    monkeypatch.setattr(connector_engine, "SYSTEM_KINDS", new_sys_kinds)
    monkeypatch.setattr(connector_engine, "NON_MERGE_KEY_SYSTEMS", new_non_merge)
    monkeypatch.setattr(connector_engine, "RELATIONSHIP_AUDIENCE_RULES", new_aud_rules)
    monkeypatch.setattr(connector_engine, "RULINGS", new_rulings)
    monkeypatch.setattr(connector_engine, "system_pattern", _patched_pattern)
    monkeypatch.setattr(connector_engine, "once_per_entity_systems", _patched_once)
    return frag


def _build_frozen_base(root: Path) -> tuple[Any, Path]:
    project = write_catalog_declarations(root / "datamap")
    ledger_path = write_fixture_ledger(root / "ledger")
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
        ledger_path=ledger_path,
    )
    return load_base_snapshot(
        snap_dir, expected_lock_sha256=manifest.lock_sha256
    ), ledger_path


def _assert_no_open_held_anchor_collision(out: Any) -> None:
    """Mirror connector_engine open_held_keys -> obs_blocked_new -> resolved_label_claims check."""
    con = duckdb.connect(":memory:")
    try:
        con.register("c_obs", out.entity_obs)
        con.register("c_id", out.id_claim)
        con.register("c_lbl", out.label_claim)
        con.register("c_jq", out.judgement_or_queue)
        held_cte = """
            WITH open_held_keys AS (
                SELECT DISTINCT entity_kind, left_source_system AS source_system, left_source_identifier AS source_identifier
                FROM c_jq WHERE record_kind = 'review_queue' AND disposition = 'held'
                UNION
                SELECT DISTINCT entity_kind, right_source_system AS source_system, right_source_identifier AS source_identifier
                FROM c_jq WHERE record_kind = 'review_queue' AND disposition = 'held'
                  AND right_source_system IS NOT NULL AND right_source_identifier IS NOT NULL
            )
        """
        for tbl_alias, label in (
            ("c_obs", "entity_obs"),
            ("c_id", "id_claim"),
            ("c_lbl", "label_claim"),
        ):
            blocked = con.execute(
                held_cte
                + f"""
                SELECT COUNT(*) FROM {tbl_alias} AS t
                JOIN open_held_keys AS h
                  ON h.entity_kind = t.entity_kind
                 AND h.source_system = t.anchor_system
                 AND h.source_identifier = t.anchor_identifier
                """
            ).fetchone()[0]
            assert blocked == 0, (
                f"{label} anchor collided with open_held_keys ({blocked} row(s))"
            )
    finally:
        con.close()


def _duckdb_sql_from_guard(
    query: str, *, projected_table: str = "projected_relationships"
) -> str:
    """Translate DataFusion ODCS guard SQL (`regexp_like`, `${object}`) to DuckDB SQL for test execution."""
    return query.replace("${object}", projected_table).replace(
        "regexp_like(", "regexp_matches("
    )


def _build_realistic_cms_pins(data_dir: Path) -> dict[str, ConnectorInputPin]:
    # Enrollments:
    # - Facility 1 (PAC 0042198374, CCN 077229, NPI 1295785285 -> corroborated in cms_medicare_provider!)
    # - Facility 2 (PAC 9537151691, CCN 295066, NPI 1649267733 -> CHOW buyer; shared multi-PAC NPI!)
    # - Facility 3 (PAC 0840777934, CCN 295066, NPI 1649267733 -> CHOW seller; superseded on CCN 295066!)
    # - Facility 4 (PAC 1111222233, CCN 171523, NPI 1444444444 -> name/state mismatch with cms_medicare_provider!)
    # - Facility 5 (PAC 0000000000 -> all-zero invalid PAC rejected!)
    enr_tbl = pa.Table.from_pylist(
        [
            {
                "enrollment_id": "O20101105001079",
                "pac_id": "42198374",  # zero-padded to 0042198374
                "ccn": "077229",
                "npi": "1295785285",
                "provider_type": "hospital",
                "legal_name": "OAKWOOD HEALTHCARE INC",
                "dba_name": "COREWELL HEALTH WAYNE HOSPITAL",
                "city": "WAYNE",
                "state": "MI",
                "zip5": "48184",
                "incorporation_state": "MI",
                "incorporation_date": date(1990, 1, 1),
                "proprietary_nonprofit": "N",
                "release_date": date(2026, 11, 1),
                "source_locator_json": "{}",
            },
            {
                "enrollment_id": "O20040331000451",
                "pac_id": "9537151691",
                "ccn": "295066",
                "npi": "1649267733",  # multi-PAC NPI shared with seller 0840777934!
                "provider_type": "snf",
                "legal_name": "COVENANT CARE VEGAS, INC.",
                "dba_name": "SILVER HILLS HEALTH CARE CENTER",
                "city": "LAS VEGAS",
                "state": "NV",
                "zip5": "89101",
                "incorporation_state": "NV",
                "incorporation_date": date(2004, 3, 31),
                "proprietary_nonprofit": "P",
                "release_date": date(2026, 11, 1),
                "source_locator_json": "{}",
            },
            {
                "enrollment_id": "O20260120003406",
                "pac_id": "0840777934",
                "ccn": "295066",
                "npi": "1649267733",  # multi-PAC NPI!
                "provider_type": "snf",
                "legal_name": "LAS VEGAS HILLS HEALTHCARE LLC",
                "dba_name": "DESERT WILLOW POST ACUTE",
                "city": "LAS VEGAS",
                "state": "NV",
                "zip5": "89101",
                "incorporation_state": "NV",
                "incorporation_date": date(2015, 1, 1),
                "proprietary_nonprofit": "P",
                "release_date": date(2026, 11, 1),
                "source_locator_json": "{}",
            },
            {
                "enrollment_id": "O20020813000008",
                "pac_id": "1111222233",
                "ccn": "171523",
                "npi": "1444444444",
                "provider_type": "hospice",
                "legal_name": "HOSPICE OF DICKINSON COUNTY",
                "dba_name": None,
                "city": "ABILENE",
                "state": "KS",
                "zip5": "67410",
                "incorporation_state": "KS",
                "incorporation_date": date(1959, 12, 7),
                "proprietary_nonprofit": "N",
                "release_date": date(2026, 11, 1),
                "source_locator_json": "{}",
            },
            {
                "enrollment_id": "O20000000000000",
                "pac_id": "0000000000",  # all-zero MUST be rejected!
                "ccn": "999999",
                "npi": "1999999999",
                "provider_type": "hospital",
                "legal_name": "INVALID ALL ZERO PAC ORG",
                "dba_name": None,
                "city": "NOWHERE",
                "state": "TX",
                "zip5": "75001",
                "incorporation_state": None,
                "incorporation_date": None,
                "proprietary_nonprofit": "P",
                "release_date": date(2026, 11, 1),
                "source_locator_json": "{}",
            },
        ]
    )

    owners_schema = pa.schema(
        [
            ("ownership_record_id", pa.string()),
            ("enrollment_id", pa.string()),
            ("provider_type", pa.string()),
            ("enrollee_pac_id", pa.string()),
            ("enrollee_org_name", pa.string()),
            ("enrollee_ccn", pa.string()),
            ("enrollee_npi", pa.string()),
            ("owner_pac_id", pa.string()),
            ("type_owner", pa.string()),
            ("owner_org_name", pa.string()),
            ("owner_role_code", pa.string()),
            ("owner_role_text", pa.string()),
            ("association_date", pa.date32()),
            ("percentage_ownership", pa.decimal128(6, 2)),
            ("is_private_equity", pa.bool_()),
            ("is_reit", pa.bool_()),
            ("is_holding_company", pa.bool_()),
            ("is_investment_firm", pa.bool_()),
            ("is_management_services_co", pa.bool_()),
            ("is_for_profit", pa.bool_()),
            ("is_nonprofit", pa.bool_()),
            ("is_chain_home_office", pa.bool_()),
            ("owner_city", pa.string()),
            ("owner_state", pa.string()),
            ("owner_zip5", pa.string()),
            ("privacy_segregation", pa.string()),
            ("release_date", pa.date32()),
            ("source_locator_json", pa.string()),
        ]
    )
    owners_tbl = pa.Table.from_pylist(
        [
            {
                "ownership_record_id": "sha256:" + "1" * 64,
                "enrollment_id": "O20040331000451",
                "provider_type": "snf",
                "enrollee_pac_id": "9537151691",
                "enrollee_org_name": "COVENANT CARE VEGAS, INC.",
                "enrollee_ccn": "295066",
                "enrollee_npi": "1649267733",
                "owner_pac_id": "143493197",  # -> 0143493197
                "type_owner": "O",
                "owner_org_name": "SUMMIT HEALTHCARE PE HOLDINGS LLC",
                "owner_role_code": "34",
                "owner_role_text": "5% OR GREATER DIRECT OWNERSHIP INTEREST",
                "association_date": date(2025, 8, 1),
                "percentage_ownership": Decimal("75.50"),
                "is_private_equity": True,
                "is_reit": False,
                "is_holding_company": True,
                "is_investment_firm": False,
                "is_management_services_co": False,
                "is_for_profit": True,
                "is_nonprofit": False,
                "is_chain_home_office": False,
                "owner_city": "BOSTON",
                "owner_state": "MA",
                "owner_zip5": "02110",
                "privacy_segregation": "public_org",
                "release_date": date(2026, 11, 1),
                "source_locator_json": "{}",
            },
            {
                "ownership_record_id": "sha256:" + "2" * 64,
                "enrollment_id": "O20040331000451",
                "provider_type": "snf",
                "enrollee_pac_id": "9537151691",
                "enrollee_org_name": "COVENANT CARE VEGAS, INC.",
                "enrollee_ccn": "295066",
                "enrollee_npi": "1649267733",
                "owner_pac_id": "0446168215",
                "type_owner": "O",
                "owner_org_name": "REALTY HEALTHCARE REIT INC",
                "owner_role_code": "35",
                "owner_role_text": "5% OR GREATER INDIRECT OWNERSHIP INTEREST",
                "association_date": None,
                "percentage_ownership": None,
                "is_private_equity": False,
                "is_reit": True,
                "is_holding_company": False,
                "is_investment_firm": False,
                "is_management_services_co": False,
                "is_for_profit": True,
                "is_nonprofit": False,
                "is_chain_home_office": False,
                "owner_city": "NEW YORK",
                "owner_state": "NY",
                "owner_zip5": "10001",
                "privacy_segregation": "public_org",
                "release_date": date(2026, 11, 1),
                "source_locator_json": "{}",
            },
            {
                "ownership_record_id": "sha256:" + "3" * 64,
                "enrollment_id": "O20101105001079",
                "provider_type": "hospital",
                "enrollee_pac_id": "0042198374",
                "enrollee_org_name": "OAKWOOD HEALTHCARE INC",
                "enrollee_ccn": "077229",
                "enrollee_npi": "1295785285",
                "owner_pac_id": "5555666677",
                "type_owner": "O",
                "owner_org_name": "COREWELL MANAGEMENT SERVICES CO",
                "owner_role_code": "43",
                "owner_role_text": "OPERATIONAL/MANAGERIAL CONTROL",
                "association_date": date(2022, 1, 1),
                "percentage_ownership": None,
                "is_private_equity": False,
                "is_reit": False,
                "is_holding_company": False,
                "is_investment_firm": False,
                "is_management_services_co": True,
                "is_for_profit": False,
                "is_nonprofit": True,
                "is_chain_home_office": True,
                "owner_city": "GRAND RAPIDS",
                "owner_state": "MI",
                "owner_zip5": "49503",
                "privacy_segregation": "public_org",
                "release_date": date(2026, 11, 1),
                "source_locator_json": "{}",
            },
            {
                # Self-ownership row -> MUST NOT emit self-loop!
                "ownership_record_id": "sha256:" + "4" * 64,
                "enrollment_id": "O20101105001079",
                "provider_type": "hospital",
                "enrollee_pac_id": "0042198374",
                "enrollee_org_name": "OAKWOOD HEALTHCARE INC",
                "enrollee_ccn": "077229",
                "enrollee_npi": "1295785285",
                "owner_pac_id": "0042198374",
                "type_owner": "O",
                "owner_org_name": "OAKWOOD HEALTHCARE INC",
                "owner_role_code": "34",
                "owner_role_text": "5% OR GREATER DIRECT OWNERSHIP INTEREST",
                "association_date": date(2010, 1, 1),
                "percentage_ownership": Decimal("100.00"),
                "is_private_equity": False,
                "is_reit": False,
                "is_holding_company": False,
                "is_investment_firm": False,
                "is_management_services_co": False,
                "is_for_profit": False,
                "is_nonprofit": True,
                "is_chain_home_office": False,
                "owner_city": "WAYNE",
                "owner_state": "MI",
                "owner_zip5": "48184",
                "privacy_segregation": "public_org",
                "release_date": date(2026, 11, 1),
                "source_locator_json": "{}",
            },
            {
                # Individual owner TYPE - OWNER = 'I' (even with leaked text!) -> MUST BE OMITTED!
                "ownership_record_id": "sha256:" + "5" * 64,
                "enrollment_id": "O20040331000451",
                "provider_type": "snf",
                "enrollee_pac_id": "9537151691",
                "enrollee_org_name": "COVENANT CARE VEGAS, INC.",
                "enrollee_ccn": "295066",
                "enrollee_npi": "1649267733",
                "owner_pac_id": "0244499226",
                "type_owner": "I",
                "owner_org_name": "JANE INDIVIDUAL OWNER PII",
                "owner_role_code": "34",
                "owner_role_text": "5% OR GREATER DIRECT OWNERSHIP INTEREST",
                "association_date": date(2025, 8, 1),
                "percentage_ownership": Decimal("24.50"),
                "is_private_equity": None,
                "is_reit": None,
                "is_holding_company": None,
                "is_investment_firm": None,
                "is_management_services_co": None,
                "is_for_profit": None,
                "is_nonprofit": None,
                "is_chain_home_office": None,
                "owner_city": None,
                "owner_state": None,
                "owner_zip5": None,
                "privacy_segregation": "individual_owner_withheld",
                "release_date": date(2026, 11, 1),
                "source_locator_json": "{}",
            },
        ],
        schema=owners_schema,
    )

    chows_tbl = pa.Table.from_pylist(
        [
            {
                "chow_id": "sha256:" + "a" * 64,
                "provider_type": "snf",
                "ccn": "295066",
                "seller_ccn": "295066",
                "buyer_ccn": "295066",
                "seller_pac_id": "0840777934",
                "seller_npi": "1649267733",
                "seller_name": "LAS VEGAS HILLS HEALTHCARE LLC",
                "buyer_pac_id": "9537151691",
                "buyer_npi": "1649267733",
                "buyer_name": "COVENANT CARE VEGAS, INC.",
                "effective_date": date(2025, 8, 1),
                "chow_type": "CH",
                "chow_type_text": "CHANGE OF OWNERSHIP",
                "release_date": date(2026, 9, 1),
                "source_locator_json": "{}",
            }
        ]
    )

    ma_tbl = pa.Table.from_pylist(
        [
            {
                "contract_id": "H0028",
                "plan_year": 2026,
                "legal_entity_name": "CHA HMO, INC.",
                "parent_organization_name": "Humana Inc.",
                "organization_type": "Local CCP",
                "plan_type": "HMO/HMOPOS",
                "release_date": date(2026, 11, 1),
                "source_locator_json": "{}",
            },
            {
                # Self-parented plan -> MUST NOT emit self-loop!
                "contract_id": "H9999",
                "plan_year": 2026,
                "legal_entity_name": "STANDALONE HEALTH PLAN INC",
                "parent_organization_name": "Standalone Health Plan, Inc.",
                "organization_type": "Local CCP",
                "plan_type": "HMO",
                "release_date": date(2026, 11, 1),
                "source_locator_json": "{}",
            },
        ]
    )

    med_tbl = pa.Table.from_pylist(
        [
            {
                "npi": "1295785285",
                "last_or_organization_name": "OAKWOOD HEALTHCARE, INC.",
                "first_name": "",
                "entity_type": "O",
                "specialty": "Hospital",
                "city": "WAYNE",
                "state": "MI",
                "zip5": "48184",
                "country": "US",
            },
            {
                "npi": "1444444444",
                "last_or_organization_name": "COMPLETELY DIFFERENT CLINIC LLC",
                "first_name": "",
                "entity_type": "O",
                "specialty": "Clinic/Group Practice",
                "city": "LOS ANGELES",
                "state": "CA",
                "zip5": "90001",
                "country": "US",
            },
            {
                "npi": "1888888888",
                "last_or_organization_name": "METRO AMBULATORY SURGERY CENTER LLC",
                "first_name": "",
                "entity_type": "O",
                "specialty": "Ambulatory Surgical Center",
                "city": "CHICAGO",
                "state": "IL",
                "zip5": "60601",
                "country": "US",
            },
            {
                "npi": "1003000126",
                "last_or_organization_name": "ENKESHAFI",
                "first_name": "ARDALAN",
                "entity_type": "I",
                "specialty": "Internal Medicine",
                "city": "CUMBERLAND",
                "state": "MD",
                "zip5": "21502",
                "country": "US",
            },
        ]
    )

    return {
        "cms_provider_enrollments": _pin_parquet(
            data_dir / "cms_provider_enrollments.parquet", enr_tbl, system="cms_pac_id"
        ),
        "cms_provider_owners": _pin_parquet(
            data_dir / "cms_provider_owners.parquet", owners_tbl, system="cms_pac_id"
        ),
        "cms_provider_chows": _pin_parquet(
            data_dir / "cms_provider_chows.parquet", chows_tbl, system="cms_pac_id"
        ),
        "cms_ma_plan_parents": _pin_parquet(
            data_dir / "cms_ma_plan_parents.parquet", ma_tbl, system="cms_pac_id"
        ),
        "cms_medicare_provider": _pin_parquet(
            data_dir / "cms_medicare_provider.parquet", med_tbl, system="npi"
        ),
    }


def test_cms_owners_guards_chow_bounding_privacy_and_duckdb_validator(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    frag = _apply_stream_3a_fragment_in_memory(monkeypatch)
    conn = CmsOwnersConnector()
    assert isinstance(conn, ConnectorSpec)
    assert validate_connector_registration(conn) == []

    con = _connect_duckdb()
    try:
        assert int(con.execute("SELECT current_setting('threads')").fetchone()[0]) == 3
        assert (
            con.execute(
                "SELECT current_setting('preserve_insertion_order')"
            ).fetchone()[0]
            is False
        )
    finally:
        con.close()

    pins = _build_realistic_cms_pins(tmp_path / "cms[wave3]?slice*")
    ctx = ConnectorContext(
        as_of=AS_OF,
        base_tables={},
        scratch_dir=tmp_path / "scratch",
        input_pins=pins,
    )
    out = conn.extract(ctx)

    validate_arrow_table_schema(out.entity_obs, ENTITY_OBS_SCHEMA, label="entity_obs")
    validate_arrow_table_schema(out.id_claim, ID_CLAIM_SCHEMA, label="id_claim")
    validate_arrow_table_schema(out.rel_claim, REL_CLAIM_SCHEMA, label="rel_claim")
    validate_arrow_table_schema(
        out.label_claim, LABEL_CLAIM_SCHEMA, label="label_claim"
    )
    validate_arrow_table_schema(
        out.judgement_or_queue, JUDGEMENT_OR_QUEUE_SCHEMA, label="judgement_or_queue"
    )
    connector_engine._validate_connector_output_duckdb(
        conn,
        out,
        allowed_source_shas=frozenset(p.sha256 for p in out.source_pins),
        allow_tier2_mint=True,
    )
    _assert_no_open_held_anchor_collision(out)

    obs_by_anchor = {
        (r["anchor_system"], r["anchor_identifier"]): r
        for r in out.entity_obs.to_pylist()
    }
    assert ("cms_pac_id", "0042198374") in obs_by_anchor
    assert ("cms_pac_id", "9537151691") in obs_by_anchor
    assert ("cms_pac_id", "0840777934") in obs_by_anchor
    assert ("cms_pac_id", "1111222233") in obs_by_anchor
    assert ("npi", "1888888888") in obs_by_anchor
    assert obs_by_anchor[("cms_pac_id", "0143493197")]["mint_tier"] == "tier2_ref"
    assert (
        obs_by_anchor[("cms_pac_id", "0143493197")]["role_or_kind"]
        == "private_equity_firm"
    )
    assert obs_by_anchor[("cms_pac_id", "0446168215")]["role_or_kind"] == "reit"
    assert (
        obs_by_anchor[("cms_pac_id", "5555666677")]["role_or_kind"]
        == "management_services_company"
    )

    # Privacy & grammar walls:
    for absent in (
        ("cms_pac_id", "0000000000"),
        ("cms_pac_id", "0244499226"),
        ("npi", "1003000126"),
        ("npi", "1649267733"),
        ("npi", "1444444444"),
    ):
        assert absent not in obs_by_anchor

    serialized = json.dumps(
        [
            out.entity_obs.to_pylist(),
            out.id_claim.to_pylist(),
            out.rel_claim.to_pylist(),
            out.label_claim.to_pylist(),
            out.judgement_or_queue.to_pylist(),
        ],
        default=str,
    )
    for forbidden in (
        "JANE INDIVIDUAL OWNER PII",
        "0244499226",
        "ENKESHAFI",
        "ARDALAN",
        "1003000126",
    ):
        assert forbidden not in serialized

    # Finding 1: At most ONE id_claim per CCN — strictly the unique current active holder (buyer 9537151691)!
    ccn_claims = [
        r for r in out.id_claim.to_pylist() if r["source_system"] == "cms_ccn"
    ]
    ccn_295066 = [r for r in ccn_claims if r["source_identifier"] == "295066"]
    assert len(ccn_295066) == 1
    assert ccn_295066[0]["anchor_identifier"] == "9537151691"
    assert ccn_295066[0]["is_primary"] is False
    assert ccn_295066[0]["valid_from"] == date(2025, 8, 1)
    assert ccn_295066[0]["valid_through"] is None

    # Full seller->buyer CCN history & date bounds preserved on cms_chow_successor_of!
    rels = out.rel_claim.to_pylist()
    assert {r["relationship_type"] for r in rels} == {
        "cms_direct_owner_of",
        "cms_indirect_owner_of",
        "cms_managing_control_of",
        "cms_chow_successor_of",
        "cms_ma_parent_of",
    }
    chow_edge = next(
        r for r in rels if r["relationship_type"] == "cms_chow_successor_of"
    )
    assert chow_edge["subject_identifier"] == "9537151691"
    assert chow_edge["object_identifier"] == "0840777934"
    assert chow_edge["asserted_by"] == CMS_ASSERTER_CHOW
    assert "seller_ccn_valid_through=2025-07-31" in chow_edge["role_detail"]
    assert "buyer_ccn_valid_from=2025-08-01" in chow_edge["role_detail"]
    chow_loc = json.loads(chow_edge["evidence_locator"].split("#", 1)[1])
    assert chow_loc["seller_ccn_valid_through"] == "2025-07-31"
    assert chow_loc["buyer_ccn_valid_from"] == "2025-08-01"

    direct_edge = next(
        r for r in rels if r["relationship_type"] == "cms_direct_owner_of"
    )
    assert direct_edge["asserted_by"] == CMS_ASSERTER_OWNERSHIP
    ma_edge = next(r for r in rels if r["relationship_type"] == "cms_ma_parent_of")
    assert ma_edge["asserted_by"] == CMS_ASSERTER_MA_PARENTS

    # Verify all fragment SQL guards declare explicit recipe targets!
    sql_guards = {entry["name"]: entry for entry in frag["guards"]["sql_guards"]}
    assert set(sql_guards) == {
        "guard:cms-pac-id-10-digits",
        "guard:cms-pac-id-10-digits-relationships",
        "guard:no-ccn-merge",
        "guard:cms-individual-owners-internal",
    }
    assert sql_guards["guard:cms-pac-id-10-digits"]["target"] == "entity_resolution"
    assert sql_guards["guard:no-ccn-merge"]["target"] == "entity_resolution"
    assert (
        sql_guards["guard:cms-pac-id-10-digits-relationships"]["target"]
        == "projected_relationships"
    )
    assert (
        sql_guards["guard:cms-individual-owners-internal"]["target"]
        == "projected_relationships"
    )


def test_cms_owners_full_stage1_to_stage4_run_connectors_integration(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """End-to-end Stage 1-4 run_connectors() verifying ZERO identifier-conflict rows & hardened SQL guards."""
    frag = _apply_stream_3a_fragment_in_memory(monkeypatch)
    base, ledger_path = _build_frozen_base(tmp_path)

    pins = _build_realistic_cms_pins(tmp_path / "cms_inputs")
    conn = CmsOwnersConnector()
    opts = EngineOptions(as_of=AS_OF, allow_tier2_mint=True, run_precision_gate=False)

    with pytest.raises(UnissuedAnchorError) as exc_info:
        run_connectors(
            base,
            [conn],
            output_dir=tmp_path / "run-dry",
            ledger=load_ledger(ledger_path),
            options=opts,
            input_pins=pins,
        )
    unissued: tuple[Anchor, ...] = exc_info.value.unissued_anchors
    assert set(unissued) == {
        ("organization", "cms_pac_id", "0042198374"),
        ("organization", "cms_pac_id", "0840777934"),
        ("organization", "cms_pac_id", "1111222233"),
        ("organization", "cms_pac_id", "9537151691"),
        ("organization", "npi", "1888888888"),
    }

    issue(unissued, ledger_path)
    build_res = run_connectors(
        base,
        [conn],
        output_dir=tmp_path / "run-full",
        ledger=load_ledger(ledger_path),
        options=opts,
        input_pins=pins,
    )

    con = duckdb.connect(":memory:")
    try:
        for alias, rel_path in (
            ("organizations", "linked/organizations.parquet"),
            ("entity_identifiers", "linked/entity-identifiers.parquet"),
            ("entity_relationships", "linked/entity-relationships.parquet"),
            ("entity_judgements", "linked/entity-judgements.parquet"),
            ("entity_redirects", "linked/entity-redirects.parquet"),
            ("review_queue", "linked/review-queue.parquet"),
        ):
            con.register(alias, con.read_parquet(str(build_res.tables_dir / rel_path)))

        # FINDING 1 GATE: ZERO identifier-conflict rows quarantined by Stage 4A!
        conflict_count = con.execute(
            "SELECT COUNT(*) FROM review_queue WHERE category = 'identifier-conflict'"
        ).fetchone()[0]
        assert conflict_count == 0

        # FINDING 1 GATE: Current CHOW buyer 9537151691 holds cms_ccn = '295066' in entity_identifiers!
        buyer_org_id = con.execute(
            "SELECT org_id FROM entity_identifiers WHERE source_system = 'cms_pac_id' AND source_identifier = '9537151691'"
        ).fetchone()[0]
        seller_org_id = con.execute(
            "SELECT org_id FROM entity_identifiers WHERE source_system = 'cms_pac_id' AND source_identifier = '0840777934'"
        ).fetchone()[0]
        assert buyer_org_id != seller_org_id

        ccn_row = con.execute(
            """
            SELECT org_id, is_primary, valid_from, valid_through
            FROM entity_identifiers
            WHERE source_system = 'cms_ccn' AND source_identifier = '295066'
            """
        ).fetchone()
        assert ccn_row == (buyer_org_id, False, date(2025, 8, 1), None)

        # Build projected_relationships view to test ALL 4 hardened stream_3a.json SQL guards verbatim!
        con.execute(
            """
            CREATE TEMP TABLE projected_relationships AS
            SELECT
                e.relationship_type,
                e.asserted_by,
                e.audience,
                COALESCE(si.person_id, si.org_id) AS subject_entity_id,
                COALESCE(oi.person_id, oi.org_id) AS object_entity_id
            FROM entity_relationships AS e
            LEFT JOIN entity_identifiers AS si
              ON si.source_system = e.subject_system AND si.source_identifier = e.subject_identifier
            LEFT JOIN entity_identifiers AS oi
              ON oi.source_system = e.object_system AND oi.source_identifier = e.object_identifier
            """
        )
        for guard_spec in frag["guards"]["sql_guards"]:
            sql = _duckdb_sql_from_guard(guard_spec["query"])
            violations = con.execute(sql).fetchone()[0]
            assert violations == 0, (
                f"{guard_spec['name']} reported {violations} violation(s)"
            )

        # Adversarial proof: verify hardened guards CATCH injected violations!
        con.execute(
            """
            CREATE TEMP TABLE bad_projected AS
            SELECT 'cms_direct_owner_of' AS relationship_type,
                   'cms:pecos-ownership' AS asserted_by,
                   'publishable' AS audience,
                   'person:1111111111111111' AS subject_entity_id,
                   'org:2222222222222222' AS object_entity_id
            """
        )
        ind_guard = next(
            g["query"]
            for g in frag["guards"]["sql_guards"]
            if g["name"] == "guard:cms-individual-owners-internal"
        )
        assert (
            con.execute(
                _duckdb_sql_from_guard(ind_guard, projected_table="bad_projected")
            ).fetchone()[0]
            >= 1
        )
    finally:
        con.close()


@pytest.mark.parametrize("npi_mode", ["once_per_entity", "multiple"])
def test_multi_npi_hospital_subparts_stage1_to_stage4_zero_identifier_conflicts(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, npi_mode: str
) -> None:
    """Finding 2 / J0-8 regression: multi-NPI hospital subparts produce ZERO identifier-conflict rows
    in both legacy single-NPI mode (held on cms-npi-multi-pac) and production multi-NPI mode
    (both Type-2 subpart NPIs admitted cleanly while clinician nppes remains once_per_entity)."""
    if npi_mode == "once_per_entity":
        _apply_stream_3a_fragment_in_memory(
            monkeypatch, npi_multiplicity="once_per_entity"
        )
        assert guards.system_multiplicity("npi") == "once_per_entity"
        assert "npi" in connector_engine.once_per_entity_systems()
    else:
        _apply_stream_3a_fragment_in_memory(monkeypatch)
        assert guards.MULTIPLICITY_OVERRIDES["npi"] == "multiple"
        assert guards.system_multiplicity("npi") == "multiple"
        assert "npi" not in connector_engine.once_per_entity_systems()
    assert guards.system_multiplicity("nppes") == "once_per_entity"
    assert "nppes" in connector_engine.once_per_entity_systems()
    base, ledger_path = _build_frozen_base(tmp_path)

    enr_tbl = pa.Table.from_pylist(
        [
            {
                "enrollment_id": "O20100101000001",
                "pac_id": "7777888899",
                "ccn": "230142",
                "npi": "1111111111",
                "provider_type": "hospital",
                "legal_name": "REGIONAL MULTI-SUBPART HOSPITAL INC",
                "dba_name": "REGIONAL MAIN CAMPUS",
                "city": "DETROIT",
                "state": "MI",
                "zip5": "48201",
                "incorporation_state": "MI",
                "incorporation_date": date(1985, 1, 1),
                "proprietary_nonprofit": "N",
                "release_date": date(2026, 11, 1),
                "source_locator_json": "{}",
            },
            {
                "enrollment_id": "O20100101000002",
                "pac_id": "7777888899",
                "ccn": "230142",
                "npi": "2222222222",  # Second subpart NPI on the SAME PAC ID!
                "provider_type": "hospital",
                "legal_name": "REGIONAL MULTI-SUBPART HOSPITAL INC",
                "dba_name": "REGIONAL REHAB UNIT",
                "city": "DETROIT",
                "state": "MI",
                "zip5": "48201",
                "incorporation_state": "MI",
                "incorporation_date": date(1985, 1, 1),
                "proprietary_nonprofit": "N",
                "release_date": date(2026, 11, 1),
                "source_locator_json": "{}",
            },
        ]
    )
    pins = {
        "cms_provider_enrollments": _pin_parquet(
            tmp_path / "enr.parquet", enr_tbl, system="cms_pac_id"
        ),
    }
    conn = CmsOwnersConnector()
    issue([("organization", "cms_pac_id", "7777888899")], ledger_path)

    build_res = run_connectors(
        base,
        [conn],
        output_dir=tmp_path / "run-multi-npi",
        ledger=load_ledger(ledger_path),
        options=EngineOptions(
            as_of=AS_OF, allow_tier2_mint=True, run_precision_gate=False
        ),
        input_pins=pins,
    )

    con = duckdb.connect(":memory:")
    try:
        con.register(
            "review_queue",
            con.read_parquet(str(build_res.tables_dir / "linked/review-queue.parquet")),
        )
        con.register(
            "entity_identifiers",
            con.read_parquet(
                str(build_res.tables_dir / "linked/entity-identifiers.parquet")
            ),
        )
        con.register(
            "entity_labels",
            con.read_parquet(
                str(build_res.tables_dir / "linked/entity-labels.parquet")
            ),
        )

        # ZERO Stage 4A identifier-conflict rows in either mode!
        assert (
            con.execute(
                "SELECT COUNT(*) FROM review_queue WHERE category = 'identifier-conflict'"
            ).fetchone()[0]
            == 0
        )
        # Hospital PAC minted cleanly with its CCN and BOTH DBA labels intact!
        hosp_org = con.execute(
            "SELECT org_id FROM entity_identifiers WHERE source_system = 'cms_pac_id' AND source_identifier = '7777888899'"
        ).fetchone()[0]
        assert (
            con.execute(
                "SELECT org_id FROM entity_identifiers WHERE source_system = 'cms_ccn' AND source_identifier = '230142'"
            ).fetchone()[0]
            == hosp_org
        )
        held_npis = con.execute(
            """
            SELECT left_source_identifier, right_source_system, ruling
            FROM review_queue
            WHERE category = 'cms-npi-multi-pac'
            ORDER BY left_source_identifier
            """
        ).fetchall()
        indexed_npis = [
            r[0]
            for r in con.execute(
                """
                SELECT source_identifier
                FROM entity_identifiers
                WHERE source_system = 'npi' AND org_id = ?
                ORDER BY source_identifier
                """,
                [hosp_org],
            ).fetchall()
        ]
        if npi_mode == "once_per_entity":
            # Legacy single-NPI mode: both subpart NPIs held strictly on npi with right_source_system IS NULL!
            assert held_npis == [
                ("1111111111", None, CMS_RULING_NPI_MULTI_PAC),
                ("2222222222", None, CMS_RULING_NPI_MULTI_PAC),
            ]
            assert indexed_npis == []
        else:
            # Production J0-8 multi-NPI mode: both Type-2 subpart NPIs admitted cleanly onto the same hospital PAC!
            assert held_npis == []
            assert indexed_npis == ["1111111111", "2222222222"]
        dbas = {
            r[0]
            for r in con.execute(
                "SELECT label FROM entity_labels WHERE entity_id = ? AND label_kind = 'dba'",
                [hosp_org],
            ).fetchall()
        }
        assert dbas == {"REGIONAL MAIN CAMPUS", "REGIONAL REHAB UNIT"}
    finally:
        con.close()


def test_preheld_base_review_queue_pac_with_dba_and_redirects_never_crashes_stage4e(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Finding 3 regression: pre-held cms_pac_id in base_review_queue with DBA label succeeds cleanly."""
    _apply_stream_3a_fragment_in_memory(monkeypatch)
    base, ledger_path = _build_frozen_base(tmp_path)

    # Inject a pre-existing disposition='held' row for cms_pac_id='5050505050' into base review-queue!
    base_rq_path = base.tables["linked/review-queue"]
    existing_rq = pq.read_table(base_rq_path)
    extra_rq = pa.Table.from_pylist(
        [
            {
                "queue_id": "rq-preheld-cms-pac-1",
                "category": "identifier-conflict",
                "reason": "Pre-existing open hold on cms_pac_id",
                "entity_kind": "organization",
                "left_source_system": "cms_pac_id",
                "left_source_identifier": "5050505050",
                "right_source_system": None,
                "right_source_identifier": None,
                "proposed": "identifier",
                "evidence_grade": None,
                "method_version": "prior@1.0",
                "locator": "seed:preheld#1",
                "detail": "Pre-held test row",
                "source_sha256": "0" * 64,
                "disposition": "held",
                "ruling": "e3-s13-held",
            }
        ],
        schema=existing_rq.schema,
    )
    pq.write_table(pa.concat_tables([existing_rq, extra_rq]), base_rq_path)

    enr_tbl = pa.Table.from_pylist(
        [
            {
                "enrollment_id": "O-HELD",
                "pac_id": "5050505050",  # Pre-held in base_review_queue WITH a DBA name!
                "ccn": "330001",
                "npi": "1333333333",
                "provider_type": "hospital",
                "legal_name": "PREHELD HOSPITAL CORP",
                "dba_name": "PREHELD DBA NAME",
                "city": "ALBANY",
                "state": "NY",
                "zip5": "12201",
                "incorporation_state": "NY",
                "incorporation_date": None,
                "proprietary_nonprofit": "N",
                "release_date": date(2026, 11, 1),
                "source_locator_json": "{}",
            },
            {
                "enrollment_id": "O-CLEAN",
                "pac_id": "6060606060",  # Clean sibling facility!
                "ccn": "330002",
                "npi": "1666666666",
                "provider_type": "hospital",
                "legal_name": "CLEAN HOSPITAL CORP",
                "dba_name": "CLEAN DBA NAME",
                "city": "ALBANY",
                "state": "NY",
                "zip5": "12201",
                "incorporation_state": "NY",
                "incorporation_date": None,
                "proprietary_nonprofit": "N",
                "release_date": date(2026, 11, 1),
                "source_locator_json": "{}",
            },
        ]
    )
    pins = {
        "cms_provider_enrollments": _pin_parquet(
            tmp_path / "enr_preheld.parquet", enr_tbl, system="cms_pac_id"
        )
    }
    issue([("organization", "cms_pac_id", "6060606060")], ledger_path)

    # MUST NOT crash Stage 4E (resolved_label_claims) and MUST mint 6060606060 cleanly!
    build_res = run_connectors(
        base,
        [CmsOwnersConnector()],
        output_dir=tmp_path / "run-preheld",
        ledger=load_ledger(ledger_path),
        options=EngineOptions(
            as_of=AS_OF, allow_tier2_mint=True, run_precision_gate=False
        ),
        input_pins=pins,
    )
    con = duckdb.connect(":memory:")
    try:
        con.register(
            "ids",
            con.read_parquet(
                str(build_res.tables_dir / "linked/entity-identifiers.parquet")
            ),
        )
        assert (
            con.execute(
                "SELECT COUNT(*) FROM ids WHERE source_system = 'cms_pac_id' AND source_identifier = '5050505050'"
            ).fetchone()[0]
            == 0
        )
        assert (
            con.execute(
                "SELECT COUNT(*) FROM ids WHERE source_system = 'cms_pac_id' AND source_identifier = '6060606060'"
            ).fetchone()[0]
            == 1
        )
    finally:
        con.close()


def test_boomerang_and_chain_chow_ccn_tenures_and_simultaneous_multi_holder_hold(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Findings 1 & 4: boomerang (A->B->A), chain (A->B->C), same-day double CHOW, and simultaneous un-CHOWed hold."""
    _apply_stream_3a_fragment_in_memory(monkeypatch)

    # 1) Pure chronological solver unit proofs:
    # Boomerang: A -> B on 2022-01-01, then B -> A on 2024-06-15 -> A is active (2024-06-15, None)!
    boom_tenures, boom_active = _compute_ccn_tenures(
        [
            (date(2022, 1, 1), "1000000001", "1000000002"),
            (date(2024, 6, 15), "1000000002", "1000000001"),
        ],
        {"1000000001"},
    )
    assert [(t.pac_id, t.valid_from, t.valid_through) for t in boom_active] == [
        ("1000000001", date(2024, 6, 15), None)
    ]
    assert boom_tenures["1000000002"].valid_from == date(2022, 1, 1)
    assert boom_tenures["1000000002"].valid_through == date(2024, 6, 14)
    assert boom_tenures["1000000002"].is_active is False

    # Same-day double CHOW: A -> B on 2024-06-15, B -> C on 2024-06-15 -> C active, B clamped (2024-06-15, 2024-06-15)!
    sd_tenures, sd_active = _compute_ccn_tenures(
        [
            (date(2024, 6, 15), "1000000001", "1000000002"),
            (date(2024, 6, 15), "1000000002", "1000000003"),
        ],
        set(),
    )
    assert [(t.pac_id, t.valid_from, t.valid_through) for t in sd_active] == [
        ("1000000003", date(2024, 6, 15), None)
    ]
    assert sd_tenures["1000000002"].valid_from == date(2024, 6, 15)
    assert sd_tenures["1000000002"].valid_through == date(2024, 6, 15)

    # 2) Full extract() boomerang + simultaneous un-CHOWed CCN + allow_tier2_mint=False:
    enr_tbl = pa.Table.from_pylist(
        [
            {
                "enrollment_id": "O-UN1",
                "pac_id": "2000000001",
                "ccn": "440099",  # Simultaneous active un-CHOWed CCN -> held strictly on cms_ccn!
                "npi": None,
                "provider_type": "snf",
                "legal_name": "SIMULTANEOUS ONE LLC",
                "dba_name": None,
                "city": "NASHVILLE",
                "state": "TN",
                "zip5": "37201",
                "incorporation_state": "TN",
                "incorporation_date": None,
                "proprietary_nonprofit": "P",
                "release_date": date(2026, 11, 1),
                "source_locator_json": "{}",
            },
            {
                "enrollment_id": "O-UN2",
                "pac_id": "2000000002",
                "ccn": "440099",
                "npi": None,
                "provider_type": "snf",
                "legal_name": "SIMULTANEOUS TWO LLC",
                "dba_name": None,
                "city": "NASHVILLE",
                "state": "TN",
                "zip5": "37201",
                "incorporation_state": "TN",
                "incorporation_date": None,
                "proprietary_nonprofit": "P",
                "release_date": date(2026, 11, 1),
                "source_locator_json": "{}",
            },
        ]
    )
    chows_tbl = pa.Table.from_pylist(
        [
            {
                "chow_id": "sha256:" + "b" * 64,
                "provider_type": "snf",
                "ccn": "295066",
                "seller_ccn": "295066",
                "buyer_ccn": "295066",
                "seller_pac_id": "1000000001",
                "seller_npi": None,
                "seller_name": "OPERATOR A LLC",
                "buyer_pac_id": "1000000002",
                "buyer_npi": None,
                "buyer_name": "OPERATOR B LLC",
                "effective_date": date(2022, 1, 1),
                "chow_type": "CH",
                "chow_type_text": "CHANGE OF OWNERSHIP",
                "release_date": date(2026, 9, 1),
                "source_locator_json": "{}",
            },
            {
                "chow_id": "sha256:" + "c" * 64,
                "provider_type": "snf",
                "ccn": "295066",
                "seller_ccn": "295066",
                "buyer_ccn": "295066",
                "seller_pac_id": "1000000002",
                "seller_npi": None,
                "seller_name": "OPERATOR B LLC",
                "buyer_pac_id": "1000000001",
                "buyer_npi": None,
                "buyer_name": "OPERATOR A LLC",
                "effective_date": date(2024, 6, 15),
                "chow_type": "CH",
                "chow_type_text": "CHANGE OF OWNERSHIP",
                "release_date": date(2026, 9, 1),
                "source_locator_json": "{}",
            },
        ]
    )
    pins = {
        "cms_provider_enrollments": _pin_parquet(
            tmp_path / "enr_boom.parquet", enr_tbl, system="cms_pac_id"
        ),
        "cms_provider_chows": _pin_parquet(
            tmp_path / "chow_boom.parquet", chows_tbl, system="cms_pac_id"
        ),
    }
    conn = CmsOwnersConnector()
    out = conn.extract(
        ConnectorContext(
            as_of=AS_OF,
            base_tables={},
            scratch_dir=tmp_path / "scratch",
            allow_tier2_mint=False,
            input_pins=pins,
        )
    )
    connector_engine._validate_connector_output_duckdb(
        conn,
        out,
        allowed_source_shas=frozenset(p.sha256 for p in out.source_pins),
        allow_tier2_mint=False,
    )
    _assert_no_open_held_anchor_collision(out)

    # Boomerang CCN 295066 -> ONLY current active operator A (1000000001) gets id_claim with valid_from=2024-06-15, valid_through=None!
    ccn_claims = [
        r for r in out.id_claim.to_pylist() if r["source_system"] == "cms_ccn"
    ]
    assert [
        (
            r["anchor_identifier"],
            r["source_identifier"],
            r["valid_from"],
            r["valid_through"],
        )
        for r in ccn_claims
    ] == [("1000000001", "295066", date(2024, 6, 15), None)]

    # Simultaneous un-CHOWed CCN 440099 -> held strictly on left_source_system='cms_ccn', right=None!
    ccn_holds = [
        r
        for r in out.judgement_or_queue.to_pylist()
        if r["ruling"] == CMS_RULING_CCN_MULTI_HOLDER
    ]
    assert len(ccn_holds) == 1
    assert ccn_holds[0]["left_source_system"] == "cms_ccn"
    assert ccn_holds[0]["left_source_identifier"] == "440099"
    assert ccn_holds[0]["right_source_system"] is None


def test_cms_owners_refuses_tampered_input_pin(tmp_path: Path) -> None:
    p = tmp_path / "enr.parquet"
    pq.write_table(
        pa.Table.from_pylist(
            [
                {
                    "enrollment_id": "O1",
                    "pac_id": "1254236839",
                    "ccn": "230142",
                    "npi": "1295785285",
                    "provider_type": "hospital",
                    "legal_name": "TEST HOSP",
                    "dba_name": None,
                    "city": "WAYNE",
                    "state": "MI",
                    "zip5": "48184",
                    "incorporation_state": None,
                    "incorporation_date": None,
                    "proprietary_nonprofit": "N",
                    "release_date": date(2026, 11, 1),
                    "source_locator_json": "{}",
                }
            ]
        ),
        p,
    )
    bad_pin = ConnectorInputPin(
        system="cms_pac_id",
        provenance="catalog",
        path=p,
        sha256="0" * 64,
        observed_at="2026-12-23T00:00:00Z",
        scope="tampered",
    )
    ctx = ConnectorContext(
        as_of=AS_OF,
        base_tables={},
        scratch_dir=tmp_path / "scratch",
        input_pins={"cms_provider_enrollments": bad_pin},
    )
    with pytest.raises(ValueError, match="SHA-256 mismatch"):
        CmsOwnersConnector().extract(ctx)


def test_stream_3a_zero_private_paths_in_tracked_files() -> None:
    home_name = Path.home().name
    forbidden = (
        "/" + "Users/",
        "/" + "home/",
        "/" + "private/",
        "." + "gemini",
        "anti" + "gravity",
        home_name,
    )
    for path in (
        REPO_ROOT / "src/spicyentities/connectors/cms_owners.py",
        FRAGMENT_PATH,
        REPO_ROOT / "tests/test_connector_cms_owners.py",
    ):
        text = path.read_text(encoding="utf-8")
        for token in forbidden:
            assert token not in text, f"Forbidden token {token!r} found in {path}"


def test_cms_owners_skips_type_o_rows_with_blank_or_null_owner_org_name(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """P1 regression: type_owner='O' rows with NULL/blank owner_org_name (14k+ live SNF rows) are never emitted."""
    _apply_stream_3a_fragment_in_memory(monkeypatch)
    enr_tbl = pa.Table.from_pylist(
        [
            {
                "enrollment_id": "O-SNF-1",
                "pac_id": "9436066461",
                "ccn": "015001",
                "npi": None,
                "provider_type": "snf",
                "legal_name": "SUNRISE SKILLED NURSING LLC",
                "dba_name": None,
                "city": "MOBILE",
                "state": "AL",
                "zip5": "36601",
                "incorporation_state": "AL",
                "incorporation_date": None,
                "proprietary_nonprofit": "P",
                "release_date": date(2026, 11, 1),
                "source_locator_json": "{}",
            }
        ]
    )
    owners_tbl = pa.Table.from_pylist(
        [
            {
                "ownership_record_id": "sha256:" + "1" * 64,
                "enrollment_id": "O-SNF-1",
                "enrollee_pac_id": "9436066461",
                "owner_pac_id": "2163915406",
                "type_owner": "O",
                "owner_org_name": None,
                "owner_role_code": "40",
                "owner_role_text": "ADP OF THE SNF",
                "association_date": date(2024, 1, 1),
                "percentage_ownership": None,
                "owner_state": "AL",
                "is_private_equity": False,
                "is_reit": False,
                "is_holding_company": False,
                "is_investment_firm": False,
                "is_management_services_co": False,
                "is_chain_home_office": False,
                "release_date": date(2026, 11, 1),
                "source_locator_json": "{}",
            },
            {
                "ownership_record_id": "sha256:" + "2" * 64,
                "enrollment_id": "O-SNF-1",
                "enrollee_pac_id": "9436066461",
                "owner_pac_id": "2365935699",
                "type_owner": "O",
                "owner_org_name": "   ",
                "owner_role_code": "40",
                "owner_role_text": "ADP OF THE SNF",
                "association_date": date(2024, 1, 1),
                "percentage_ownership": None,
                "owner_state": "AL",
                "is_private_equity": False,
                "is_reit": False,
                "is_holding_company": False,
                "is_investment_firm": False,
                "is_management_services_co": False,
                "is_chain_home_office": False,
                "release_date": date(2026, 11, 1),
                "source_locator_json": "{}",
            },
            {
                "ownership_record_id": "sha256:" + "3" * 64,
                "enrollment_id": "O-SNF-1",
                "enrollee_pac_id": "9436066461",
                "owner_pac_id": "3678055001",
                "type_owner": "O",
                "owner_org_name": "SUNRISE HOLDINGS GROUP LLC",
                "owner_role_code": "34",
                "owner_role_text": "5% OR GREATER DIRECT OWNERSHIP INTEREST",
                "association_date": date(2024, 1, 1),
                "percentage_ownership": 100.0,
                "owner_state": "DE",
                "is_private_equity": False,
                "is_reit": False,
                "is_holding_company": True,
                "is_investment_firm": False,
                "is_management_services_co": False,
                "is_chain_home_office": False,
                "release_date": date(2026, 11, 1),
                "source_locator_json": "{}",
            },
        ]
    )
    pins = {
        "cms_provider_enrollments": _pin_parquet(
            tmp_path / "enr_blank.parquet", enr_tbl, system="cms_pac_id"
        ),
        "cms_provider_owners": _pin_parquet(
            tmp_path / "owners_blank.parquet", owners_tbl, system="cms_pac_id"
        ),
    }
    conn = CmsOwnersConnector()
    out = conn.extract(
        ConnectorContext(
            as_of=AS_OF,
            base_tables={},
            scratch_dir=tmp_path / "scratch",
            allow_tier2_mint=True,
            input_pins=pins,
        )
    )

    obs_pacs = {r["anchor_identifier"]: r["canonical_name"] for r in out.entity_obs.to_pylist()}
    assert obs_pacs == {
        "9436066461": "SUNRISE SKILLED NURSING LLC",
        "3678055001": "SUNRISE HOLDINGS GROUP LLC",
    }
    assert "2163915406" not in obs_pacs
    assert "2365935699" not in obs_pacs

    rels = out.rel_claim.to_pylist()
    assert len(rels) == 1
    assert rels[0]["subject_identifier"] == "3678055001"
    assert rels[0]["object_identifier"] == "9436066461"

    connector_engine._validate_connector_output_duckdb(
        conn,
        out,
        allowed_source_shas=frozenset(p.sha256 for p in out.source_pins),
        allow_tier2_mint=True,
    )
    _assert_no_open_held_anchor_collision(out)


def test_j0_8_cms_ma_parent_resolution_and_multi_npi_subparts_with_negative_controls(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """J0-8: Resolve MA corporate parents against SEC/SAM/LEI/PUDL + bind/mint MA legal entities
    and emit multi-NPI hospital subparts when `npi` multiplicity='multiple', while blocking generic
    names, family offices, multi-PAC CHOW shared NPIs, and `type_owner='I'` individuals."""
    _apply_stream_3a_fragment_in_memory(monkeypatch)

    # Simulate Lane B2 `guards.py` hooks: cms_ma_plan system, lei/pudl_ex21_sub on cms_ma_parent_of,
    # and Type-2 org subpart `npi` multiplicity='multiple' (while clinician `nppes` remains once_per_entity).
    ext_sys_defs = {**connector_engine.SYSTEM_DEFINITIONS, "cms_ma_plan": None}
    ext_sys_kinds = {**connector_engine.SYSTEM_KINDS, "cms_ma_plan": "organization"}
    ext_local_grammars = {
        **guards.LOCAL_GRAMMARS,
        "cms_ma_plan": r"^cms-ma-entity:[0-9a-f]{16}$",
    }
    ext_rels = {
        **connector_engine.RELATIONSHIP_TYPES,
        "cms_ma_parent_of": (
            ("org_mention", "cms_pac_id", "cms_ma_plan"),
            ("org_mention", "sec", "sam", "lei", "pudl_ex21_sub"),
        ),
    }
    orig_pattern = connector_engine.system_pattern
    orig_mult = guards.system_multiplicity
    orig_once = connector_engine.once_per_entity_systems

    def _patched_pattern(sys_name: str) -> str | None:
        if sys_name == "cms_ma_plan":
            return r"^cms-ma-entity:[0-9a-f]{16}$"
        return orig_pattern(sys_name)

    def _patched_mult(sys_name: str) -> str | None:
        if sys_name == "npi":
            return "multiple"
        return orig_mult(sys_name)

    def _patched_once() -> tuple[str, ...]:
        return tuple(s for s in orig_once() if s != "npi")

    for mod in (guards, connector_spec, connector_engine):
        if hasattr(mod, "SYSTEM_DEFINITIONS"):
            monkeypatch.setattr(mod, "SYSTEM_DEFINITIONS", ext_sys_defs)
        if hasattr(mod, "SYSTEM_KINDS"):
            monkeypatch.setattr(mod, "SYSTEM_KINDS", ext_sys_kinds)
        if hasattr(mod, "LOCAL_GRAMMARS"):
            monkeypatch.setattr(mod, "LOCAL_GRAMMARS", ext_local_grammars)
        if hasattr(mod, "RELATIONSHIP_TYPES"):
            monkeypatch.setattr(mod, "RELATIONSHIP_TYPES", ext_rels)
        if hasattr(mod, "system_pattern"):
            monkeypatch.setattr(mod, "system_pattern", _patched_pattern)
        if hasattr(mod, "system_multiplicity"):
            monkeypatch.setattr(mod, "system_multiplicity", _patched_mult)
        if hasattr(mod, "once_per_entity_systems"):
            monkeypatch.setattr(mod, "once_per_entity_systems", _patched_once)

    base_dir = tmp_path / "base_j08_cms"
    base_dir.mkdir(parents=True, exist_ok=True)
    orgs_p = base_dir / "organizations.parquet"
    ids_p = base_dir / "entity-identifiers.parquet"
    pq.write_table(
        pa.Table.from_pylist(
            [
                {"org_id": "org:sec_cnc000000001", "canonical_name": "CENTENE CORP", "org_kind": "sec_registrant", "status": "active", "audience": "publishable"},
                {"org_id": "org:sec_unh000000001", "canonical_name": "UNITEDHEALTH GROUP INC", "org_kind": "sec_registrant", "status": "active", "audience": "publishable"},
                {"org_id": "ref_org:lei_hum000001", "canonical_name": "HUMANA INC", "org_kind": "gleif_legal_entity", "status": "active", "audience": "publishable"},
                # Planted negative: generic org + family office MUST NOT match!
                {"org_id": "org:sec_gen000000001", "canonical_name": "National Health Group Inc", "org_kind": "sec_registrant", "status": "active", "audience": "publishable"},
                {"org_id": "org:sec_fam000000001", "canonical_name": "Mitchell Family Office LLC", "org_kind": "sec_registrant", "status": "active", "audience": "publishable"},
            ]
        ),
        orgs_p,
    )
    pq.write_table(
        pa.Table.from_pylist(
            [
                {"entity_kind": "organization", "source_system": "sec", "source_identifier": "0001071739", "org_id": "org:sec_cnc000000001", "is_primary": True, "audience": "publishable"},
                {"entity_kind": "organization", "source_system": "sec", "source_identifier": "0000731766", "org_id": "org:sec_unh000000001", "is_primary": True, "audience": "publishable"},
                {"entity_kind": "organization", "source_system": "lei", "source_identifier": "549300HUMANA00000001", "org_id": "ref_org:lei_hum000001", "is_primary": True, "audience": "publishable"},
                {"entity_kind": "organization", "source_system": "sec", "source_identifier": "0000099101", "org_id": "org:sec_gen000000001", "is_primary": True, "audience": "publishable"},
                {"entity_kind": "organization", "source_system": "sec", "source_identifier": "0000099102", "org_id": "org:sec_fam000000001", "is_primary": True, "audience": "publishable"},
            ]
        ),
        ids_p,
    )

    enr_tbl = pa.Table.from_pylist(
        [
            # Single hospital PAC with TWO distinct subpart NPIs -> BOTH emit cleanly when multiplicity='multiple'!
            {
                "enrollment_id": "O-HOSP-SUB1",
                "pac_id": "1122334455",
                "ccn": "050001",
                "npi": "1111111111",
                "provider_type": "hospital",
                "legal_name": "PACIFIC REGIONAL MEDICAL CENTER",
                "dba_name": None,
                "city": "SACRAMENTO",
                "state": "CA",
                "zip5": "95814",
                "incorporation_state": "CA",
                "incorporation_date": None,
                "proprietary_nonprofit": "N",
                "release_date": date(2026, 11, 1),
                "source_locator_json": "{}",
            },
            {
                "enrollment_id": "O-HOSP-SUB2",
                "pac_id": "1122334455",
                "ccn": "050001",
                "npi": "1222222222",
                "provider_type": "hospital",
                "legal_name": "PACIFIC REGIONAL MEDICAL CENTER",
                "dba_name": None,
                "city": "SACRAMENTO",
                "state": "CA",
                "zip5": "95814",
                "incorporation_state": "CA",
                "incorporation_date": None,
                "proprietary_nonprofit": "N",
                "release_date": date(2026, 11, 1),
                "source_locator_json": "{}",
            },
            # Enrolled PAC matching an MA plan legal entity name -> binds cms_pac_id directly!
            {
                "enrollment_id": "O-PLAN-1",
                "pac_id": "2233445566",
                "ccn": "050002",
                "npi": "1333333333",
                "provider_type": "hospital",
                "legal_name": "WELLCARE HEALTH PLANS OF CALIFORNIA INC",
                "dba_name": None,
                "city": "SACRAMENTO",
                "state": "CA",
                "zip5": "95814",
                "incorporation_state": "CA",
                "incorporation_date": None,
                "proprietary_nonprofit": "P",
                "release_date": date(2026, 11, 1),
                "source_locator_json": "{}",
            },
            # Guard A negative control: TWO distinct PACs sharing ONE CHOW NPI 1999999998 -> STILL HELD!
            {
                "enrollment_id": "O-CHOW-1",
                "pac_id": "3344556677",
                "ccn": "050003",
                "npi": "1999999998",
                "provider_type": "snf",
                "legal_name": "SUNSET CARE SELLER LLC",
                "dba_name": None,
                "city": "FRESNO",
                "state": "CA",
                "zip5": "93721",
                "incorporation_state": "CA",
                "incorporation_date": None,
                "proprietary_nonprofit": "P",
                "release_date": date(2026, 11, 1),
                "source_locator_json": "{}",
            },
            {
                "enrollment_id": "O-CHOW-2",
                "pac_id": "4455667788",
                "ccn": "050004",
                "npi": "1999999998",
                "provider_type": "snf",
                "legal_name": "SUNSET CARE BUYER LLC",
                "dba_name": None,
                "city": "FRESNO",
                "state": "CA",
                "zip5": "93721",
                "incorporation_state": "CA",
                "incorporation_date": None,
                "proprietary_nonprofit": "P",
                "release_date": date(2026, 11, 1),
                "source_locator_json": "{}",
            },
        ]
    )

    ma_tbl = pa.Table.from_pylist(
        [
            # 1) Centene (SEC) + enrolled PAC legal entity -> cms_pac_id -> sec (publishable!)
            {
                "contract_id": "H1001",
                "plan_year": 2026,
                "legal_entity_name": "WELLCARE HEALTH PLANS OF CALIFORNIA, INC.",
                "parent_organization_name": "Centene Corporation",
                "organization_type": "Local CCP",
                "plan_type": "HMO",
                "release_date": date(2026, 11, 1),
                "source_locator_json": "{}",
            },
            # 2) UnitedHealth (SEC) + unenrolled MA plan -> Tier-2 cms_ma_plan -> sec (publishable!)
            {
                "contract_id": "H1002",
                "plan_year": 2026,
                "legal_entity_name": "UNITEDHEALTHCARE OF TEXAS, INC.",
                "parent_organization_name": "UnitedHealth Group, Inc.",
                "organization_type": "Local CCP",
                "plan_type": "HMO",
                "release_date": date(2026, 11, 1),
                "source_locator_json": "{}",
            },
            # 3) Humana (LEI) + unenrolled MA plan -> Tier-2 cms_ma_plan -> lei (publishable!)
            {
                "contract_id": "H1003",
                "plan_year": 2026,
                "legal_entity_name": "CHA HMO, INC.",
                "parent_organization_name": "Humana Inc.",
                "organization_type": "Local CCP",
                "plan_type": "HMO",
                "release_date": date(2026, 11, 1),
                "source_locator_json": "{}",
            },
            # 4) Planted negative: generic parent name -> stays org_mention / internal_evidence_only!
            {
                "contract_id": "H1004",
                "plan_year": 2026,
                "legal_entity_name": "ACME HEALTH PLAN OF OHIO LLC",
                "parent_organization_name": "National Health Group Inc",
                "organization_type": "Local CCP",
                "plan_type": "HMO",
                "release_date": date(2026, 11, 1),
                "source_locator_json": "{}",
            },
            # 5) Planted negative: family office parent -> stays org_mention / internal_evidence_only!
            {
                "contract_id": "H1005",
                "plan_year": 2026,
                "legal_entity_name": "DELTA CARE ADVANTAGE LLC",
                "parent_organization_name": "Mitchell Family Office LLC",
                "organization_type": "Local CCP",
                "plan_type": "HMO",
                "release_date": date(2026, 11, 1),
                "source_locator_json": "{}",
            },
        ]
    )

    owners_tbl = pa.Table.from_pylist(
        [
            # Planted negative: individual owner type_owner='I' -> strictly omitted!
            {
                "ownership_record_id": "sha256:" + "9" * 64,
                "enrollment_id": "O-HOSP-SUB1",
                "enrollee_pac_id": "1122334455",
                "owner_pac_id": "9988776655",
                "type_owner": "I",
                "owner_org_name": "PRIVATE INDIVIDUAL OWNER",
                "owner_role_code": "34",
                "owner_role_text": "DIRECT OWNERSHIP",
                "association_date": date(2024, 1, 1),
                "percentage_ownership": 50.0,
                "owner_state": "CA",
                "is_private_equity": False,
                "is_reit": False,
                "is_holding_company": False,
                "is_investment_firm": False,
                "is_management_services_co": False,
                "is_chain_home_office": False,
                "release_date": date(2026, 11, 1),
                "source_locator_json": "{}",
            }
        ]
    )

    conn = CmsOwnersConnector()
    assert {"cms_ma_plan", "lei"} <= set(conn.identifier_systems)
    out = conn.extract(
        ConnectorContext(
            as_of=AS_OF,
            base_tables={"linked/organizations": orgs_p, "linked/entity-identifiers": ids_p},
            scratch_dir=tmp_path / "scratch_j08_cms",
            allow_tier2_mint=True,
            input_pins={
                "cms_provider_enrollments": _pin_parquet(tmp_path / "enr_j08.parquet", enr_tbl, system="cms_pac_id"),
                "cms_ma_plan_parents": _pin_parquet(tmp_path / "ma_j08.parquet", ma_tbl, system="cms_pac_id"),
                "cms_provider_owners": _pin_parquet(tmp_path / "own_j08.parquet", owners_tbl, system="cms_pac_id"),
            },
        )
    )
    connector_engine._validate_connector_output_duckdb(
        conn,
        out,
        allowed_source_shas=frozenset(p.sha256 for p in out.source_pins),
        allow_tier2_mint=True,
    )
    _assert_no_open_held_anchor_collision(out)

    # Multi-NPI hospital subparts on single PAC 1122334455 BOTH emit cleanly!
    npi_claims = {
        (r["anchor_identifier"], r["source_identifier"])
        for r in out.id_claim.to_pylist()
        if r["source_system"] == "npi"
    }
    assert ("1122334455", "1111111111") in npi_claims
    assert ("1122334455", "1222222222") in npi_claims
    assert ("2233445566", "1333333333") in npi_claims
    # Multi-PAC CHOW shared NPI 1999999998 MUST STILL BE HELD (Guard A intact)!
    assert all(npi != "1999999998" for _, npi in npi_claims)
    held_npis = {
        r["left_source_identifier"]
        for r in out.judgement_or_queue.to_pylist()
        if r["ruling"] == CMS_RULING_NPI_MULTI_PAC
    }
    assert held_npis == {"1999999998"}

    # MA edges: 3 publishable corporate parents + 2 negative controls held on org_mention/internal!
    ma_by_cid = {
        json.loads(r["evidence_locator"].split("#", 1)[1])["contract_id"]: r
        for r in out.rel_claim.to_pylist()
        if r["relationship_type"] == "cms_ma_parent_of"
    }
    assert ma_by_cid["H1001"]["subject_system"] == "cms_pac_id"
    assert ma_by_cid["H1001"]["subject_identifier"] == "2233445566"
    assert ma_by_cid["H1001"]["object_system"] == "sec"
    assert ma_by_cid["H1001"]["object_identifier"] == "0001071739"
    assert ma_by_cid["H1001"]["audience"] == "publishable"

    assert ma_by_cid["H1002"]["subject_system"] == "cms_ma_plan"
    assert ma_by_cid["H1002"]["object_system"] == "sec"
    assert ma_by_cid["H1002"]["object_identifier"] == "0000731766"
    assert ma_by_cid["H1002"]["audience"] == "publishable"

    assert ma_by_cid["H1003"]["subject_system"] == "cms_ma_plan"
    assert ma_by_cid["H1003"]["object_system"] == "lei"
    assert ma_by_cid["H1003"]["object_identifier"] == "549300HUMANA00000001"
    assert ma_by_cid["H1003"]["audience"] == "publishable"

    for neg_cid in ("H1004", "H1005"):
        assert ma_by_cid[neg_cid]["subject_system"] == "org_mention"
        assert ma_by_cid[neg_cid]["object_system"] == "org_mention"
        assert ma_by_cid[neg_cid]["audience"] == "internal_evidence_only"

    # Zero type_owner='I' PII anywhere!
    assert "PRIVATE INDIVIDUAL OWNER" not in json.dumps(out.entity_obs.to_pylist(), default=str)
    assert "9988776655" not in json.dumps(out.rel_claim.to_pylist(), default=str)

    # P1-2 & P2-3 regression:
    # - Tier-1 + Tier-2 SAM ambiguity -> stays org_mention (no Tier-1 shadowing)!
    # - `former` label -> never matches MA parent!
    # - Pre-held `cms_ma_plan` in linked/review-queue -> falls back to org_mention cleanly!
    from spicyentities.connectors._federal_agencies import corp_match_key
    from spicyentities.relationships import mention_identifier

    held_plan_id = mention_identifier("cms-ma-entity", corp_match_key("CHA HMO, INC."))
    p23_dir = tmp_path / "base_p23"
    p23_dir.mkdir(parents=True, exist_ok=True)
    p23_orgs = p23_dir / "organizations.parquet"
    p23_ids = p23_dir / "entity-identifiers.parquet"
    p23_lbls = p23_dir / "entity-labels.parquet"
    p23_rq = p23_dir / "review-queue.parquet"
    pq.write_table(
        pa.Table.from_pylist(
            [
                {"org_id": "ref_org:lei_hum000001", "canonical_name": "HUMANA INC", "org_kind": "gleif_legal_entity", "status": "active", "audience": "publishable"},
                {"org_id": "org:sam_amb1", "canonical_name": "Meridian Care Systems LLC", "org_kind": "sam_entity", "status": "active", "audience": "publishable"},
                {"org_id": "ref_org:sam_amb2", "canonical_name": "Meridian Care Systems LLC", "org_kind": "sam_entity", "status": "active", "audience": "publishable"},
                {"org_id": "org:sec_frm1", "canonical_name": "Rebranded Insurer Corp", "org_kind": "sec_registrant", "status": "active", "audience": "publishable"},
            ]
        ),
        p23_orgs,
    )
    pq.write_table(
        pa.Table.from_pylist(
            [
                {"entity_kind": "organization", "source_system": "lei", "source_identifier": "549300HUMANA00000001", "org_id": "ref_org:lei_hum000001", "is_primary": True, "audience": "publishable"},
                {"entity_kind": "organization", "source_system": "sam", "source_identifier": "SAM111111111", "org_id": "org:sam_amb1", "is_primary": True, "audience": "publishable"},
                {"entity_kind": "organization", "source_system": "sam", "source_identifier": "SAM222222222", "org_id": "ref_org:sam_amb2", "is_primary": True, "audience": "publishable"},
                {"entity_kind": "organization", "source_system": "sec", "source_identifier": "0000999888", "org_id": "org:sec_frm1", "is_primary": True, "audience": "publishable"},
            ]
        ),
        p23_ids,
    )
    pq.write_table(
        pa.Table.from_pylist(
            [{"entity_kind": "organization", "entity_id": "org:sec_frm1", "label_kind": "former", "label": "Old Legacy Insurer Corp"}]
        ),
        p23_lbls,
    )
    pq.write_table(
        pa.Table.from_pylist(
            [
                {
                    "entity_kind": "organization",
                    "disposition": "held",
                    "left_source_system": "cms_ma_plan",
                    "left_source_identifier": held_plan_id,
                    "right_source_system": None,
                    "right_source_identifier": None,
                }
            ]
        ),
        p23_rq,
    )
    ma_p23 = pa.Table.from_pylist(
        [
            {"contract_id": "H2001", "plan_year": 2026, "legal_entity_name": "CHA HMO, INC.", "parent_organization_name": "Humana Inc.", "organization_type": "Local CCP", "plan_type": "HMO", "release_date": date(2026, 11, 1), "source_locator_json": "{}"},
            {"contract_id": "H2002", "plan_year": 2026, "legal_entity_name": "MERIDIAN PLAN TX LLC", "parent_organization_name": "Meridian Care Systems LLC", "organization_type": "Local CCP", "plan_type": "HMO", "release_date": date(2026, 11, 1), "source_locator_json": "{}"},
            {"contract_id": "H2003", "plan_year": 2026, "legal_entity_name": "LEGACY PLAN OH LLC", "parent_organization_name": "Old Legacy Insurer Corp", "organization_type": "Local CCP", "plan_type": "HMO", "release_date": date(2026, 11, 1), "source_locator_json": "{}"},
        ]
    )
    out_p23 = conn.extract(
        ConnectorContext(
            as_of=AS_OF,
            base_tables={
                "linked/organizations": p23_orgs,
                "linked/entity-identifiers": p23_ids,
                "linked/entity-labels": p23_lbls,
                "linked/review-queue": p23_rq,
            },
            scratch_dir=tmp_path / "scratch_p23",
            allow_tier2_mint=True,
            input_pins={"cms_ma_plan_parents": _pin_parquet(tmp_path / "ma_p23.parquet", ma_p23, system="cms_pac_id")},
        )
    )
    p23_rels = {
        json.loads(r["evidence_locator"].split("#", 1)[1])["contract_id"]: r
        for r in out_p23.rel_claim.to_pylist()
    }
    # H2001 pre-held cms_ma_plan -> falls back cleanly to org_mention without minting!
    assert p23_rels["H2001"]["subject_system"] == "org_mention"
    assert p23_rels["H2001"]["object_system"] == "lei"
    assert out_p23.entity_obs.num_rows == 0
    # H2002 SAM ambiguity & H2003 former label -> both stay org_mention / internal_evidence_only!
    for neg_c in ("H2002", "H2003"):
        assert p23_rels[neg_c]["object_system"] == "org_mention"
        assert p23_rels[neg_c]["audience"] == "internal_evidence_only"
