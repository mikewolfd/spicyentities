"""End-to-end Wave 3 integration tests covering all 10 Wave 3 connectors (+ 19 Wave 2 = 29 total),
RefSpec (83 defs), all 15 Wave 3 SQL guards, all Wave 3 queue rulings, entity_graph joint
PARENT_PREDICATES cycle detection, derived/alpha_icon isolation, cross-stream (3A+3B+3C+3D)
run_connectors() -> L4 SQL -> guards -> alpha-ICON -> publication.v2 (derivedTables.ultimate_controllers)
+ CSR -> freeze_base_snapshot() roundtrip -> DuckDB iceberg_scan() parity, and private-path hygiene.
"""

from __future__ import annotations

import json
import subprocess
from datetime import date
from decimal import Decimal
from hashlib import sha256
from pathlib import Path

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from refspec.spicyentities.definitions import EXPECTED_DEFINITION_NAMES

from spicyentities import (
    ddk_sidecar as ds,
)
from spicyentities import (
    entity_graph,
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
    ALL_CONNECTOR_CLASSES,
    ALL_CONNECTORS,
    WAVE2_CONNECTORS,
    WAVE3_CONNECTOR_CLASSES,
    WAVE3_CONNECTORS,
    CisaGovConnector,
    CmsOwnersConnector,
    EpaTriConnector,
    GleifRrConnector,
    OpenStatesConnector,
    OpmPlumConnector,
    PudlEx21Connector,
    ScheduleRConnector,
    SecCapitalConnector,
    UsacErateConnector,
    get_all_connectors,
    get_wave3_connectors,
)
from spicyentities.connectors.plum import CURATED_PLUM_AGENCIES, _plum_person_anchor
from spicyentities.derived.alpha_icon import (
    ALPHA_ICON_METHOD_VERSION,
    CONSTANT_ASSERTION_BASIS,
    DERIVED_ULTIMATE_CONTROLLERS_SCHEMA,
    compute_alpha_icon,
)
from spicyentities.ledger import copy_ledger, issue, load_ledger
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
    scope: str = "Wave 3 integration synthetic input",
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


def _df_to_duckdb(sql: str, target_table: str) -> str:
    """Translate DataFusion ODCS guard SQL to DuckDB SQL for test execution."""
    q = sql.replace("${object}", target_table)
    q = q.replace("regexp_like(", "regexp_matches(")
    q = q.replace("to_char(valid_from, '%Y-%m-%d')", "strftime(valid_from, '%Y-%m-%d')")
    q = q.replace("encode(sha256(", "sha256(").replace("), 'hex')", ")")
    return q


# ---------------------------------------------------------------------------
# 1. All 29 Connectors (19 Wave 2 + 10 Wave 3) Registration, RefSpec (83), Lineage
# ---------------------------------------------------------------------------


def test_all_29_connectors_register_cleanly_with_wave3_order_and_lineage() -> None:
    assert len(EXPECTED_DEFINITION_NAMES) >= 83

    w3 = get_wave3_connectors()
    all_c = get_all_connectors()
    assert len(w3) == 10
    assert len(WAVE3_CONNECTORS) == 10
    assert len(WAVE3_CONNECTOR_CLASSES) == 10
    assert len(WAVE2_CONNECTORS) == 19
    assert len(all_c) >= 29
    assert len(ALL_CONNECTORS) >= 29
    assert len(ALL_CONNECTOR_CLASSES) >= 29

    # Verify exact deterministic 3A -> 3B -> 3C -> 3D execution order
    w3_names = [c.name for c in w3]
    assert w3_names == [
        "cms-owners",
        "gleif_rr",
        "pudl_ex21",
        "sec-capital-markets",
        "irs990-schedule-r",
        "cisa_gov",
        "openstates",
        "usac_erate",
        "epa_tri",
        "plum",
    ]
    all_names = [c.name for c in all_c]
    assert len(all_names) == len(set(all_names)), f"Duplicate connector names: {all_names}"

    # Verify all 13 new RefSpec systems + npi + 4 local systems are registered in guards.py
    expected_w3_systems = {
        "cms_pac_id",
        "cms_ccn",
        "npi",
        "gleif_ra_entity",
        "bic",
        "mic",
        "pudl_ex21_sub",
        "sec_crd",
        "sec_adv_file",
        "dotgov_domain",
        "cisa_dotgov_org",
        "ocd_person",
        "ocd_organization",
        "fcc_frn",
        "epa_frs",
        "epa_tri_facility",
        "epa_tri_org",
        "opm_plum_appointee",
    }
    assert expected_w3_systems <= set(guards.SYSTEM_DEFINITIONS)
    assert {"ein", "cms_ccn", "dotgov_domain", "epa_frs", "epa_tri_facility"} <= set(
        guards.NON_MERGE_KEY_SYSTEMS
    )
    assert guards.SYSTEM_KINDS["npi"] == "organization"
    assert guards.SYSTEM_KINDS["nppes"] == "person"
    assert "state_legislator" in guards.PERSON_PRIMARY_ROLES
    assert "opm_plum_appointee" in guards.RECOVERY_OVERRIDES

    lineage_text = (REPO_ROOT / "evaluation/lineage.md").read_text(encoding="utf-8")
    assert 'id="derived-alpha-icon"' in lineage_text

    for connector in (*WAVE2_CONNECTORS, *WAVE3_CONNECTORS):
        assert isinstance(connector, ConnectorSpec), connector.name
        violations = validate_connector_registration(
            connector,
            include_enclave_sources=False,
            allow_tier2_mint=True,
        )
        assert violations == [], f"{connector.name}: {violations}"
        assert connector.export_tier == "public_clean", connector.name

        ref = connector.lineage_entry_ref
        assert ref.startswith("evaluation/lineage.md#"), (connector.name, ref)
        anchor = ref.split("#", 1)[1]
        assert f'id="{anchor}"' in lineage_text, f"Missing anchor #{anchor} in evaluation/lineage.md"


# ---------------------------------------------------------------------------
# 2. Every Wave 3 Queue Category & Ruling Resolves in rulings.py
# ---------------------------------------------------------------------------


def test_every_wave3_fragment_queue_category_and_ruling_resolves() -> None:
    frag_dir = REPO_ROOT / "src/spicyentities/connectors/fragments"
    frag_paths = sorted(frag_dir.glob("stream_3*.json"))
    assert [p.name for p in frag_paths] == [
        "stream_3a.json",
        "stream_3b.json",
        "stream_3c.json",
        "stream_3d.json",
    ]

    declared_rulings: set[str] = set()
    declared_categories: set[str] = set()

    for path in frag_paths:
        doc = json.loads(path.read_text(encoding="utf-8"))
        if "rulings" in doc:
            for rid in doc["rulings"]:
                declared_rulings.add(rid)
                declared_categories.add(rid)
        if "rulings_py" in doc:
            rp = doc["rulings_py"]
            for rid in rp.get("RULINGS", {}):
                declared_rulings.add(rid)
                declared_categories.add(rid)
            for cat, rid in rp.get("CATEGORY_RULINGS", {}).items():
                declared_categories.add(cat)
                assert rulings.CATEGORY_RULINGS.get(cat) == rid, (path.name, cat, rid)

    # Also verify exact emitted queue categories from Wave 3A/3D connectors
    emitted_categories = {
        "cms-npi-multi-pac": "cms-npi-multi-pac-held",
        "cms-ccn-multi-holder": "cms-ccn-multi-holder-held",
        "cisa-federal-unmapped": "cisa-federal-unmapped-held",
        "openstates-external-id": "openstates-external-id-review",
        "usac-frn-corroboration": "usac-frn-corroboration-review",
        "usac-frn-invalid": "usac-frn-invalid-held",
        "epa-tri-parent-uncorroborated": "epa-tri-parent-uncorroborated-held",
        "opm-plum-schedule-c": "opm-plum-schedule-c-held",
        "opm-plum-agency-unmapped": "opm-plum-agency-unmapped-held",
        "opm-plum-crosslink": "opm-plum-crosslink-review",
    }
    for cat, expected_rid in emitted_categories.items():
        assert rulings.CATEGORY_RULINGS.get(cat) == expected_rid
        declared_categories.add(cat)

    assert len(declared_rulings) == 18
    for rid in sorted(declared_rulings):
        assert rid in rulings.RULINGS, f"Missing ruling in rulings.RULINGS: {rid}"
        assert rulings.RULINGS[rid].disposition in ("closed", "held")

    sample_rows = [
        {
            "queue_id": f"rq-w3-{idx:012d}",
            "category": cat,
            "method_version": "wave3@1.0",
            "detail": "",
        }
        for idx, cat in enumerate(sorted(declared_categories), start=1)
    ]
    ruled = rulings.rule_queue(sample_rows, {})
    assert len(ruled) == len(declared_categories)
    assert all(row["ruling"] in rulings.RULINGS for row in ruled)


# ---------------------------------------------------------------------------
# 3. All 15 Wave 3 SQL Guards Use DataFusion Dialect, Catch Violations & Pass Clean
# ---------------------------------------------------------------------------


def test_all_15_wave3_sql_guards_catch_violations_and_pass_on_clean_tables() -> None:
    er_rules = {r["name"]: r["query"] for r in guards.entity_resolution_guards()}
    rel_rules = {r["name"]: r["query"] for r in guards.relationship_guards()}

    expected_er = {
        "guard:cms-pac-id-10-digits",
        "guard:no-ccn-merge",
        "guard:gleif-ra-namespaced",
        "guard:no-ein-merge",
        "guard:cisa-no-dhs-fr-227",
        "guard:fcc-frn-ten-digit-text",
        "guard:epa-tri-no-tier1-factories",
    }
    expected_rel = {
        "guard:cms-pac-id-10-digits-relationships",
        "guard:cms-individual-owners-internal",
        "guard:gleif-no-repex-edges",
        "guard:pudl-no-eia-bleed",
        "guard:alpha-icon-derived-isolated",
        "guard:sec-adv-individuals-internal",
        "guard:sec-formd-relatedpersons-internal",
        "guard:opm-plum-no-uncorroborated-sc-publish",
    }
    assert expected_er <= set(er_rules)
    assert expected_rel <= set(rel_rules)
    for name in expected_er:
        assert "regexp_full_match" not in er_rules[name], f"{name} must use DataFusion regexp_like"
    for name in expected_rel:
        assert "regexp_full_match" not in rel_rules[name], f"{name} must use DataFusion regexp_like"

    con = duckdb.connect(":memory:")
    try:
        # 1. guard:cms-pac-id-10-digits (including NULL safety)
        q = _df_to_duckdb(er_rules["guard:cms-pac-id-10-digits"], "entity_resolution")
        con.register(
            "entity_identifiers",
            pa.table({"source_system": ["cms_pac_id"], "source_identifier": ["0042198374"]}),
        )
        assert con.execute(q).fetchone()[0] == 0
        con.register(
            "entity_identifiers",
            pa.table({
                "source_system": ["cms_pac_id", "cms_pac_id", "cms_pac_id"],
                "source_identifier": ["42198374", "0000000000", None],
            }),
        )
        assert con.execute(q).fetchone()[0] == 3

        # 2. guard:cms-pac-id-10-digits-relationships (including NULL safety)
        q = _df_to_duckdb(rel_rules["guard:cms-pac-id-10-digits-relationships"], "projected_relationships")
        con.register(
            "entity_relationships",
            pa.table({
                "subject_system": ["cms_pac_id"],
                "subject_identifier": ["0143493197"],
                "object_system": ["cms_pac_id"],
                "object_identifier": ["0042198374"],
            }),
        )
        assert con.execute(q).fetchone()[0] == 0
        con.register(
            "entity_relationships",
            pa.table({
                "subject_system": ["cms_pac_id", "cms_pac_id", "cms_pac_id"],
                "subject_identifier": ["143493197", "0143493197", None],
                "object_system": ["cms_pac_id", "cms_pac_id", "cms_pac_id"],
                "object_identifier": ["0042198374", "0000000000", "0042198374"],
            }),
        )
        assert con.execute(q).fetchone()[0] == 3

        # 3. guard:no-ccn-merge
        q = _df_to_duckdb(er_rules["guard:no-ccn-merge"], "entity_resolution")
        con.register(
            "entity_judgements",
            pa.table({
                "retracted_at": pa.array([None], type=pa.timestamp("us", tz="UTC")),
                "judgement": ["negative"],
                "left_source_system": ["cms_ccn"],
                "right_source_system": ["cms_pac_id"],
            }),
        )
        con.register(
            "entity_identifiers",
            pa.table({"source_system": ["cms_ccn"], "is_primary": [False]}),
        )
        assert con.execute(q).fetchone()[0] == 0
        con.register(
            "entity_judgements",
            pa.table({
                "retracted_at": pa.array([None], type=pa.timestamp("us", tz="UTC")),
                "judgement": ["positive"],
                "left_source_system": ["cms_ccn"],
                "right_source_system": ["cms_pac_id"],
            }),
        )
        con.register(
            "entity_identifiers",
            pa.table({"source_system": ["cms_ccn"], "is_primary": [True]}),
        )
        assert con.execute(q).fetchone()[0] == 2

        # 4. guard:cms-individual-owners-internal
        q = _df_to_duckdb(rel_rules["guard:cms-individual-owners-internal"], "projected_relationships")
        con.register(
            "entity_identifiers",
            pa.table({
                "entity_kind": ["organization"],
                "source_system": ["cms_pac_id"],
                "source_identifier": ["0042198374"],
                "person_id": pa.array([None], type=pa.string()),
                "org_id": ["org:0000000000000001"],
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
            "entity_relationships",
            pa.table({
                "asserted_by": ["cms:pecos-ownership"],
                "relationship_type": ["cms_direct_owner_of"],
                "audience": ["publishable"],
                "subject_kind": ["organization"],
                "subject_system": ["cms_pac_id"],
                "subject_identifier": ["0042198374"],
                "object_kind": ["organization"],
                "object_system": ["cms_pac_id"],
                "object_identifier": ["0042198374"],
                "evidence_locator": ['spicy-regs:cms_provider_owners#{"type_owner":"O"}'],
            }),
        )
        con.register(
            "projected_relationships",
            pa.table({
                "asserted_by": ["cms:pecos-ownership"],
                "relationship_type": ["cms_direct_owner_of"],
                "audience": ["publishable"],
                "subject_entity_id": ["org:0000000000000001"],
                "object_entity_id": ["org:0000000000000002"],
            }),
        )
        assert con.execute(q).fetchone()[0] == 0
        con.register(
            "entity_relationships",
            pa.table({
                "asserted_by": ["cms:pecos-ownership"],
                "relationship_type": ["cms_direct_owner_of"],
                "audience": ["publishable"],
                "subject_kind": ["person"],
                "subject_system": ["cms_pac_id"],
                "subject_identifier": ["0042198374"],
                "object_kind": ["organization"],
                "object_system": ["cms_pac_id"],
                "object_identifier": ["0042198374"],
                "evidence_locator": ['spicy-regs:cms_provider_owners#{"type_owner":"I"}'],
            }),
        )
        assert con.execute(q).fetchone()[0] >= 1

        # 5. guard:gleif-ra-namespaced
        q = _df_to_duckdb(er_rules["guard:gleif-ra-namespaced"], "entity_resolution")
        con.register(
            "entity_identifiers",
            pa.table({
                "source_system": ["gleif_ra_entity", "gleif_ra_entity"],
                "source_identifier": ["RA000744|US|3511", "RA000599|US-CO|3511"],
            }),
        )
        assert con.execute(q).fetchone()[0] == 0
        con.register(
            "entity_identifiers",
            pa.table({
                "source_system": ["gleif_ra_entity", "gleif_ra_entity", "gleif_ra_entity"],
                "source_identifier": ["3511", "RA888888|US|123", "RA999999|US|456"],
            }),
        )
        assert con.execute(q).fetchone()[0] == 3

        # 6. guard:gleif-no-repex-edges (allows non-GLEIF random Base58 IDs containing 'rePEX')
        q = _df_to_duckdb(rel_rules["guard:gleif-no-repex-edges"], "projected_relationships")
        con.register(
            "entity_relationships",
            pa.table({
                "asserted_by": ["gleif:rr-cdf", "federal:agency-enforcement"],
                "evidence_locator": [
                    "gleif:rr-cdf#1",
                    'agency-enforcement:agency_enforcement_actions#{"os_id":"NK-CvyBt27LcrePEXZh45n66o"}',
                ],
            }),
        )
        con.register("projected_relationships", pa.table({"asserted_by": ["gleif:rr-cdf", "federal:agency-enforcement"]}))
        assert con.execute(q).fetchone()[0] == 0
        con.register(
            "entity_relationships",
            pa.table({"asserted_by": ["gleif:repex"], "evidence_locator": ["gleif:repex#row=1"]}),
        )
        con.register("projected_relationships", pa.table({"asserted_by": ["gleif:repex"]}))
        assert con.execute(q).fetchone()[0] == 2
        # Scoped evidence_locator branch (asserted_by lacks 'repex', locator has 'repex' + 'gleif' in asserted_by or locator)
        con.register(
            "entity_relationships",
            pa.table({
                "asserted_by": ["gleif:rr-cdf", "other:src"],
                "evidence_locator": ["spicy-regs:repex#row=1", "gleif:repex#row=2"],
            }),
        )
        con.register("projected_relationships", pa.table({"asserted_by": ["gleif:rr-cdf", "other:src"]}))
        assert con.execute(q).fetchone()[0] == 2

        # 7. guard:pudl-no-eia-bleed
        q = _df_to_duckdb(rel_rules["guard:pudl-no-eia-bleed"], "projected_relationships")
        con.register(
            "organizations",
            pa.table({
                "org_id": ["org:1", "org:2"],
                "canonical_name": ["Meta Group Inc", "Cubico USA LLC"],
            }),
        )
        con.register(
            "entity_identifiers",
            pa.table({
                "entity_kind": ["organization", "organization"],
                "org_id": ["org:1", "org:2"],
                "source_system": ["pudl_ex21_sub", "sec"],
                "source_identifier": ["pudl-ex21-sub:0123456789abcdef", "0001326801"],
            }),
        )
        con.register(
            "relationship_mentions",
            pa.table({
                "mention_system": pa.array([], type=pa.string()),
                "mention_identifier": pa.array([], type=pa.string()),
                "mention_text": pa.array([], type=pa.string()),
            }),
        )
        con.register(
            "entity_relationships",
            pa.table({
                "asserted_by": ["sec:pudl-exhibit21"],
                "subject_system": ["pudl_ex21_sub"],
                "subject_identifier": ["pudl-ex21-sub:aaaaaaaaaaaaaaaa"],
                "object_system": ["sec"],
                "object_identifier": ["0001326801"],
                "evidence_locator": ["spicy-regs:pudl_ex21_subsidiaries#1"],
            }),
        )
        con.register(
            "projected_relationships",
            pa.table({
                "asserted_by": ["sec:pudl-exhibit21"],
                "subject_system": ["pudl_ex21_sub"],
                "subject_identifier": ["pudl-ex21-sub:aaaaaaaaaaaaaaaa"],
                "subject_entity_id": ["ref_org:aaaaaaaaaaaaaaaa"],
                "object_system": ["sec"],
                "object_identifier": ["0001326801"],
                "object_entity_id": ["org:0000000000000099"],
            }),
        )
        assert con.execute(q).fetchone()[0] == 0
        con.register(
            "entity_relationships",
            pa.table({
                "asserted_by": ["sec:pudl-exhibit21"],
                "subject_system": ["pudl_ex21_sub"],
                "subject_identifier": ["pudl-ex21-sub:0123456789abcdef"],
                "object_system": ["sec"],
                "object_identifier": ["0001326801"],
                "evidence_locator": ["spicy-regs:pudl_ex21#company_id_eia=99"],
            }),
        )
        assert con.execute(q).fetchone()[0] == 1

        # 8. guard:alpha-icon-derived-isolated
        q = _df_to_duckdb(rel_rules["guard:alpha-icon-derived-isolated"], "projected_relationships")
        con.register(
            "entity_relationships",
            pa.table({
                "relationship_type": ["gleif_direct_parent"],
                "method_version": ["gleif-rr@1.0"],
                "asserted_by": ["gleif:rr-cdf"],
                "evidence_locator": ["gleif:rr-cdf#1"],
                "assertion_basis": ["publisher_stated"],
            }),
        )
        con.register(
            "projected_relationships",
            pa.table({"relationship_type": ["gleif_direct_parent"], "asserted_by": ["gleif:rr-cdf"]}),
        )
        assert con.execute(q).fetchone()[0] == 0
        con.register(
            "entity_relationships",
            pa.table({
                "relationship_type": [
                    "ultimate_controller",
                    "gleif_direct_parent",
                    "bank_holding_subsidiary_of",
                    "telecom_holding_subsidiary_of",
                ],
                "method_version": ["alpha-icon@v1", "test@1", "test@1", "test@1"],
                "asserted_by": ["alpha-icon", "gleif:rr-cdf", "fed:nic-relationships", "fcc:bdc-provider-ids"],
                "evidence_locator": [
                    "derived_ultimate_controllers#1",
                    "gleif:rr-cdf#2",
                    "fed-nic:test#3",
                    "fcc:test#4",
                ],
                "assertion_basis": ["derived", "derived", "derived", "derived"],
            }),
        )
        con.register(
            "projected_relationships",
            pa.table({"relationship_type": ["ultimate_controller"], "asserted_by": ["alpha-icon@v1"]}),
        )
        assert con.execute(q).fetchone()[0] == 5

        # 9. guard:sec-adv-individuals-internal
        q = _df_to_duckdb(rel_rules["guard:sec-adv-individuals-internal"], "projected_relationships")
        con.register("people", pa.table({"person_id": ["person:0000000000000001"]}))
        con.register(
            "entity_redirects",
            pa.table({
                "entity_kind": pa.array([], type=pa.string()),
                "reason": pa.array([], type=pa.string()),
                "superseded_id": pa.array([], type=pa.string()),
                "current_id": pa.array([], type=pa.string()),
            }),
        )
        con.register(
            "entity_identifiers",
            pa.table({
                "source_system": ["sec_crd"],
                "source_identifier": ["104518"],
                "person_id": pa.array([None], type=pa.string()),
                "org_id": ["org:0000000000000001"],
            }),
        )
        con.register(
            "entity_relationships",
            pa.table({
                "asserted_by": ["sec:foia-adv-schedule-ab"],
                "audience": ["publishable"],
                "subject_kind": ["organization"],
                "subject_system": ["sec_crd"],
                "subject_identifier": ["107105"],
                "object_kind": ["organization"],
                "object_system": ["sec_crd"],
                "object_identifier": ["104518"],
            }),
        )
        con.register(
            "projected_relationships",
            pa.table({
                "asserted_by": ["sec:foia-adv-schedule-ab"],
                "audience": ["publishable"],
                "subject_kind": ["organization"],
                "object_kind": ["organization"],
                "subject_entity_id": ["org:0000000000000002"],
                "object_entity_id": ["org:0000000000000001"],
            }),
        )
        assert con.execute(q).fetchone()[0] == 0
        con.register(
            "projected_relationships",
            pa.table({
                "asserted_by": ["sec:foia-adv-schedule-ab"],
                "audience": ["publishable"],
                "subject_kind": ["person"],
                "object_kind": ["organization"],
                "subject_entity_id": ["person:0000000000000001"],
                "object_entity_id": ["org:0000000000000001"],
            }),
        )
        assert con.execute(q).fetchone()[0] == 1

        # 10. guard:sec-formd-relatedpersons-internal
        q = _df_to_duckdb(rel_rules["guard:sec-formd-relatedpersons-internal"], "projected_relationships")
        con.register(
            "entity_relationships",
            pa.table({
                "relationship_key": ["rk-1"],
                "audience": ["internal_evidence_only"],
                "evidence_locator": ["spicy-regs:sec_dera_formd_related_persons#1"],
                "subject_identifier": ["sec-formd-rp:0123456789abcdef"],
                "object_identifier": ["0000100001"],
                "role_detail": ["related_person"],
            }),
        )
        con.register(
            "projected_relationships",
            pa.table({
                "relationship_key": ["rk-1"],
                "audience": ["internal_evidence_only"],
                "subject_identifier": ["sec-formd-rp:0123456789abcdef"],
                "object_identifier": ["0000100001"],
                "subject_entity_id": ["person:1"],
                "object_entity_id": ["org:1"],
                "role_detail": ["related_person"],
            }),
        )
        assert con.execute(q).fetchone()[0] == 0
        con.register(
            "projected_relationships",
            pa.table({
                "relationship_key": ["rk-1"],
                "audience": ["publishable"],
                "subject_identifier": ["sec-formd-rp:0123456789abcdef"],
                "object_identifier": ["0000100001"],
                "subject_entity_id": ["person:1"],
                "object_entity_id": ["org:1"],
                "role_detail": ["related_person"],
            }),
        )
        assert con.execute(q).fetchone()[0] == 1

        # 11. guard:no-ein-merge
        q = _df_to_duckdb(er_rules["guard:no-ein-merge"], "entity_resolution")
        con.register(
            "entity_judgements",
            pa.table({
                "retracted_at": pa.array([None], type=pa.timestamp("us", tz="UTC")),
                "judgement": ["positive"],
                "left_source_system": ["sam"],
                "right_source_system": ["sec"],
            }),
        )
        con.register(
            "entity_identifiers",
            pa.table({"source_system": ["ein"], "is_primary": [False], "org_id": ["org:1"]}),
        )
        assert con.execute(q).fetchone()[0] == 0
        con.register(
            "entity_judgements",
            pa.table({
                "retracted_at": pa.array([None], type=pa.timestamp("us", tz="UTC")),
                "judgement": ["positive"],
                "left_source_system": ["ein"],
                "right_source_system": ["sam"],
            }),
        )
        con.register(
            "entity_identifiers",
            pa.table({"source_system": ["ein"], "is_primary": [True], "org_id": ["ref_org:1"]}),
        )
        assert con.execute(q).fetchone()[0] == 2

        # 12. guard:cisa-no-dhs-fr-227
        q = _df_to_duckdb(er_rules["guard:cisa-no-dhs-fr-227"], "entity_resolution")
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
                "org_id": ["org:fed4a8fb97e99821", "org:dhs0000000000001"],
                "source_system": ["dotgov_domain", "federal_register_agency"],
                "source_identifier": ["cisa.gov", "227"],
            }),
        )
        con.register(
            "entity_judgements",
            pa.table({
                "retracted_at": pa.array([], type=pa.timestamp("us", tz="UTC")),
                "judgement": pa.array([], type=pa.string()),
                "left_source_system": pa.array([], type=pa.string()),
                "left_source_identifier": pa.array([], type=pa.string()),
                "right_source_system": pa.array([], type=pa.string()),
                "right_source_identifier": pa.array([], type=pa.string()),
            }),
        )
        assert con.execute(q).fetchone()[0] == 0
        con.register(
            "entity_identifiers",
            pa.table({
                "org_id": ["org:fed4a8fb97e99821", "org:dhs0000000000001"],
                "source_system": ["federal_register_agency", "dotgov_domain"],
                "source_identifier": ["227", "cisa.gov"],
            }),
        )
        assert con.execute(q).fetchone()[0] == 2

        # 13. guard:fcc-frn-ten-digit-text
        q = _df_to_duckdb(er_rules["guard:fcc-frn-ten-digit-text"], "entity_resolution")
        con.register(
            "entity_identifiers",
            pa.table({"source_system": ["fcc_frn"], "source_identifier": ["0001234567"]}),
        )
        assert con.execute(q).fetchone()[0] == 0
        con.register(
            "entity_identifiers",
            pa.table({
                "source_system": ["fcc_frn", "fcc_frn"],
                "source_identifier": ["1234567", "0000000000"],
            }),
        )
        assert con.execute(q).fetchone()[0] == 2

        # 14. guard:epa-tri-no-tier1-factories
        q = _df_to_duckdb(er_rules["guard:epa-tri-no-tier1-factories"], "entity_resolution")
        con.register(
            "organizations",
            pa.table({"org_id": ["ref_org:0123456789abcdef"], "org_kind": ["epa_tri_facility"]}),
        )
        con.register(
            "entity_identifiers",
            pa.table({"source_system": ["epa_tri_org"], "org_id": ["ref_org:0123456789abcdef"]}),
        )
        assert con.execute(q).fetchone()[0] == 0
        con.register(
            "organizations",
            pa.table({"org_id": ["org:0123456789abcdef"], "org_kind": ["epa_tri_facility"]}),
        )
        assert con.execute(q).fetchone()[0] == 1

        # 15. guard:opm-plum-no-uncorroborated-sc-publish (including multi-asserter comma-joined projected_relationships)
        q = _df_to_duckdb(rel_rules["guard:opm-plum-no-uncorroborated-sc-publish"], "projected_relationships")
        con.register(
            "entity_relationships",
            pa.table({
                "asserted_by": ["opm:plum-book"],
                "subject_system": ["opm_plum_appointee"],
                "role_detail": ["Deputy Secretary [PAS]"],
                "audience": ["publishable"],
            }),
        )
        con.register(
            "projected_relationships",
            pa.table({
                "asserted_by": ["opm:plum-book"],
                "subject_system": ["opm_plum_appointee"],
                "role_detail": ["Special Assistant [SC]"],
                "audience": ["internal_evidence_only"],
            }),
        )
        assert con.execute(q).fetchone()[0] == 0
        con.register(
            "projected_relationships",
            pa.table({
                "asserted_by": ["opm:plum-book", "senate:nomination,opm:plum-book"],
                "subject_system": ["opm_plum_appointee", "opm_plum_appointee"],
                "role_detail": ["Special Assistant [SC]", "Special Assistant [SC]"],
                "audience": ["publishable", "publishable"],
            }),
        )
        assert con.execute(q).fetchone()[0] == 2
    finally:
        con.close()


# ---------------------------------------------------------------------------
# 4. Joint PARENT_PREDICATES Cycle Detection & Derived alpha-ICON Isolation
# ---------------------------------------------------------------------------


def test_entity_graph_joint_parent_predicates_cycle_detection_and_derived_isolation(
    tmp_path: Path,
) -> None:
    assert set(entity_graph.PARENT_PREDICATES) == {
        "bank_holding_subsidiary_of",
        "cms_ma_parent_of",
        "controlled_by_exempt_org",
        "epa_tri_parent_of",
        "gleif_direct_parent",
        "gleif_subfund_of",
        "gleif_ultimate_parent",
        "pudl_ex21_subsidiary_of",
        "ror_parent_of",
        "telecom_holding_subsidiary_of",
        "ultimate_parent",
    }
    assert len(entity_graph.OWNERSHIP_SCC_PREDICATES) == 15
    assert set(entity_graph.OWNERSHIP_SCC_ORIENTATION) == set(entity_graph.OWNERSHIP_SCC_PREDICATES)

    # Cross-predicate parent cycle: 0 --gleif_direct_parent--> 1 --pudl_ex21_subsidiary_of--> 2 --ultimate_parent--> 0
    # Plus an acyclic chain: 3 --gleif_direct_parent--> 4
    con = duckdb.connect(":memory:")
    try:
        con.register(
            "numbered",
            pa.table({
                "edge_index": [0, 1, 2, 3],
                "src_index": [0, 1, 2, 3],
                "dst_index": [1, 2, 0, 4],
                "kind": [
                    "gleif_direct_parent",
                    "pudl_ex21_subsidiary_of",
                    "ultimate_parent",
                    "gleif_direct_parent",
                ],
                "is_current": [True, True, True, True],
            }),
        )
        cyclic_tbl = entity_graph._cycle_edges(con)
        cyclic_rows = {r["edge_index"]: r["current_cycle"] for r in cyclic_tbl.to_pylist()}
        assert cyclic_rows == {0: True, 1: True, 2: True}
    finally:
        con.close()

    # Verify alpha-ICON solves cyclic cross-holding & refuses forbidden output filenames
    pr_tbl = pa.table({
        "relationship_key": ["rk-1", "rk-2", "rk-3"],
        "relationship_type": ["cms_direct_owner_of", "cms_direct_owner_of", "cms_direct_owner_of"],
        "subject_entity_id": ["org:holdco", "org:sub_a", "org:sub_b"],
        "object_entity_id": ["org:sub_a", "org:sub_b", "org:sub_a"],
        "role_detail": [
            json.dumps({"percentage_ownership": 80.0}),
            json.dumps({"percentage_ownership": 60.0}),
            json.dumps({"percentage_ownership": 20.0}),
        ],
        "is_current": [True, True, True],
        "conflict": [False, False, False],
        "audience": ["publishable", "publishable", "publishable"],
        "as_of": pa.array([AS_OF, AS_OF, AS_OF], type=pa.date32()),
    })
    with pytest.raises(ValueError, match="forbidden"):
        compute_alpha_icon(pr_tbl, output_path=tmp_path / "projected_relationships.parquet")

    duc_path = tmp_path / "derived_ultimate_controllers.parquet"
    duc_tbl, stats = compute_alpha_icon(pr_tbl, output_path=duc_path, return_table=True)
    assert duc_tbl is not None
    assert duc_tbl.schema.remove_metadata() == DERIVED_ULTIMATE_CONTROLLERS_SCHEMA
    assert stats["method_version"] == ALPHA_ICON_METHOD_VERSION
    assert stats["assertion_basis"] == CONSTANT_ASSERTION_BASIS
    assert stats["cyclic_sccs"] == 1
    by_subj = {r["subject_entity_id"]: r for r in duc_tbl.to_pylist()}
    assert by_subj["org:sub_a"]["ultimate_controller_entity_id"] == "org:holdco"
    assert by_subj["org:sub_b"]["ultimate_controller_entity_id"] == "org:holdco"
    assert by_subj["org:sub_a"]["assertion_basis"] == "derived"
    assert by_subj["org:sub_a"]["crossed_cycle_scc"] is True
    assert by_subj["org:sub_b"]["supporting_relationship_keys"]


# ---------------------------------------------------------------------------
# 5. Cross-Stream (3A + 3B + 3C + 3D) End-to-End Integration Test
# ---------------------------------------------------------------------------


def test_wave3_cross_stream_end_to_end_engine_guards_alpha_icon_v2_csr_freeze_and_iceberg(
    tmp_path: Path,
) -> None:
    """Runs all 10 Wave 3 connectors (3A + 3B + 3C + 3D) in one run_connectors() call,
    materializes L4 answer SQL, verifies EVERY guards.py check, runs spine_brake, verifies
    build_seed_release -> freeze_base_snapshot() roundtrip (0 uncovered Wave 3 l1_holder_index
    keys), exports publication.v2 (sharded + CSR + derivedTables.ultimate_controllers),
    validates backward-compatibility and fail-closed sidecar checks, and verifies DuckDB
    iceberg_scan() parity.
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

    # Discover live fixture anchors for cross-stream linking
    with duckdb.connect() as db:
        db.register("orgs", db.read_parquet(str(base.tables["linked/organizations"])))
        db.register("ids", db.read_parquet(str(base.tables["linked/entity-identifiers"])))
        db.register("people", db.read_parquet(str(base.tables["linked/people"])))

        _sec_org_id, sec_cik, sec_name = db.execute(
            """
            SELECT o.org_id, i.source_identifier, o.canonical_name
            FROM orgs o JOIN ids i ON i.org_id = o.org_id AND i.source_system = 'sec'
            WHERE o.status = 'active' AND o.audience = 'publishable'
            ORDER BY o.org_id LIMIT 1
            """
        ).fetchone()
        sam_name, sam_state, sam_uei = db.execute(
            """
            SELECT o.canonical_name, o.state, i.source_identifier
            FROM orgs o JOIN ids i ON i.org_id = o.org_id AND i.source_system = 'sam'
            WHERE o.status = 'active' AND o.audience = 'publishable'
            ORDER BY o.org_id LIMIT 1
            """
        ).fetchone()
        bioguide_name, bioguide_id = db.execute(
            """
            SELECT p.canonical_name, i.source_identifier
            FROM people p JOIN ids i ON i.person_id = p.person_id AND i.source_system = 'bioguide'
            WHERE p.status = 'active' AND p.audience = 'publishable'
              AND p.primary_role NOT IN ('judge', 'non_article_iii_judge')
            ORDER BY p.person_id LIMIT 1
            """
        ).fetchone()
        agency_rows = db.execute(
            """
            SELECT o.canonical_name, i.source_identifier
            FROM orgs o JOIN ids i ON i.org_id = o.org_id AND i.source_system = 'federal_agencies'
            WHERE o.status = 'active' AND o.audience = 'publishable'
            ORDER BY i.source_identifier
            """
        ).fetchall()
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

    slug_to_curated_name = {
        slug: ag_name.title()
        for ag_name, (sys_n, slug) in CURATED_PLUM_AGENCIES.items()
        if sys_n == "federal_agencies"
    }
    matched_agency = next(
        ((slug_to_curated_name[r[1]], r[1]) for r in agency_rows if r[1] in slug_to_curated_name),
        None,
    )
    assert matched_agency is not None
    plum_agency_name, plum_agency_slug = matched_agency

    # Pre-issue Tier-1 ledger anchors required across 3A, 3C, 3D
    cms_enrollee_pac = "0042198374"
    sec_crd_adviser = "104518"
    sec_crd_parent = "107105"
    os_pid = "ocd-person/00018a08-3a14-4d62-9214-2d845f5080f1"
    os_pid_cross = "ocd-person/22223333-4444-4555-8666-777788889999"
    os_oid_leg = "ocd-organization/f47ac10b-58cc-4372-a567-0e02b2c3d479"
    os_oid_house = "ocd-organization/11112222-3333-4444-8555-666677778888"
    os_oid_comm = "ocd-organization/01234567-89ab-4cde-8f01-23456789abcd"
    plum_pas_anchor = _plum_person_anchor(
        2024, "elena cabinet", ("federal_agencies", plum_agency_slug)
    )

    work_ledger = copy_ledger(tmp_path / "work-ledger", path=ledger_tail)
    issue(
        [
            ("organization", "cms_pac_id", cms_enrollee_pac),
            ("organization", "sec_crd", sec_crd_adviser),
            ("organization", "sec_crd", sec_crd_parent),
            ("person", "ocd_person", os_pid),
            ("organization", "ocd_organization", os_oid_leg),
            ("organization", "ocd_organization", os_oid_house),
            ("organization", "ocd_organization", os_oid_comm),
            ("person", "opm_plum_appointee", plum_pas_anchor),
        ],
        path=work_ledger,
    )
    loaded_ledger = load_ledger(work_ledger)

    pins_dir = tmp_path / "pins"

    # --- Stream 3A: CmsOwnersConnector ---
    cms_enr_pin = _make_parquet_pin(
        pins_dir / "3a",
        "cms_provider_enrollments.parquet",
        pa.Table.from_pylist([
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
        ]),
        system="cms_provider_enrollments",
    )
    cms_owners_schema = pa.schema([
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
    ])
    cms_own_pin = _make_parquet_pin(
        pins_dir / "3a",
        "cms_provider_owners.parquet",
        pa.Table.from_pylist(
            [
                {
                    "ownership_record_id": "sha256:" + "1" * 64,
                    "enrollment_id": "O20101105001079",
                    "provider_type": "hospital",
                    "enrollee_pac_id": cms_enrollee_pac,
                    "enrollee_org_name": "OAKWOOD HEALTHCARE INC",
                    "enrollee_ccn": "077229",
                    "enrollee_npi": "1295785285",
                    "owner_pac_id": "143493197",  # -> 0143493197 (Tier-2 ref_org)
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
                    # Individual owner -> MUST NOT mint or publish!
                    "ownership_record_id": "sha256:" + "9" * 64,
                    "enrollment_id": "O20101105001079",
                    "provider_type": "hospital",
                    "enrollee_pac_id": cms_enrollee_pac,
                    "enrollee_org_name": "OAKWOOD HEALTHCARE INC",
                    "enrollee_ccn": "077229",
                    "enrollee_npi": "1295785285",
                    "owner_pac_id": "9988776655",
                    "type_owner": "I",
                    "owner_org_name": None,
                    "owner_role_code": "34",
                    "owner_role_text": "5% OR GREATER DIRECT OWNERSHIP INTEREST",
                    "association_date": date(2025, 8, 1),
                    "percentage_ownership": Decimal("24.50"),
                    "is_private_equity": False,
                    "is_reit": False,
                    "is_holding_company": False,
                    "is_investment_firm": False,
                    "is_management_services_co": False,
                    "is_for_profit": False,
                    "is_nonprofit": False,
                    "is_chain_home_office": False,
                    "owner_city": None,
                    "owner_state": None,
                    "owner_zip5": None,
                    "privacy_segregation": "individual_owner_withheld",
                    "release_date": date(2026, 11, 1),
                    "source_locator_json": "{}",
                },
            ],
            schema=cms_owners_schema,
        ),
        system="cms_provider_owners",
    )

    # --- Stream 3B: GleifRrConnector + PudlEx21Connector ---
    lei_child = "5493001KJTIIGC8Y1R12"
    lei_direct = "7H6GLXDRUGQFU57RNE97"
    lei_ult = "KB1H1DSPRFMYMCUFXT09"
    gleif_lei2_pin = _make_parquet_pin(
        pins_dir / "3b",
        "gleif_lei_entities.parquet",
        pa.Table.from_pylist([
            {
                "lei": lei_child,
                "legal_name": "First Example National Bank",
                "legal_jurisdiction": "US",
                "hq_country": "US",
                "hq_region": "US-IL",
                "entity_category": "GENERAL",
                "entity_status": "ACTIVE",
                "registration_status": "ISSUED",
                "registration_authority_id": "RA000744",
                "registration_authority_entity_id": "3511",
                "gleif_ra_entity": "RA000744|US|3511",
                "last_update_date": "2026-11-01T00:00:00Z",
            },
            {
                "lei": lei_direct,
                "legal_name": "Rocky Mountain Holdco LLC",
                "legal_jurisdiction": "US-CO",
                "hq_country": "US",
                "hq_region": "US-CO",
                "entity_category": "GENERAL",
                "entity_status": "ACTIVE",
                "registration_status": "ISSUED",
                "registration_authority_id": "RA000599",
                "registration_authority_entity_id": "3511",
                "gleif_ra_entity": "RA000599|US-CO|3511",
                "last_update_date": "2026-11-01T00:00:00Z",
            },
            {
                "lei": lei_ult,
                "legal_name": "Apex Ultimate Parent Corp",
                "legal_jurisdiction": "US",
                "hq_country": "US",
                "hq_region": "US-NY",
                "entity_category": "GENERAL",
                "entity_status": "ACTIVE",
                "registration_status": "ISSUED",
                "registration_authority_id": "RA000665",
                "registration_authority_entity_id": "3511",
                "gleif_ra_entity": "RA000665|US|3511",
                "last_update_date": "2026-11-01T00:00:00Z",
            },
        ]),
        system="gleif_lei2",
    )
    gleif_rr_pin = _make_parquet_pin(
        pins_dir / "3b",
        "gleif_relationships.parquet",
        pa.Table.from_pylist([
            {
                "child_lei": lei_child,
                "child_node_type": "LEI",
                "parent_lei": lei_direct,
                "parent_node_type": "LEI",
                "relationship_type": "IS_DIRECTLY_CONSOLIDATED_BY",
                "relationship_status": "ACTIVE",
                "registration_status": "PUBLISHED",
                "validation_sources": "FULLY_CORROBORATED",
                "validation_documents": "ACCOUNTS_FILING",
                "validation_reference": "https://www.sec.gov/Archives/edgar/data/1/10k.htm",
                "relationship_period_start": "2020-01-01T00:00:00Z",
                "relationship_period_end": None,
                "accounting_period_start": "2025-01-01T00:00:00Z",
                "accounting_period_end": "2025-12-31T00:00:00Z",
                "document_filing_period_start": "2026-02-20T00:00:00Z",
                "document_filing_period_end": None,
                "last_update_date": "2026-11-01T00:00:00Z",
            },
            {
                "child_lei": lei_child,
                "child_node_type": "LEI",
                "parent_lei": lei_ult,
                "parent_node_type": "LEI",
                "relationship_type": "IS_ULTIMATELY_CONSOLIDATED_BY",
                "relationship_status": "ACTIVE",
                "registration_status": "PUBLISHED",
                "validation_sources": "FULLY_CORROBORATED",
                "validation_documents": "ACCOUNTS_FILING",
                "validation_reference": "https://www.sec.gov/Archives/edgar/data/1/10k.htm",
                "relationship_period_start": "2020-01-01T00:00:00Z",
                "relationship_period_end": None,
                "accounting_period_start": "2025-01-01T00:00:00Z",
                "accounting_period_end": "2025-12-31T00:00:00Z",
                "document_filing_period_start": "2026-02-20T00:00:00Z",
                "document_filing_period_end": None,
                "last_update_date": "2026-11-01T00:00:00Z",
            },
        ]),
        system="gleif_rr",
    )
    gleif_bic_pin = _make_parquet_pin(
        pins_dir / "3b",
        "gleif_crosswalk_bic.parquet",
        pa.Table.from_pylist([{"bic": "CHASUS33", "lei": lei_child}]),
        system="bic",
    )
    gleif_mic_pin = _make_parquet_pin(
        pins_dir / "3b",
        "gleif_crosswalk_mic.parquet",
        pa.Table.from_pylist([{"mic": "XNYS", "lei": lei_ult}]),
        system="mic",
    )
    pudl_pin = _make_parquet_pin(
        pins_dir / "3b",
        "pudl_ex21_subsidiaries.parquet",
        pa.Table.from_pylist([
            {
                "filename_sec10k": "0001000001-23-000010.txt",
                "report_date": date(2023, 12, 31),
                "parent_company_cik": sec_cik,
                "parent_company_name": sec_name,
                "subsidiary_company_name": "Wave3 Alpha Subsidiary LLC",
                "subsidiary_company_location": "Delaware",
                "fraction_owned": 1.0,
                "subsidiary_cik": None,
                "company_id_eia": None,
                "utility_id_eia": None,
                "plant_id_eia": None,
                "eia_utility_name": None,
                "ferc_id": None,
            },
            {
                "filename_sec10k": "0001000001-23-000010.txt",
                "report_date": date(2023, 12, 31),
                "parent_company_cik": sec_cik,
                "parent_company_name": sec_name,
                "subsidiary_company_name": "bermuda) ltd",  # HTML garbage -> filtered!
                "subsidiary_company_location": "Bermuda",
                "fraction_owned": None,
                "subsidiary_cik": None,
                "company_id_eia": None,
                "utility_id_eia": None,
                "plant_id_eia": None,
                "eia_utility_name": None,
                "ferc_id": None,
            },
        ]),
        system="sec",
    )

    # --- Stream 3C: SecCapitalConnector + ScheduleRConnector ---
    adv_firms_pin = _make_parquet_pin(
        pins_dir / "3c",
        "sec_adv_firms.parquet",
        pa.table({
            "crd_number": [sec_crd_adviser, sec_crd_parent],
            "adv_file_number": ["801-48408", "801-56972"],
            "adviser_type": ["RIA", "RIA"],
            "legal_name": ["Wave3 Alpha Advisers LLC", "Wave3 Parent Advisers Holdings Inc"],
            "dba_name": [None, "Wave3 Parent Advisers"],
            "cik": [None, None],
            "lei": [None, None],
            "state": ["NY", "NY"],
            "country": ["US", "US"],
        }),
        system="sec_adv_firms",
    )
    adv_sched_a_pin = _make_parquet_pin(
        pins_dir / "3c",
        "sec_adv_schedule_a.parquet",
        pa.table({
            "crd_number": [sec_crd_adviser, sec_crd_adviser],
            "owner_type_code": ["DE", "I"],
            "owner_org_name": ["Wave3 Parent Advisers Holdings Inc", None],
            "owner_crd_number": [sec_crd_parent, None],
            "owner_record_sha256": ["a" * 64, "b" * 64],
            "ownership_code_raw": ["E", "D"],
            "ownership_range": [">=75%", "50%-75%"],
            "ownership_min_pct": pa.array([Decimal("75.00"), Decimal("50.00")], type=pa.decimal128(5, 2)),
            "ownership_max_pct": pa.array([Decimal("100.00"), Decimal("75.00")], type=pa.decimal128(5, 2)),
            "control_person": [True, True],
            "is_natural_person": [False, True],
            "observed_at": ["2026-04-01T00:00:00Z", "2026-04-01T00:00:00Z"],
        }),
        system="sec_adv_schedule_a",
    )
    filer_ein = ein_org_row[3] if ein_org_row is not None else "410417775"
    filer_name = ein_org_row[1] if ein_org_row is not None else sam_name
    filer_state = (ein_org_row[2] if ein_org_row is not None else None) or "MN"
    filings_pin = _make_parquet_pin(
        pins_dir / "3c",
        "irs990_filings.parquet",
        pa.table({
            "filing_id": ["202400109349300065"],
            "ein": [filer_ein],
            "organization_name": [filer_name],
            "tax_year": ["2023"],
            "tax_period_begin": ["2023-01-01"],
            "tax_period_end": ["2023-12-31"],
            "submission_year": [2024],
        }),
        system="irs990_filings",
    )
    sched_r_pin = _make_parquet_pin(
        pins_dir / "3c",
        "irs990_schedule_r.parquet",
        pa.Table.from_pylist(
            [
                {
                    "filing_id": "202400109349300065",
                    "ein": filer_ein,
                    "part": "II",
                    "source_element": "IdRelatedTaxExemptOrgGrp",
                    "organization_name": "WAVE3 AFFILIATED CHARITY INC",
                    "related_ein_raw": None,
                    "related_ein_status": "absent",
                    "exempt_code_section_raw": "501C3",
                    "controlled_organization": False,
                    "entry_ordinal": 1,
                    "native_entry_json": json.dumps({"LegalDomicileStateCd": filer_state}),
                    "source_locator_json": json.dumps({
                        "archive": "2024_TEOS_XML_01A.zip",
                        "archive_sha256": "e" * 64,
                        "member": "202400109349300065_public.xml",
                    }),
                },
                {
                    "filing_id": "202400109349300065",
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
                        "archive": "2024_TEOS_XML_01A.zip",
                        "archive_sha256": "e" * 64,
                        "member": "202400109349300065_public.xml",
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
        ),
        system="irs990_schedule_r",
    )

    # --- Stream 3D: CisaGov + OpenStates + UsacErate + EpaTri + OpmPlum ---
    cisa_pin = _make_parquet_pin(
        pins_dir / "3d",
        "cisa_dotgov_domains.parquet",
        pa.Table.from_pylist([
            {
                "domain_name": "agency-wave3.gov",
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
        ]),
        system="dotgov_domain",
    )
    os_people_pin = _make_parquet_pin(
        pins_dir / "3d",
        "openstates_people.parquet",
        pa.Table.from_pylist([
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
        ]),
        system="ocd_person",
    )
    os_orgs_pin = _make_parquet_pin(
        pins_dir / "3d",
        "openstates_organizations.parquet",
        pa.Table.from_pylist([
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
        ]),
        system="ocd_organization",
    )
    os_roles_pin = _make_parquet_pin(
        pins_dir / "3d",
        "openstates_roles.parquet",
        pa.Table.from_pylist([
            {
                "role_record_id": "r-w3-1",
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
                "role_record_id": "r-w3-2",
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
        ]),
        system="openstates_roles",
    )
    usac_pin = _make_parquet_pin(
        pins_dir / "3d",
        "usac_erate_service_providers.parquet",
        pa.Table.from_pylist([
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
        ]),
        system="fcc_frn",
    )
    tri_pin = _make_parquet_pin(
        pins_dir / "3d",
        "epa_tri_facilities.parquet",
        pa.Table.from_pylist([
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
            },
        ]),
        system="epa_tri_facility",
    )
    tri_duns_pin = _make_parquet_pin(
        pins_dir / "3d",
        "sam_duns_crosswalk.parquet",
        pa.Table.from_pylist([
            {"source_system": "sam", "source_identifier": sam_uei, "duns": "001316561"},
        ]),
        system="sam",
    )
    plum_pin = _make_parquet_pin(
        pins_dir / "3d",
        "opm_plum_positions.parquet",
        pa.Table.from_pylist([
            {
                "position_record_id": "plum-w3-pas",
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
                "position_record_id": "plum-w3-sc",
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
        ]),
        system="opm_plum_appointee",
    )

    # Execute ALL 10 Wave 3 connectors in deterministic 3A -> 3B -> 3C -> 3D order!
    batch = (
        CmsOwnersConnector(),
        GleifRrConnector(),
        PudlEx21Connector(),
        SecCapitalConnector(),
        ScheduleRConnector(),
        CisaGovConnector(),
        OpenStatesConnector(),
        UsacErateConnector(),
        EpaTriConnector(),
        OpmPlumConnector(),
    )
    connector_pins = {
        "cms-owners": {
            "cms_provider_enrollments": cms_enr_pin,
            "cms_provider_owners": cms_own_pin,
        },
        "gleif_rr": {
            "gleif_lei2": gleif_lei2_pin,
            "gleif_rr": gleif_rr_pin,
            "gleif_bic": gleif_bic_pin,
            "gleif_mic": gleif_mic_pin,
        },
        "pudl_ex21": {"pudl_ex21": pudl_pin},
        "sec-capital-markets": {
            "sec_adv_firms": adv_firms_pin,
            "sec_adv_schedule_a": adv_sched_a_pin,
        },
        "irs990-schedule-r": {
            "schedule_r": sched_r_pin,
            "irs990_filings": filings_pin,
        },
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
    }
    engine_out_dir = tmp_path / "wave3-engine-out"
    build_out = run_connectors(
        base,
        batch,
        output_dir=engine_out_dir,
        ledger=loaded_ledger,
        options=EngineOptions(as_of=AS_OF, include_enclave_sources=False, allow_tier2_mint=True),
        connector_input_pins=connector_pins,
    )
    assert len(build_out.connector_summaries) == 10

    # Materialize L4 answers + execute ALL guards.py rules + check L1 holder index coverage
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

        # Verify all 4 streams contributed publishable edges & entities
        rel_types = {
            r[0]
            for r in db.execute(
                "SELECT DISTINCT relationship_type FROM entity_relationships WHERE audience = 'publishable'"
            ).fetchall()
        }
        assert {
            "cms_direct_owner_of",
            "gleif_direct_parent",
            "gleif_ultimate_parent",
            "pudl_ex21_subsidiary_of",
            "sec_adv_direct_owner_of",
            "state_legislator_in",
            "state_chamber_of",
            "epa_tri_parent_of",
            "appointed_to",
        } <= rel_types

        # Verify 0 uncovered Wave 3 l1_holder_index keys
        post_l1_paths = {
            f"source/{p.stem}": p for p in sorted((build_out.tables_dir / "source").glob("*.parquet"))
        }
        post_l1_idx = tmp_path / "post-wave3-l1-holder-index.parquet"
        _build_l1_holder_index(post_l1_paths, post_l1_idx)
        db.register("post_l1_holder", db.read_parquet(str(post_l1_idx)))
        w3_systems = (
            "cms_pac_id",
            "cms_ccn",
            "gleif_ra_entity",
            "bic",
            "mic",
            "pudl_ex21_sub",
            "sec_crd",
            "sec_adv_file",
            "dotgov_domain",
            "cisa_dotgov_org",
            "ocd_person",
            "ocd_organization",
            "fcc_frn",
            "epa_frs",
            "epa_tri_facility",
            "epa_tri_org",
            "opm_plum_appointee",
        )
        placeholders = ", ".join("?" for _ in w3_systems)
        missing_holders = db.execute(
            f"""
            SELECT COUNT(*)
            FROM entity_identifiers AS i
            LEFT JOIN post_l1_holder AS h
              ON h.source_system = i.source_system AND h.source_identifier = i.source_identifier
            WHERE i.source_system IN ({placeholders})
              AND h.source_identifier IS NULL
            """,
            list(w3_systems),
        ).fetchone()[0]
        assert missing_holders == 0

        # Materialize real L4 answer tables via datamap/answers/sql/*.sql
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
        ep_col_idx = pr_tbl.schema.get_field_index("episode_count")
        pr_tbl = pr_tbl.set_column(ep_col_idx, "episode_count", pr_tbl.column(ep_col_idx).cast(pa.int64()))
        db.register("projected_relationships", pr_tbl)
        pcw_tbl = db.execute(pcw_sql).to_arrow_table()
        ocw_tbl = db.execute(ocw_sql).to_arrow_table()

        # Run EVERY entity_resolution_guards() AND relationship_guards() check!
        for rule in guards.entity_resolution_guards():
            cnt = int(db.execute(_df_to_duckdb(rule["query"], "entity_resolution")).fetchone()[0])
            assert cnt == 0, f"Guard failed: {rule['name']} returned {cnt} violations"

        for rule in guards.relationship_guards():
            cnt = int(db.execute(_df_to_duckdb(rule["query"], "projected_relationships")).fetchone()[0])
            assert cnt == 0, f"Guard failed: {rule['name']} returned {cnt} violations"

    # End-to-end build_seed_release -> freeze_base_snapshot() -> load_base_snapshot() roundtrip
    post_w3_res = build_seed_release(
        tmp_path / "post-w3-cat",
        backend=_OfflineDdkBackend(),
        docspec=fake_docspec,
        project_path=project,
        base_snapshot=snap_dir,
        connectors=(
            CmsOwnersConnector(
                enrollments_pin=cms_enr_pin,
                owners_pin=cms_own_pin,
            ),
            SecCapitalConnector(
                input_pins={
                    "sec_adv_firms": adv_firms_pin,
                    "sec_adv_schedule_a": adv_sched_a_pin,
                }
            ),
        ),
        ledger_path=work_ledger,
    )
    post_w3_snap_dir = tmp_path / "post-w3-snapshot"
    post_w3_manifest = freeze_base_snapshot(
        catalog_dir=post_w3_res.catalog_dir,
        data_dir=post_w3_res.data_dir,
        output_dir=post_w3_snap_dir,
        ledger_path=work_ledger,
    )
    post_w3_base = load_base_snapshot(post_w3_snap_dir, expected_lock_sha256=post_w3_manifest.lock_sha256)
    with duckdb.connect() as snap_db:
        snap_db.register("ids", snap_db.read_parquet(str(post_w3_base.tables["linked/entity-identifiers"])))
        snap_db.register("holders", snap_db.read_parquet(str(post_w3_base.l1_holder_index)))
        uncovered = snap_db.execute(
            """
            SELECT COUNT(*)
            FROM ids AS i
            LEFT JOIN holders AS h
              ON h.source_system = i.source_system AND h.source_identifier = i.source_identifier
            WHERE i.source_system IN ('cms_pac_id', 'cms_ccn', 'sec_crd', 'sec_adv_file')
              AND h.source_identifier IS NULL
            """
        ).fetchone()[0]
        assert uncovered == 0

    # Write materialized L4 answer tables into engine_out_dir/tables/answers/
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

    # Materialize prior entity-resolution.parquet for spine_brake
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

    churn_report = spine_brake.check_spine_churn(res.data_dir, engine_out_dir)
    assert churn_report["passed"] is True
    assert churn_report["unexplainedChurnCount"] == 0
    assert churn_report["totalChurnPct"] == 0.0
    assert churn_report["addedCount"] >= 8

    # Export publication.v2 (sharded + CSR graph_topology + derivedTables.ultimate_controllers!)
    release_id = "urn:spicyentities:release:seed-v70:wave3e2e0001"
    compiled_cat = tmp_path / "wave3-compiled-cat"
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

    export_dir = tmp_path / "wave3-public-export"
    pp.export_public_release(
        compiled_cat,
        export_dir,
        data_dir=engine_out_dir,
        base_url="https://data.spicygov.ai/spicyentities",
        published_at="2026-12-23T12:00:00Z",
        emit_v2=True,
        shard_max_bytes=4096,
        emit_graph_artifacts=True,
        emit_derived_tables=True,
    )
    verified = pp.verify_export_dir(export_dir)
    assert verified["audit"]["passed"] is True
    v2 = verified["manifestV2"]
    assert v2["schemaVersion"] == "spicyentities.publication.v2"

    # Verify derivedTables.ultimate_controllers exists, is valid, and is strictly isolated from projected_relationships & CSR!
    dt = v2["derivedTables"]
    assert dt["audience"] == "publishable"
    uc = dt["ultimate_controllers"]
    assert uc["assertionBasis"] == "derived"
    assert uc["methodVersion"] == ALPHA_ICON_METHOD_VERSION
    assert uc["rows"] > 0
    duc_path = export_dir / uc["path"]
    assert duc_path.is_file()
    duc_tbl = pq.read_table(duc_path)
    assert duc_tbl.schema.remove_metadata() == DERIVED_ULTIMATE_CONTROLLERS_SCHEMA
    assert all(r["assertion_basis"] == "derived" for r in duc_tbl.to_pylist())
    assert all(r["audience"] == "publishable" for r in duc_tbl.to_pylist())

    # Verify projected_relationships & graph_topology NEVER contain ultimate_controller or derived ownership rows
    pr_entry = verified["manifest"]["tables"]["projected_relationships"]
    pr_paths = (
        [export_dir / p["path"] for p in pr_entry["parts"]]
        if "parts" in pr_entry
        else [export_dir / pr_entry["path"]]
    )
    pub_pr_tbl = pa.concat_tables([pq.read_table(p) for p in pr_paths])
    assert "ultimate_controller" not in set(pub_pr_tbl["relationship_type"].to_pylist())
    topo_tbl = pq.read_table(export_dir / v2["graphArtifacts"]["topology"]["path"])
    assert topo_tbl.num_rows > 0

    # Verify ddk_sidecar validation: accepts valid derivedTables, accepts v2 WITHOUT derivedTables (backward-compat),
    # and rejects tampered assertionBasis != 'derived'!
    pub = ds.validate_publication_manifest(v2, public_dir=export_dir)
    v2_no_dt = {k: v for k, v in v2.items() if k != "derivedTables"}
    ds.validate_publication_manifest(v2_no_dt, public_dir=export_dir)
    v2_bad_dt = json.loads(json.dumps(v2))
    v2_bad_dt["derivedTables"]["ultimate_controllers"]["assertionBasis"] = "publisher_stated"
    with pytest.raises(ds.SidecarError, match="assertionBasis"):
        ds.validate_publication_manifest(v2_bad_dt, public_dir=export_dir)

    # P1-1 & P1-2 Blind-Review hardening regressions on isolated export copies!
    import shutil

    def _copy_export(tag: str) -> tuple[Path, dict]:
        dst = tmp_path / f"hardening-{tag}"
        shutil.copytree(export_dir, dst)
        v2_doc = json.loads((dst / "publication.v2.json").read_text(encoding="utf-8"))
        return dst, v2_doc

    def _rewrite_duc(dst: Path, v2_doc: dict, tbl: pa.Table) -> None:
        rel = v2_doc["derivedTables"]["ultimate_controllers"]["path"]
        p = dst / rel
        pq.write_table(tbl, p, compression="zstd")
        v2_doc["derivedTables"]["ultimate_controllers"]["sha256"] = _sha256_file(p)
        v2_doc["derivedTables"]["ultimate_controllers"]["bytes"] = p.stat().st_size
        v2_doc["derivedTables"]["ultimate_controllers"]["rows"] = tbl.num_rows
        (dst / "publication.v2.json").write_text(json.dumps(v2_doc, indent=2, sort_keys=True) + "\n", encoding="utf-8")

    # P1-1a: Leaked internal/absent supporting_relationship_keys rejected fail-closed!
    dst_leak, v2_leak = _copy_export("p1-1-leaked-rel-key")
    rows_leak = duc_tbl.to_pylist()
    rows_leak[0]["supporting_relationship_keys"] = ["internal:fake_key_not_in_projected"]
    _rewrite_duc(dst_leak, v2_leak, pa.Table.from_pylist(rows_leak, schema=DERIVED_ULTIMATE_CONTROLLERS_SCHEMA))
    with pytest.raises(pp.PrivacyAuditError, match="supporting_relationship_keys"):
        pp.verify_export_dir(dst_leak)

    # P1-1b: Self-controller row (ultimate_controller_entity_id == subject_entity_id) rejected!
    dst_self, v2_self = _copy_export("p1-1-self-controller")
    rows_self = duc_tbl.to_pylist()
    rows_self[0]["ultimate_controller_entity_id"] = rows_self[0]["subject_entity_id"]
    _rewrite_duc(dst_self, v2_self, pa.Table.from_pylist(rows_self, schema=DERIVED_ULTIMATE_CONTROLLERS_SCHEMA))
    with pytest.raises(pp.PrivacyAuditError, match="self-controller"):
        pp.verify_export_dir(dst_self)

    # P1-1c: Resolved controller with empty supporting_relationship_keys rejected!
    dst_empty_keys, v2_empty_keys = _copy_export("p1-1-empty-keys")
    rows_ek = duc_tbl.to_pylist()
    resolved_idx = next(i for i, r in enumerate(rows_ek) if r["ultimate_controller_entity_id"] is not None)
    rows_ek[resolved_idx]["supporting_relationship_keys"] = []
    _rewrite_duc(dst_empty_keys, v2_empty_keys, pa.Table.from_pylist(rows_ek, schema=DERIVED_ULTIMATE_CONTROLLERS_SCHEMA))
    with pytest.raises(pp.PrivacyAuditError, match="empty supporting_relationship_keys"):
        pp.verify_export_dir(dst_empty_keys)

    # P1-1d: subject_entity_id inside its own conduit_entity_ids rejected!
    dst_self_cond, v2_self_cond = _copy_export("p1-1-self-conduit")
    rows_sc = duc_tbl.to_pylist()
    rows_sc[0]["conduit_entity_ids"] = [rows_sc[0]["subject_entity_id"]]
    _rewrite_duc(dst_self_cond, v2_self_cond, pa.Table.from_pylist(rows_sc, schema=DERIVED_ULTIMATE_CONTROLLERS_SCHEMA))
    with pytest.raises(pp.PrivacyAuditError, match="conduit_entity_ids contains subject_entity_id"):
        pp.verify_export_dir(dst_self_cond)

    # P1-2a: Boolean rows: True rejected (never accepted as int 1!)
    dst_bool, v2_bool = _copy_export("p1-2-bool-rows")
    v2_bool["derivedTables"]["ultimate_controllers"]["rows"] = True
    (dst_bool / "publication.v2.json").write_text(json.dumps(v2_bool), encoding="utf-8")
    with pytest.raises(ValueError, match="rows"):
        pp.verify_export_dir(dst_bool)
    with pytest.raises(ds.SidecarError, match="row count"):
        ds.validate_publication_manifest(v2_bool, public_dir=dst_bool)

    # P1-2b: Missing "bytes" key raises ValueError (never raw KeyError) & SidecarError!
    dst_nobytes, v2_nobytes = _copy_export("p1-2-missing-bytes")
    del v2_nobytes["derivedTables"]["ultimate_controllers"]["bytes"]
    (dst_nobytes / "publication.v2.json").write_text(json.dumps(v2_nobytes), encoding="utf-8")
    with pytest.raises(ValueError, match="bytes"):
        pp.verify_export_dir(dst_nobytes)
    with pytest.raises(ds.SidecarError, match="byte size"):
        ds.validate_publication_manifest(v2_nobytes, public_dir=dst_nobytes)

    # P1-2c: Empty derivedTables {"audience": "publishable"} AND explicit None entry rejected!
    dst_empty_dt, v2_empty_dt = _copy_export("p1-2-empty-dt")
    v2_empty_dt["derivedTables"] = {"audience": "publishable"}
    (dst_empty_dt / "publication.v2.json").write_text(json.dumps(v2_empty_dt), encoding="utf-8")
    with pytest.raises(ValueError, match="at least one derived table"):
        pp.verify_export_dir(dst_empty_dt)
    with pytest.raises(ds.SidecarError, match="at least one derived table"):
        ds.validate_publication_manifest(v2_empty_dt, public_dir=dst_empty_dt)

    v2_none_dt = json.loads(json.dumps(v2))
    v2_none_dt["derivedTables"]["ultimate_controllers"] = None
    (dst_empty_dt / "publication.v2.json").write_text(json.dumps(v2_none_dt), encoding="utf-8")
    with pytest.raises(ValueError, match="must be an object"):
        pp.verify_export_dir(dst_empty_dt)
    with pytest.raises(ds.SidecarError, match="must be a JSON object"):
        ds.validate_publication_manifest(v2_none_dt, public_dir=dst_empty_dt)

    # P1-2d: Wrong path prefix rejected!
    dst_wrong_pfx, v2_wrong_pfx = _copy_export("p1-2-wrong-prefix")
    v2_wrong_pfx["derivedTables"]["ultimate_controllers"]["path"] = "releases/other/derived_ultimate_controllers.parquet"
    v2_wrong_pfx["derivedTables"]["ultimate_controllers"]["url"] = (
        f"{v2_wrong_pfx['baseUrl']}/releases/other/derived_ultimate_controllers.parquet"
    )
    (dst_wrong_pfx / "publication.v2.json").write_text(json.dumps(v2_wrong_pfx), encoding="utf-8")
    with pytest.raises(ValueError, match="expected"):
        pp.verify_export_dir(dst_wrong_pfx)

    # P1-2e: Intra-release symlink rejected BEFORE resolve()!
    dst_sym, v2_sym = _copy_export("p1-2-symlink")
    sym_rel = v2_sym["derivedTables"]["ultimate_controllers"]["path"]
    sym_target = dst_sym / sym_rel
    real_copy = sym_target.with_name("real_derived_target.parquet")
    sym_target.rename(real_copy)
    sym_target.symlink_to(real_copy.name)
    with pytest.raises(ValueError, match="symlink"):
        pp.verify_export_dir(dst_sym)
    with pytest.raises(ds.SidecarError, match="symlink"):
        ds.validate_publication_manifest(v2_sym, public_dir=dst_sym)

    # Build DDK sidecar + DuckDB iceberg_scan() parity check
    sidecar_dir = tmp_path / "wave3-sidecar"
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

    con = duckdb.connect()
    try:
        try:
            con.execute("LOAD iceberg;")
        except duckdb.Error:
            pytest.skip("DuckDB iceberg extension unavailable offline")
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
        assert scanned == sum(p.rows for p in pr_tbl_pub.parts)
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
# 6. Zero Private Paths Across All Tracked Files Changed Since Pre-Wave-3 Base
# ---------------------------------------------------------------------------


def test_zero_private_paths_in_wave3_tracked_changes() -> None:
    """Enforces zero workstation/private paths in all tracked Wave 3 files since b029abc."""
    forbidden = (
        "/" + "Users/",
        "~" + "/",
        "." + "gemini",
        "anti" + "gravity",
        "/" + "private/",
    )
    proc = subprocess.run(
        ["git", "diff", "--name-only", "b029abc", "--"],
        cwd=REPO_ROOT,
        capture_output=True,
        text=True,
        check=False,
    )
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

    assert changed_paths, "Expected Wave 3 files to inspect"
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
