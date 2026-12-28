"""Comprehensive offline tests and CI drift gates for schema_contract.v1.json (ss-np0z)."""

from __future__ import annotations

from importlib import resources
import json
from pathlib import Path
import re
from typing import Any

import pytest
from refspec.spicyentities.definitions import definition_path

from spicyentities import (
    ddk_sidecar,
    dossier,
    entity_graph,
    guards,
    publish_public,
    schema_contract as sc,
)
from spicyentities.derived import alpha_icon


def _mutable_contract() -> dict[str, Any]:
    """Return a fresh deep-mutable copy of the packaged schema contract."""
    return json.loads(sc.SCHEMA_CONTRACT_PATH.read_text(encoding="utf-8"))


# ---------------------------------------------------------------------------
# 1. Packaging, immutability, determinism, and CLI check
# ---------------------------------------------------------------------------


def test_contract_packaged_immutable_and_canonically_formatted() -> None:
    pkg_resource = resources.files("spicyentities").joinpath("data", sc.SCHEMA_CONTRACT_FILENAME)
    assert pkg_resource.is_file()
    raw_bytes = pkg_resource.read_bytes()
    assert raw_bytes == sc.SCHEMA_CONTRACT_PATH.read_bytes()

    contract = sc.load_schema_contract()
    assert contract is sc.load_schema_contract()  # cached singleton
    assert contract["schemaVersion"] == "spicyentities.schema_contract.v1"

    # Deeply immutable views cannot be mutated in place.
    with pytest.raises(TypeError):
        contract["schemaVersion"] = "tampered"  # type: ignore[index]
    with pytest.raises(TypeError):
        contract["predicates"]["ultimate_parent"]["family"] = "lobbying_fara"  # type: ignore[index]
    assert isinstance(contract["hubClasses"], tuple)
    assert isinstance(contract["forbiddenInternalTables"], tuple)

    # Byte-for-byte canonical deterministic JSON formatting.
    assert raw_bytes.decode("utf-8") == sc.format_schema_contract_json(contract)
    assert sc.main(["--check"]) == 0


# ---------------------------------------------------------------------------
# 2. Families, 99 canonical predicates, renames, and legacy alias separation
# ---------------------------------------------------------------------------


def test_six_canonical_families_pairwise_disjoint_and_grants_payments_clean() -> None:
    contract = sc.load_schema_contract()
    families = sc.relationship_families(contract)
    assert families == (
        "lobbying_fara",
        "boards_leadership",
        "ownership_control",
        "grants_payments",
        "sanctions_exclusions",
        "revolving_door_hearings",
    )
    assert len(families) == 6

    by_fam = sc.family_predicates(contract)
    assert set(by_fam.keys()) == set(families)

    # Exact 5 moved predicates live in grants_payments with zero overlap in ownership_control.
    expected_grants = {
        "granted_to",
        "paid_vendor",
        "pharma_payment_to_hospital",
        "manufactures_covered_drug",
        "election_vendor_paid_by",
    }
    assert by_fam["grants_payments"] == expected_grants
    assert by_fam["ownership_control"].isdisjoint(expected_grants)

    # All 6 family predicate sets are pairwise disjoint and partition all 102 predicates.
    fam_list = list(by_fam.items())
    for i, (fam_a, set_a) in enumerate(fam_list):
        assert set_a, f"{fam_a} must be non-empty"
        for fam_b, set_b in fam_list[i + 1 :]:
            assert set_a.isdisjoint(set_b), f"Overlap between {fam_a} and {fam_b}: {set_a & set_b}"
    union_all = set().union(*by_fam.values())
    assert union_all == set(contract["predicates"].keys())
    assert len(union_all) == 102


def test_exact_102_canonical_predicates_and_user_approved_holding_renames() -> None:
    contract = sc.load_schema_contract()
    preds = contract["predicates"]
    assert len(preds) == 102

    v72_preds = {p for p, m in preds.items() if m["introducedIn"] == "v72"}
    v73_preds = {p for p, m in preds.items() if m["introducedIn"] == "v73"}
    assert len(v72_preds) == 87
    assert len(v73_preds) == 12
    assert {p for p, m in preds.items() if m["introducedIn"] == "v74"} == {
        "canada_lobbied_institution", "canada_lobbies_for", "canada_lobbyist_at",
    }
    assert set(preds.keys()) == set(guards.RELATIONSHIP_TYPES.keys())
    assert v73_preds == {
        "audited_by",
        "bank_holding_subsidiary_of",
        "broadcast_licensee_of",
        "enforcement_action_against",
        "faca_committee_member_of",
        "fed_reserve_director_of",
        "nuclear_licensee_of",
        "plan_service_provider_for",
        "telecom_holding_subsidiary_of",
        "union_persuader_for",
        "university_president_of",
        "utility_interlock_director_of",
    }

    # Retired parent_of holding names must NEVER exist as active predicates.
    assert "bank_holding_parent_of" not in preds
    assert "telecom_holding_parent_of" not in preds

    # Renamed subsidiary_of holding predicates carry child_to_parent, SCC=True, and deprecatedAliases.
    for renamed, old_alias in (
        ("bank_holding_subsidiary_of", "bank_holding_parent_of"),
        ("telecom_holding_subsidiary_of", "telecom_holding_parent_of"),
    ):
        meta = preds[renamed]
        assert meta["family"] == "ownership_control"
        assert meta["temporality"] == "standing"
        assert meta["ownershipOrientation"] == "child_to_parent"
        assert meta["includeInOwnershipScc"] is True
        assert meta["dossierBucket"] == "ownership"
        assert meta["deprecatedAliases"] == (old_alias,)

    assert dict(sc.deprecated_predicate_aliases(contract)) == {
        "bank_holding_parent_of": "bank_holding_subsidiary_of",
        "telecom_holding_parent_of": "telecom_holding_subsidiary_of",
    }

    # faca_committee_member_of is consistent across family and dossierBucket.
    faca = preds["faca_committee_member_of"]
    assert faca["family"] == "revolving_door_hearings"
    assert faca["dossierBucket"] == "revolving_door"

    # Legacy UI-only aliases remain cleanly separated from canonical predicates.
    legacy = sc.legacy_display_aliases(contract)
    assert set(legacy.keys()) == {
        "employed_by_government_unit",
        "represented_at_hearing",
        "testified_before",
        "witness_at",
    }
    assert set(legacy.keys()).isdisjoint(preds.keys())
    assert set(legacy.keys()).isdisjoint(sc.RETIRED_DISALLOWED_PREDICATES)
    assert all(fam == "revolving_door_hearings" for fam in legacy.values())


# ---------------------------------------------------------------------------
# 3. Orientation completeness, SCC set, and codebase / guards / alpha_icon parity
# ---------------------------------------------------------------------------


def test_ownership_orientation_completeness_and_scc_membership() -> None:
    contract = sc.load_schema_contract()
    orient = sc.ownership_predicate_orientation(contract)

    expected_child_to_parent = {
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
    expected_parent_to_child = {
        "cms_direct_owner_of",
        "cms_indirect_owner_of",
        "sec_adv_direct_owner_of",
        "sec_adv_indirect_owner_of",
    }
    expected_predecessor_to_successor = {
        "ror_successor_of",
        "state_charter_merged_into",
    }
    # Verified directly against connectors/cms_owners.py (buyer_pac -> seller_pac)
    # and tests/test_connector_cms_owners.py:818-819.
    expected_successor_to_predecessor = {
        "cms_chow_successor_of",
    }

    assert {p for p, o in orient.items() if o == "child_to_parent"} == expected_child_to_parent
    assert {p for p, o in orient.items() if o == "parent_to_child"} == expected_parent_to_child
    assert (
        {p for p, o in orient.items() if o == "predecessor_to_successor"}
        == expected_predecessor_to_successor
    )
    assert (
        {p for p, o in orient.items() if o == "successor_to_predecessor"}
        == expected_successor_to_predecessor
    )
    assert len(orient) == 18

    # cms_managing_control_of (landlords/operational managers/lenders in live seed-v72)
    # MUST stay out of ownershipOrientation and equity SCC quarantine.
    mgmt = contract["predicates"]["cms_managing_control_of"]
    assert mgmt["family"] == "boards_leadership"
    assert mgmt["temporality"] == "standing"
    assert mgmt["dossierBucket"] == "leadership"
    assert mgmt["ownershipOrientation"] is None
    assert mgmt["includeInOwnershipScc"] is False
    assert "cms_managing_control_of" not in orient

    # Phase 3B Tarjan SCC quarantine covers exact 15 equity parent-child ownership predicates
    # (11 child_to_parent + 4 parent_to_child) and strictly excludes managerial control & succession.
    scc = sc.scc_ownership_predicates(contract)
    assert scc == expected_child_to_parent | expected_parent_to_child
    assert len(scc) == 15
    assert "cms_managing_control_of" not in scc
    assert scc.isdisjoint(expected_predecessor_to_successor | expected_successor_to_predecessor)


def test_parity_with_guards_alpha_icon_entity_graph_and_forbidden_tables() -> None:
    contract = sc.load_schema_contract()

    # 100% parity with guards.RELATIONSHIP_TYPES and RefSpec-backed endpoint definitions.
    sc.verify_against_guards(contract)
    pred_to_fam = sc.predicate_to_family(contract)
    assert set(guards.RELATIONSHIP_TYPES.keys()).issubset(pred_to_fam.keys())
    referenced_systems = {
        sys_name
        for subj_systems, obj_systems in guards.RELATIONSHIP_TYPES.values()
        for sys_name in (*subj_systems, *obj_systems)
    }
    for sys_name in sorted(referenced_systems):
        if sys_name in guards.MENTION_SYSTEMS:
            continue
        assert sys_name in guards.SYSTEM_DEFINITIONS
        stem = guards.SYSTEM_DEFINITIONS[sys_name]
        if stem is not None:
            assert definition_path(stem).is_file(), f"Missing RefSpec definition for {sys_name}: {stem}"

    # 100% orientation parity with derived/alpha_icon.py (translating owner_to_child -> parent_to_child).
    orient = sc.ownership_predicate_orientation(contract)
    scc = sc.scc_ownership_predicates(contract)
    for pred, ai_orient in alpha_icon.PREDICATE_ORIENTATION.items():
        expected = "parent_to_child" if ai_orient == "owner_to_child" else ai_orient
        assert orient[pred] == expected, f"alpha_icon orientation drift on {pred}"
        assert pred in scc, f"alpha_icon predicate {pred} missing from SCC set"

    # 100% superset of current entity_graph.PARENT_PREDICATES.
    for pred in entity_graph.PARENT_PREDICATES:
        assert orient[pred] == "child_to_parent"
        assert pred in scc

    # Exact bitmask parity with entity_graph.FLAG_* constants.
    flags = sc.edge_flags(contract)
    assert flags["is_current"] == entity_graph.FLAG_IS_CURRENT == 1
    assert flags["assumed_open"] == entity_graph.FLAG_ASSUMED_OPEN == 2
    assert flags["source_conflict"] == entity_graph.FLAG_SOURCE_CONFLICT == 4
    assert flags["cycle_quarantined"] == entity_graph.FLAG_CYCLE_QUARANTINED == 8
    assert flags["conflict"] == entity_graph.FLAG_CONFLICT == 16
    assert flags["is_link"] == entity_graph.FLAG_IS_LINK == 32
    assert flags["is_strict_link"] == entity_graph.FLAG_IS_STRICT_LINK == 64
    assert flags["forbidden_reserved"] == 128
    assert flags["conflict_mask"] == 28
    assert flags["reserved_bit7_mask"] == 128
    assert flags["hard_never_traverse_mask"] == 156

    # Hub classes parity.
    assert sc.hub_classes(contract) == (
        "none",
        "daf_conduit",
        "gov_chamber",
        "registered_agent",
        "fund_custodian",
    )
    assert sc.conduit_hub_classes(contract) == (
        "daf_conduit",
        "gov_chamber",
        "registered_agent",
        "fund_custodian",
    )

    # Forbidden internal tables cover publish_public, ddk_sidecar, and dossier with zero public overlap.
    forb = sc.forbidden_internal_tables(contract)
    assert len(forb) == 26
    assert publish_public.FORBIDDEN_INTERNAL_TABLES.issubset(forb)
    assert ddk_sidecar.FORBIDDEN_SIDECAR_NAMES.issubset(forb)
    assert dossier._FORBIDDEN_INTERNAL_TABLES.issubset(forb)
    assert forb.isdisjoint(publish_public.PUBLIC_TABLE_MAP.keys())
    assert sc.forbidden_table_prefixes(contract) == publish_public.FORBIDDEN_TABLE_PREFIXES == ("quarantine",)

    # Temporality & dossier bucket helpers cover all 99 canonical predicates with valid values.
    temps = sc.predicate_temporality(contract)
    buckets = sc.predicate_dossier_bucket(contract)
    assert set(temps.keys()) == set(contract["predicates"].keys())
    assert set(buckets.keys()) == set(contract["predicates"].keys())
    assert set(temps.values()) == sc.VALID_TEMPORALITIES
    assert set(buckets.values()) == sc.VALID_DOSSIER_BUCKETS
    # Empirical seed-v72 / ss-eizz temporality locks:
    assert temps["appointed_to"] == "standing"
    assert temps["former_insider_role_of"] == "dated_event"


# ---------------------------------------------------------------------------
# 4. Deterministic TypeScript codegen preview
# ---------------------------------------------------------------------------


def test_render_typescript_constants_deterministic_and_clean() -> None:
    contract = sc.load_schema_contract()
    ts_a = sc.render_typescript_constants(contract)
    ts_b = sc.render_typescript_constants()
    assert ts_a == ts_b
    assert ts_a.startswith("// AUTO-GENERATED from spicyentities/data/schema_contract.v1.json")
    assert 'export const SCHEMA_CONTRACT_VERSION = "spicyentities.schema_contract.v1" as const;' in ts_a
    assert "export const CONFLICT_MASK = 28 as const;" in ts_a
    assert "export const RESERVED_BIT7_MASK = 128 as const;" in ts_a
    assert "export const HARD_NEVER_TRAVERSE_MASK = 156 as const;" in ts_a
    assert '"bank_holding_subsidiary_of"' in ts_a
    assert '"telecom_holding_subsidiary_of"' in ts_a
    assert '"grants_payments"' in ts_a

    # Retired parent_of holding names must NEVER leak into RELATIONSHIP_FAMILY_PREDICATES or OWNERSHIP_CHILD_TO_PARENT.
    fam_block = re.search(
        r"export const RELATIONSHIP_FAMILY_PREDICATES.*?= \{(.*?)\n\};", ts_a, re.S
    )
    assert fam_block is not None
    assert "bank_holding_parent_of" not in fam_block.group(1)
    assert "telecom_holding_parent_of" not in fam_block.group(1)
    assert "bank_holding_subsidiary_of" in fam_block.group(1)
    assert "telecom_holding_subsidiary_of" in fam_block.group(1)

    child_block = re.search(
        r"export const OWNERSHIP_CHILD_TO_PARENT.*?= new Set\(\[(.*?)\]\);", ts_a, re.S
    )
    assert child_block is not None
    assert "bank_holding_parent_of" not in child_block.group(1)
    assert "telecom_holding_parent_of" not in child_block.group(1)
    assert "bank_holding_subsidiary_of" in child_block.group(1)
    assert "telecom_holding_subsidiary_of" in child_block.group(1)

    # Deprecated alias map records exact rename mapping.
    assert 'bank_holding_parent_of: "bank_holding_subsidiary_of",' in ts_a
    assert 'telecom_holding_parent_of: "telecom_holding_subsidiary_of",' in ts_a


def test_cli_emit_ts_matches_render_typescript_constants(capsys: pytest.CaptureFixture[str]) -> None:
    assert sc.main(["--emit-ts"]) == 0
    captured = capsys.readouterr()
    assert captured.out == sc.render_typescript_constants()
    assert captured.err == ""


# ---------------------------------------------------------------------------
# 5. Fail-closed negative validation & drift-gate tests
# ---------------------------------------------------------------------------


def test_validate_rejects_bad_root_version_and_unknown_top_keys() -> None:
    with pytest.raises(sc.SchemaContractError, match="JSON object"):
        sc.validate_schema_contract(["not", "a", "dict"])

    doc = _mutable_contract()
    doc["schemaVersion"] = "spicyentities.schema_contract.v999"
    with pytest.raises(sc.SchemaContractError, match="schemaVersion"):
        sc.validate_schema_contract(doc)

    doc2 = _mutable_contract()
    doc2["unexpectedTopLevelKey"] = True
    with pytest.raises(sc.SchemaContractError, match="unknown top-level"):
        sc.validate_schema_contract(doc2)

    doc3 = _mutable_contract()
    del doc3["edgeFlags"]
    with pytest.raises(sc.SchemaContractError, match="missing required top-level"):
        sc.validate_schema_contract(doc3)


def test_validate_rejects_family_drift_and_grants_overlap() -> None:
    doc = _mutable_contract()
    del doc["relationshipFamilies"]["grants_payments"]
    with pytest.raises(sc.SchemaContractError, match="exact 6 canonical families"):
        sc.validate_schema_contract(doc)

    doc2 = _mutable_contract()
    doc2["predicates"]["granted_to"]["family"] = "ownership_control"
    with pytest.raises(sc.SchemaContractError, match="grants_payments"):
        sc.validate_schema_contract(doc2)

    doc3 = _mutable_contract()
    doc3["relationshipFamilies"]["lobbying_fara"]["id"] = "wrong_id"
    with pytest.raises(sc.SchemaContractError, match=r"\.id must equal"):
        sc.validate_schema_contract(doc3)

    # Family key order must match CANONICAL_RELATIONSHIP_FAMILIES.
    doc4 = _mutable_contract()
    fams = doc4["relationshipFamilies"]
    doc4["relationshipFamilies"] = {k: fams[k] for k in reversed(list(fams.keys()))}
    with pytest.raises(sc.SchemaContractError, match="canonical display order"):
        sc.validate_schema_contract(doc4)

    # Extra unknown key inside relationshipFamilies[fam] must be rejected.
    doc5 = _mutable_contract()
    doc5["relationshipFamilies"]["lobbying_fara"]["extraField"] = "nope"
    with pytest.raises(sc.SchemaContractError, match="unknown field"):
        sc.validate_schema_contract(doc5)


def test_validate_rejects_retired_holding_names_and_statutory_violations() -> None:
    for retired in ("bank_holding_parent_of", "telecom_holding_parent_of"):
        doc = _mutable_contract()
        doc["predicates"][retired] = {
            "family": "ownership_control",
            "temporality": "standing",
            "ownershipOrientation": "child_to_parent",
            "includeInOwnershipScc": True,
            "dossierBucket": "ownership",
            "introducedIn": "v73",
        }
        doc["predicates"] = dict(sorted(doc["predicates"].items()))
        with pytest.raises(sc.SchemaContractError, match="Retired holding predicate"):
            sc.validate_schema_contract(doc)

    doc_stat = _mutable_contract()
    doc_stat["predicates"]["campaign_contribution_to"] = {
        "family": "grants_payments",
        "temporality": "dated_event",
        "ownershipOrientation": None,
        "includeInOwnershipScc": False,
        "dossierBucket": "grants_payments",
        "introducedIn": "v73",
    }
    doc_stat["predicates"] = dict(sorted(doc_stat["predicates"].items()))
    with pytest.raises(sc.SchemaContractError, match="Statutorily forbidden"):
        sc.validate_schema_contract(doc_stat)

    # Statutory wall applies equally to deprecatedAliases and legacyDisplayAliases.
    doc_dep_stat = _mutable_contract()
    doc_dep_stat["predicates"]["ultimate_parent"]["deprecatedAliases"] = ["campaign_donor_of"]
    with pytest.raises(sc.SchemaContractError, match="Statutorily forbidden.*deprecatedAliases"):
        sc.validate_schema_contract(doc_dep_stat)

    doc_leg_stat = _mutable_contract()
    doc_leg_stat["legacyDisplayAliases"].append(
        {
            "name": "campaign_contribution_to",
            "family": "grants_payments",
            "dossierBucket": "grants_payments",
        }
    )
    with pytest.raises(sc.SchemaContractError, match="Statutorily forbidden.*legacyDisplayAliases"):
        sc.validate_schema_contract(doc_leg_stat)


def test_validate_rejects_bad_enums_unsorted_predicates_and_scc_orientation_violations() -> None:
    # Unsorted predicate keys.
    doc_unsorted = _mutable_contract()
    keys = list(doc_unsorted["predicates"].keys())
    doc_unsorted["predicates"] = {k: doc_unsorted["predicates"][k] for k in reversed(keys)}
    with pytest.raises(sc.SchemaContractError, match="sorted lexicographically"):
        sc.validate_schema_contract(doc_unsorted)

    # includeInOwnershipScc=True with null orientation.
    doc_null_scc = _mutable_contract()
    doc_null_scc["predicates"]["lobbies_for"]["includeInOwnershipScc"] = True
    with pytest.raises(sc.SchemaContractError, match="non-null ownershipOrientation"):
        sc.validate_schema_contract(doc_null_scc)

    # includeInOwnershipScc=True with succession orientation.
    doc_succ_scc = _mutable_contract()
    doc_succ_scc["predicates"]["ror_successor_of"]["includeInOwnershipScc"] = True
    with pytest.raises(sc.SchemaContractError, match="includeInOwnershipScc=true requires"):
        sc.validate_schema_contract(doc_succ_scc)

    # Non-bool int for includeInOwnershipScc.
    doc_int_scc = _mutable_contract()
    doc_int_scc["predicates"]["ultimate_parent"]["includeInOwnershipScc"] = 1
    with pytest.raises(sc.SchemaContractError, match="must be a boolean"):
        sc.validate_schema_contract(doc_int_scc)

    # Invalid temporality / orientation / dossierBucket / introducedIn.
    for field, bad_val in (
        ("temporality", "forever"),
        ("ownershipOrientation", "sideways"),
        ("dossierBucket", "mystery_bucket"),
        ("introducedIn", "v99"),
    ):
        doc_bad = _mutable_contract()
        doc_bad["predicates"]["ultimate_parent"][field] = bad_val
        with pytest.raises(sc.SchemaContractError, match=field):
            sc.validate_schema_contract(doc_bad)

    # Inconsistent faca_committee_member_of bucket.
    doc_faca = _mutable_contract()
    doc_faca["predicates"]["faca_committee_member_of"]["dossierBucket"] = "leadership"
    with pytest.raises(sc.SchemaContractError, match="faca_committee_member_of"):
        sc.validate_schema_contract(doc_faca)

    # Legacy display alias colliding with canonical predicate or retired alias.
    doc_leg = _mutable_contract()
    doc_leg["legacyDisplayAliases"].append(
        {
            "name": "lobbies_for",
            "family": "lobbying_fara",
            "dossierBucket": "lobbying",
        }
    )
    with pytest.raises(sc.SchemaContractError, match="collides with canonical"):
        sc.validate_schema_contract(doc_leg)

    doc_leg_retired = _mutable_contract()
    doc_leg_retired["legacyDisplayAliases"].append(
        {
            "name": "bank_holding_parent_of",
            "family": "ownership_control",
            "dossierBucket": "ownership",
        }
    )
    with pytest.raises(sc.SchemaContractError, match="collides with retired/deprecated"):
        sc.validate_schema_contract(doc_leg_retired)

    # Extra unknown key and blank/non-string note inside legacyDisplayAliases[idx].
    doc_leg_extra = _mutable_contract()
    doc_leg_extra["legacyDisplayAliases"][0]["extraField"] = 123
    with pytest.raises(sc.SchemaContractError, match="unknown field"):
        sc.validate_schema_contract(doc_leg_extra)

    doc_leg_blank_note = _mutable_contract()
    doc_leg_blank_note["legacyDisplayAliases"][0]["note"] = "   "
    with pytest.raises(sc.SchemaContractError, match=r"\.note must be a non-empty string"):
        sc.validate_schema_contract(doc_leg_blank_note)

    doc_leg_int_note = _mutable_contract()
    doc_leg_int_note["legacyDisplayAliases"][0]["note"] = 42
    with pytest.raises(sc.SchemaContractError, match=r"\.note must be a non-empty string"):
        sc.validate_schema_contract(doc_leg_int_note)

    # Missing or colliding deprecatedAliases.
    doc_no_alias = _mutable_contract()
    del doc_no_alias["predicates"]["bank_holding_subsidiary_of"]["deprecatedAliases"]
    with pytest.raises(sc.SchemaContractError, match="must record deprecated alias"):
        sc.validate_schema_contract(doc_no_alias)

    doc_dup_alias = _mutable_contract()
    doc_dup_alias["predicates"]["ultimate_parent"]["deprecatedAliases"] = ["bank_holding_parent_of"]
    with pytest.raises(sc.SchemaContractError, match="claimed by both"):
        sc.validate_schema_contract(doc_dup_alias)

    doc_live_alias = _mutable_contract()
    doc_live_alias["predicates"]["ultimate_parent"]["deprecatedAliases"] = ["ror_parent_of"]
    with pytest.raises(sc.SchemaContractError, match="also exists as an active canonical predicate"):
        sc.validate_schema_contract(doc_live_alias)


def test_validate_rejects_hub_class_and_bitmask_tampering() -> None:
    doc_hub = _mutable_contract()
    doc_hub["hubClasses"] = ["daf_conduit", "gov_chamber", "registered_agent", "fund_custodian"]
    with pytest.raises(sc.SchemaContractError, match="hubClasses"):
        sc.validate_schema_contract(doc_hub)

    doc_conduit = _mutable_contract()
    doc_conduit["conduitHubClasses"] = ["none", "daf_conduit"]
    with pytest.raises(sc.SchemaContractError, match="conduitHubClasses"):
        sc.validate_schema_contract(doc_conduit)

    doc_bool_code = _mutable_contract()
    doc_bool_code["hubClassCodes"]["daf_conduit"] = True
    with pytest.raises(sc.SchemaContractError, match="hubClassCodes"):
        sc.validate_schema_contract(doc_bool_code)

    doc_bad_code = _mutable_contract()
    doc_bad_code["hubClassCodes"]["fund_custodian"] = 99
    with pytest.raises(sc.SchemaContractError, match="hubClassCodes"):
        sc.validate_schema_contract(doc_bad_code)

    doc_bit = _mutable_contract()
    doc_bit["edgeFlags"]["bits"]["is_link"] = 16
    with pytest.raises(sc.SchemaContractError, match="is_link"):
        sc.validate_schema_contract(doc_bit)

    doc_bool_bit = _mutable_contract()
    doc_bool_bit["edgeFlags"]["bits"]["is_current"] = True
    with pytest.raises(sc.SchemaContractError, match="is_current"):
        sc.validate_schema_contract(doc_bool_bit)

    doc_mask = _mutable_contract()
    doc_mask["edgeFlags"]["hardNeverTraverseMask"] = 28
    with pytest.raises(sc.SchemaContractError, match="hardNeverTraverseMask"):
        sc.validate_schema_contract(doc_mask)

    doc_conflict_mask = _mutable_contract()
    doc_conflict_mask["edgeFlags"]["conflictMask"] = 24
    with pytest.raises(sc.SchemaContractError, match="conflictMask"):
        sc.validate_schema_contract(doc_conflict_mask)

    doc_bit7 = _mutable_contract()
    doc_bit7["edgeFlags"]["reservedBit7Mask"] = 64
    with pytest.raises(sc.SchemaContractError, match="reservedBit7Mask"):
        sc.validate_schema_contract(doc_bit7)

    doc_ef_extra = _mutable_contract()
    doc_ef_extra["edgeFlags"]["extraMask"] = 1
    with pytest.raises(sc.SchemaContractError, match="edgeFlags has unknown key"):
        sc.validate_schema_contract(doc_ef_extra)


def test_validate_rejects_forbidden_table_gaps_drift_and_public_overlap() -> None:
    # Missing required internal table.
    doc_gap = _mutable_contract()
    doc_gap["forbiddenInternalTables"].remove("entity_matches")
    with pytest.raises(sc.SchemaContractError, match="missing required internal table"):
        sc.validate_schema_contract(doc_gap)

    # Adding an underscore table without its hyphen counterpart.
    doc_pair = _mutable_contract()
    doc_pair["forbiddenInternalTables"] = sorted(
        [*doc_pair["forbiddenInternalTables"], "new_secret_stage"]
    )
    with pytest.raises(sc.SchemaContractError, match="hyphen counterpart"):
        sc.validate_schema_contract(doc_pair)

    # Overlapping a public publishable table.
    doc_pub = _mutable_contract()
    doc_pub["forbiddenInternalTables"] = sorted(
        [*doc_pub["forbiddenInternalTables"], "organizations"]
    )
    with pytest.raises(sc.SchemaContractError, match="overlaps public publishable"):
        sc.validate_schema_contract(doc_pub)

    # Unsorted forbiddenInternalTables.
    doc_unsorted = _mutable_contract()
    doc_unsorted["forbiddenInternalTables"] = list(reversed(doc_unsorted["forbiddenInternalTables"]))
    with pytest.raises(sc.SchemaContractError, match="sorted lexicographically"):
        sc.validate_schema_contract(doc_unsorted)

    # Missing quarantine prefix.
    doc_pref = _mutable_contract()
    doc_pref["forbiddenTablePrefixes"] = ["internal"]
    with pytest.raises(sc.SchemaContractError, match="quarantine"):
        sc.validate_schema_contract(doc_pref)


def test_verify_against_guards_fails_closed_when_guard_predicate_missing() -> None:
    doc = _mutable_contract()
    del doc["predicates"]["oira_meeting_with"]
    with pytest.raises(sc.SchemaContractError, match="oira_meeting_with"):
        sc.verify_against_guards(doc)


def test_parse_rejects_duplicate_json_keys_and_nan_infinity_constants() -> None:
    with pytest.raises(sc.SchemaContractError, match="Duplicate JSON object key"):
        sc.parse_schema_contract_json('{"a": 1, "a": 2}')

    with pytest.raises(sc.SchemaContractError, match="Duplicate JSON object key"):
        sc.parse_schema_contract_json('{"outer": {"x": 1, "x": 2}}')

    for bad_const in ("NaN", "Infinity", "-Infinity"):
        with pytest.raises(sc.SchemaContractError, match="Disallowed JSON constant"):
            sc.parse_schema_contract_json(f'{{"value": {bad_const}}}')


def test_symlink_refusal_and_package_containment_fail_closed(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    outside = tmp_path / "outside.json"
    outside.write_text(sc.SCHEMA_CONTRACT_PATH.read_text(encoding="utf-8"), encoding="utf-8")

    # 1. Symlinked schema_contract.v1.json file inside pkg_root/data is refused.
    pkg_a = tmp_path / "pkg_a"
    (pkg_a / "data").mkdir(parents=True)
    sym_file = pkg_a / "data" / sc.SCHEMA_CONTRACT_FILENAME
    sym_file.symlink_to(outside)
    with pytest.raises(sc.SchemaContractError, match="Refusing symlink schema contract file"):
        sc._read_contained_contract_bytes(sym_file, pkg_root=pkg_a)

    # 2. Symlinked data/ directory inside pkg_root is refused.
    real_data = tmp_path / "real_data"
    real_data.mkdir()
    (real_data / sc.SCHEMA_CONTRACT_FILENAME).write_text("{}", encoding="utf-8")
    pkg_b = tmp_path / "pkg_b"
    pkg_b.mkdir()
    (pkg_b / "data").symlink_to(real_data, target_is_directory=True)
    with pytest.raises(sc.SchemaContractError, match="Refusing symlink schema contract directory"):
        sc._read_contained_contract_bytes(
            pkg_b / "data" / sc.SCHEMA_CONTRACT_FILENAME, pkg_root=pkg_b
        )

    # 3. Path escaping pkg_root is refused.
    with pytest.raises(sc.SchemaContractError, match="escapes package root"):
        sc._read_contained_contract_bytes(outside, pkg_root=pkg_a)

    # 4. End-to-end _read_packaged_contract_bytes MUST NOT swallow SchemaContractError on symlinked resources.
    monkeypatch.setattr(sc.resources, "files", lambda _pkg: pkg_a)
    monkeypatch.setattr(sc, "__file__", str(pkg_a / "schema_contract.py"))
    with pytest.raises(sc.SchemaContractError, match="Refusing symlink schema contract file"):
        sc._read_packaged_contract_bytes()

    # 5. Fallback to SCHEMA_CONTRACT_PATH (when importlib.resources cannot locate package) still refuses symlinks.
    def _missing_pkg(_pkg: str) -> Any:
        raise ModuleNotFoundError("no module")

    monkeypatch.setattr(sc.resources, "files", _missing_pkg)
    monkeypatch.setattr(sc, "SCHEMA_CONTRACT_PATH", pkg_b / "data" / sc.SCHEMA_CONTRACT_FILENAME)
    monkeypatch.setattr(sc, "__file__", str(pkg_b / "schema_contract.py"))
    with pytest.raises(sc.SchemaContractError, match="Refusing symlink schema contract directory"):
        sc._read_packaged_contract_bytes()
