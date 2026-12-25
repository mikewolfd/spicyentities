"""Unit tests for Phase 3B Part A (ss-mmpu disjoint core):
1. derived/alpha_icon.py wired to canonical schema_contract.v1.json (including
   bank_holding_subsidiary_of & telecom_holding_subsidiary_of, exact SCC partition,
   and non-double-counting isolation of indirect/regulatory-parent/academic/subfund edges).
2. U.S. House of Representatives org_kind = 'legislative_body' in both base seed
   (_seed_data._agency_specs) and incremental connector_engine runs over frozen
   base snapshots, while keeping legislative-branch support agencies as federal_agency.
3. LDA lobbies_for role_detail='in_house' self-loop contract preservation.
"""

from __future__ import annotations

from array import array
from datetime import date
from pathlib import Path
from types import MappingProxyType
from typing import Any

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from spicyentities import (
    _seed_data as seed_data,
    build as build_mod,
    connector_engine,
    connector_spec,
    fixtures as fixtures_mod,
    guards,
    rulings,
    schema_contract as sc,
)
from spicyentities._seed_data import (
    LEGISLATIVE_BODY_AGENCY_SLUGS,
    _agency_specs,
)
from spicyentities.agencies import load_agency_view, seed_agencies
from spicyentities.base_snapshot import freeze_base_snapshot, load_base_snapshot
from spicyentities.build import build_seed_release, write_catalog_declarations
from spicyentities.connector_engine import EngineOptions, compute_phase_key, run_connectors
from spicyentities.connectors.congress_anchors import (
    CATCHALL_REVIEW_RULING,
    CONGRESS_ANCHOR_ID,
    HOUSE_ANCHOR_ID,
    HOUSE_FEDERAL_AGENCY_SLUG,
    SENATE_ANCHOR_ID,
    CongressAnchorsConnector,
)
from spicyentities.derived import alpha_icon
from spicyentities.derived.alpha_icon import (
    ALPHA_ICON_EXCLUDED_SCC_PREDICATES,
    CONTROLLING_UNWEIGHTED_PREDICATES,
    DIRECT_PREDICATES,
    PREDICATE_ORIENTATION,
    TRANSITIVE_ULTIMATE_PREDICATES,
    UNWEIGHTED_DIRECT_PREDICATES,
    WEIGHTED_DIRECT_PREDICATES,
    _iterative_tarjan_sccs_int,
    compute_alpha_icon,
    extract_ownership_weight,
)
from spicyentities.fixtures import write_fixture_ledger
from spicyentities.ledger import issue, load_ledger
from spicyentities.paths import DATAMAP_ROOT
from tests.test_connector_congress_anchors import (
    _full_8_mention_rows,
    _OfflineDdkBackend,
    _write_mentions_pin,
)

AS_OF = date(2026, 12, 24)


def _edge(
    idx: int,
    rel_type: str,
    subj: str,
    obj: str,
    *,
    role_detail: str | None = None,
    is_current: bool = True,
    conflict: bool = False,
    cycle_quarantined: bool = False,
    audience: str = "publishable",
    assertion_basis: str = "publisher_stated",
) -> dict[str, Any]:
    return {
        "relationship_key": f"org:{subj}|{rel_type}|org:{obj}#m{idx}",
        "relationship_type": rel_type,
        "subject_entity_id": subj,
        "object_entity_id": obj,
        "role_detail": role_detail,
        "is_current": is_current,
        "conflict": conflict,
        "cycle_quarantined": cycle_quarantined,
        "as_of": AS_OF,
        "audience": audience,
        "assertion_basis": assertion_basis,
    }


def _by_subject(tbl: pa.Table) -> dict[str, dict[str, Any]]:
    return {row["subject_entity_id"]: row for row in tbl.to_pylist()}


# ---------------------------------------------------------------------------
# 1. alpha_icon <-> schema_contract.v1.json wiring & bank/telecom holdings
# ---------------------------------------------------------------------------


def test_alpha_icon_predicates_derived_from_schema_contract_and_immutable() -> None:
    contract_scc = sc.scc_ownership_predicates()
    contract_orient = sc.ownership_predicate_orientation()

    # Exact pairwise-disjoint 4-set partition of all 15 schema_contract SCC ownership predicates.
    assert WEIGHTED_DIRECT_PREDICATES.isdisjoint(UNWEIGHTED_DIRECT_PREDICATES)
    assert DIRECT_PREDICATES == (WEIGHTED_DIRECT_PREDICATES | UNWEIGHTED_DIRECT_PREDICATES)
    assert CONTROLLING_UNWEIGHTED_PREDICATES == (
        UNWEIGHTED_DIRECT_PREDICATES | TRANSITIVE_ULTIMATE_PREDICATES
    )
    assert DIRECT_PREDICATES.isdisjoint(TRANSITIVE_ULTIMATE_PREDICATES)
    assert DIRECT_PREDICATES.isdisjoint(ALPHA_ICON_EXCLUDED_SCC_PREDICATES)
    assert TRANSITIVE_ULTIMATE_PREDICATES.isdisjoint(ALPHA_ICON_EXCLUDED_SCC_PREDICATES)
    assert (
        WEIGHTED_DIRECT_PREDICATES
        | UNWEIGHTED_DIRECT_PREDICATES
        | TRANSITIVE_ULTIMATE_PREDICATES
        | ALPHA_ICON_EXCLUDED_SCC_PREDICATES
    ) == contract_scc
    assert len(contract_scc) == 15

    # Weighted vs controlling-unweighted partitions the admitted alpha-ICON predicate set.
    admitted = DIRECT_PREDICATES | TRANSITIVE_ULTIMATE_PREDICATES
    assert WEIGHTED_DIRECT_PREDICATES.isdisjoint(CONTROLLING_UNWEIGHTED_PREDICATES)
    assert WEIGHTED_DIRECT_PREDICATES | CONTROLLING_UNWEIGHTED_PREDICATES == admitted
    assert set(PREDICATE_ORIENTATION.keys()) == admitted

    # Exact expected direct and controlling-unweighted members including v73 bank/telecom holdings.
    assert DIRECT_PREDICATES == frozenset(
        {
            "bank_holding_subsidiary_of",
            "cms_direct_owner_of",
            "controlled_by_exempt_org",
            "gleif_direct_parent",
            "pudl_ex21_subsidiary_of",
            "sec_adv_direct_owner_of",
            "telecom_holding_subsidiary_of",
        }
    )
    assert CONTROLLING_UNWEIGHTED_PREDICATES == frozenset(
        {
            "bank_holding_subsidiary_of",
            "controlled_by_exempt_org",
            "gleif_direct_parent",
            "gleif_ultimate_parent",
            "telecom_holding_subsidiary_of",
            "ultimate_parent",
        }
    )

    # PREDICATE_ORIENTATION is deeply immutable and matches schema_contract 1:1.
    assert isinstance(PREDICATE_ORIENTATION, MappingProxyType)
    with pytest.raises(TypeError):
        PREDICATE_ORIENTATION["ultimate_parent"] = "owner_to_child"  # type: ignore[index]

    for pred, ai_orient in PREDICATE_ORIENTATION.items():
        expected = "parent_to_child" if ai_orient == "owner_to_child" else ai_orient
        assert contract_orient[pred] == expected

    # Retired holding names, succession predicates, managerial control, and excluded SCC predicates stay out.
    for excluded in (
        "bank_holding_parent_of",
        "telecom_holding_parent_of",
        "cms_indirect_owner_of",
        "sec_adv_indirect_owner_of",
        "cms_ma_parent_of",
        "epa_tri_parent_of",
        "ror_parent_of",
        "gleif_subfund_of",
        "cms_chow_successor_of",
        "ror_successor_of",
        "state_charter_merged_into",
        "cms_managing_control_of",
    ):
        assert excluded not in PREDICATE_ORIENTATION
        assert extract_ownership_weight(excluded, None) is None


def test_alpha_icon_bank_and_telecom_holding_chains_and_cycles() -> None:
    """v73 bank_holding_subsidiary_of and telecom_holding_subsidiary_of propagate across
    mixed chains, resolve cross-holding cycles, and ignore retired *_parent_of aliases."""
    rows = [
        # 2-hop bank chain: regional bank -> intermediate BHC -> top-tier BHC
        _edge(1, "bank_holding_subsidiary_of", "org:bank_sub", "org:bhc_mid"),
        _edge(2, "bank_holding_subsidiary_of", "org:bhc_mid", "org:bhc_top"),
        # Mixed telecom + GLEIF chain: local carrier -> telecom holdco -> global parent
        _edge(3, "telecom_holding_subsidiary_of", "org:telco_op", "org:telco_holdco"),
        _edge(4, "gleif_direct_parent", "org:telco_holdco", "org:global_parent"),
        # Bank cross-holding 2-cycle with external majority controller -> solved via Neumann series!
        _edge(5, "bank_holding_subsidiary_of", "org:bhc_cyc_a", "org:bhc_cyc_b"),
        _edge(6, "bank_holding_subsidiary_of", "org:bhc_cyc_b", "org:bhc_cyc_a"),
        _edge(7, "gleif_direct_parent", "org:bhc_cyc_a", "org:bhc_ext_parent"),
        _edge(8, "gleif_direct_parent", "org:bhc_cyc_b", "org:bhc_ext_parent"),
        # Retired aliases MUST be completely ignored.
        _edge(9, "bank_holding_parent_of", "org:retired_bank", "org:retired_bhc"),
        _edge(10, "telecom_holding_parent_of", "org:retired_telco", "org:retired_thc"),
    ]
    tbl, stats = compute_alpha_icon(pa.Table.from_pylist(rows), as_of=AS_OF)
    assert tbl is not None
    by_s = _by_subject(tbl)

    # Bank chain
    assert by_s["org:bank_sub"]["ultimate_controller_entity_id"] == "org:bhc_top"
    assert by_s["org:bank_sub"]["hop_count"] == 2
    assert by_s["org:bank_sub"]["conduit_entity_ids"] == ["org:bhc_mid"]
    assert by_s["org:bank_sub"]["control_status"] == "sole_majority"
    assert by_s["org:bank_sub"]["weights_normalized"] is False

    # Telecom + GLEIF mixed chain
    assert by_s["org:telco_op"]["ultimate_controller_entity_id"] == "org:global_parent"
    assert by_s["org:telco_op"]["hop_count"] == 2
    assert by_s["org:telco_op"]["conduit_entity_ids"] == ["org:telco_holdco"]
    assert by_s["org:telco_op"]["control_status"] == "sole_majority"

    # Cross-holding bank SCC solved cleanly by Neumann series
    for node in ("org:bhc_cyc_a", "org:bhc_cyc_b"):
        assert by_s[node]["ultimate_controller_entity_id"] == "org:bhc_ext_parent"
        assert by_s[node]["integrated_ownership_share"] == pytest.approx(1.0, abs=1e-5)
        assert by_s[node]["control_status"] == "cycle_solved_majority"
        assert by_s[node]["crossed_cycle_scc"] is True
        assert node not in by_s[node]["conduit_entity_ids"]
    assert stats["cyclic_sccs"] == 1

    # Retired aliases emitted zero rows
    assert "org:retired_bank" not in by_s
    assert "org:retired_telco" not in by_s


def test_alpha_icon_excludes_indirect_ma_tri_ror_subfund_to_prevent_double_counting() -> None:
    """Indirect CMS/SEC ADV and top-level CMS MA / EPA TRI / ROR / GLEIF subfund edges
    must NOT enter alpha-ICON's direct matrix W_dir (preventing row_sum > 1.0 dilution)."""
    rows = [
        # Real-world seed-v72 pattern (CarePartners): direct 99% holding shell + indirect/MA ultimate parent
        _edge(
            1,
            "cms_direct_owner_of",
            "org:holdco_shell",
            "org:hospital",
            role_detail='{"percentage_ownership": 99.0}',
        ),
        _edge(2, "gleif_direct_parent", "org:holdco_shell", "org:hca_parent"),
        # Overlapping indirect & MA parent assertions that would double-count if admitted into W_dir:
        _edge(
            3,
            "cms_indirect_owner_of",
            "org:hca_parent",
            "org:hospital",
            role_detail='{"percentage_ownership": 100.0}',
        ),
        _edge(4, "cms_ma_parent_of", "org:hospital", "org:hca_parent"),
        # Excluded standalone non-direct/non-equity SCC predicates:
        _edge(5, "ror_parent_of", "org:dept", "org:univ"),
        _edge(6, "gleif_subfund_of", "org:subfund", "org:umbrella"),
        _edge(7, "epa_tri_parent_of", "org:plant", "org:corp"),
        _edge(
            8,
            "sec_adv_indirect_owner_of",
            "org:adv_top",
            "org:adv_firm",
            role_detail='{"code": "E"}',
        ),
    ]
    tbl, _ = compute_alpha_icon(pa.Table.from_pylist(rows), as_of=AS_OF)
    assert tbl is not None
    by_s = _by_subject(tbl)

    # Hospital gets exact 0.99 integrated share via holdco_shell WITHOUT weights_normalized dilution!
    hosp = by_s["org:hospital"]
    assert hosp["ultimate_controller_entity_id"] == "org:hca_parent"
    assert hosp["integrated_ownership_share"] == pytest.approx(0.99, abs=1e-6)
    assert hosp["weights_normalized"] is False
    assert hosp["hop_count"] == 2
    assert hosp["conduit_entity_ids"] == ["org:holdco_shell"]

    for excluded_subj in ("org:dept", "org:subfund", "org:plant", "org:adv_firm"):
        assert excluded_subj not in by_s


def test_tarjan_scc_over_full_schema_contract_catches_direct_and_indirect_cycles() -> None:
    """Verify Tarjan SCC over schema_contract.scc_ownership_predicates() catches both
    direct and indirect cross-holding SCCs while never flagging succession/managerial edges."""
    orient = sc.ownership_predicate_orientation()
    scc_preds = sc.scc_ownership_predicates()

    edges = [
        # Direct 2-cycle (cms_direct_owner_of, parent_to_child)
        ("cms_direct_owner_of", "a", "b"),
        ("cms_direct_owner_of", "b", "a"),
        # Mixed direct + indirect 2-cycle (sec_adv_direct_owner_of + sec_adv_indirect_owner_of)
        ("sec_adv_direct_owner_of", "c", "d"),
        ("sec_adv_indirect_owner_of", "d", "c"),
        # New v73 bank_holding_subsidiary_of + telecom_holding_subsidiary_of 2-cycle
        ("bank_holding_subsidiary_of", "e", "f"),
        ("telecom_holding_subsidiary_of", "f", "e"),
        # Non-SCC succession/managerial reciprocal edges MUST NOT enter SCC graph
        ("cms_managing_control_of", "g", "h"),
        ("cms_managing_control_of", "h", "g"),
        ("cms_chow_successor_of", "i", "j"),
        ("cms_chow_successor_of", "j", "i"),
    ]
    node_idx: dict[str, int] = {}
    adj: list[list[int]] = []
    for pred, subj, obj in edges:
        if pred not in scc_preds:
            continue
        child, parent = (subj, obj) if orient[pred] == "child_to_parent" else (obj, subj)
        u = node_idx.setdefault(child, len(adj))
        if u == len(adj):
            adj.append([])
        v = node_idx.setdefault(parent, len(adj))
        if v == len(adj):
            adj.append([])
        adj[u].append(v)

    offsets = array("i", [0]) * (len(adj) + 1)
    for u, nbrs in enumerate(adj):
        offsets[u + 1] = offsets[u] + len(nbrs)
    targets = array("i", [v for nbrs in adj for v in nbrs])
    idx_to_name = {idx: name for name, idx in node_idx.items()}
    cyclic_sets = [
        frozenset(idx_to_name[u] for u in comp)
        for comp in _iterative_tarjan_sccs_int(len(adj), offsets, targets)
        if len(comp) >= 2
    ]
    assert set(cyclic_sets) == {
        frozenset({"a", "b"}),
        frozenset({"c", "d"}),
        frozenset({"e", "f"}),
    }


def test_alpha_icon_fail_closed_on_contract_drift(monkeypatch: pytest.MonkeyPatch) -> None:
    """_build_alpha_icon_predicate_tables fails closed on missing SCC predicates, unclassified new
    SCC predicates, overlapping partition sets, and missing schema_contract orientations."""
    # 1. Missing SCC predicate -> RuntimeError
    with monkeypatch.context() as mp:
        mp.setattr(
            alpha_icon,
            "_contract_scc_predicates",
            lambda: sc.scc_ownership_predicates() - {"ultimate_parent"},
        )
        with pytest.raises(RuntimeError, match="missing from schema_contract SCC set"):
            alpha_icon._build_alpha_icon_predicate_tables()

    # 2. Unclassified 16th SCC predicate added in schema_contract -> MUST fail closed (never auto-admit!)
    with monkeypatch.context() as mp:
        mp.setattr(
            alpha_icon,
            "_contract_scc_predicates",
            lambda: sc.scc_ownership_predicates() | {"new_unclassified_holding_of"},
        )
        with pytest.raises(RuntimeError, match="unclassified SCC predicate"):
            alpha_icon._build_alpha_icon_predicate_tables()

    # 3. Missing orientation for an admitted predicate -> explicit RuntimeError (not bare KeyError)
    with monkeypatch.context() as mp:
        mp.setattr(
            alpha_icon,
            "_contract_ownership_orientation",
            lambda: {
                k: v
                for k, v in sc.ownership_predicate_orientation().items()
                if k != "bank_holding_subsidiary_of"
            },
        )
        with pytest.raises(RuntimeError, match="missing orientation in schema_contract"):
            alpha_icon._build_alpha_icon_predicate_tables()

    # 4. Overlapping partition sets -> RuntimeError
    with monkeypatch.context() as mp:
        mp.setattr(
            alpha_icon,
            "UNWEIGHTED_DIRECT_PREDICATES",
            alpha_icon.UNWEIGHTED_DIRECT_PREDICATES | {"cms_direct_owner_of"},
        )
        with pytest.raises(RuntimeError, match="partition overlap"):
            alpha_icon._build_alpha_icon_predicate_tables()


# ---------------------------------------------------------------------------
# 2. U.S. House of Representatives org_kind ('federal_agency' -> 'legislative_body')
# ---------------------------------------------------------------------------


def test_seed_agency_specs_classifies_us_house_as_legislative_body_only() -> None:
    assert HOUSE_FEDERAL_AGENCY_SLUG in LEGISLATIVE_BODY_AGENCY_SLUGS
    assert LEGISLATIVE_BODY_AGENCY_SLUGS == frozenset({"u-s-house-of-representatives"})

    view = load_agency_view()
    agencies = seed_agencies(view)
    specs = _agency_specs(agencies)

    by_anchor = {spec["anchor"]: spec for spec in specs}
    house = by_anchor[("federal_agencies", "u-s-house-of-representatives")]
    assert house["row"]["canonical_name"] == "U.S. House of Representatives"
    assert house["row"]["org_kind"] == "legislative_body"
    assert house["row"]["status"] == "active"
    assert house["row"]["audience"] == "publishable"

    # Legislative-branch support agencies MUST remain federal_agency (GAO & Library of Congress
    # are required by guard:sam-federal-registrations to stay federal_agency).
    for support_slug in (
        "library-of-congress",
        "architect-of-the-capitol",
        "congressional-budget-office",
        "government-accountability-office",
        "government-publishing-office",
        "medicare-payment-advisory-commission",
    ):
        sup = by_anchor[("federal_agencies", support_slug)]
        assert sup["row"]["org_kind"] == "federal_agency", f"{support_slug} must remain federal_agency"

    leg_specs = [s for s in specs if s["row"]["org_kind"] == "legislative_body"]
    fed_specs = [s for s in specs if s["row"]["org_kind"] == "federal_agency"]
    assert len(leg_specs) == 1
    assert len(fed_specs) == len(specs) - 1 == 463


def test_datamap_declarations_unchanged_by_house_org_kind_fix(tmp_path: Path) -> None:
    """Changing _agency_spec runtime org_kind must not alter generated datamap/ declarations."""
    gen_dir = tmp_path / "datamap"
    write_catalog_declarations(gen_dir)

    for rel in (
        "project.ddk.json",
        "policy.ddk.json",
        "linked/linked.odcs.json",
        "answers/answers.odcs.json",
        "source/registries.odcs.json",
    ):
        assert (gen_dir / rel).read_bytes() == (DATAMAP_ROOT / rel).read_bytes(), (
            f"Unexpected declaration drift in datamap/{rel}"
        )


def test_connector_engine_upgrades_prefrozen_base_snapshot_house_to_legislative_body(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Even when running connectors over a pre-frozen base_snapshot (e.g., base_snapshot_v72)
    where U.S. House of Representatives was frozen as org_kind='federal_agency',
    connector_engine upgrades House to org_kind='legislative_body' symmetrically with
    United States Congress & United States Senate while preserving all other federal_agency rows."""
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
    monkeypatch.setattr(
        connector_engine,
        "once_per_entity_systems",
        lambda: (*guards.once_per_entity_systems(), "congressional_institution"),
    )

    # Build a lock-verified legacy base_snapshot that includes fr_id=502 (U.S. House of
    # Representatives) and fr_id=277 (Library of Congress) with House frozen under the old
    # org_kind='federal_agency' classification (simulating pre-fix base_snapshot_v72).
    extended_agency_ids = (*fixtures_mod.FIXTURE_AGENCY_IDS, 277, 502)
    project = write_catalog_declarations(tmp_path / "datamap")
    fake_docspec = tmp_path / "mock-docspec"
    fake_docspec.write_text("#!/bin/sh\nexit 0\n", encoding="utf-8")
    fake_docspec.chmod(0o700)

    try:
        with monkeypatch.context() as legacy_mp:
            legacy_mp.setattr(fixtures_mod, "FIXTURE_AGENCY_IDS", extended_agency_ids)
            legacy_mp.setattr(build_mod, "FIXTURE_AGENCY_IDS", extended_agency_ids)
            legacy_mp.setattr(seed_data, "LEGISLATIVE_BODY_AGENCY_SLUGS", frozenset())
            fixtures_mod._cached_default_agencies.cache_clear()
            fixtures_mod._cached_agency_records.cache_clear()
            fixtures_mod.build_fixture_ledger.cache_clear()

            ledger_tail = write_fixture_ledger(tmp_path / "ledger")
            res = build_seed_release(
                tmp_path / "catalog",
                backend=_OfflineDdkBackend(),
                docspec=fake_docspec,
                project_path=project,
                first_release=True,
                fixture_only=True,
            )
            snap_dir = tmp_path / "base-snapshot-legacy-house"
            manifest = freeze_base_snapshot(
                catalog_dir=res.catalog_dir,
                data_dir=res.data_dir,
                output_dir=snap_dir,
                ledger_path=ledger_tail,
            )
    finally:
        fixtures_mod._cached_default_agencies.cache_clear()
        fixtures_mod._cached_agency_records.cache_clear()
        fixtures_mod.build_fixture_ledger.cache_clear()

    base = load_base_snapshot(snap_dir, expected_lock_sha256=manifest.lock_sha256)
    base_ledger = load_ledger(ledger_tail)
    house_oid = base_ledger.id_for("organization", "federal_agencies", HOUSE_FEDERAL_AGENCY_SLUG)
    loc_oid = base_ledger.id_for("organization", "federal_agencies", "library-of-congress")

    # Confirm the legacy frozen base_snapshot really had House frozen as federal_agency!
    frozen_orgs = {
        r["org_id"]: r["org_kind"]
        for r in pq.read_table(base.tables["linked/organizations"]).to_pylist()
    }
    assert frozen_orgs[house_oid] == "federal_agency"
    assert frozen_orgs[loc_oid] == "federal_agency"

    # Pre-issue Tier-1 ledger IDs for us-congress and us-senate, then run CongressAnchorsConnector.
    congress_oid, senate_oid = issue(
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
        db.register("orgs", orgs)
        db.register("ids", ids)

        kinds = dict(
            db.execute(
                "SELECT org_id, org_kind FROM orgs WHERE org_id IN (?, ?, ?, ?)",
                [house_oid, loc_oid, congress_oid, senate_oid],
            ).fetchall()
        )
        assert kinds[house_oid] == "legislative_body"
        assert kinds[congress_oid] == "legislative_body"
        assert kinds[senate_oid] == "legislative_body"
        assert kinds[loc_oid] == "federal_agency"

        # House also receives its secondary congressional_institution:us-house-of-representatives ID
        # without duplicating the entity!
        assert (
            db.execute(
                "SELECT org_id FROM ids WHERE source_system = 'congressional_institution' "
                "AND source_identifier = ?",
                [HOUSE_ANCHOR_ID],
            ).fetchone()
            == (house_oid,)
        )
        assert (
            db.execute(
                "SELECT COUNT(*) FROM orgs WHERE org_kind = 'legislative_body'"
            ).fetchone()
            == (3,)
        )


def test_phase_key_and_phase_cache_invalidate_on_legislative_body_slugs_change_and_empty_guard(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Changing LEGISLATIVE_BODY_AGENCY_SLUGS alters compute_phase_key, invalidates a cached phase
    so pre-fix base_snapshot caches never serve stale federal_agency House rows, and an empty
    slug set executes cleanly without generating invalid DuckDB `IN ()` SQL."""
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
    monkeypatch.setattr(
        connector_engine,
        "once_per_entity_systems",
        lambda: (*guards.once_per_entity_systems(), "congressional_institution"),
    )

    extended_agency_ids = (*fixtures_mod.FIXTURE_AGENCY_IDS, 502)
    project = write_catalog_declarations(tmp_path / "datamap")
    fake_docspec = tmp_path / "mock-docspec"
    fake_docspec.write_text("#!/bin/sh\nexit 0\n", encoding="utf-8")
    fake_docspec.chmod(0o700)

    try:
        with monkeypatch.context() as legacy_mp:
            legacy_mp.setattr(fixtures_mod, "FIXTURE_AGENCY_IDS", extended_agency_ids)
            legacy_mp.setattr(build_mod, "FIXTURE_AGENCY_IDS", extended_agency_ids)
            legacy_mp.setattr(seed_data, "LEGISLATIVE_BODY_AGENCY_SLUGS", frozenset())
            fixtures_mod._cached_default_agencies.cache_clear()
            fixtures_mod._cached_agency_records.cache_clear()
            fixtures_mod.build_fixture_ledger.cache_clear()

            ledger_tail = write_fixture_ledger(tmp_path / "ledger")
            res = build_seed_release(
                tmp_path / "catalog",
                backend=_OfflineDdkBackend(),
                docspec=fake_docspec,
                project_path=project,
                first_release=True,
                fixture_only=True,
            )
            snap_dir = tmp_path / "base-snapshot-cache-test"
            manifest = freeze_base_snapshot(
                catalog_dir=res.catalog_dir,
                data_dir=res.data_dir,
                output_dir=snap_dir,
                ledger_path=ledger_tail,
            )
    finally:
        fixtures_mod._cached_default_agencies.cache_clear()
        fixtures_mod._cached_agency_records.cache_clear()
        fixtures_mod.build_fixture_ledger.cache_clear()

    base = load_base_snapshot(snap_dir, expected_lock_sha256=manifest.lock_sha256)
    base_ledger = load_ledger(ledger_tail)
    house_oid = base_ledger.id_for("organization", "federal_agencies", HOUSE_FEDERAL_AGENCY_SLUG)
    issue(
        [
            ("organization", "congressional_institution", CONGRESS_ANCHOR_ID),
            ("organization", "congressional_institution", SENATE_ANCHOR_ID),
        ],
        path=ledger_tail,
    )
    ledger = load_ledger(ledger_tail)
    pin = _write_mentions_pin(tmp_path / "pins", _full_8_mention_rows())
    connector = CongressAnchorsConnector(input_pins={"former_official_mentions": pin})
    cache_dir = tmp_path / "phase_cache"

    # 1. Verify compute_phase_key changes when LEGISLATIVE_BODY_AGENCY_SLUGS changes.
    with monkeypatch.context() as mp_empty:
        mp_empty.setattr(seed_data, "LEGISLATIVE_BODY_AGENCY_SLUGS", frozenset())
        key_empty, _, _ = compute_phase_key(
            phase_index=0,
            prior_key=base.manifest.lock_sha256,
            connectors=(connector,),
            global_pins={},
            per_connector_pins={},
            as_of=AS_OF,
            ledger_head_sha256=ledger.head_sha256,
            is_last_phase=True,
        )
        # Also run with empty slug set into phase_cache -> verifies WARNING 4 (no invalid IN () SQL!)
        # and populates a pre-fix cache entry where House is still 'federal_agency'.
        out_empty = run_connectors(
            base,
            (connector,),
            output_dir=tmp_path / "engine_out_empty",
            ledger=ledger,
            options=EngineOptions(
                as_of=AS_OF,
                include_enclave_sources=False,
                allow_tier2_mint=True,
                phase_cache_dir=cache_dir,
            ),
        )
        assert out_empty.phase_cache_events[0]["status"] == "miss"
        assert out_empty.phase_cache_events[0]["phaseKey"] == key_empty
        orgs_empty = {
            r["org_id"]: r["org_kind"]
            for r in pq.read_table(out_empty.tables_dir / "linked/organizations.parquet").to_pylist()
        }
        assert orgs_empty[house_oid] == "federal_agency"

    # 2. Restore default LEGISLATIVE_BODY_AGENCY_SLUGS -> phase_key MUST differ and invalidate cache!
    key_fixed, _, _ = compute_phase_key(
        phase_index=0,
        prior_key=base.manifest.lock_sha256,
        connectors=(connector,),
        global_pins={},
        per_connector_pins={},
        as_of=AS_OF,
        ledger_head_sha256=ledger.head_sha256,
        is_last_phase=True,
    )
    assert key_fixed != key_empty

    out_fixed = run_connectors(
        base,
        (connector,),
        output_dir=tmp_path / "engine_out_fixed",
        ledger=ledger,
        options=EngineOptions(
            as_of=AS_OF,
            include_enclave_sources=False,
            allow_tier2_mint=True,
            phase_cache_dir=cache_dir,
        ),
    )
    assert out_fixed.phase_cache_events[0]["status"] == "miss"
    assert out_fixed.phase_cache_events[0]["phaseKey"] == key_fixed
    orgs_fixed = {
        r["org_id"]: r["org_kind"]
        for r in pq.read_table(out_fixed.tables_dir / "linked/organizations.parquet").to_pylist()
    }
    assert orgs_fixed[house_oid] == "legislative_body"

    # 3. Repeating with identical LEGISLATIVE_BODY_AGENCY_SLUGS hits the warm phase cache!
    out_fixed_hit = run_connectors(
        base,
        (connector,),
        output_dir=tmp_path / "engine_out_fixed_hit",
        ledger=ledger,
        options=EngineOptions(
            as_of=AS_OF,
            include_enclave_sources=False,
            allow_tier2_mint=True,
            phase_cache_dir=cache_dir,
        ),
    )
    assert out_fixed_hit.phase_cache_events[0]["status"] == "hit"
    assert out_fixed_hit.phase_cache_events[0]["phaseKey"] == key_fixed


# ---------------------------------------------------------------------------
# 3. LDA lobbies_for role_detail='in_house' self-loop contract preservation
# ---------------------------------------------------------------------------


def test_guard_relationship_self_loop_preserves_lda_in_house_contract() -> None:
    """Verify guard:relationship-self-loop allows lobbies_for + role_detail='in_house' projected
    self-loops (matching the 4,883 live seed-v72 in-house disclosures) while rejecting any
    non-in_house lobbies_for self-loop or other-predicate self-loop."""
    rule = next(
        r
        for r in guards.relationship_guards()
        if r.get("name") == "guard:relationship-self-loop"
    )
    sql = str(rule["query"]).replace("${object}", "projected_relationships")

    con = duckdb.connect(":memory:")
    try:
        con.execute(
            """
            CREATE TABLE entity_relationships (
                subject_system VARCHAR,
                subject_identifier VARCHAR,
                object_system VARCHAR,
                object_identifier VARCHAR
            );
            CREATE TABLE projected_relationships (
                relationship_type VARCHAR,
                subject_entity_id VARCHAR,
                object_entity_id VARCHAR,
                role_detail VARCHAR
            );
            """
        )
        # 1. Valid LDA self-filer (distinct L3 lda_registrant/lda_client projecting to same L4 org_id)
        con.execute(
            "INSERT INTO entity_relationships VALUES ('lda_registrant', '401111476', 'lda_client', '76278')"
        )
        con.execute(
            "INSERT INTO projected_relationships VALUES ('lobbies_for', 'org:a1', 'org:a1', 'in_house')"
        )
        assert con.execute(sql).fetchone() == (0,)

        # 2. Non-in_house lobbies_for self-loop MUST be rejected (violations = 1)
        con.execute(
            "INSERT INTO projected_relationships VALUES ('lobbies_for', 'org:a2', 'org:a2', NULL)"
        )
        assert con.execute(sql).fetchone() == (1,)

        # 3. Any other predicate self-loop MUST be rejected (violations = 2)
        con.execute(
            "INSERT INTO projected_relationships VALUES ('gleif_direct_parent', 'org:a3', 'org:a3', 'in_house')"
        )
        assert con.execute(sql).fetchone() == (2,)
    finally:
        con.close()
