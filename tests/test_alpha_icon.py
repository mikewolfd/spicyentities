"""Unit, edge-case, isolation, and performance benchmark tests for derived alpha-ICON."""

from __future__ import annotations

import resource
import sys
import time
from datetime import date
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from spicyentities.derived.alpha_icon import (
    ALPHA_ICON_METHOD_VERSION,
    CONSTANT_ASSERTION_BASIS,
    DERIVED_ULTIMATE_CONTROLLERS_SCHEMA,
    AlphaIconConfig,
    _build_csr_from_edges,
    _solve_from_csr,
    compute_alpha_icon,
    extract_ownership_weight,
)

AS_OF = date(2026, 12, 23)


def _edge_row(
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
        "relationship_key": f"org:{subj}|{rel_type}|org:{obj}#e{idx}",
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


def _rows_by_subject(tbl: pa.Table) -> dict[str, dict[str, Any]]:
    return {row["subject_entity_id"]: row for row in tbl.to_pylist()}


def test_extract_ownership_weight_orientation_and_codes() -> None:
    assert extract_ownership_weight(
        "cms_direct_owner_of", '{"percentage_ownership": 60.0}'
    ) == ("owner_to_child", 0.6)
    assert extract_ownership_weight("cms_direct_owner_of", '{"pct": 60.0}') == (
        "owner_to_child",
        0.6,
    )
    assert extract_ownership_weight("cms_direct_owner_of", '{"percent": 45.0}') == (
        "owner_to_child",
        0.45,
    )
    assert extract_ownership_weight(
        "cms_direct_owner_of", "5% OR GREATER DIRECT; 30%"
    ) == ("owner_to_child", 0.3)
    assert extract_ownership_weight(
        "cms_direct_owner_of", "10% OR GREATER DIRECT; 30%"
    ) == ("owner_to_child", 0.3)
    assert extract_ownership_weight(
        "cms_direct_owner_of", "LESS THAN 5% THRESHOLD; 40%"
    ) == ("owner_to_child", 0.4)
    assert (
        extract_ownership_weight(
            "cms_direct_owner_of", "5% OR GREATER DIRECT OWNERSHIP INTEREST"
        )
        is None
    )
    assert extract_ownership_weight("cms_direct_owner_of", "10% OR GREATER") is None
    assert extract_ownership_weight("cms_direct_owner_of", "LESS THAN 5%") is None
    assert (
        extract_ownership_weight(
            "cms_direct_owner_of", '{"percentage_ownership": 150.0}'
        )
        is None
    )
    assert extract_ownership_weight("cms_direct_owner_of", "150%") is None
    assert extract_ownership_weight(
        "pudl_ex21_subsidiary_of", '{"fraction_owned": 0.45}'
    ) == ("child_to_parent", 0.45)
    assert extract_ownership_weight("pudl_ex21_subsidiary_of", None) == (
        "child_to_parent",
        1.0,
    )
    # P1-5: SEC ADV code parser must not match prose tokens like "Schedule A" or "N.A."!
    assert extract_ownership_weight(
        "sec_adv_direct_owner_of", '{"ownership_code": "E"}'
    ) == ("owner_to_child", 0.75)
    assert extract_ownership_weight("sec_adv_direct_owner_of", '{"code": "E"}') == (
        "owner_to_child",
        0.75,
    )
    assert extract_ownership_weight(
        "sec_adv_direct_owner_of", '{"ownership_code": "C"}'
    ) == ("owner_to_child", 0.25)
    assert extract_ownership_weight(
        "sec_adv_direct_owner_of", "Schedule A direct owner | ownership_code=E"
    ) == (
        "owner_to_child",
        0.75,
    )
    assert extract_ownership_weight(
        "sec_adv_direct_owner_of", "Bank, N.A. | code=E"
    ) == ("owner_to_child", 0.75)
    assert extract_ownership_weight("sec_adv_direct_owner_of", "E") == (
        "owner_to_child",
        0.75,
    )
    assert (
        extract_ownership_weight("sec_adv_direct_owner_of", "Schedule A direct owner")
        is None
    )
    assert (
        extract_ownership_weight("sec_adv_direct_owner_of", "First National Bank, N.A.")
        is None
    )
    assert extract_ownership_weight("gleif_direct_parent", None) == (
        "child_to_parent",
        1.0,
    )
    assert extract_ownership_weight("gleif_ultimate_parent", None) == (
        "child_to_parent",
        1.0,
    )
    assert extract_ownership_weight("ultimate_parent", None) == ("child_to_parent", 1.0)
    assert extract_ownership_weight("controlled_by_exempt_org", None) == (
        "child_to_parent",
        1.0,
    )
    assert extract_ownership_weight("bank_holding_subsidiary_of", None) == (
        "child_to_parent",
        1.0,
    )
    assert extract_ownership_weight("telecom_holding_subsidiary_of", None) == (
        "child_to_parent",
        1.0,
    )
    assert extract_ownership_weight("bank_holding_parent_of", None) is None
    assert extract_ownership_weight("telecom_holding_parent_of", None) is None
    assert extract_ownership_weight("lobbies_for", None) is None


def test_diamond_ownership_consolidation_and_conduits() -> None:
    """Diamond: Target owned 30% by Shell1 + 30% by Shell2, both 100% owned by Parent -> 0.60 sole_majority!"""
    rows = [
        _edge_row(
            1,
            "cms_direct_owner_of",
            "org:shell1",
            "org:target",
            role_detail='{"percentage_ownership": 30.0}',
        ),
        _edge_row(
            2,
            "cms_direct_owner_of",
            "org:shell2",
            "org:target",
            role_detail='{"percentage_ownership": 30.0}',
        ),
        _edge_row(3, "gleif_direct_parent", "org:shell1", "org:parent"),
        _edge_row(4, "gleif_direct_parent", "org:shell2", "org:parent"),
    ]
    tbl, stats = compute_alpha_icon(pa.Table.from_pylist(rows), as_of=AS_OF)
    assert tbl is not None
    assert tbl.schema.equals(DERIVED_ULTIMATE_CONTROLLERS_SCHEMA)
    by_s = _rows_by_subject(tbl)

    target = by_s["org:target"]
    assert target["ultimate_controller_entity_id"] == "org:parent"
    assert target["integrated_ownership_share"] == pytest.approx(0.60, abs=1e-6)
    assert target["control_status"] == "sole_majority"
    assert target["assertion_basis"] == CONSTANT_ASSERTION_BASIS
    assert target["method_version"] == ALPHA_ICON_METHOD_VERSION
    assert target["hop_count"] == 2
    assert target["crossed_cycle_scc"] is False
    assert target["weights_normalized"] is False
    assert target["conduit_entity_ids"] == ["org:shell1", "org:shell2"]
    assert len(target["supporting_relationship_keys"]) == 4
    assert stats["status_counts"]["sole_majority"] == 3


def test_2cycle_and_3cycle_cross_shareholdings_and_closed_cycle() -> None:
    """Verify exact Neumann series (I - W_SCC)^-1 W_ext on 2-cycle, 3-cycle, and pure unresolved cycle."""
    rows = [
        # 2-cycle: A <-> B with external owner C:
        # A owned 40% by B, 60% by C; B owned 50% by A, 50% by C -> both 100% controlled by C!
        _edge_row(
            1,
            "pudl_ex21_subsidiary_of",
            "org:a2",
            "org:b2",
            role_detail='{"fraction_owned": 0.4}',
        ),
        _edge_row(
            2,
            "pudl_ex21_subsidiary_of",
            "org:a2",
            "org:c2",
            role_detail='{"fraction_owned": 0.6}',
        ),
        _edge_row(
            3,
            "pudl_ex21_subsidiary_of",
            "org:b2",
            "org:a2",
            role_detail='{"fraction_owned": 0.5}',
        ),
        _edge_row(
            4,
            "pudl_ex21_subsidiary_of",
            "org:b2",
            "org:c2",
            role_detail='{"fraction_owned": 0.5}',
        ),
        # 3-cycle: X -> Y -> Z -> X (each 40% internal, 60% Root3) -> all 100% controlled by Root3!
        _edge_row(
            5,
            "pudl_ex21_subsidiary_of",
            "org:x3",
            "org:y3",
            role_detail='{"fraction_owned": 0.4}',
        ),
        _edge_row(
            6,
            "pudl_ex21_subsidiary_of",
            "org:y3",
            "org:z3",
            role_detail='{"fraction_owned": 0.4}',
        ),
        _edge_row(
            7,
            "pudl_ex21_subsidiary_of",
            "org:z3",
            "org:x3",
            role_detail='{"fraction_owned": 0.4}',
        ),
        _edge_row(
            8,
            "pudl_ex21_subsidiary_of",
            "org:x3",
            "org:root3",
            role_detail='{"fraction_owned": 0.6}',
        ),
        _edge_row(
            9,
            "pudl_ex21_subsidiary_of",
            "org:y3",
            "org:root3",
            role_detail='{"fraction_owned": 0.6}',
        ),
        _edge_row(
            10,
            "pudl_ex21_subsidiary_of",
            "org:z3",
            "org:root3",
            role_detail='{"fraction_owned": 0.6}',
        ),
        # Pure closed 2-cycle with ZERO external owners: U <-> V (100% each) -> dispersed_or_cycle_unresolved!
        _edge_row(11, "gleif_direct_parent", "org:u_closed", "org:v_closed"),
        _edge_row(12, "gleif_direct_parent", "org:v_closed", "org:u_closed"),
    ]
    tbl, stats = compute_alpha_icon(pa.Table.from_pylist(rows), as_of=AS_OF)
    assert tbl is not None
    by_s = _rows_by_subject(tbl)

    for node in ("org:a2", "org:b2"):
        assert by_s[node]["ultimate_controller_entity_id"] == "org:c2"
        assert by_s[node]["integrated_ownership_share"] == pytest.approx(1.0, abs=1e-5)
        assert by_s[node]["control_status"] == "cycle_solved_majority"
        assert by_s[node]["crossed_cycle_scc"] is True
        assert node not in by_s[node]["conduit_entity_ids"]
        assert len(by_s[node]["supporting_relationship_keys"]) >= 2

    for node in ("org:x3", "org:y3", "org:z3"):
        assert by_s[node]["ultimate_controller_entity_id"] == "org:root3"
        assert by_s[node]["integrated_ownership_share"] == pytest.approx(1.0, abs=1e-5)
        assert by_s[node]["control_status"] == "cycle_solved_majority"
        assert by_s[node]["crossed_cycle_scc"] is True
        assert node not in by_s[node]["conduit_entity_ids"]

    for node in ("org:u_closed", "org:v_closed"):
        assert by_s[node]["ultimate_controller_entity_id"] is None
        assert by_s[node]["control_status"] == "dispersed_or_cycle_unresolved"
        assert by_s[node]["crossed_cycle_scc"] is True

    assert stats["cyclic_sccs"] == 3


def test_excess_over_100pct_noise_normalization_blocking_minority_and_isolation(
    tmp_path: Path,
) -> None:
    rows = [
        # Excess >100% noise: 90% P1 + 30% P2 = 120% -> scaled to 75% / 25%, weights_normalized=True!
        _edge_row(
            1,
            "cms_direct_owner_of",
            "org:p1",
            "org:noisy",
            role_detail='{"percentage_ownership": 90.0}',
        ),
        _edge_row(
            2,
            "cms_direct_owner_of",
            "org:p2",
            "org:noisy",
            role_detail='{"percentage_ownership": 30.0}',
        ),
        # Blocking minority (35% < 50% and >= 25%) -> blocking_minority_25!
        _edge_row(
            3,
            "cms_direct_owner_of",
            "org:pe_fund",
            "org:clinic",
            role_detail='{"percentage_ownership": 35.0}',
        ),
        # Historical, conflict, cycle_quarantined, internal, and derived rows MUST ALL BE IGNORED!
        _edge_row(4, "gleif_direct_parent", "org:hist", "org:p1", is_current=False),
        _edge_row(5, "gleif_direct_parent", "org:conf", "org:p1", conflict=True),
        _edge_row(
            6, "gleif_direct_parent", "org:quar", "org:p1", cycle_quarantined=True
        ),
        _edge_row(
            7,
            "gleif_direct_parent",
            "org:priv",
            "org:p1",
            audience="internal_evidence_only",
        ),
        _edge_row(
            8, "gleif_direct_parent", "org:derv", "org:p1", assertion_basis="derived"
        ),
    ]
    in_pq = tmp_path / "projected_relationships.parquet"
    pq.write_table(pa.Table.from_pylist(rows), in_pq)

    # Strict isolation: refuse writing into projected_relationships.parquet or entity_relationships.parquet!
    with pytest.raises(ValueError, match="forbidden"):
        compute_alpha_icon(
            in_pq, output_path=tmp_path / "projected_relationships.parquet"
        )
    with pytest.raises(ValueError, match="forbidden"):
        compute_alpha_icon(in_pq, output_path=tmp_path / "entity_relationships.parquet")

    out_pq = tmp_path / "derived_ultimate_controllers.parquet"
    tbl, _ = compute_alpha_icon(in_pq, output_path=out_pq)
    assert tbl is not None
    on_disk = pq.read_table(out_pq)
    assert on_disk.num_rows == 2
    assert all(r["assertion_basis"] == "derived" for r in on_disk.to_pylist())

    by_s = _rows_by_subject(on_disk)
    assert set(by_s) == {"org:noisy", "org:clinic"}
    assert by_s["org:noisy"]["ultimate_controller_entity_id"] == "org:p1"
    assert by_s["org:noisy"]["integrated_ownership_share"] == pytest.approx(
        0.75, abs=1e-6
    )
    assert by_s["org:noisy"]["weights_normalized"] is True
    assert by_s["org:noisy"]["control_status"] == "sole_majority"

    assert by_s["org:clinic"]["ultimate_controller_entity_id"] == "org:pe_fund"
    assert by_s["org:clinic"]["integrated_ownership_share"] == pytest.approx(
        0.35, abs=1e-6
    )
    assert by_s["org:clinic"]["control_status"] == "blocking_minority_25"


def test_alpha_icon_synthetic_stress_benchmark(tmp_path: Path) -> None:
    """Stress benchmark: 200K-edge mixed forest + diamonds + cycles must finish well under 10s / 2 GiB."""
    n_roots = 1_000
    n_mid = 10_000
    n_leaves = 180_000
    # Add 500 2-cycles attached to roots
    n_cycles = 500
    total_nodes = n_roots + n_mid + n_leaves + 2 * n_cycles
    idx_to_node = [f"org:{i:08x}" for i in range(total_nodes)]

    def _gen_edges():
        # Mid -> root (100%)
        for i in range(n_mid):
            u = n_roots + i
            v = i % n_roots
            yield u, v, 1.0, f"k:m:{i}"
        # Leaves -> mid (100% single-owner fast-path for 95%, diamond for 5%)
        base_leaf = n_roots + n_mid
        for i in range(n_leaves):
            u = base_leaf + i
            if i % 20 == 0:
                m1 = n_roots + (i % n_mid)
                m2 = n_roots + ((i + n_roots) % n_mid)
                yield u, m1, 0.30, f"k:d1:{i}"
                yield u, m2, 0.30, f"k:d2:{i}"
            else:
                m1 = n_roots + (i % n_mid)
                yield u, m1, 1.0, f"k:l:{i}"
        # 500 2-cycles with external roots
        base_cyc = base_leaf + n_leaves
        for c in range(n_cycles):
            a = base_cyc + 2 * c
            b = a + 1
            r = c % n_roots
            yield a, b, 0.4, f"k:ca:{c}"
            yield a, r, 0.6, f"k:car:{c}"
            yield b, a, 0.5, f"k:cb:{c}"
            yield b, r, 0.5, f"k:cbr:{c}"

    rss_before = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    t0 = time.perf_counter()
    row_offsets, col_targets, col_weights, edge_keys, direct_norm = (
        _build_csr_from_edges(
            total_nodes,
            _gen_edges(),
        )
    )
    out_pq = tmp_path / "stress_derived_ultimate_controllers.parquet"
    _, stats = _solve_from_csr(
        idx_to_node,
        row_offsets,
        col_targets,
        col_weights,
        edge_keys,
        direct_norm,
        as_of=AS_OF,
        config=AlphaIconConfig(),
        output_path=out_pq,
        return_table=False,
    )
    elapsed = time.perf_counter() - t0
    rss_after = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    # macOS ru_maxrss is in bytes; Linux is in KiB.
    peak_bytes = rss_after if sys.platform == "darwin" else rss_after * 1024
    _ = rss_before

    assert elapsed < 10.0, (
        f"alpha_icon stress benchmark took {elapsed:.2f}s (budget < 10s)"
    )
    assert peak_bytes < 2 * 1024**3, (
        f"alpha_icon peak RSS {peak_bytes / 1024**2:.1f} MiB (budget < 2 GiB)"
    )
    assert stats["cyclic_sccs"] == n_cycles
    assert stats["owned_subjects"] == n_mid + n_leaves + 2 * n_cycles
    assert stats["status_counts"]["sole_majority"] == n_mid + n_leaves
    assert stats["status_counts"]["cycle_solved_majority"] == 2 * n_cycles
    assert pq.ParquetFile(out_pq).metadata.num_rows == stats["owned_subjects"]


def test_gleif_direct_and_ultimate_parent_separation_from_real_connector_output(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """P0-2: Feeding GleifRrConnector's exact direct+ultimate edges MUST NOT produce row_sum=2.0 None ties."""
    from spicyentities.connector_spec import ConnectorContext
    from spicyentities.connectors.gleif_rr import GleifRrConnector
    from tests.test_connector_gleif_rr import (
        _build_synthetic_gleif_pins,
        _patch_stream_3b_registries,
    )

    _patch_stream_3b_registries(monkeypatch)
    pins = _build_synthetic_gleif_pins(tmp_path / "gleif_in")
    out = GleifRrConnector().extract(
        ConnectorContext(
            as_of=AS_OF,
            base_tables={},
            scratch_dir=tmp_path / "gleif_scratch",
            allow_tier2_mint=True,
            input_pins=pins,
        )
    )

    # Project exact GleifRrConnector output into projected_relationships shape (WITHOUT direct -> ult,
    # since direct -> ult in synthetic pins was ENTITY_SUPPLIED_ONLY / internal_evidence_only!).
    projected_rows = [
        _edge_row(
            idx,
            r["relationship_type"],
            f"org:{r['subject_identifier']}",
            f"org:{r['object_identifier']}",
            role_detail=r["role_detail"],
            audience=r["audience"],
            assertion_basis=r["assertion_basis"],
        )
        for idx, r in enumerate(out.rel_claim.to_pylist(), start=1)
    ]

    lei_child = "org:5493001KJTIIGC8Y1R12"
    lei_direct = "org:7H6GLXDRUGQFU57RNE97"
    lei_ult = "org:KB1H1DSPRFMYMCUFXT09"

    # Case A: GleifRrConnector exact output WITHOUT direct -> ult!
    tbl_without, _ = compute_alpha_icon(
        pa.Table.from_pylist(projected_rows), as_of=AS_OF
    )
    assert tbl_without is not None
    by_s_without = _rows_by_subject(tbl_without)
    child_row = by_s_without[lei_child]
    assert child_row["ultimate_controller_entity_id"] == lei_ult
    assert child_row["integrated_ownership_share"] == pytest.approx(1.0, abs=1e-6)
    assert child_row["control_status"] == "sole_majority"
    assert child_row["weights_normalized"] is False

    # Case B: Same output PLUS corroborated direct -> ult edge!
    projected_with = [
        *projected_rows,
        _edge_row(999, "gleif_direct_parent", lei_direct, lei_ult),
    ]
    tbl_with, _ = compute_alpha_icon(pa.Table.from_pylist(projected_with), as_of=AS_OF)
    assert tbl_with is not None
    by_s_with = _rows_by_subject(tbl_with)
    child_with = by_s_with[lei_child]
    assert child_with["ultimate_controller_entity_id"] == lei_ult
    assert child_with["integrated_ownership_share"] == pytest.approx(1.0, abs=1e-6)
    assert child_with["control_status"] == "sole_majority"
    assert child_with["hop_count"] == 2
    assert child_with["conduit_entity_ids"] == [lei_direct]
    assert child_with["weights_normalized"] is False

    # Case C: SAM ultimate_parent-only + conflicting transitive ultimate parents
    trans_rows = [
        _edge_row(1, "ultimate_parent", "org:sam_sub", "org:sam_corp"),
        _edge_row(2, "gleif_ultimate_parent", "org:conflict_sub", "org:ult_a"),
        _edge_row(3, "ultimate_parent", "org:conflict_sub", "org:ult_b"),
    ]
    tbl_t, _ = compute_alpha_icon(pa.Table.from_pylist(trans_rows), as_of=AS_OF)
    assert tbl_t is not None
    by_t = _rows_by_subject(tbl_t)
    assert by_t["org:sam_sub"]["ultimate_controller_entity_id"] == "org:sam_corp"
    assert by_t["org:sam_sub"]["control_status"] == "sole_majority"
    assert by_t["org:sam_sub"]["weights_normalized"] is False
    assert by_t["org:conflict_sub"]["ultimate_controller_entity_id"] is None
    assert by_t["org:conflict_sub"]["control_status"] == "dispersed_or_cycle_unresolved"
