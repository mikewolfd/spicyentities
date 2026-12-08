"""Pure-Python Louvain/Leiden community refinement & anti-chaining tests for `spicyentities.matcher` (Wave 2B)."""

from __future__ import annotations

import ast
import json
import random
from collections import deque
from pathlib import Path

import pytest

from spicyentities.matcher import (
    CommunityRefinementResult,
    MatcherConfig,
    PersonMatchInput,
    PersonMatcher,
    ProjectedPersonRecord,
    ScoredCandidatePair,
    _compute_partition_modularity,
    _leiden_refine_connected_communities,
    apply_anti_chaining_gate,
    check_cannot_link,
    project_person_record,
    refine_components_louvain_leiden,
)
from spicyentities.paths import REPO_ROOT
from spicyentities.report import load_challenge


def _mk_rec(
    rid: str,
    name: str,
    *,
    system: str = "ct_witness_appearance",
    source_id: str | None = None,
    org: str | None = None,
    state: str | None = None,
    birth_year: int | None = None,
    start_year: int | None = None,
    end_year: int | None = None,
) -> ProjectedPersonRecord:
    return project_person_record(
        PersonMatchInput(
            record_id=rid,
            system=system,
            source_id=source_id or rid,
            name=name,
            org=org,
            state=state,
            birth_year=birth_year,
            active_start_year=start_year,
            active_end_year=end_year,
        )
    )


def _mk_pair(
    u: ProjectedPersonRecord,
    v: ProjectedPersonRecord,
    weight: float,
    *,
    has_corroboration: bool = True,
) -> ScoredCandidatePair:
    prob = 1.0 / (1.0 + 2.0 ** (-weight))
    return ScoredCandidatePair(
        left_id=u.record_id,
        right_id=v.record_id,
        match_weight=weight,
        match_probability=prob,
        left_system=u.system,
        left_source_id=u.source_id,
        right_system=v.system,
        right_source_id=v.source_id,
        has_corroboration=has_corroboration,
    )


def _assert_every_community_connected(
    communities: tuple[tuple[str, ...], ...],
    edges: dict[tuple[str, str], ScoredCandidatePair],
) -> None:
    adj: dict[str, set[str]] = {}
    for u, v in edges:
        adj.setdefault(u, set()).add(v)
        adj.setdefault(v, set()).add(u)
    for comm in communities:
        cset = set(comm)
        if len(cset) <= 1:
            continue
        start = comm[0]
        seen = {start}
        q: deque[str] = deque([start])
        while q:
            cur = q.popleft()
            for nb in adj.get(cur, ()):
                if nb in cset and nb not in seen:
                    seen.add(nb)
                    q.append(nb)
        assert seen == cset, f"Community {comm} is disconnected in induced subgraph"


def test_zero_gpl_agpl_dependencies_in_matcher_and_pyproject() -> None:
    """Strict license rule: zero `leidenalg` / `igraph` imports or dependencies."""
    matcher_src = (REPO_ROOT / "src/spicyentities/matcher.py").read_text(encoding="utf-8")
    tree = ast.parse(matcher_src)
    imported: set[str] = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            imported.update(alias.name.split(".")[0].lower() for alias in node.names)
        elif isinstance(node, ast.ImportFrom) and node.module:
            imported.add(node.module.split(".")[0].lower())
    forbidden = {"leidenalg", "igraph", "python_igraph", "pymupdf", "fitz"}
    assert imported.isdisjoint(forbidden), f"Forbidden dependency imported: {imported & forbidden}"

    pyproject_text = (REPO_ROOT / "pyproject.toml").read_text(encoding="utf-8").lower()
    for bad in ("leidenalg", "python-igraph", "igraph"):
        assert bad not in pyproject_text, f"Forbidden GPL dependency {bad!r} found in pyproject.toml"


def test_two_edge_connected_barbell_splits_into_two_communities() -> None:
    """Two cliques of common-name witnesses (`John Smith` at USDA vs Boeing) linked by 2 weak cross-edges
    (2-edge-connected so Tarjan bridges cannot cut it!) must split cleanly under Louvain/Leiden refinement
    with Q > 0.35 and route both cross-edges to `review_queue` as `CUT_COMMUNITY`.
    """
    usda = [
        _mk_rec(f"usda_{i}", "John Smith", org="us department of agriculture", state="DC", start_year=2015, end_year=2020)
        for i in range(4)
    ]
    boeing = [
        _mk_rec(f"boeing_{i}", "John Smith", org="boeing company", state="VA", start_year=2015, end_year=2020)
        for i in range(4)
    ]
    all_recs = {r.record_id: r for r in (*usda, *boeing)}

    pairs: list[ScoredCandidatePair] = []
    # Dense strong internal cliques (weight=16.0).
    for clique in (usda, boeing):
        for i in range(len(clique)):
            for j in range(i + 1, len(clique)):
                pairs.append(_mk_pair(clique[i], clique[j], 16.0))
    # Two weak cross-clique edges (above accept=7.5, forming a 2-edge-connected barbell so NO Tarjan bridges exist!).
    weak_1 = _mk_pair(usda[0], boeing[0], 8.0)
    weak_2 = _mk_pair(usda[1], boeing[1], 8.2)
    pairs.extend((weak_1, weak_2))

    # Default (enable_community_refinement=False) preserves exact legacy behavior (stays 1 cluster because 2-edge-connected).
    acc_off, rev_off, _rej_off, clusters_off = apply_anti_chaining_gate(
        all_recs,
        pairs,
        config=MatcherConfig(mode="dedupe_only", accept_weight_threshold=7.5, enable_community_refinement=False),
    )
    assert len(clusters_off) == 1
    assert len(acc_off) == 14
    assert not any(r.status == "CUT_COMMUNITY" for r in rev_off)

    # With enable_community_refinement=True: cleanly splits into 2 exact cliques and cuts BOTH weak edges!
    cfg_on = MatcherConfig(mode="dedupe_only", accept_weight_threshold=7.5, enable_community_refinement=True)
    acc_on, rev_on, _rej_on, clusters_on = apply_anti_chaining_gate(all_recs, pairs, config=cfg_on)

    assert sorted(clusters_on) == [
        tuple(sorted(r.record_id for r in boeing)),
        tuple(sorted(r.record_id for r in usda)),
    ]
    assert len(acc_on) == 12
    cut_items = [r for r in rev_on if r.status == "CUT_COMMUNITY"]
    assert len(cut_items) == 2
    cut_pairs = {tuple(sorted((r.left_id, r.right_id))) for r in cut_items}
    assert cut_pairs == {("boeing_0", "usda_0"), ("boeing_1", "usda_1")}
    assert all(r.reason == "louvain_leiden_community_split" for r in cut_items)

    # Direct function check confirms Q > 0.35.
    edge_map = {tuple(sorted((p.left_id, p.right_id))): p for p in pairs}
    direct_res = refine_components_louvain_leiden(list(all_recs), edge_map, all_recs, config=cfg_on)
    assert isinstance(direct_res, CommunityRefinementResult)
    assert direct_res.modularity_after > 0.35
    assert direct_res.modularity_after > direct_res.modularity_before
    assert len(direct_res.communities) == 2
    assert set(direct_res.cut_edges) == {("boeing_0", "usda_0"), ("boeing_1", "usda_1")}
    _assert_every_community_connected(direct_res.communities, edge_map)


def test_69_key_robert_smith_multi_org_component_splits_cleanly() -> None:
    """Stress test: 69-key `Robert Smith` component formed from 3 distinct 23-node org cliques linked by
    multiple weak cross-edges (Tarjan-bridge-proof) splits cleanly into exact 3 x 23 communities.
    """
    orgs = ("department of defense", "national institutes of health", "american petroleum institute")
    cliques: list[list[ProjectedPersonRecord]] = []
    for c_idx, org_name in enumerate(orgs):
        cliques.append([
            _mk_rec(
                f"rs_{c_idx}_{k:02d}",
                "Robert Smith",
                org=org_name,
                state="DC",
                start_year=2008 + (k % 10),
                end_year=2008 + (k % 10),
            )
            for k in range(23)
        ])
    all_recs = {r.record_id: r for clique in cliques for r in clique}
    assert len(all_recs) == 69

    pairs: list[ScoredCandidatePair] = []
    for clique in cliques:
        for i in range(len(clique)):
            for j in range(i + 1, len(clique)):
                pairs.append(_mk_pair(clique[i], clique[j], 15.5))

    # Add 6 weak cross-clique edges (2 between every pair of cliques -> 4-edge-connected!).
    cross_pairs = [
        (cliques[0][0], cliques[1][0], 8.0),
        (cliques[0][1], cliques[1][1], 8.1),
        (cliques[1][2], cliques[2][2], 8.0),
        (cliques[1][3], cliques[2][3], 8.2),
        (cliques[2][4], cliques[0][4], 8.0),
        (cliques[2][5], cliques[0][5], 8.1),
    ]
    for u, v, w in cross_pairs:
        pairs.append(_mk_pair(u, v, w))

    cfg = MatcherConfig(mode="dedupe_only", accept_weight_threshold=7.5, enable_community_refinement=True)
    acc, rev, _rej, clusters = apply_anti_chaining_gate(all_recs, pairs, config=cfg)

    assert sorted(len(c) for c in clusters) == [23, 23, 23]
    expected_clusters = sorted(tuple(sorted(r.record_id for r in cl)) for cl in cliques)
    assert sorted(clusters) == expected_clusters
    assert len(acc) == 3 * (23 * 22 // 2)
    cut_comm = [r for r in rev if r.status == "CUT_COMMUNITY"]
    assert len(cut_comm) == 6


def test_single_dense_career_switcher_clique_stays_unified() -> None:
    """Genuine tightly-knit single-person witness career (`Douglas Holtz-Eakin` across CBO/AEI/AAF
    with dense cross-org corroboration) must stay 1 unified community with 0 false splits.
    """
    nodes = [
        _mk_rec("dhe_0", "Douglas Holtz-Eakin", org="congressional budget office", state="DC", start_year=2003, end_year=2005),
        _mk_rec("dhe_1", "Douglas Holtz-Eakin", org="congressional budget office", state="DC", start_year=2004, end_year=2005),
        _mk_rec("dhe_2", "Douglas Holtz-Eakin", org="american enterprise institute", state="DC", start_year=2006, end_year=2008),
        _mk_rec("dhe_3", "Douglas Holtz-Eakin", org="american action forum", state="DC", start_year=2010, end_year=2018),
        _mk_rec("dhe_4", "Douglas Holtz-Eakin", org="american action forum", state="DC", start_year=2015, end_year=2023),
        _mk_rec("dhe_5", "Douglas Holtz-Eakin", org="american action forum", state="DC", start_year=2019, end_year=2024),
    ]
    all_recs = {r.record_id: r for r in nodes}
    pairs: list[ScoredCandidatePair] = []
    for i in range(len(nodes)):
        for j in range(i + 1, len(nodes)):
            w = 16.0 if nodes[i].org_norm == nodes[j].org_norm else 13.5
            pairs.append(_mk_pair(nodes[i], nodes[j], w))

    cfg = MatcherConfig(mode="dedupe_only", accept_weight_threshold=7.5, enable_community_refinement=True)
    acc, rev, _rej, clusters = apply_anti_chaining_gate(all_recs, pairs, config=cfg)

    assert clusters == [tuple(sorted(all_recs))]
    assert len(acc) == len(pairs)
    assert not any(r.status == "CUT_COMMUNITY" for r in rev)


def test_leiden_phase2_splits_disconnected_communities_and_weak_bridges() -> None:
    """Verify Phase 2 Leiden refinement fixes Louvain's disconnected-community defect AND splits
    weak internal bridges below `community_min_internal_density_ratio`.
    """
    # 1. Direct disconnected-community test (classic Louvain trap):
    # Community C = {a1, a2, b1, b2} has internal edges (a1,a2) and (b1,b2) with NO edge between A and B inside C;
    # node x in another community D was the only connector between A and B.
    nodes = ["a1", "a2", "b1", "b2", "x", "d1", "d2"]
    weights = {
        ("a1", "a2"): 14.0,
        ("b1", "b2"): 14.0,
        ("a1", "x"): 2.0,
        ("b1", "x"): 2.0,
        ("d1", "d2"): 14.0,
        ("d1", "x"): 14.0,
        ("d2", "x"): 14.0,
    }
    adj: dict[str, list[str]] = {n: [] for n in nodes}
    deg: dict[str, float] = {n: 0.0 for n in nodes}
    for (u, v), w in weights.items():
        adj[u].append(v)
        adj[v].append(u)
        deg[u] += w
        deg[v] += w
    orig_adj = {n: tuple(sorted(vs)) for n, vs in adj.items()}
    two_m = sum(deg.values())

    disconnected_input = [("a1", "a2", "b1", "b2"), ("d1", "d2", "x")]
    refined, did_split = _leiden_refine_connected_communities(
        disconnected_input, weights, orig_adj, deg, two_m, MatcherConfig()
    )
    assert did_split is True
    assert refined == [("a1", "a2"), ("b1", "b2"), ("d1", "d2", "x")]

    # 2. Weak-bridge split inside one community of size 6 (two strong triangles joined by a tiny 0.2 bridge):
    wb_nodes = ["t1_a", "t1_b", "t1_c", "t2_a", "t2_b", "t2_c"]
    wb_weights = {
        ("t1_a", "t1_b"): 15.0,
        ("t1_a", "t1_c"): 15.0,
        ("t1_b", "t1_c"): 15.0,
        ("t2_a", "t2_b"): 15.0,
        ("t2_a", "t2_c"): 15.0,
        ("t2_b", "t2_c"): 15.0,
        ("t1_c", "t2_a"): 0.2,
    }
    wb_adj_l: dict[str, list[str]] = {n: [] for n in wb_nodes}
    wb_deg: dict[str, float] = {n: 0.0 for n in wb_nodes}
    for (u, v), w in wb_weights.items():
        wb_adj_l[u].append(v)
        wb_adj_l[v].append(u)
        wb_deg[u] += w
        wb_deg[v] += w
    wb_orig_adj = {n: tuple(sorted(vs)) for n, vs in wb_adj_l.items()}
    wb_2m = sum(wb_deg.values())
    q_single = _compute_partition_modularity([wb_nodes], wb_weights, wb_deg, wb_2m, 1.0)
    wb_ref, wb_split = _leiden_refine_connected_communities(
        [wb_nodes], wb_weights, wb_orig_adj, wb_deg, wb_2m, MatcherConfig(community_min_internal_density_ratio=0.25)
    )
    assert wb_split is True
    assert wb_ref == [("t1_a", "t1_b", "t1_c"), ("t2_a", "t2_b", "t2_c")]
    q_split = _compute_partition_modularity(wb_ref, wb_weights, wb_deg, wb_2m, 1.0)
    assert q_split > q_single


def test_cannot_link_enforced_inline_during_louvain_local_moves() -> None:
    """Hard cannot-link constraints (`known_negatives`, `Jr.` vs `Sr.`, `John A.` vs `John B.`,
    `once_per_entity`) must NEVER be violated inside any community emitted by `refine_components_louvain_leiden`.
    """
    # Case 1: Suffix conflict (Jr. vs Sr.) bridged via unsuffixed middle records.
    sr = _mk_rec("n_sr", "David Mallino Sr.", org="laborers union", state="DC")
    mid1 = _mk_rec("n_m1", "David Mallino", org="laborers union", state="DC")
    mid2 = _mk_rec("n_m2", "David Mallino", org="laborers union", state="DC")
    jr = _mk_rec("n_jr", "David Mallino Jr.", org="laborers union", state="DC")
    recs1 = {r.record_id: r for r in (sr, mid1, mid2, jr)}
    edges1 = {
        ("n_m1", "n_sr"): _mk_pair(mid1, sr, 15.0),
        ("n_m1", "n_m2"): _mk_pair(mid1, mid2, 15.0),
        ("n_jr", "n_m2"): _mk_pair(jr, mid2, 15.0),
        ("n_jr", "n_m1"): _mk_pair(jr, mid1, 14.0),
        ("n_m2", "n_sr"): _mk_pair(mid2, sr, 14.0),
    }
    res1 = refine_components_louvain_leiden(list(recs1), edges1, recs1)
    comm_of1 = {n: i for i, c in enumerate(res1.communities) for n in c}
    assert comm_of1["n_sr"] != comm_of1["n_jr"]
    _assert_every_community_connected(res1.communities, edges1)

    # Case 2: Middle-initial conflict (John A. vs John B.) + known_negatives + once_per_entity.
    ja = _mk_rec("ja", "John A. Carter", system="bioguide", source_id="C000001", org="us house", state="TX")
    jm = _mk_rec("jm", "John Carter", system="ct_witness_appearance", source_id="aaaa1111bbbb2222", org="us house", state="TX")
    jb = _mk_rec("jb", "John B. Carter", system="bioguide", source_id="C000002", org="us house", state="TX")
    jn = _mk_rec("jn", "John Carter", system="ct_witness_appearance", source_id="cccc3333dddd4444", org="us house", state="TX")
    recs2 = {r.record_id: r for r in (ja, jm, jb, jn)}
    edges2 = {
        ("ja", "jm"): _mk_pair(ja, jm, 16.0),
        ("jb", "jm"): _mk_pair(jb, jm, 15.0),
        ("jm", "jn"): _mk_pair(jm, jn, 16.0),
        ("ja", "jn"): _mk_pair(ja, jn, 15.0),
    }
    neg = frozenset({(("ct_witness_appearance", "aaaa1111bbbb2222"), ("ct_witness_appearance", "cccc3333dddd4444"))})
    res2 = refine_components_louvain_leiden(list(recs2), edges2, recs2, known_negatives=neg)
    for comm in res2.communities:
        for i in range(len(comm)):
            for j in range(i + 1, len(comm)):
                assert check_cannot_link(recs2[comm[i]], recs2[comm[j]], known_negatives=neg) is None
    _assert_every_community_connected(res2.communities, edges2)


def test_min_split_modularity_prevents_over_splitting_unified_career_window() -> None:
    """A single long career spanning a sliding temporal window (e.g. 1995–2022 with edges for gap <= 12y)
    has modest positive modularity (~0.10–0.25); `community_min_split_modularity=0.35` keeps the career
    unified while `community_min_split_modularity=0.0` splits it.
    """
    years = [1995, 1998, 2001, 2004, 2007, 2010, 2013, 2016, 2019, 2022]
    recs = {
        f"c_{i}": _mk_rec(f"c_{i}", "Gene L. Dodaro", org="gao", state="DC", start_year=1995, end_year=2022)
        for i in range(len(years))
    }
    pairs: list[ScoredCandidatePair] = []
    for i in range(len(years)):
        for j in range(i + 1, len(years)):
            gap = abs(years[i] - years[j])
            if gap <= 12:
                pairs.append(_mk_pair(recs[f"c_{i}"], recs[f"c_{j}"], 15.5))

    cfg_guarded = MatcherConfig(
        mode="dedupe_only",
        accept_weight_threshold=7.5,
        enable_community_refinement=True,
        community_min_split_modularity=0.35,
    )
    kept_g, queue_g, _rej_g, clusters_g = apply_anti_chaining_gate(recs, pairs, config=cfg_guarded)
    assert len(clusters_g) == 1
    assert len(kept_g) == len(pairs)
    assert not any(q.status == "CUT_COMMUNITY" for q in queue_g)

    # Confirm the same sliding-window career graph WOULD split under `community_min_split_modularity=0.0`,
    # proving the threshold is what protects the unified career.
    cfg_unguarded = MatcherConfig(
        mode="dedupe_only",
        accept_weight_threshold=7.5,
        enable_community_refinement=True,
        community_min_split_modularity=0.0,
    )
    kept_u, queue_u, _rej_u, clusters_u = apply_anti_chaining_gate(recs, pairs, config=cfg_unguarded)
    assert len(clusters_u) > 1
    assert len(kept_u) < len(pairs)
    assert any(q.status == "CUT_COMMUNITY" for q in queue_u)


def test_determinism_across_input_node_and_edge_shuffles() -> None:
    """`refine_components_louvain_leiden` must produce byte-identical communities, cut_edges, and Q
    across arbitrary permutations of nodes, edges, and `(u, v)` vs `(v, u)` edge orientations.
    """
    c1 = [_mk_rec(f"alpha_{i}", "Sarah Jones", org="epa", state="DC") for i in range(5)]
    c2 = [_mk_rec(f"beta_{i}", "Sarah Jones", org="sierra club", state="CA") for i in range(5)]
    all_recs = {r.record_id: r for r in (*c1, *c2)}
    base_edges: list[tuple[tuple[str, str], ScoredCandidatePair]] = []
    for clique in (c1, c2):
        for i in range(len(clique)):
            for j in range(i + 1, len(clique)):
                p = _mk_pair(clique[i], clique[j], 15.0 + 0.1 * i)
                base_edges.append(((clique[i].record_id, clique[j].record_id), p))
    base_edges.append(((c1[0].record_id, c2[0].record_id), _mk_pair(c1[0], c2[0], 8.0)))
    base_edges.append(((c1[2].record_id, c2[2].record_id), _mk_pair(c1[2], c2[2], 8.1)))

    baseline = refine_components_louvain_leiden(list(all_recs), dict(base_edges), all_recs)
    assert len(baseline.communities) == 2

    rng = random.Random(20261208)
    for _ in range(10):
        shuffled_nodes = list(all_recs)
        rng.shuffle(shuffled_nodes)
        shuffled_edge_items = list(base_edges)
        rng.shuffle(shuffled_edge_items)
        edge_dict: dict[tuple[str, str], ScoredCandidatePair] = {}
        for (u, v), p in shuffled_edge_items:
            if rng.random() < 0.5:
                edge_dict[(v, u)] = p
            else:
                edge_dict[(u, v)] = p
        got = refine_components_louvain_leiden(shuffled_nodes, edge_dict, all_recs)
        assert got.communities == baseline.communities
        assert got.cut_edges == baseline.cut_edges
        assert got.modularity_before == pytest.approx(baseline.modularity_before, abs=1e-12)
        assert got.modularity_after == pytest.approx(baseline.modularity_after, abs=1e-12)
        assert got.levels_run == baseline.levels_run


def test_full_367_challenge_zero_regressions_with_community_refinement_enabled() -> None:
    """Full 367/367 `evaluation/challenge.jsonl` verification with `enable_community_refinement=False`
    AND `enable_community_refinement=True` produces zero false merges and preserves hard-positive recall.
    """
    from test_matcher_challenge import _parse_challenge_person_pair

    challenge_path: Path = REPO_ROOT / "evaluation/challenge.jsonl"
    raw_lines = [json.loads(line) for line in challenge_path.read_text(encoding="utf-8").splitlines() if line.strip()]
    items = load_challenge()
    assert len(items) == len(raw_lines) == 367
    person_items = [i for i in items if i["entity_kind"] == "person"]

    all_records: list[PersonMatchInput] = []
    pair_by_item: dict[str, tuple[str, str]] = {}
    ledger_negatives: list[tuple[tuple[str, str], tuple[str, str]]] = []
    for item in person_items:
        left_rec, right_rec = _parse_challenge_person_pair(item)
        all_records.extend((left_rec, right_rec))
        pair_by_item[item["item_id"]] = (left_rec.record_id, right_rec.record_id)
        if item.get("negative_required"):
            ledger_negatives.append(((left_rec.system, left_rec.source_id), (right_rec.system, right_rec.source_id)))

    res_off = PersonMatcher(
        config=MatcherConfig(mode="dedupe_only", enable_community_refinement=False),
        known_negatives=ledger_negatives,
    ).run(all_records)
    res_on = PersonMatcher(
        config=MatcherConfig(mode="dedupe_only", enable_community_refinement=True),
        known_negatives=ledger_negatives,
    ).run(all_records)

    assert res_off.manifest.config_digest != res_on.manifest.config_digest

    for label, res in (("off", res_off), ("on", res_on)):
        cluster_of = {m: cid for cid, members in enumerate(res.clusters) for m in members}
        false_merges = [
            (item["category"], item["item_id"])
            for item in person_items
            if item["expected"] in ("different", "unlabeled")
            and cluster_of[pair_by_item[item["item_id"]][0]] == cluster_of[pair_by_item[item["item_id"]][1]]
        ]
        assert false_merges == [], f"[{label}] False merges on challenge.jsonl: {false_merges}"

        multi_icpsr = [i for i in person_items if i["category"] == "hard-positive:multi-icpsr"]
        assert sum(
            1
            for item in multi_icpsr
            if cluster_of[pair_by_item[item["item_id"]][0]] == cluster_of[pair_by_item[item["item_id"]][1]]
        ) == len(multi_icpsr)

        name_fmt = [i for i in person_items if i["category"] == "hard-positive:dime-name-format"]
        assert sum(
            1
            for item in name_fmt
            if cluster_of[pair_by_item[item["item_id"]][0]] == cluster_of[pair_by_item[item["item_id"]][1]]
        ) >= 6
