-- Two-Tier Progressive Hub-Capped Balanced Bidirectional BFS over graph_nodes + graph_topology.
-- Default (include_assumed_open := false) traverses ONLY strict_links: (flags & 64) <> 0
--   (is_current AND NOT conflict AND NOT cycle_quarantined AND NOT assumed_open).
-- Opt-in (include_assumed_open := true) traverses links: (flags & 32) <> 0
--   (is_current AND NOT conflict AND NOT cycle_quarantined).
-- NEVER traverses conflict (bit 4) or cycle_quarantined (bit 3) edges.
-- Hub-capping & conduit-exclusion rule:
--   Allow ARRIVAL at and DEPARTURE from any hub or conduit (src/dst); BLOCK expansion THROUGH
--   intermediate nodes exceeding hub_cap, and in Tier 1 ALSO block expansion THROUGH tagged
--   conduits (hub_class IN ('daf_conduit', 'gov_chamber', 'registered_agent', 'fund_custodian')).
-- Tier 1: hub_cap = 250 + conduit-free (strict institutional ties).
-- Tier 2 fallback (only if Tier 1 empty): hub_cap = 5000 (permits tagged conduits up to cap and
--   surfaces conduit_hop_count + conduit_hub_classes telemetry).
-- Parameterized intermediate-node hub penalty (hub_penalty_mode):
--   '0' / 'none'  -> 0.0 (unweighted shortest path; Tier-1 hard hub cap only)
--   'log'         -> log2(greatest(deg, 2))  (default; backward-compatible)
--   '0.5' / 'sqrt'-> sqrt(1.0 + greatest(deg, 1))
--   '1.0' / 'ra'  -> (1.0 + greatest(deg, 1))::DOUBLE
CREATE OR REPLACE TEMP MACRO six_degrees(
    src_entity_id,
    dst_entity_id,
    max_hops := 6,
    include_assumed_open := false,
    tier1_hub_cap := 250,
    tier2_hub_cap := 5000,
    max_paths := 5,
    hub_penalty_mode := 'log'
) AS TABLE
WITH RECURSIVE
mode_check AS (
    SELECT CASE lower(trim(hub_penalty_mode))
        WHEN '0' THEN '0'
        WHEN 'none' THEN '0'
        WHEN 'log' THEN 'log'
        WHEN '0.5' THEN '0.5'
        WHEN 'sqrt' THEN '0.5'
        WHEN '1.0' THEN '1.0'
        WHEN 'ra' THEN '1.0'
        ELSE error('Unsupported hub_penalty_mode: ' || coalesce(CAST(hub_penalty_mode AS VARCHAR), 'NULL'))
    END AS mode
),
flag_check AS (
    SELECT CASE
        WHEN coalesce(sum(CASE WHEN flags IS NULL OR (flags & 128) <> 0 THEN 1 ELSE 0 END), 0) > 0
        THEN error('graph_topology.flags has NULL or reserved bit7 set')
        ELSE 0
    END AS ok
    FROM graph_topology
),
endpoints AS (
    SELECT
        (SELECT node_idx FROM graph_nodes WHERE entity_id = src_entity_id LIMIT 1) AS s_idx,
        (SELECT node_idx FROM graph_nodes WHERE entity_id = dst_entity_id LIMIT 1) AS t_idx
),
deg AS (
    SELECT
        node_idx,
        d,
        hub_class,
        hub_class IN ('daf_conduit', 'gov_chamber', 'registered_agent', 'fund_custodian') AS is_conduit,
        CASE m.mode
            WHEN '0' THEN 0.0::DOUBLE
            WHEN 'log' THEN log2(greatest(d, 2))::DOUBLE
            WHEN '0.5' THEN sqrt(1.0 + greatest(d, 1))::DOUBLE
            WHEN '1.0' THEN (1.0 + greatest(d, 1))::DOUBLE
        END AS node_cost
    FROM (
        SELECT
            node_idx,
            CASE WHEN include_assumed_open THEN link_degree ELSE strict_degree END AS d,
            coalesce(
                to_json(struct_pack(*COLUMNS(c -> c IN ('node_idx', 'hub_class'))))->>'hub_class',
                'none'
            ) AS hub_class
        FROM graph_nodes
    ) gn
    CROSS JOIN mode_check m
),
undirected AS (
    SELECT u, v, edge_idx, rel_type_id, dir
    FROM (
        SELECT src_idx AS u, dst_idx AS v, edge_idx, rel_type_id, 1::TINYINT AS dir
        FROM graph_topology
        WHERE (CASE WHEN include_assumed_open THEN (flags & 32) <> 0 ELSE (flags & 64) <> 0 END)
          AND (flags & 156) = 0
        UNION ALL
        SELECT dst_idx AS u, src_idx AS v, edge_idx, rel_type_id, -1::TINYINT AS dir
        FROM graph_topology
        WHERE (CASE WHEN include_assumed_open THEN (flags & 32) <> 0 ELSE (flags & 64) <> 0 END)
          AND (flags & 156) = 0
    )
    WHERE u <> v
    QUALIFY row_number() OVER (PARTITION BY u, v ORDER BY edge_idx ASC) = 1
),
-- Tiered search: tier 1 (hub_cap = tier1_hub_cap, conduit-free), tier 2 (hub_cap = tier2_hub_cap)
tiers(tier, hub_cap) AS (VALUES (1, tier1_hub_cap), (2, tier2_hub_cap)),
-- Forward half-frontier: depth 0..floor(max_hops / 2)
fwd(tier, hub_cap, node, target_node, depth, path_nodes, path_edges, path_dirs, hub_cost, path_conduits) AS (
    SELECT
        t.tier,
        t.hub_cap,
        e.s_idx,
        e.t_idx,
        0,
        [e.s_idx],
        []::INT[],
        []::TINYINT[],
        0.0::DOUBLE,
        []::VARCHAR[]
    FROM endpoints e
    CROSS JOIN tiers t
    CROSS JOIN mode_check
    CROSS JOIN flag_check
    WHERE e.s_idx IS NOT NULL AND e.t_idx IS NOT NULL AND max_hops >= 0 AND max_paths > 0
    UNION ALL
    SELECT
        f.tier,
        f.hub_cap,
        a.v,
        f.target_node,
        f.depth + 1,
        list_append(f.path_nodes, a.v),
        list_append(f.path_edges, a.edge_idx),
        list_append(f.path_dirs, a.dir),
        f.hub_cost + CASE WHEN f.depth > 0 THEN du.node_cost ELSE 0.0 END,
        CASE
            WHEN f.depth > 0 AND du.is_conduit THEN list_append(f.path_conduits, du.hub_class)
            ELSE f.path_conduits
        END
    FROM fwd f
    JOIN deg du ON du.node_idx = f.node
    JOIN undirected a ON a.u = f.node
    WHERE f.depth < (max_hops // 2)
      AND f.node <> f.target_node
      AND (f.depth = 0 OR (du.d <= f.hub_cap AND (f.tier > 1 OR NOT du.is_conduit)))
      AND NOT list_contains(f.path_nodes, a.v)
),
-- Backward half-frontier: depth 0..ceil(max_hops / 2)
bwd(tier, hub_cap, node, source_node, depth, path_nodes, path_edges, path_dirs, hub_cost, path_conduits) AS (
    SELECT
        t.tier,
        t.hub_cap,
        e.t_idx,
        e.s_idx,
        0,
        [e.t_idx],
        []::INT[],
        []::TINYINT[],
        0.0::DOUBLE,
        []::VARCHAR[]
    FROM endpoints e
    CROSS JOIN tiers t
    CROSS JOIN mode_check
    WHERE e.s_idx IS NOT NULL AND e.t_idx IS NOT NULL AND max_hops >= 0 AND max_paths > 0
    UNION ALL
    SELECT
        b.tier,
        b.hub_cap,
        a.v,
        b.source_node,
        b.depth + 1,
        list_append(b.path_nodes, a.v),
        list_append(b.path_edges, a.edge_idx),
        list_append(b.path_dirs, (-a.dir)::TINYINT),
        b.hub_cost + CASE WHEN b.depth > 0 THEN du.node_cost ELSE 0.0 END,
        CASE
            WHEN b.depth > 0 AND du.is_conduit THEN list_append(b.path_conduits, du.hub_class)
            ELSE b.path_conduits
        END
    FROM bwd b
    JOIN deg du ON du.node_idx = b.node
    JOIN undirected a ON a.u = b.node
    WHERE b.depth < (max_hops - (max_hops // 2))
      AND b.node <> b.source_node
      AND (b.depth = 0 OR (du.d <= b.hub_cap AND (b.tier > 1 OR NOT du.is_conduit)))
      AND NOT list_contains(b.path_nodes, a.v)
),
meets AS (
    SELECT
        f.tier,
        f.depth + b.depth AS hops,
        f.hub_cost + b.hub_cost
            + CASE WHEN f.depth > 0 AND b.depth > 0 THEN dm.node_cost ELSE 0.0 END AS path_weight,
        list_concat(f.path_nodes, list_reverse(b.path_nodes)[2:]) AS node_indices,
        list_concat(f.path_edges, list_reverse(b.path_edges)) AS edge_indices,
        list_concat(f.path_dirs, list_reverse(b.path_dirs)) AS edge_dirs,
        list_concat(
            list_concat(
                f.path_conduits,
                CASE WHEN f.depth > 0 AND b.depth > 0 AND dm.is_conduit THEN [dm.hub_class] ELSE []::VARCHAR[] END
            ),
            list_reverse(b.path_conduits)
        ) AS conduit_hub_classes
    FROM fwd f
    JOIN bwd b ON b.tier = f.tier AND b.node = f.node
    JOIN deg dm ON dm.node_idx = f.node
    WHERE f.depth + b.depth <= max_hops
      AND (f.depth = 0 OR b.depth = 0 OR (dm.d <= f.hub_cap AND (f.tier > 1 OR NOT dm.is_conduit)))
      AND len(list_intersect(f.path_nodes[:-2], b.path_nodes[:-2])) = 0
),
best_tier AS (SELECT min(tier) AS chosen_tier FROM meets)
SELECT
    tier,
    hops,
    path_weight,
    node_indices,
    edge_indices,
    edge_dirs,
    len(conduit_hub_classes)::INT AS conduit_hop_count,
    conduit_hub_classes
FROM meets, best_tier
WHERE tier = chosen_tier
QUALIFY row_number() OVER (PARTITION BY node_indices ORDER BY edge_indices ASC) = 1
ORDER BY hops ASC, round(path_weight, 12) ASC, node_indices ASC
LIMIT greatest(max_paths, 0);
