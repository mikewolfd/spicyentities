"""Build the directed entity network, compact CSR Parquet, and Six-Degrees BiBFS (ss-yceh).

`links` is the current, undisputed graph (including E5 `assumed_open` SEC roles labeled via
`certainty`). `strict_links` is the opt-in view excluding `assumed_open` inferences.
`entity_facts` retains the complete evidence, including historical and disputed assertions.
The views share the same compressed sparse row (CSR) tables. Never infer a reverse assertion.
"""

from __future__ import annotations

import argparse
from collections import defaultdict
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
import heapq
import json
import math
import os
from pathlib import Path
import re
import sys
import tempfile
from hashlib import sha256
from typing import Any
import weakref

import duckdb
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

from . import ddk_sidecar, publish_public
from .guards import _sql_key
from .paths import REPO_ROOT

# Child -> parent. Register new ownership predicates here so cycles spanning
# multiple sources are caught together. Other relationships can be reciprocal.
# Derived alpha-ICON ultimate_controller rows live strictly in
# derived_ultimate_controllers.parquet and never enter projected_relationships
# or csr_edges.
PARENT_PREDICATES = (
    "ultimate_parent",
    "gleif_direct_parent",
    "gleif_ultimate_parent",
    "ror_parent_of",
    "pudl_ex21_subsidiary_of",
)

RELATIONSHIP_FAMILIES: tuple[str, ...] = (
    "lobbying_fara",
    "boards_leadership",
    "ownership_control",
    "sanctions_exclusions",
    "revolving_door_hearings",
)
GRAPH_FAMILY_SHARDS_DIR = "graph"
FAMILY_SHARD_MAX_BYTES = 64 * 1024 * 1024  # Aligned with 64 MiB v2 shard cap (Wave C ownership_control ~18 MiB)

_FAMILY_PREDICATES: Mapping[str, frozenset[str]] = {
    "lobbying_fara": frozenset(
        {
            "lobbies_for",
            "lobbyist_at",
            "lobbied_for",
            "affiliated_organization",
            "foreign_entity_interest",
            "fara_represents_principal",
            "fara_agent_at",
            "fara_agent_for",
            "fara_foreign_principal",
            "fara_registered_for",
            "represents_foreign_principal",
            "oira_meeting_with",
            # Wave C lobbying_fara predicates
            "lobbied_agency",
            "lobbyist_conviction_recorded",
            "commented_on_agency",
            "represented_commenter",
            "filed_at_fcc",
            "represented_before_fcc",
            "lobbyist_connected_pac",
            "state_lobbies_for",
            "state_lobbyist_at",
            "state_lobbied_bill",
            "lobbied_bill_sponsored_by",
            "sponsored_official_travel",
        }
    ),
    "boards_leadership": frozenset(
        {
            "director_of",
            "officer_of",
            "insider_other_role_of",
            "former_insider_role_of",
            "nonprofit_officer_or_director_of",
            "political_org_director_of",
            "fiduciary_of",
            "employed_by",
            "executive_of",
            "board_member_of",
            "trustee_of",
            "chair_of",
            "member_of",
            "state_corporate_manager_of",
            "cms_managing_control_of",
            "sec_13f_manager_of",
            "sec_ncen_adviser_of",
            "principal_campaign_committee",
            "authorized_committee",
            "joint_fundraising_participant",
            "leadership_pac_sponsor",
            "linked_candidate_committee",
            "connected_organization",
            "affiliated_committee",
            # Wave C boards_leadership predicates
            "supports_candidate",
            "opposes_candidate",
            "electioneering_about_candidate",
        }
    ),
    "ownership_control": frozenset(
        {
            "ultimate_parent",
            "gleif_direct_parent",
            "gleif_ultimate_parent",
            "gleif_fund_managed_by",
            "gleif_subfund_of",
            "pudl_ex21_subsidiary_of",
            "ror_parent_of",
            "ror_successor_of",
            "subsidiary_of",
            "owned_by",
            "majority_owned_by",
            "parent_of",
            "ten_percent_owner_of",
            "beneficial_owner_of",
            "controlled_by_exempt_org",
            "affiliated_exempt_org",
            "fiscally_sponsored_by",
            "related_taxable_org",
            "cms_direct_owner_of",
            "cms_indirect_owner_of",
            "cms_chow_successor_of",
            "cms_ma_parent_of",
            "sec_adv_direct_owner_of",
            "sec_adv_indirect_owner_of",
            "epa_tri_parent_of",
            "state_charter_merged_into",
            # Wave C ownership_control predicates
            "granted_to",
            "pharma_payment_to_hospital",
            "manufactures_covered_drug",
            "paid_vendor",
            "election_vendor_paid_by",
        }
    ),
    "sanctions_exclusions": frozenset(
        {
            "ofac_related_to",
            "excluded_by_agency",
            "sanctioned_by",
            "excluded_by",
            "debarred_by",
            "ofac_sdn",
            "sam_exclusion",
            "blocked_by",
            "designated_by",
            # Wave C sanctions_exclusions predicates
            "fec_enforcement_respondent",
            "protested_procurement_at",
        }
    ),
    "revolving_door_hearings": frozenset(
        {
            "former_official_of",
            "appointed_to",
            "appointed_by",
            "judge_of",
            "committee_member",
            "testified_representing",
            "listed_affiliation_at_hearing",
            "state_legislator_in",
            "state_chamber_of",
            "leases_facility_from",
            # Wave C revolving_door_hearings predicates
            "educated_at",
            "panel_colleague_of",
            "litigated_in_court",
            "law_firm_appeared_in_court",
            "state_official_dual_employment",
        }
    ),
}


def classify_relationship_family(rel_type: str) -> str | None:
    """Classify a standing ``relationship_type`` into one of the 5 canonical CSR families (or ``None``).

    Aligned 57/57 with ``spicy_regs.spicyentities_power_tools.RELATIONSHIP_FAMILY_PREDICATES``.
    """
    norm = rel_type.strip().lower()
    for family in RELATIONSHIP_FAMILIES:
        if norm in _FAMILY_PREDICATES[family]:
            return family
    if norm.startswith(("fara_", "lobby")):
        return "lobbying_fara"
    if any(tok in norm for tok in ("sanction", "exclusion", "excluded", "debar", "ofac")):
        return "sanctions_exclusions"
    if any(tok in norm for tok in ("owner", "parent", "subsidiary", "chow")):
        return "ownership_control"
    if any(tok in norm for tok in ("director", "officer", "manager", "fiduciary", "trustee", "chair")):
        return "boards_leadership"
    return None

PUBLICATION_V2_SCHEMA_VERSION = "spicyentities.publication.v2"
GRAPH_SCHEMA_VERSION = "1"
SIX_DEGREES_SQL_PATH = REPO_ROOT / "sql" / "six_degrees.sql"

# Edge flags bitmask (graph_topology.parquet `flags: uint8`)
FLAG_IS_CURRENT = 1          # bit0
FLAG_ASSUMED_OPEN = 2        # bit1
FLAG_SOURCE_CONFLICT = 4     # bit2
FLAG_CYCLE_QUARANTINED = 8   # bit3
FLAG_CONFLICT = 16           # bit4 (bit2 | bit3)
FLAG_IS_LINK = 32            # bit5 (bit0 & !bit4)
FLAG_IS_STRICT_LINK = 64     # bit6 (bit5 & !bit1)

_HEX64_RE = re.compile(r"^[0-9a-f]{64}$")
_SAFE_PART_SEGMENT_RE = re.compile(r"^[A-Za-z0-9._=-]{1,128}$")
_REQUIRED_GRAPH_TABLES = ("projected_relationships", "people", "organizations")

GRAPH_TOPOLOGY_SCHEMA = pa.schema(
    [
        pa.field("edge_idx", pa.int32(), nullable=False),
        pa.field("src_idx", pa.int32(), nullable=False),
        pa.field("dst_idx", pa.int32(), nullable=False),
        pa.field("rel_type_id", pa.int16(), nullable=False),
        pa.field("flags", pa.uint8(), nullable=False),
        pa.field("valid_from", pa.date32(), nullable=True),
        pa.field("valid_through", pa.date32(), nullable=True),
        pa.field("episode_count", pa.int32(), nullable=False),
    ]
)

GRAPH_NODES_SCHEMA = pa.schema(
    [
        pa.field("node_idx", pa.int32(), nullable=False),
        pa.field("node", pa.string(), nullable=False),
        pa.field("entity_id", pa.string(), nullable=False),
        pa.field("entity_kind", pa.int8(), nullable=False),
        pa.field("out_offset", pa.int32(), nullable=False),
        pa.field("out_degree", pa.int32(), nullable=False),
        pa.field("in_degree", pa.int32(), nullable=False),
        pa.field("link_degree", pa.int32(), nullable=False),
        pa.field("strict_degree", pa.int32(), nullable=False),
        pa.field("canonical_name", pa.string(), nullable=False),
    ]
)

_CSR_ROW_GROUP_SIZE = 65_536
_CSR_ZSTD_LEVEL = 6
_INT32_MAX = (1 << 31) - 1
_INT16_MAX = (1 << 15) - 1


@dataclass(frozen=True, slots=True)
class _GraphTablePartPin:
    """One verified Parquet part pin from a v1 or v2 publication manifest."""

    part_id: str
    local_path: Path | None
    sha256: str
    size: int
    rows: int
    partition_values: Mapping[str, str] = field(default_factory=dict)


@dataclass(frozen=True, slots=True)
class _GraphTablePin:
    """Unified single-part (v1) or multi-part (v2) public table pin."""

    table_name: str
    sha256: str
    size: int
    rows: int
    audience: str
    parts: tuple[_GraphTablePartPin, ...]
    partition_keys: tuple[str, ...] = ()
    local_path: Path | None = None


@dataclass(frozen=True, slots=True)
class _LoadedPublicRelease:
    """Unified validated local publication release supporting v1 and v2 manifests."""

    schema_version: str
    release_id: str
    lock_sha256: str
    published_at: str
    tables: Mapping[str, _GraphTablePin]


def _is_non_bool_int(value: Any) -> bool:
    return isinstance(value, int) and not isinstance(value, bool)


def _safe_v2_rel_path(raw: Any, *, label: str) -> str:
    """Validate a relative path inside public_dir (allows Hive key=value segments, bans traversal)."""
    if not isinstance(raw, str) or not raw.strip():
        raise ValueError(f"{label}: missing relative path")
    if "\x00" in raw or "\\" in raw or raw.startswith("/") or raw.endswith("/"):
        raise ValueError(f"{label}: unsafe relative path {raw!r}")
    segments = raw.split("/")
    for seg in segments:
        if seg in ("", ".", "..") or not _SAFE_PART_SEGMENT_RE.fullmatch(seg):
            raise ValueError(f"{label}: invalid path segment {seg!r} in {raw!r}")
    return raw


def _is_forbidden_table_name(name: str) -> bool:
    low = name.strip().lower()
    alt = low.replace("-", "_")
    if low in ddk_sidecar.FORBIDDEN_SIDECAR_NAMES or alt in ddk_sidecar.FORBIDDEN_SIDECAR_NAMES:
        return True
    if low in publish_public.FORBIDDEN_INTERNAL_TABLES or alt in publish_public.FORBIDDEN_INTERNAL_TABLES:
        return True
    return any(
        low.startswith(pref) or alt.startswith(pref)
        for pref in publish_public.FORBIDDEN_TABLE_PREFIXES
    )


def _parse_local_publication_v2(manifest: Mapping[str, Any], *, public_dir: Path) -> _LoadedPublicRelease:
    """Fail-closed local parser for `spicyentities.publication.v2` with multi-part `parts[]`."""
    if not isinstance(manifest, Mapping):
        raise ValueError("publication.v2.json must be a JSON object")
    if manifest.get("schemaVersion") != PUBLICATION_V2_SCHEMA_VERSION:
        raise ValueError(
            f"Unsupported publication schemaVersion {manifest.get('schemaVersion')!r}; "
            f"expected {PUBLICATION_V2_SCHEMA_VERSION!r}"
        )
    audit = manifest.get("privacyAudit")
    if not isinstance(audit, Mapping) or audit.get("passed") is not True:
        raise ValueError(
            "Fail-closed privacy refusal: publication.v2.json is missing privacyAudit.passed == true"
        )
    release_id = manifest.get("releaseId")
    lock_sha256 = manifest.get("lockSha256")
    published_at = manifest.get("publishedAt")
    if not isinstance(release_id, str) or not release_id.strip():
        raise ValueError("publication.v2.json missing valid releaseId")
    if not isinstance(lock_sha256, str) or not _HEX64_RE.fullmatch(lock_sha256):
        raise ValueError(f"publication.v2.json has invalid lockSha256: {lock_sha256!r}")
    if not isinstance(published_at, str) or not published_at.strip():
        raise ValueError("publication.v2.json missing valid publishedAt")

    raw_tables = manifest.get("tables")
    if not isinstance(raw_tables, Mapping) or not raw_tables:
        raise ValueError("publication.v2.json missing non-empty tables mapping")

    for name in sorted(raw_tables):
        if _is_forbidden_table_name(str(name)):
            raise ValueError(
                f"Fail-closed privacy refusal: forbidden internal table {name!r} in publication.v2.json"
            )

    missing_required = [name for name in _REQUIRED_GRAPH_TABLES if name not in raw_tables]
    if missing_required:
        raise ValueError(
            f"publication.v2.json is missing required graph table(s): {', '.join(missing_required)}"
        )

    resolved_public_dir = public_dir.resolve(strict=True)
    parsed_tables: dict[str, _GraphTablePin] = {}

    for name, entry in raw_tables.items():
        if not isinstance(entry, Mapping):
            raise ValueError(f"{name}: table entry must be a JSON object")
        audience = entry.get("audience")
        if audience != "publishable":
            raise ValueError(
                f"Fail-closed privacy refusal: table {name!r} has audience={audience!r}, expected 'publishable'"
            )
        t_rows = entry.get("rows")
        t_bytes = entry.get("bytes")
        if not _is_non_bool_int(t_rows) or t_rows < 0:
            raise ValueError(f"{name}: invalid row count {t_rows!r}")
        if not _is_non_bool_int(t_bytes) or t_bytes <= 0:
            raise ValueError(f"{name}: invalid byte size {t_bytes!r}")

        raw_pkeys = entry.get("partitionKeys", [])
        if not isinstance(raw_pkeys, list) or not all(isinstance(k, str) for k in raw_pkeys):
            raise ValueError(f"{name}: partitionKeys must be a list of strings")
        if len(set(raw_pkeys)) != len(raw_pkeys):
            raise ValueError(f"{name}: duplicate key in partitionKeys {raw_pkeys!r}")
        partition_keys = tuple(raw_pkeys)
        expected_pkey_set = set(partition_keys)

        raw_parts = entry.get("parts")
        if not isinstance(raw_parts, list) or not raw_parts:
            raise ValueError(f"{name}: publication.v2 table must declare non-empty parts[]")

        seen_part_ids: set[str] = set()
        seen_paths: set[str] = set()
        seen_pvals: set[tuple[tuple[str, str], ...]] = set()
        parts: list[_GraphTablePartPin] = []
        for idx, part in enumerate(raw_parts):
            if not isinstance(part, Mapping):
                raise ValueError(f"{name}.parts[{idx}]: part entry must be a JSON object")
            part_id = part.get("partId")
            if not isinstance(part_id, str) or not part_id.strip():
                raise ValueError(f"{name}.parts[{idx}]: missing partId")
            if part_id in seen_part_ids:
                raise ValueError(f"{name}: duplicate partId {part_id!r} across parts[]")
            seen_part_ids.add(part_id)
            p_sha = part.get("sha256")
            if not isinstance(p_sha, str) or not _HEX64_RE.fullmatch(p_sha):
                raise ValueError(f"{name}.parts[{idx}]: invalid sha256 {p_sha!r}")
            p_bytes = part.get("bytes")
            p_rows = part.get("rows")
            if not _is_non_bool_int(p_bytes) or p_bytes <= 0:
                raise ValueError(f"{name}.parts[{idx}]: invalid byte size {p_bytes!r}")
            if not _is_non_bool_int(p_rows) or p_rows < 0:
                raise ValueError(f"{name}.parts[{idx}]: invalid row count {p_rows!r}")

            raw_pvals = part.get("partitionValues", {})
            if not isinstance(raw_pvals, Mapping):
                raise ValueError(f"{name}.parts[{idx}]: partitionValues must be a JSON object")
            pvals = {str(k): str(v) for k, v in raw_pvals.items()}
            if partition_keys and set(pvals.keys()) != expected_pkey_set:
                raise ValueError(
                    f"{name}.parts[{idx}]: partitionValues keys {sorted(pvals)} != partitionKeys {sorted(expected_pkey_set)}"
                )
            pval_key = tuple(sorted(pvals.items()))
            if pval_key in seen_pvals:
                raise ValueError(f"{name}: duplicate partitionValues {pvals!r} across parts[]")
            seen_pvals.add(pval_key)

            rel_path = _safe_v2_rel_path(part.get("path"), label=f"{name}.parts[{idx}].path")
            if rel_path in seen_paths:
                raise ValueError(f"{name}: duplicate path {rel_path!r} across parts[]")
            seen_paths.add(rel_path)
            cand = (resolved_public_dir / rel_path).resolve()
            if not cand.is_relative_to(resolved_public_dir):
                raise ValueError(f"{name}.parts[{idx}]: local path escapes public_dir: {rel_path!r}")
            local_path = cand if cand.is_file() else None

            parts.append(
                _GraphTablePartPin(
                    part_id=part_id,
                    local_path=local_path,
                    sha256=p_sha,
                    size=p_bytes,
                    rows=p_rows,
                    partition_values=pvals,
                )
            )

        if sum(p.rows for p in parts) != t_rows:
            raise ValueError(
                f"{name}: sum of part rows ({sum(p.rows for p in parts)}) != table rows ({t_rows})"
            )
        if sum(p.size for p in parts) != t_bytes:
            raise ValueError(
                f"{name}: sum of part bytes ({sum(p.size for p in parts)}) != table bytes ({t_bytes})"
            )

        top_sha = entry.get("sha256")
        if top_sha is not None:
            if not isinstance(top_sha, str) or not _HEX64_RE.fullmatch(top_sha):
                raise ValueError(f"{name}: invalid top-level sha256 {top_sha!r}")
            if len(parts) == 1 and top_sha != parts[0].sha256:
                raise ValueError(f"{name}: top-level sha256 differs from single part sha256")
            table_sha = top_sha
        elif len(parts) == 1:
            table_sha = parts[0].sha256
        else:
            digest_input = "\n".join(f"{p.part_id}:{p.sha256}:{p.size}:{p.rows}" for p in parts)
            table_sha = sha256(digest_input.encode("utf-8")).hexdigest()

        parsed_tables[name] = _GraphTablePin(
            table_name=name,
            sha256=table_sha,
            size=t_bytes,
            rows=t_rows,
            audience=audience,
            parts=tuple(parts),
            partition_keys=partition_keys,
            local_path=parts[0].local_path if len(parts) == 1 else None,
        )

    return _LoadedPublicRelease(
        schema_version=PUBLICATION_V2_SCHEMA_VERSION,
        release_id=release_id,
        lock_sha256=lock_sha256,
        published_at=published_at,
        tables=parsed_tables,
    )


def _wrap_v1_publication(pub: ddk_sidecar.ValidatedPublication) -> _LoadedPublicRelease:
    wrapped_tables: dict[str, _GraphTablePin] = {}
    for name, entry in pub.tables.items():
        part = _GraphTablePartPin(
            part_id="single",
            local_path=entry.local_path,
            sha256=entry.sha256,
            size=entry.size,
            rows=entry.rows,
            partition_values={},
        )
        wrapped_tables[name] = _GraphTablePin(
            table_name=entry.table_name,
            sha256=entry.sha256,
            size=entry.size,
            rows=entry.rows,
            audience="publishable",
            parts=(part,),
            partition_keys=(),
            local_path=entry.local_path,
        )
    return _LoadedPublicRelease(
        schema_version=publish_public.SCHEMA_VERSION,
        release_id=pub.release_id,
        lock_sha256=pub.lock_sha256,
        published_at=pub.published_at,
        tables=wrapped_tables,
    )


def _load_public_release(public_dir: Path) -> _LoadedPublicRelease:
    """Load `publication.v2.json` locally when present; else fall back to `publication.v1.json`."""
    pdir = Path(public_dir).resolve(strict=True)
    v2_path = pdir / "publication.v2.json"
    if v2_path.is_symlink() or v2_path.is_file():
        resolved_v2 = v2_path.resolve()
        if not resolved_v2.is_relative_to(pdir):
            raise ValueError(f"publication.v2.json escapes public_dir: {v2_path!r}")
        if not resolved_v2.is_file():
            raise FileNotFoundError(f"Missing publication.v2.json target: {v2_path}")
        raw = json.loads(resolved_v2.read_text(encoding="utf-8"))
        return _parse_local_publication_v2(raw, public_dir=pdir)
    v1_pub = ddk_sidecar.load_publication_manifest(public_dir=pdir, verify_local_export=False)
    return _wrap_v1_publication(v1_pub)


def _read_verified_parquet_part(
    *,
    table_name: str,
    local_path: Path | None,
    expected_size: int,
    expected_sha256: str,
    expected_rows: int,
    columns: list[str] | None,
) -> pa.Table:
    if local_path is None or not local_path.is_file():
        raise FileNotFoundError(f"Missing local public table {table_name}")
    data = local_path.read_bytes()
    if len(data) != expected_size or sha256(data).hexdigest() != expected_sha256:
        raise ValueError(f"{table_name}: public file does not match its pin")
    read_cols = columns
    drop_audience = False
    if columns is not None and "audience" not in columns:
        read_cols = [*columns, "audience"]
        drop_audience = True
    table = pq.ParquetFile(pa.BufferReader(data)).read(columns=read_cols)
    if table.num_rows != expected_rows:
        raise ValueError(f"{table_name}: row count differs from publication")
    if "audience" not in table.column_names:
        raise ValueError(f"{table_name}: missing audience column")
    if table["audience"].null_count or pc.any(pc.not_equal(table["audience"], "publishable")).as_py():
        raise ValueError(f"{table_name}: non-publishable row")
    if drop_audience:
        table = table.drop(["audience"])
    return table


def _public_table(
    entry: ddk_sidecar.ValidatedPublicTable | _GraphTablePin,
    columns: list[str] | None = None,
) -> pa.Table:
    """Verify only the public inputs we consume, decoding the same bytes we hash."""
    if isinstance(entry, ddk_sidecar.ValidatedPublicTable):
        return _read_verified_parquet_part(
            table_name=entry.table_name,
            local_path=entry.local_path,
            expected_size=entry.size,
            expected_sha256=entry.sha256,
            expected_rows=entry.rows,
            columns=columns,
        )
    if entry.audience != "publishable":
        raise ValueError(f"{entry.table_name}: non-publishable table audience {entry.audience!r}")
    if not entry.parts:
        raise ValueError(f"{entry.table_name}: table has no parts")
    if sum(p.size for p in entry.parts) != entry.size:
        raise ValueError(f"{entry.table_name}: part byte sizes do not sum to table bytes")
    if sum(p.rows for p in entry.parts) != entry.rows:
        raise ValueError(f"{entry.table_name}: part row counts do not sum to table rows")

    part_tables = [
        _read_verified_parquet_part(
            table_name=entry.table_name,
            local_path=part.local_path,
            expected_size=part.size,
            expected_sha256=part.sha256,
            expected_rows=part.rows,
            columns=columns,
        )
        for part in entry.parts
    ]
    combined = (
        part_tables[0]
        if len(part_tables) == 1
        else pa.concat_tables(part_tables, promote_options="none")
    )
    if combined.num_rows != entry.rows:
        raise ValueError(f"{entry.table_name}: row count differs from publication")
    return combined


def _components(adjacency: dict[int, list[int]]) -> dict[int, int]:
    # The pinned RefSpec Atlas builder runs iterative Tarjan and reports only
    # multi-node components. A self-parent is also a cycle in the entity graph.
    from refspec.atlas.vocabulary_pack_build import _iterative_tarjan_sccs

    component = {v: v for v, neighbors in adjacency.items() if v in neighbors}
    for nodes in _iterative_tarjan_sccs(adjacency):
        label = min(nodes)
        component.update(dict.fromkeys(nodes, label))
    return component


def _cycle_edges(con: duckdb.DuckDBPyConnection) -> pa.Table:
    """Audit all assertions and the as-of graph separately, including disputed rows."""
    parents = con.execute(
        """
        SELECT edge_index, src_index, dst_index, is_current FROM numbered
        WHERE kind IN (SELECT unnest(?))
    """,
        [list(PARENT_PREDICATES)],
    ).fetchall()
    all_edges: dict[int, list[int]] = defaultdict(list)
    current_edges: dict[int, list[int]] = defaultdict(list)
    for _, src, dst, current in parents:
        all_edges[src].append(dst)
        if current:
            current_edges[src].append(dst)
    overall = _components(all_edges)
    active = _components(current_edges)

    flags = []
    for edge, src, dst, current in parents:
        # Boundary edges into and out of cyclic components are still sound.
        if src not in overall or overall[src] != overall.get(dst):
            continue
        current_cycle = current and src in active and active[src] == active.get(dst)
        flags.append({"edge_index": edge, "cycle_component": overall[src], "current_cycle": current_cycle})
    return pa.Table.from_pylist(
        flags,
        schema=pa.schema([("edge_index", pa.int64()), ("cycle_component", pa.int64()), ("current_cycle", pa.bool_())]),
    )


def _write_graph(
    con: duckdb.DuckDBPyConnection,
    publication: ddk_sidecar.ValidatedPublication | _LoadedPublicRelease,
    *,
    include_names: bool = False,
) -> None:
    entry = publication.tables["projected_relationships"]
    facts = _public_table(entry)
    violations = publish_public._relationship_statutory_violations(facts, entry.table_name)
    if violations:
        raise ValueError("\n".join(violations))
    for flag in ("is_current", "conflict", "assumed_open"):
        if not pa.types.is_boolean(facts[flag].type) or facts[flag].null_count:
            raise ValueError(f"Expected explicit boolean {flag} on every relationship")
    people_cols = ["person_id", "canonical_name", "audience"] if include_names else ["person_id", "audience"]
    org_cols = ["org_id", "canonical_name", "audience"] if include_names else ["org_id", "audience"]
    con.register("projected", facts)
    con.register("people", _public_table(publication.tables["people"], people_cols))
    con.register("organizations", _public_table(publication.tables["organizations"], org_cols))
    if con.execute(
        """
        SELECT count(DISTINCT relationship_key) <> count(*) OR count(as_of) <> count(*)
            OR count(DISTINCT as_of) > 1 OR count(nullif(trim(relationship_key), '')) <> count(*)
        FROM projected
    """
    ).fetchone()[0]:
        raise ValueError("Expected unique relationship keys and one as_of date")
    if con.execute(
        f"""
        SELECT 1 FROM projected
        WHERE relationship_key IS DISTINCT FROM ({_sql_key()}) LIMIT 1
    """
    ).fetchone():
        raise ValueError("Relationship evidence disagrees with directed source identifiers")
    con.execute(
        """
        CREATE TEMP TABLE endpoints AS
        SELECT row_number() OVER (ORDER BY node) - 1 AS node_index, node FROM (
            SELECT subject_kind || ':' || subject_entity_id AS node FROM projected
            UNION
            SELECT object_kind || ':' || object_entity_id FROM projected
        )
    """
    )
    if con.execute(
        """
        SELECT node FROM endpoints ANTI JOIN (
            SELECT 'person:' || person_id AS node FROM people
            UNION ALL SELECT 'organization:' || org_id FROM organizations
        ) USING(node) LIMIT 1
    """
    ).fetchone():
        raise ValueError("Relationship endpoint outside public people and organizations")
    con.execute(
        """
        CREATE TEMP TABLE numbered AS
        SELECT row_number() OVER (ORDER BY s.node_index, d.node_index, relationship_type, relationship_key) - 1
                AS edge_index,
            s.node_index AS src_index, d.node_index AS dst_index,
            relationship_type AS kind, relationship_key AS evidence, is_current, conflict AS source_conflict,
            as_of, valid_from, valid_through, assumed_open, episode_count, asserted_by, role_detail,
            subject_system, subject_identifier, object_system, object_identifier
        FROM projected
        JOIN endpoints s ON s.node = subject_kind || ':' || subject_entity_id
        JOIN endpoints d ON d.node = object_kind || ':' || object_entity_id
    """
    )
    con.register("cycles", _cycle_edges(con))
    con.execute(
        """
        CREATE TABLE csr_edges AS
        WITH annotated AS (
            SELECT numbered.*, cycle_component, coalesce(current_cycle, false) AS current_cycle,
                cycle_component IS NOT NULL AND (NOT is_current OR current_cycle) AS cycle_quarantined
            FROM numbered LEFT JOIN cycles USING (edge_index)
        )
        SELECT *, source_conflict OR cycle_quarantined AS conflict
        FROM annotated ORDER BY edge_index;

        CREATE TABLE csr_nodes AS
        WITH degrees AS (
            SELECT node_index, node, count(edge_index) AS degree
            FROM endpoints LEFT JOIN csr_edges ON node_index = src_index
            GROUP BY node_index, node
        ), offsets AS (
            SELECT *, sum(degree) OVER (ORDER BY node_index)::BIGINT AS edge_end FROM degrees
        )
        SELECT node_index, node, edge_end - degree AS edge_start, edge_end FROM offsets ORDER BY node_index;

        CREATE VIEW entity_facts AS
        SELECT s.node AS src, d.node AS dst, e.*
        FROM csr_edges e
        JOIN csr_nodes s ON s.node_index = e.src_index
        JOIN csr_nodes d ON d.node_index = e.dst_index;

        CREATE VIEW links AS
        SELECT 'entities' AS network,
            CASE WHEN assumed_open THEN 'assumed_open' ELSE 'verified_current' END AS certainty,
            *
        FROM entity_facts WHERE is_current AND NOT conflict;

        CREATE VIEW strict_links AS
        SELECT * FROM links WHERE NOT assumed_open;

        CREATE VIEW adjacency AS
        SELECT network, src, list(DISTINCT dst ORDER BY dst) AS neighbors FROM links GROUP BY network, src;
    """
    )
    if con.execute("SELECT count(*) FROM entity_facts").fetchone()[0] != entry.rows:
        raise ValueError("Graph lost or duplicated a relationship")
    con.execute(
        """
        CREATE TABLE graph_source AS
        SELECT ? AS release_id, ? AS lock_sha256, ? AS relationships_sha256, ? AS parent_predicates
    """,
        [publication.release_id, publication.lock_sha256, entry.sha256, list(PARENT_PREDICATES)],
    )


def _validate_topology_flags(flags_col: pa.ChunkedArray | pa.Array) -> None:
    """Enforce exact bitmask invariants on `graph_topology.flags` before write."""
    if flags_col.null_count:
        raise ValueError("graph_topology.flags contains nulls")
    if len(flags_col) == 0:
        return
    u8 = flags_col.cast(pa.uint8())
    if pc.any(pc.not_equal(pc.bit_wise_and(u8, pa.scalar(128, type=pa.uint8())), 0)).as_py():
        raise ValueError("graph_topology.flags has reserved bit7 set")

    bit_current = pc.not_equal(pc.bit_wise_and(u8, pa.scalar(FLAG_IS_CURRENT, type=pa.uint8())), 0)
    bit_assumed = pc.not_equal(pc.bit_wise_and(u8, pa.scalar(FLAG_ASSUMED_OPEN, type=pa.uint8())), 0)
    bit_src_or_cyc = pc.not_equal(
        pc.bit_wise_and(u8, pa.scalar(FLAG_SOURCE_CONFLICT | FLAG_CYCLE_QUARANTINED, type=pa.uint8())), 0
    )
    bit_conflict = pc.not_equal(pc.bit_wise_and(u8, pa.scalar(FLAG_CONFLICT, type=pa.uint8())), 0)
    bit_link = pc.not_equal(pc.bit_wise_and(u8, pa.scalar(FLAG_IS_LINK, type=pa.uint8())), 0)
    bit_strict = pc.not_equal(pc.bit_wise_and(u8, pa.scalar(FLAG_IS_STRICT_LINK, type=pa.uint8())), 0)

    if pc.any(pc.not_equal(bit_conflict, bit_src_or_cyc)).as_py():
        raise ValueError("Bitmask invariant violated: (flags & 16) != 0 must match (flags & 12) != 0")
    expected_link = pc.and_(bit_current, pc.invert(bit_conflict))
    if pc.any(pc.not_equal(bit_link, expected_link)).as_py():
        raise ValueError(
            "Bitmask invariant violated: (flags & 32) != 0 must match (flags & 1) != 0 and (flags & 16) == 0"
        )
    expected_strict = pc.and_(bit_link, pc.invert(bit_assumed))
    if pc.any(pc.not_equal(bit_strict, expected_strict)).as_py():
        raise ValueError(
            "Bitmask invariant violated: (flags & 64) != 0 must match (flags & 32) != 0 and (flags & 2) == 0"
        )


def export_csr_parquet(
    public_dir: Path,
    output_dir: Path,
    *,
    emit_family_shards: bool = True,
    max_family_shard_bytes: int = FAMILY_SHARD_MAX_BYTES,
) -> dict[str, Any]:
    """Export compact CSR `graph_topology.parquet`, `graph_nodes.parquet`, and optional family-pruned CSR shards.

    Shares `_write_graph()` and `_cycle_edges()` so Tarjan SCC quarantine, `source_conflict`,
    `assumed_open`, `links`, and `strict_links` semantics are guaranteed identical to DuckDB builds.
    """
    resolved_out = Path(output_dir).resolve()
    if resolved_out.is_relative_to(REPO_ROOT):
        raise ValueError("Write CSR Parquet artifacts outside the source repository")
    release = _load_public_release(public_dir)

    with duckdb.connect(":memory:", config={"threads": 2, "enable_external_access": False}) as con:
        _write_graph(con, release, include_names=True)

        edge_count, node_count = con.execute(
            "SELECT (SELECT count(*) FROM csr_edges), (SELECT count(*) FROM csr_nodes)"
        ).fetchone()
        if edge_count > _INT32_MAX or node_count > _INT32_MAX:
            raise ValueError(f"Graph exceeds int32 CSR limits (nodes={node_count}, edges={edge_count})")
        bad_ep = con.execute(
            "SELECT count(*) FROM csr_edges WHERE episode_count IS NULL OR episode_count < 1 OR episode_count > ?",
            [_INT32_MAX],
        ).fetchone()[0]
        if bad_ep:
            raise ValueError("Expected non-null positive int32 episode_count on every relationship")

        as_of_row = con.execute("SELECT min(as_of) FROM csr_edges").fetchone()
        as_of_val = as_of_row[0] if as_of_row and as_of_row[0] is not None else None
        as_of_str = as_of_val.isoformat() if as_of_val is not None else ""

        vocab = [row[0] for row in con.execute("SELECT DISTINCT kind FROM csr_edges ORDER BY kind").fetchall()]
        if len(vocab) > _INT16_MAX:
            raise ValueError(f"Relationship type vocabulary exceeds int16 limit ({len(vocab)})")
        vocab_table = pa.table(
            {
                "kind": pa.array(vocab, type=pa.string()),
                "rel_type_id": pa.array(range(len(vocab)), type=pa.int16()),
            }
        )
        con.register("rel_type_vocab", vocab_table)

        con.execute(
            """
            CREATE TEMP TABLE csr_topology AS
            SELECT
                e.edge_index::INT AS edge_idx,
                e.src_index::INT AS src_idx,
                e.dst_index::INT AS dst_idx,
                v.rel_type_id::SMALLINT AS rel_type_id,
                (
                    (CASE WHEN e.is_current THEN 1 ELSE 0 END)
                    | (CASE WHEN e.assumed_open THEN 2 ELSE 0 END)
                    | (CASE WHEN e.source_conflict THEN 4 ELSE 0 END)
                    | (CASE WHEN e.cycle_quarantined THEN 8 ELSE 0 END)
                    | (CASE WHEN e.conflict THEN 16 ELSE 0 END)
                    | (CASE WHEN e.is_current AND NOT e.conflict THEN 32 ELSE 0 END)
                    | (CASE WHEN e.is_current AND NOT e.conflict AND NOT e.assumed_open THEN 64 ELSE 0 END)
                )::UTINYINT AS flags,
                e.valid_from::DATE AS valid_from,
                e.valid_through::DATE AS valid_through,
                e.episode_count::INT AS episode_count
            FROM csr_edges e
            JOIN rel_type_vocab v ON v.kind = e.kind
            ORDER BY src_idx ASC, dst_idx ASC, rel_type_id ASC, edge_idx ASC
        """
        )

        # Verify CSR dense ordering invariant before exporting.
        if con.execute(
            """
            SELECT count(*) FROM (
                SELECT edge_idx, (row_number() OVER () - 1)::INT AS pos FROM csr_topology
            ) WHERE edge_idx <> pos
        """
        ).fetchone()[0]:
            raise ValueError("CSR topology ordering disagreed with dense edge_idx 0..E-1")

        topo_meta = {
            b"spicyentities.graph_schema_version": GRAPH_SCHEMA_VERSION.encode("utf-8"),
            b"spicyentities.release_id": release.release_id.encode("utf-8"),
            b"spicyentities.lock_sha256": release.lock_sha256.encode("utf-8"),
            b"spicyentities.as_of": as_of_str.encode("utf-8"),
            b"spicyentities.rel_type_vocab": json.dumps(vocab).encode("utf-8"),
            b"spicyentities.parent_predicates": json.dumps(list(PARENT_PREDICATES)).encode("utf-8"),
        }
        topo_raw = con.execute("SELECT * FROM csr_topology").to_arrow_table()
        topo_table = topo_raw.cast(GRAPH_TOPOLOGY_SCHEMA).replace_schema_metadata(topo_meta)
        _validate_topology_flags(topo_table["flags"])

        nodes_raw = con.execute(
            """
            WITH in_deg AS (
                SELECT dst_idx AS node_idx, count(*)::INT AS in_degree
                FROM csr_topology
                GROUP BY dst_idx
            ),
            link_deg AS (
                SELECT u AS node_idx, count(*)::INT AS link_degree
                FROM (
                    SELECT src_idx AS u FROM csr_topology WHERE (flags & 32) <> 0
                    UNION ALL
                    SELECT dst_idx AS u FROM csr_topology WHERE (flags & 32) <> 0
                )
                GROUP BY u
            ),
            strict_deg AS (
                SELECT u AS node_idx, count(*)::INT AS strict_degree
                FROM (
                    SELECT src_idx AS u FROM csr_topology WHERE (flags & 64) <> 0
                    UNION ALL
                    SELECT dst_idx AS u FROM csr_topology WHERE (flags & 64) <> 0
                )
                GROUP BY u
            ),
            entity_names AS (
                SELECT
                    'person:' || person_id AS node,
                    person_id AS entity_id,
                    0::TINYINT AS entity_kind,
                    coalesce(canonical_name, '') AS canonical_name
                FROM people
                UNION ALL
                SELECT
                    'organization:' || org_id AS node,
                    org_id AS entity_id,
                    1::TINYINT AS entity_kind,
                    coalesce(canonical_name, '') AS canonical_name
                FROM organizations
            )
            SELECT
                n.node_index::INT AS node_idx,
                n.node::VARCHAR AS node,
                en.entity_id::VARCHAR AS entity_id,
                en.entity_kind::TINYINT AS entity_kind,
                n.edge_start::INT AS out_offset,
                (n.edge_end - n.edge_start)::INT AS out_degree,
                coalesce(i.in_degree, 0)::INT AS in_degree,
                coalesce(ld.link_degree, 0)::INT AS link_degree,
                coalesce(sd.strict_degree, 0)::INT AS strict_degree,
                en.canonical_name::VARCHAR AS canonical_name
            FROM csr_nodes n
            JOIN entity_names en ON en.node = n.node
            LEFT JOIN in_deg i ON i.node_idx = n.node_index
            LEFT JOIN link_deg ld ON ld.node_idx = n.node_index
            LEFT JOIN strict_deg sd ON sd.node_idx = n.node_index
            ORDER BY n.node_index ASC
        """
        ).to_arrow_table()
        if nodes_raw.num_rows != node_count:
            raise ValueError(
                f"CSR node join mismatch: expected {node_count} nodes, got {nodes_raw.num_rows}"
            )
        nodes_meta = {
            b"spicyentities.graph_schema_version": GRAPH_SCHEMA_VERSION.encode("utf-8"),
            b"spicyentities.release_id": release.release_id.encode("utf-8"),
            b"spicyentities.lock_sha256": release.lock_sha256.encode("utf-8"),
            b"spicyentities.as_of": as_of_str.encode("utf-8"),
        }
        nodes_table = nodes_raw.cast(GRAPH_NODES_SCHEMA).replace_schema_metadata(nodes_meta)

        link_edge_count, strict_link_edge_count, conflict_edge_count, cycle_quarantined_count = (
            con.execute(
                """
                SELECT
                    coalesce(sum(CASE WHEN (flags & 32) <> 0 THEN 1 ELSE 0 END), 0)::BIGINT,
                    coalesce(sum(CASE WHEN (flags & 64) <> 0 THEN 1 ELSE 0 END), 0)::BIGINT,
                    coalesce(sum(CASE WHEN (flags & 16) <> 0 THEN 1 ELSE 0 END), 0)::BIGINT,
                    coalesce(sum(CASE WHEN (flags & 8) <> 0 THEN 1 ELSE 0 END), 0)::BIGINT
                FROM csr_topology
            """
            ).fetchone()
        )

    resolved_out.mkdir(parents=True, exist_ok=True)
    topo_path = resolved_out / "graph_topology.parquet"
    nodes_path = resolved_out / "graph_nodes.parquet"

    def _write_topology_parquet(tbl: pa.Table, dest: Path) -> None:
        pq.write_table(
            tbl,
            dest,
            compression="zstd",
            compression_level=_CSR_ZSTD_LEVEL,
            row_group_size=_CSR_ROW_GROUP_SIZE,
            data_page_version="1.0",
            use_dictionary=["rel_type_id", "flags", "valid_from", "valid_through", "episode_count"],
            column_encoding={
                "edge_idx": "DELTA_BINARY_PACKED",
                "src_idx": "DELTA_BINARY_PACKED",
                "dst_idx": "DELTA_BINARY_PACKED",
            },
            write_statistics=True,
            write_page_index=True,
        )

    family_tables: dict[str, pa.Table] = {}
    if emit_family_shards:
        family_rel_ids: dict[str, list[int]] = {fam: [] for fam in RELATIONSHIP_FAMILIES}
        for rtid, kind in enumerate(vocab):
            fam = classify_relationship_family(kind)
            if fam is not None:
                family_rel_ids[fam].append(rtid)
        for fam in RELATIONSHIP_FAMILIES:
            rtids = family_rel_ids[fam]
            if topo_table.num_rows > 0 and rtids:
                mask = pc.is_in(topo_table["rel_type_id"], value_set=pa.array(rtids, type=pa.int16()))
                sub = topo_table.filter(mask)
                if sub.num_rows > 0:
                    dense_idx = pa.array(range(sub.num_rows), type=pa.int32())
                    sub = sub.set_column(0, "edge_idx", dense_idx)
            else:
                sub = GRAPH_TOPOLOGY_SCHEMA.empty_table()
            fam_meta = {
                **topo_meta,
                b"spicyentities.relationship_family": fam.encode("utf-8"),
            }
            fam_tbl = sub.cast(GRAPH_TOPOLOGY_SCHEMA).replace_schema_metadata(fam_meta)
            _validate_topology_flags(fam_tbl["flags"])
            family_tables[fam] = fam_tbl

    family_shards_result: dict[str, dict[str, Any]] = {}
    with tempfile.TemporaryDirectory(dir=resolved_out) as work:
        staged_topo = Path(work) / "graph_topology.parquet"
        staged_nodes = Path(work) / "graph_nodes.parquet"
        _write_topology_parquet(topo_table, staged_topo)
        pq.write_table(
            nodes_table,
            staged_nodes,
            compression="zstd",
            compression_level=_CSR_ZSTD_LEVEL,
            row_group_size=_CSR_ROW_GROUP_SIZE,
            data_page_version="1.0",
            use_dictionary=["entity_kind", "out_degree", "in_degree", "link_degree", "strict_degree"],
            column_encoding={
                "node_idx": "DELTA_BINARY_PACKED",
                "out_offset": "DELTA_BINARY_PACKED",
            },
            write_statistics=True,
            write_page_index=True,
        )
        topo_bytes = staged_topo.read_bytes()
        nodes_bytes = staged_nodes.read_bytes()
        topo_sha = sha256(topo_bytes).hexdigest()
        nodes_sha = sha256(nodes_bytes).hexdigest()

        staged_families: list[tuple[str, Path, Path, bytes, str, int]] = []
        if emit_family_shards:
            shards_dir = resolved_out / GRAPH_FAMILY_SHARDS_DIR
            shards_dir.mkdir(parents=True, exist_ok=True)
            for fam, fam_tbl in family_tables.items():
                fname = f"graph_topology_{fam}.parquet"
                staged_f = Path(work) / fname
                _write_topology_parquet(fam_tbl, staged_f)
                f_bytes = staged_f.read_bytes()
                if len(f_bytes) > max_family_shard_bytes:
                    raise ValueError(
                        f"CSR family shard {fam!r} ({len(f_bytes)} bytes) exceeds "
                        f"max_family_shard_bytes ({max_family_shard_bytes})"
                    )
                f_sha = sha256(f_bytes).hexdigest()
                staged_families.append((fam, staged_f, shards_dir / fname, f_bytes, f_sha, fam_tbl.num_rows))

        os.replace(staged_topo, topo_path)
        os.replace(staged_nodes, nodes_path)
        for fam, staged_f, final_f, f_bytes, f_sha, f_rows in staged_families:
            os.replace(staged_f, final_f)
            family_shards_result[fam] = {
                "path": str(final_f),
                "rel_path": f"{GRAPH_FAMILY_SHARDS_DIR}/graph_topology_{fam}.parquet",
                "rows": f_rows,
                "bytes": len(f_bytes),
                "sha256": f_sha,
            }

    return {
        "schema_version": GRAPH_SCHEMA_VERSION,
        "release_id": release.release_id,
        "lock_sha256": release.lock_sha256,
        "as_of": as_of_str,
        "rel_type_vocab": vocab,
        "parent_predicates": list(PARENT_PREDICATES),
        "nodes": {
            "path": str(nodes_path),
            "rows": nodes_table.num_rows,
            "bytes": len(nodes_bytes),
            "sha256": nodes_sha,
        },
        "topology": {
            "path": str(topo_path),
            "rows": topo_table.num_rows,
            "bytes": len(topo_bytes),
            "sha256": topo_sha,
            "link_edges": int(link_edge_count),
            "strict_link_edges": int(strict_link_edge_count),
            "conflict_edges": int(conflict_edge_count),
            "cycle_quarantined_edges": int(cycle_quarantined_count),
        },
        **({"family_shards": family_shards_result} if emit_family_shards else {}),
    }


def _col_memoryview(col: pa.ChunkedArray, fmt: str) -> memoryview:
    if len(col) == 0 or col.num_chunks == 0:
        return memoryview(b"").cast(fmt)
    arr = col.chunk(0)
    buf = arr.buffers()[1]
    if buf is None:
        return memoryview(b"").cast(fmt)
    return memoryview(buf).cast(fmt)[: len(arr)]


class CsrGraphIndex:
    """Zero-copy Arrow-backed undirected CSR index for `< 25 ms` Six-Degrees BiBFS."""

    __slots__ = (
        "_adj_table",
        "_off_table",
        "dir_mv",
        "edge_mv",
        "entity_to_idx",
        "flag_mv",
        "idx_to_entity",
        "link_deg_mv",
        "num_edges",
        "num_nodes",
        "off_mv",
        "adj_deg_mv",
        "signature",
        "strict_deg_mv",
        "v_mv",
    )

    def __init__(
        self,
        *,
        adj_table: pa.Table,
        off_table: pa.Table,
        num_nodes: int,
        num_edges: int,
        signature: tuple[int, ...],
    ) -> None:
        self._adj_table = adj_table
        self._off_table = off_table
        self.num_nodes = num_nodes
        self.num_edges = num_edges
        self.signature = signature
        self.v_mv = _col_memoryview(adj_table["v"], "i")
        self.edge_mv = _col_memoryview(adj_table["edge_idx"], "i")
        self.dir_mv = _col_memoryview(adj_table["dir"], "b")
        self.flag_mv = _col_memoryview(adj_table["flags"], "B")
        self.off_mv = _col_memoryview(off_table["off"], "i")
        self.adj_deg_mv = _col_memoryview(off_table["adj_deg"], "i")
        self.strict_deg_mv = _col_memoryview(off_table["strict_degree"], "i")
        self.link_deg_mv = _col_memoryview(off_table["link_degree"], "i")
        if "entity_id" in off_table.column_names:
            eids = off_table["entity_id"].to_pylist()
            self.idx_to_entity: list[str] | None = eids
            self.entity_to_idx: dict[str, int] | None = {str(eid): idx for idx, eid in enumerate(eids)}
        else:
            self.idx_to_entity = None
            self.entity_to_idx = None

    def iter_neighbors(self, u: int, flag_mask: int) -> list[tuple[int, int, int]]:
        """Return deduplicated `(v, min_edge_idx, dir)` neighbors allowed by `flag_mask`."""
        start = self.off_mv[u]
        end = start + self.adj_deg_mv[u]
        v_mv = self.v_mv
        e_mv = self.edge_mv
        d_mv = self.dir_mv
        f_mv = self.flag_mv
        out: list[tuple[int, int, int]] = []
        last_v = -1
        for idx in range(start, end):
            if f_mv[idx] & flag_mask:
                nb = v_mv[idx]
                if nb != last_v:
                    last_v = nb
                    out.append((nb, e_mv[idx], d_mv[idx]))
        return out


_CSR_INDEX_CACHE: weakref.WeakKeyDictionary[duckdb.DuckDBPyConnection, CsrGraphIndex] = (
    weakref.WeakKeyDictionary()
)


def _graph_signature(con: duckdb.DuckDBPyConnection) -> tuple[int, ...]:
    row = con.execute(
        """
        SELECT
            n.n_cnt, n.n_xor, n.n_hsum,
            t.e_cnt, t.e_xor, t.e_hsum
        FROM (
            SELECT
                count(*)::BIGINT AS n_cnt,
                coalesce(bit_xor(hash(node_idx, entity_id, strict_degree, link_degree)), 0)::UBIGINT AS n_xor,
                coalesce(
                    sum((hash(node_idx, entity_id, strict_degree, link_degree) & 2147483647::UBIGINT)::HUGEINT), 0
                )::HUGEINT AS n_hsum
            FROM graph_nodes
        ) n,
        (
            SELECT
                count(*)::BIGINT AS e_cnt,
                coalesce(bit_xor(hash(edge_idx, src_idx, dst_idx, flags)), 0)::UBIGINT AS e_xor,
                coalesce(
                    sum((hash(edge_idx, src_idx, dst_idx, flags) & 2147483647::UBIGINT)::HUGEINT), 0
                )::HUGEINT AS e_hsum
            FROM graph_topology
        ) t
    """
    ).fetchone()
    return tuple(int(v) for v in row)


def load_csr_index(con: duckdb.DuckDBPyConnection) -> CsrGraphIndex:
    """Load or retrieve a cached zero-copy undirected CSR index for `graph_nodes`/`graph_topology`."""
    sig = _graph_signature(con)
    cached = _CSR_INDEX_CACHE.get(con)
    if cached is not None and cached.signature == sig:
        return cached

    adj_table = (
        con.execute(
            """
            SELECT u::INT AS u, v::INT AS v, edge_idx::INT AS edge_idx, dir::TINYINT AS dir, flags::UTINYINT AS flags
            FROM (
                SELECT src_idx AS u, dst_idx AS v, edge_idx, 1::TINYINT AS dir, flags
                FROM graph_topology
                WHERE (flags & 32) <> 0 AND src_idx <> dst_idx
                UNION ALL
                SELECT dst_idx AS u, src_idx AS v, edge_idx, -1::TINYINT AS dir, flags
                FROM graph_topology
                WHERE (flags & 32) <> 0 AND src_idx <> dst_idx
            )
            ORDER BY u ASC, v ASC, edge_idx ASC
        """
        )
        .to_arrow_table()
        .combine_chunks()
    )

    off_table = (
        con.execute(
            """
            WITH degs AS (
                SELECT u AS node_idx, count(*)::INT AS adj_deg
                FROM (
                    SELECT src_idx AS u FROM graph_topology WHERE (flags & 32) <> 0 AND src_idx <> dst_idx
                    UNION ALL
                    SELECT dst_idx AS u FROM graph_topology WHERE (flags & 32) <> 0 AND src_idx <> dst_idx
                )
                GROUP BY u
            )
            SELECT
                n.node_idx::INT AS node_idx,
                n.entity_id::VARCHAR AS entity_id,
                (coalesce(sum(d.adj_deg) OVER (ORDER BY n.node_idx), 0) - coalesce(d.adj_deg, 0))::INT AS off,
                coalesce(d.adj_deg, 0)::INT AS adj_deg,
                n.strict_degree::INT AS strict_degree,
                n.link_degree::INT AS link_degree
            FROM graph_nodes n
            LEFT JOIN degs d ON d.node_idx = n.node_idx
            ORDER BY n.node_idx ASC
        """
        )
        .to_arrow_table()
        .combine_chunks()
    )

    index = CsrGraphIndex(
        adj_table=adj_table,
        off_table=off_table,
        num_nodes=sig[0],
        num_edges=sig[3],
        signature=sig,
    )
    _CSR_INDEX_CACHE[con] = index
    return index


def register_six_degrees_macro(con: duckdb.DuckDBPyConnection) -> None:
    """Register the declarative `six_degrees(...)` DuckDB table macro from `sql/six_degrees.sql`."""
    con.execute(SIX_DEGREES_SQL_PATH.read_text(encoding="utf-8"))


def _reconstruct_shortest_dag_paths(
    *,
    s_idx: int,
    t_idx: int,
    d_f: int,
    d_b: int,
    meet_nodes: set[int],
    fwd_parents: list[dict[int, list[tuple[int, int, int]]]],
    bwd_parents: list[dict[int, list[tuple[int, int, int]]]],
    node_deg: memoryview,
    max_paths: int,
) -> dict[tuple[int, ...], tuple[int, float, tuple[int, ...], tuple[int, ...]]]:
    """Extract top `max_paths` shortest paths of exact length `L = d_f + d_b` via exact A* over the DAG."""
    total_hops = d_f + d_b
    # Build forward-directed layered DAG from layer 0 (s_idx) -> layer total_hops (t_idx).
    # Layer k stores adjacency: u -> list of (v, edge_idx, dir) moving from s_idx toward t_idx.
    dag_out: list[dict[int, list[tuple[int, int, int]]]] = [defaultdict(list) for _ in range(total_hops)]

    # Trace backward from meet_nodes to s_idx along fwd_parents.
    active = set(meet_nodes)
    for k in range(d_f, 0, -1):
        prev_active: set[int] = set()
        pmap = fwd_parents[k]
        out_k = dag_out[k - 1]
        for child in active:
            for parent, e_idx, direction in pmap[child]:
                out_k[parent].append((child, e_idx, direction))
                prev_active.add(parent)
        active = prev_active

    # Trace forward from meet_nodes to t_idx along bwd_parents.
    # Each bwd_parents[k][child] stores (parent_closer_to_t, e_idx, dir_from_s_to_t).
    active = set(meet_nodes)
    for k in range(d_b, 0, -1):
        next_active: set[int] = set()
        pmap = bwd_parents[k]
        out_layer = dag_out[d_f + (d_b - k)]
        for node in active:
            for parent, e_idx, direction in pmap[node]:
                out_layer[node].append((parent, e_idx, direction))
                next_active.add(parent)
        active = next_active

    # Compute exact minimum remaining intermediate-node weight from layer k node u to layer total_hops.
    min_rem: list[dict[int, float]] = [{} for _ in range(total_hops + 1)]
    min_rem[total_hops][t_idx] = 0.0
    for k in range(total_hops - 1, -1, -1):
        nxt_rem = min_rem[k + 1]
        cur_rem = min_rem[k]
        for u, edges in dag_out[k].items():
            best_child = min(nxt_rem[v] for v, _, _ in edges if v in nxt_rem)
            node_w = math.log2(max(node_deg[u], 2)) if 0 < k < total_hops else 0.0
            cur_rem[u] = node_w + best_child

    if s_idx not in min_rem[0]:
        return {}

    # Exact A* search: f = g_so_far + min_rem[k][u] where g_so_far excludes current node u's weight.
    # Pop complete paths in strictly non-decreasing exact path_weight order.
    heap: list[tuple[float, int, tuple[int, ...], tuple[int, ...], tuple[int, ...], float]] = [
        (min_rem[0][s_idx], 0, (s_idx,), (), (), 0.0)
    ]
    found: dict[tuple[int, ...], tuple[int, float, tuple[int, ...], tuple[int, ...]]] = {}
    cutoff_weight: float | None = None

    while heap:
        f_est, depth, nodes, edges, dirs, g_before = heapq.heappop(heap)
        if cutoff_weight is not None and f_est > cutoff_weight + 1e-9:
            break
        u = nodes[-1]
        if depth == total_hops:
            if u == t_idx:
                prev = found.get(nodes)
                if prev is None or edges < prev[2]:
                    found[nodes] = (total_hops, g_before, edges, dirs)
                if len(found) >= max_paths and cutoff_weight is None:
                    # Set cutoff at the max_paths-th distinct path's exact weight (keep ties!).
                    weights = sorted(v[1] for v in found.values())
                    cutoff_weight = weights[max_paths - 1]
            continue

        node_w = math.log2(max(node_deg[u], 2)) if depth > 0 else 0.0
        g_next = g_before + node_w
        nxt_rem = min_rem[depth + 1]
        for v, e_idx, direction in dag_out[depth].get(u, ()):
            if v in nodes or v not in nxt_rem:
                continue
            heapq.heappush(
                heap,
                (g_next + nxt_rem[v], depth + 1, (*nodes, v), (*edges, e_idx), (*dirs, direction), g_next),
            )
    return found


def _enumerate_longer_length_paths(
    *,
    index: CsrGraphIndex,
    s_idx: int,
    t_idx: int,
    target_len: int,
    flag_mask: int,
    hub_cap: int,
    node_deg: memoryview,
    found: dict[tuple[int, ...], tuple[int, float, tuple[int, ...], tuple[int, ...]]],
) -> None:
    """Enumerate all valid simple paths of exact length `target_len` using smaller-frontier reach pruning."""
    adj_deg = index.adj_deg_mv
    fwd_reach: list[set[int]] = [{s_idx}]
    bwd_reach: list[set[int]] = [{t_idx}]
    # Store reverse reach maps (child -> set of parents in previous layer) for O(|useful|) pruning.
    fwd_rev: list[dict[int, list[tuple[int, int, int]]]] = [{}]
    bwd_rev: list[dict[int, list[tuple[int, int, int]]]] = [{}]

    d_f = 0
    d_b = 0
    while d_f + d_b < target_len:
        f_exp = [u for u in fwd_reach[d_f] if u != t_idx and (d_f == 0 or node_deg[u] <= hub_cap)]
        b_exp = [u for u in bwd_reach[d_b] if u != s_idx and (d_b == 0 or node_deg[u] <= hub_cap)]
        if not f_exp or not b_exp:
            return
        f_work = sum(adj_deg[u] for u in f_exp)
        b_work = sum(adj_deg[u] for u in b_exp)
        if f_work <= b_work:
            nxt: set[int] = set()
            rev_map: dict[int, list[tuple[int, int, int]]] = defaultdict(list)
            for u in f_exp:
                for nb, e_idx, direction in index.iter_neighbors(u, flag_mask):
                    if nb == s_idx:
                        continue
                    nxt.add(nb)
                    rev_map[nb].append((u, e_idx, direction))
            if not nxt:
                return
            fwd_reach.append(nxt)
            fwd_rev.append(rev_map)
            d_f += 1
        else:
            nxt = set()
            rev_map = defaultdict(list)
            for u in b_exp:
                for nb, e_idx, direction in index.iter_neighbors(u, flag_mask):
                    if nb == t_idx:
                        continue
                    nxt.add(nb)
                    # Walking from t toward s reverses edge direction relative to s -> t.
                    rev_map[nb].append((u, e_idx, -direction))
            if not nxt:
                return
            bwd_reach.append(nxt)
            bwd_rev.append(rev_map)
            d_b += 1

    can_meet = {
        m
        for m in (fwd_reach[d_f] & bwd_reach[d_b])
        if d_f == 0 or d_b == 0 or node_deg[m] <= hub_cap
    }
    if not can_meet:
        return

    # Backward-prune fwd and bwd reach graphs to ONLY nodes/edges that reach `can_meet`.
    fwd_out: list[dict[int, list[tuple[int, int, int]]]] = [defaultdict(list) for _ in range(d_f)]
    active = set(can_meet)
    for k in range(d_f, 0, -1):
        prev_active: set[int] = set()
        rmap = fwd_rev[k]
        out_k = fwd_out[k - 1]
        for child in active:
            for parent, e_idx, direction in rmap.get(child, ()):
                out_k[parent].append((child, e_idx, direction))
                prev_active.add(parent)
        active = prev_active
    if s_idx not in active:
        return

    bwd_out: list[dict[int, list[tuple[int, int, int]]]] = [defaultdict(list) for _ in range(d_b)]
    active = set(can_meet)
    for k in range(d_b, 0, -1):
        prev_active = set()
        rmap = bwd_rev[k]
        out_k = bwd_out[k - 1]
        for child in active:
            for parent, e_idx, direction in rmap.get(child, ()):
                out_k[parent].append((child, e_idx, direction))
                prev_active.add(parent)
        active = prev_active
    if t_idx not in active:
        return

    # Enumerate simple walks inside the pruned subgraph only.
    f_walks: list[tuple[tuple[int, ...], tuple[int, ...], tuple[int, ...], float]] = [
        ((s_idx,), (), (), 0.0)
    ]
    for k in range(d_f):
        nxt_walks: list[tuple[tuple[int, ...], tuple[int, ...], tuple[int, ...], float]] = []
        out_k = fwd_out[k]
        for nodes, edges, dirs, cost in f_walks:
            u = nodes[-1]
            step_w = math.log2(max(node_deg[u], 2)) if k > 0 else 0.0
            for v, e_idx, direction in out_k.get(u, ()):
                if v in nodes:
                    continue
                nxt_walks.append(((*nodes, v), (*edges, e_idx), (*dirs, direction), cost + step_w))
        f_walks = nxt_walks
        if not f_walks:
            return

    b_walks: list[tuple[tuple[int, ...], tuple[int, ...], tuple[int, ...], float]] = [
        ((t_idx,), (), (), 0.0)
    ]
    for k in range(d_b):
        nxt_walks = []
        out_k = bwd_out[k]
        for nodes, edges, dirs, cost in b_walks:
            u = nodes[-1]
            step_w = math.log2(max(node_deg[u], 2)) if k > 0 else 0.0
            for v, e_idx, direction in out_k.get(u, ()):
                if v in nodes:
                    continue
                nxt_walks.append(((*nodes, v), (*edges, e_idx), (*dirs, direction), cost + step_w))
        b_walks = nxt_walks
        if not b_walks:
            return

    f_by_m: dict[int, list[tuple[tuple[int, ...], tuple[int, ...], tuple[int, ...], float]]] = defaultdict(list)
    for w in f_walks:
        f_by_m[w[0][-1]].append(w)

    b_by_m: dict[int, list[tuple[tuple[int, ...], tuple[int, ...], tuple[int, ...], float]]] = defaultdict(list)
    for w in b_walks:
        b_by_m[w[0][-1]].append(w)

    for m in can_meet:
        flist = f_by_m.get(m)
        blist = b_by_m.get(m)
        if not flist or not blist:
            continue
        meet_w = math.log2(max(node_deg[m], 2)) if (d_f > 0 and d_b > 0) else 0.0
        for fn, fe, fd, fc in flist:
            f_prefix = set(fn[:-1])
            for bn, be, bd, bc in blist:
                if not f_prefix.isdisjoint(bn[:-1]):
                    continue
                full_nodes = fn + bn[-2::-1]
                full_edges = fe + be[::-1]
                full_dirs = fd + bd[::-1]
                weight = fc + bc + meet_w
                prev = found.get(full_nodes)
                if prev is None or full_edges < prev[2]:
                    found[full_nodes] = (target_len, weight, full_edges, full_dirs)


def _search_single_tier(
    *,
    index: CsrGraphIndex,
    s_idx: int,
    t_idx: int,
    tier: int,
    hub_cap: int,
    max_hops: int,
    flag_mask: int,
    node_deg: memoryview,
    max_paths: int,
) -> list[tuple[int, int, float, list[int], list[int], list[int]]]:
    """Run dynamic smaller-frontier BiBFS for one tier (`hub_cap`)."""
    adj_deg = index.adj_deg_mv
    off_mv = index.off_mv
    v_mv = index.v_mv
    e_mv = index.edge_mv
    d_mv = index.dir_mv
    f_mv = index.flag_mv

    # Stage 1: Visited-pruned node-only dynamic smaller-frontier BiBFS to find shortest distance L*.
    fwd_dist: dict[int, int] = {s_idx: 0}
    bwd_dist: dict[int, int] = {t_idx: 0}
    fwd_layers: list[set[int]] = [{s_idx}]
    bwd_layers: list[set[int]] = [{t_idx}]
    fwd_parents: list[dict[int, list[tuple[int, int, int]]]] = [{}]
    bwd_parents: list[dict[int, list[tuple[int, int, int]]]] = [{}]

    d_f = 0
    d_b = 0
    meet_nodes: set[int] = set()

    while d_f + d_b < max_hops:
        f_exp = [u for u in fwd_layers[d_f] if u != t_idx and (d_f == 0 or node_deg[u] <= hub_cap)]
        b_exp = [u for u in bwd_layers[d_b] if u != s_idx and (d_b == 0 or node_deg[u] <= hub_cap)]
        if not f_exp or not b_exp:
            return []
        f_work = sum(adj_deg[u] for u in f_exp)
        b_work = sum(adj_deg[u] for u in b_exp)

        if f_work <= b_work:
            next_depth = d_f + 1
            nxt_layer: set[int] = set()
            pmap: dict[int, list[tuple[int, int, int]]] = defaultdict(list)
            for u in f_exp:
                start = off_mv[u]
                end = start + adj_deg[u]
                last_v = -1
                for idx in range(start, end):
                    if f_mv[idx] & flag_mask:
                        nb = v_mv[idx]
                        if nb == last_v:
                            continue
                        last_v = nb
                        prev_d = fwd_dist.get(nb)
                        if prev_d is not None and prev_d < next_depth:
                            continue
                        if prev_d is None:
                            fwd_dist[nb] = next_depth
                            nxt_layer.add(nb)
                        pmap[nb].append((u, e_mv[idx], d_mv[idx]))
            if not nxt_layer:
                return []
            fwd_layers.append(nxt_layer)
            fwd_parents.append(pmap)
            d_f = next_depth
            b_front = bwd_layers[d_b]
            meets = {
                m for m in (nxt_layer & b_front) if d_f == 0 or d_b == 0 or node_deg[m] <= hub_cap
            }
            if meets:
                meet_nodes = meets
                break
        else:
            next_depth = d_b + 1
            nxt_layer = set()
            pmap = defaultdict(list)
            for u in b_exp:
                start = off_mv[u]
                end = start + adj_deg[u]
                last_v = -1
                for idx in range(start, end):
                    if f_mv[idx] & flag_mask:
                        nb = v_mv[idx]
                        if nb == last_v:
                            continue
                        last_v = nb
                        prev_d = bwd_dist.get(nb)
                        if prev_d is not None and prev_d < next_depth:
                            continue
                        if prev_d is None:
                            bwd_dist[nb] = next_depth
                            nxt_layer.add(nb)
                        # Direction relative to s -> t is opposite of walking from t -> s.
                        pmap[nb].append((u, e_mv[idx], -d_mv[idx]))
            if not nxt_layer:
                return []
            bwd_layers.append(nxt_layer)
            bwd_parents.append(pmap)
            d_b = next_depth
            f_front = fwd_layers[d_f]
            meets = {
                m for m in (f_front & nxt_layer) if d_f == 0 or d_b == 0 or node_deg[m] <= hub_cap
            }
            if meets:
                meet_nodes = meets
                break

    if not meet_nodes:
        return []

    shortest_hops = d_f + d_b
    found = _reconstruct_shortest_dag_paths(
        s_idx=s_idx,
        t_idx=t_idx,
        d_f=d_f,
        d_b=d_b,
        meet_nodes=meet_nodes,
        fwd_parents=fwd_parents,
        bwd_parents=bwd_parents,
        node_deg=node_deg,
        max_paths=max_paths,
    )

    # Stage 2: Only if fewer than max_paths shortest paths exist AND shorter than max_hops.
    if len(found) < max_paths and shortest_hops < max_hops:
        for target_len in range(shortest_hops + 1, max_hops + 1):
            _enumerate_longer_length_paths(
                index=index,
                s_idx=s_idx,
                t_idx=t_idx,
                target_len=target_len,
                flag_mask=flag_mask,
                hub_cap=hub_cap,
                node_deg=node_deg,
                found=found,
            )
            if len(found) >= max_paths:
                break

    ranked = sorted(
        found.items(),
        key=lambda item: (item[1][0], round(item[1][1], 12), item[0]),
    )[:max_paths]
    return [
        (tier, hops, weight, list(nodes), list(edges), list(dirs))
        for nodes, (hops, weight, edges, dirs) in ranked
    ]


def find_shortest_paths(
    con: duckdb.DuckDBPyConnection,
    src_entity_id: str,
    dst_entity_id: str,
    *,
    max_hops: int = 6,
    include_assumed_open: bool = False,
    tier1_hub_cap: int = 250,
    tier2_hub_cap: int = 5000,
    max_paths: int = 5,
    index: CsrGraphIndex | None = None,
) -> list[dict[str, Any]]:
    """Two-Tier Progressive Hub-Capped Dynamic Smaller-Frontier BiBFS over `graph_nodes`/`graph_topology`.

    Guarantees exact parity with `sql/six_degrees.sql` (`strict_links` default `(flags & 64) <> 0`,
    opt-in `include_assumed_open` `(flags & 32) <> 0`, never traversing `conflict` or
    `cycle_quarantined` edges, allowing arrival at hubs while blocking expansion through hubs).
    """
    if max_hops < 0 or max_paths <= 0:
        return []
    csr = index if index is not None else load_csr_index(con)
    if csr.entity_to_idx is not None:
        s_idx_opt = csr.entity_to_idx.get(src_entity_id)
        t_idx_opt = csr.entity_to_idx.get(dst_entity_id)
        if s_idx_opt is None or t_idx_opt is None:
            return []
        s_idx, t_idx = s_idx_opt, t_idx_opt
    else:
        rows = con.execute(
            "SELECT entity_id, node_idx FROM graph_nodes WHERE entity_id IN (?, ?)",
            [src_entity_id, dst_entity_id],
        ).fetchall()
        ep_map = {str(eid): int(nidx) for eid, nidx in rows}
        if src_entity_id not in ep_map or dst_entity_id not in ep_map:
            return []
        s_idx = ep_map[src_entity_id]
        t_idx = ep_map[dst_entity_id]

    if s_idx == t_idx:
        return [
            {
                "tier": 1,
                "hops": 0,
                "path_weight": 0.0,
                "node_indices": [s_idx],
                "edge_indices": [],
                "edge_dirs": [],
                "entity_ids": [src_entity_id],
            }
        ]
    if max_hops == 0:
        return []

    flag_mask = FLAG_IS_LINK if include_assumed_open else FLAG_IS_STRICT_LINK
    node_deg = csr.link_deg_mv if include_assumed_open else csr.strict_deg_mv

    results = _search_single_tier(
        index=csr,
        s_idx=s_idx,
        t_idx=t_idx,
        tier=1,
        hub_cap=tier1_hub_cap,
        max_hops=max_hops,
        flag_mask=flag_mask,
        node_deg=node_deg,
        max_paths=max_paths,
    )
    if not results:
        results = _search_single_tier(
            index=csr,
            s_idx=s_idx,
            t_idx=t_idx,
            tier=2,
            hub_cap=tier2_hub_cap,
            max_hops=max_hops,
            flag_mask=flag_mask,
            node_deg=node_deg,
            max_paths=max_paths,
        )
    if not results:
        return []

    if csr.idx_to_entity is not None:
        idx_to_entity = csr.idx_to_entity
        return [
            {
                "tier": tier,
                "hops": hops,
                "path_weight": weight,
                "node_indices": nodes,
                "edge_indices": edges,
                "edge_dirs": dirs,
                "entity_ids": [idx_to_entity[n] for n in nodes],
            }
            for tier, hops, weight, nodes, edges, dirs in results
        ]

    unique_nodes = sorted({n for _, _, _, nodes, _, _ in results for n in nodes})
    id_rows = con.execute(
        "SELECT node_idx, entity_id FROM graph_nodes WHERE node_idx IN (SELECT unnest(?)::INT)",
        [unique_nodes],
    ).fetchall()
    node_to_entity = {int(nidx): str(eid) for nidx, eid in id_rows}

    return [
        {
            "tier": tier,
            "hops": hops,
            "path_weight": weight,
            "node_indices": nodes,
            "edge_indices": edges,
            "edge_dirs": dirs,
            "entity_ids": [node_to_entity[n] for n in nodes],
        }
        for tier, hops, weight, nodes, edges, dirs in results
    ]


def query_links(
    con: duckdb.DuckDBPyConnection,
    *,
    include_assumed_open: bool = True,
    kind: str | None = None,
) -> list[dict[str, object]]:
    """Query current, undisputed links with an explicit certainty tier and optional strict filter."""
    view = "links" if include_assumed_open else "strict_links"
    clauses: list[str] = []
    params: list[object] = []
    if kind is not None:
        clauses.append("kind = ?")
        params.append(kind)
    where = f" WHERE {' AND '.join(clauses)}" if clauses else ""
    cursor = con.execute(f"SELECT * FROM {view}{where} ORDER BY edge_index", params)
    cols = [desc[0] for desc in cursor.description]
    return [dict(zip(cols, row, strict=True)) for row in cursor.fetchall()]


def build_graph(public_dir: Path, output: Path) -> None:
    """Build a fresh, standalone DuckDB sidecar without modifying the public release."""
    if output.resolve().is_relative_to(REPO_ROOT) or output.resolve().is_relative_to(public_dir.resolve()):
        raise ValueError("Write the graph outside the source repository and public export")
    if output.exists():
        raise FileExistsError(output)
    publication = _load_public_release(public_dir)
    output.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(dir=output.parent) as work:
        staged = Path(work) / "graph.duckdb"
        with duckdb.connect(str(staged), config={"threads": 2, "enable_external_access": False}) as con:
            _write_graph(con, publication)
        os.link(staged, output)  # Install only a complete database and never replace another build.


def _run_shortest_path_cli(args: argparse.Namespace) -> None:
    if args.csr_dir is not None:
        nodes_path = (args.csr_dir / "graph_nodes.parquet").resolve(strict=True)
        topo_path = (args.csr_dir / "graph_topology.parquet").resolve(strict=True)
    elif args.nodes is not None and args.topology is not None:
        nodes_path = args.nodes.resolve(strict=True)
        topo_path = args.topology.resolve(strict=True)
    else:
        raise ValueError("Provide either --csr-dir or both --nodes and --topology")

    with duckdb.connect(":memory:", config={"threads": 2, "enable_external_access": False}) as con:
        con.register("graph_nodes", pq.read_table(nodes_path))
        con.register("graph_topology", pq.read_table(topo_path))
        if args.use_sql:
            register_six_degrees_macro(con)
            rows = con.execute(
                """
                SELECT tier, hops, path_weight, node_indices, edge_indices, edge_dirs
                FROM six_degrees(
                    ?, ?, max_hops := ?, include_assumed_open := ?,
                    tier1_hub_cap := ?, tier2_hub_cap := ?, max_paths := ?
                )
            """,
                [
                    args.src,
                    args.dst,
                    args.max_hops,
                    args.include_assumed_open,
                    args.tier1_hub_cap,
                    args.tier2_hub_cap,
                    args.max_paths,
                ],
            ).fetchall()
            unique_nodes = sorted({int(n) for r in rows for n in r[3]})
            node_to_entity: dict[int, str] = {}
            if unique_nodes:
                id_rows = con.execute(
                    "SELECT node_idx, entity_id FROM graph_nodes WHERE node_idx IN (SELECT unnest(?)::INT)",
                    [unique_nodes],
                ).fetchall()
                node_to_entity = {int(nidx): str(eid) for nidx, eid in id_rows}
            paths = [
                {
                    "tier": int(r[0]),
                    "hops": int(r[1]),
                    "path_weight": float(r[2]),
                    "node_indices": [int(n) for n in r[3]],
                    "edge_indices": [int(e) for e in r[4]],
                    "edge_dirs": [int(d) for d in r[5]],
                    "entity_ids": [node_to_entity[int(n)] for n in r[3]],
                }
                for r in rows
            ]
        else:
            paths = find_shortest_paths(
                con,
                args.src,
                args.dst,
                max_hops=args.max_hops,
                include_assumed_open=args.include_assumed_open,
                tier1_hub_cap=args.tier1_hub_cap,
                tier2_hub_cap=args.tier2_hub_cap,
                max_paths=args.max_paths,
            )
    print(json.dumps({"src": args.src, "dst": args.dst, "paths": paths}, indent=2))


def main(argv: Sequence[str] | None = None) -> None:
    raw_argv = list(sys.argv[1:] if argv is None else argv)
    subcommands = {"build-duckdb", "export-csr", "shortest-path"}

    if raw_argv and raw_argv[0] not in subcommands and raw_argv[0] not in ("-h", "--help"):
        legacy = argparse.ArgumentParser(description=__doc__)
        legacy.add_argument("--public-dir", required=True, type=Path)
        legacy.add_argument("--output", required=True, type=Path)
        args = legacy.parse_args(raw_argv)
        build_graph(args.public_dir, args.output)
        return

    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="command", required=True)

    p_build = sub.add_parser("build-duckdb", help="Build standalone DuckDB entity graph sidecar.")
    p_build.add_argument("--public-dir", required=True, type=Path)
    p_build.add_argument("--output", required=True, type=Path)

    p_export = sub.add_parser("export-csr", help="Export compact CSR graph_topology/graph_nodes Parquet.")
    p_export.add_argument("--public-dir", required=True, type=Path)
    p_export.add_argument("--output-dir", "--output", dest="output_dir", required=True, type=Path)

    p_path = sub.add_parser("shortest-path", help="Find Six-Degrees shortest paths over CSR Parquet.")
    p_path.add_argument("--csr-dir", type=Path, default=None)
    p_path.add_argument("--nodes", type=Path, default=None)
    p_path.add_argument("--topology", type=Path, default=None)
    p_path.add_argument("--src", required=True, type=str)
    p_path.add_argument("--dst", required=True, type=str)
    p_path.add_argument("--max-hops", type=int, default=6)
    p_path.add_argument("--include-assumed-open", action="store_true")
    p_path.add_argument("--tier1-hub-cap", type=int, default=250)
    p_path.add_argument("--tier2-hub-cap", type=int, default=5000)
    p_path.add_argument("--max-paths", type=int, default=5)
    p_path.add_argument("--use-sql", action="store_true")

    args = parser.parse_args(raw_argv)
    if args.command == "build-duckdb":
        build_graph(args.public_dir, args.output)
    elif args.command == "export-csr":
        result = export_csr_parquet(args.public_dir, args.output_dir)
        print(json.dumps(result, indent=2))
    elif args.command == "shortest-path":
        _run_shortest_path_cli(args)


if __name__ == "__main__":
    main()
