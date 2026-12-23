"""Declarative Wave 2C connector for ROR v2.16/v2.17 Parent/Child/Successor Links.

Consumes a digest-pinned local ROR v2.16 or v2.17 schema-v2 archive (``.zip`` or
``.json``) without any network downloads.

Hard structural & policy invariants:
1. Canonical full-URL ``ror-id`` normalization: emits canonical
   ``https://ror.org/<9-char>`` matching RefSpec ``ror-id.json``
   (``^https://ror\\.org/0[a-hj-km-np-tv-z0-9]{6}[0-9]{2}$``), accepting
   ``https://``, ``http://``, ``ror.org/``, or bare 9-char inputs.
2. Canonical reciprocal folding:
   - ``(X parent P)`` and ``(P child X)`` fold into ONE directed ``ror_parent_of``
     edge ``(subject=X [child] -> object=P [parent])`` matching ``ultimate_parent``
     direction.
   - ``(A successor B)`` and ``(B predecessor A)`` fold into ONE directed
     ``ror_successor_of`` edge ``(subject=A [predecessor] -> object=B [successor])``.
   - ``related`` links are dropped by default to avoid noisy hub edges; self-loops
     are strictly dropped.
3. ADJUDICATION D6 Guard (Successor-Not-Merge): NEVER emits merge judgements or
   redirects for ``successor`` / ``predecessor`` / ``withdrawn`` records! Emits
   ONLY directed ``ror_successor_of`` edges in ``rel_claim``.
4. Tarjan SCC Cycle Guard: runs Tarjan strongly connected components over the
   directed ``ror_parent_of`` graph; edges whose endpoints share the same cyclic
   SCC (size ``>= 2``) are quarantined out of ``rel_claim`` and routed to
   ``review_queue`` (``ror-parent-cycle-held``), while preserving acyclic
   inter-SCC bridges.
5. Spine Scope Guard: when ``ctx.base_tables`` provides ``linked/entity-identifiers``,
   scopes edges to active publishable ``ror`` spine IDs (optionally admitting an
   immediate ``tier2_ref`` parent ``entity_obs`` for a spine ROR child when
   ``ctx.allow_tier2_mint=True`` and ``normalize_name(parent_name)`` is non-empty).
"""

from __future__ import annotations

import json
import re
import zipfile
from collections.abc import Mapping
from dataclasses import dataclass, field
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any

import duckdb
import pyarrow as pa
import pyarrow.dataset as ds

from spicyentities.connector_spec import (
    ENTITY_OBS_SCHEMA,
    ID_CLAIM_SCHEMA,
    JUDGEMENT_OR_QUEUE_SCHEMA,
    LABEL_CLAIM_SCHEMA,
    REL_CLAIM_SCHEMA,
    ConnectorContext,
    ConnectorOutput,
    ExportTier,
    MintTier,
    RawVisualReviewRef,
    StatutoryWallAttestation,
    validate_arrow_table_schema,
    verify_input_pin,
)
from spicyentities.names import normalize_name

ROR_SHORT_ID_RE = re.compile(r"^0[a-hj-km-np-tv-z0-9]{6}[0-9]{2}$")
ROR_ID_RE = re.compile(r"^https://ror\.org/0[a-hj-km-np-tv-z0-9]{6}[0-9]{2}$")
ROR_URL_PREFIX = "https://ror.org/"
ROR_RELS_METHOD_VERSION = "ror-rels-connector@1.0"
ROR_RULING_PARENT_CYCLE = "ror-parent-cycle-held"

_CTRL_RE = re.compile(r"[\x00-\x1f\x7f]+")
_WS_RE = re.compile(r"\s+")


def _clean_text(value: object) -> str:
    if value is None:
        return ""
    return _WS_RE.sub(" ", _CTRL_RE.sub(" ", str(value).replace("\xa0", " "))).strip()


def _compact_json(payload: Mapping[str, Any]) -> str:
    return json.dumps(payload, separators=(",", ":"), sort_keys=True, ensure_ascii=True)


def normalize_ror_id(raw: object) -> str | None:
    """Normalize a ROR URL or 9-char token to canonical ``https://ror.org/<9-char>``."""
    text = _clean_text(raw)
    if not text:
        return None
    for prefix in ("https://ror.org/", "http://ror.org/", "ror.org/"):
        if text.lower().startswith(prefix):
            text = text[len(prefix):]
            break
    short_id = text.strip("/").lower()
    if not ROR_SHORT_ID_RE.fullmatch(short_id):
        return None
    canonical = f"{ROR_URL_PREFIX}{short_id}"
    return canonical if ROR_ID_RE.fullmatch(canonical) else None


def _open_duckdb() -> duckdb.DuckDBPyConnection:
    con = duckdb.connect(":memory:")
    con.execute("SET memory_limit = '2GB'")
    con.execute("SET threads = 3")
    con.execute("SET preserve_insertion_order = false")
    con.execute("SET TimeZone = 'UTC'")
    return con


def _register_parquet_literal(con: duckdb.DuckDBPyConnection, view_name: str, parquet_path: Path) -> None:
    raw = str(parquet_path)
    if any(ch in raw for ch in "*?[]"):
        con.register(view_name, ds.dataset(parquet_path, format="parquet"))
    else:
        con.register(view_name, con.read_parquet(raw))


def _load_base_ror_ids(con: duckdb.DuckDBPyConnection, base_tables: Mapping[str, Path]) -> set[str] | None:
    """Return publishable ROR IDs from base linked/entity-identifiers, or None if unavailable."""
    ids_path = base_tables.get("linked/entity-identifiers")
    if ids_path is None or not Path(ids_path).is_file():
        return None
    _register_parquet_literal(con, "base_ror_ids", Path(ids_path))
    rows = con.execute(
        """
        SELECT DISTINCT TRIM(source_identifier)
        FROM base_ror_ids
        WHERE entity_kind = 'organization'
          AND source_system = 'ror'
          AND audience = 'publishable'
        """
    ).fetchall()
    out: set[str] = set()
    for (raw_id,) in rows:
        norm = normalize_ror_id(raw_id)
        if norm is not None:
            out.add(norm)
    return out


def _extract_ror_display_name(record: Mapping[str, Any]) -> str:
    """Extract canonical display name from ROR v2 (``names[]``) or v1 (``name``) JSON record."""
    names = record.get("names")
    if isinstance(names, list):
        # Prefer ror_display, then en label, then first non-empty label.
        for preferred_type in ("ror_display", "label"):
            for entry in names:
                if not isinstance(entry, Mapping):
                    continue
                types = entry.get("types") or ()
                val = _clean_text(entry.get("value"))
                if val and preferred_type in types:
                    return val
        for entry in names:
            if isinstance(entry, Mapping):
                val = _clean_text(entry.get("value"))
                if val:
                    return val
    return _clean_text(record.get("name"))


def _extract_ror_country(record: Mapping[str, Any]) -> str | None:
    locations = record.get("locations")
    if isinstance(locations, list):
        for loc in locations:
            if isinstance(loc, Mapping):
                geo = loc.get("geonames_details")
                if isinstance(geo, Mapping):
                    cc = _clean_text(geo.get("country_code")).upper()
                    if len(cc) == 2:
                        return cc
    country = record.get("country")
    if isinstance(country, Mapping):
        cc = _clean_text(country.get("country_code")).upper()
        if len(cc) == 2:
            return cc
    return None


def _load_ror_records(path: Path) -> tuple[str, list[Mapping[str, Any]]]:
    """Load ROR JSON array from a pinned ``.zip`` archive or direct ``.json`` file."""
    if path.suffix.lower() == ".zip":
        with zipfile.ZipFile(path) as zf:
            json_members = sorted(
                name for name in zf.namelist()
                if name.lower().endswith(".json") and not name.startswith("__MACOSX/")
            )
            if not json_members:
                raise ValueError(f"ROR archive {path.name} contains no JSON member")
            # Prefer schema_v2 JSON if both v1 and v2 are packaged in the archive.
            v2_members = [m for m in json_members if "schema_v2" in m.lower()]
            member = v2_members[0] if v2_members else json_members[0]
            data = json.loads(zf.read(member))
            if not isinstance(data, list):
                raise ValueError(f"ROR member {member} must contain a JSON array")
            return member, data

    data = json.loads(path.read_bytes())
    if not isinstance(data, list):
        raise ValueError(f"ROR JSON {path.name} must contain a JSON array")
    return path.name, data


def tarjan_scc_cycle_map(edges: list[tuple[str, str]]) -> dict[str, int]:
    """Map each node participating in a directed cycle (SCC size >= 2 or self-loop) to its SCC ID."""
    adj: dict[str, list[str]] = {}
    nodes: set[str] = set()
    self_loops: set[str] = set()
    for u, v in edges:
        if u == v:
            self_loops.add(u)
            nodes.add(u)
            continue
        adj.setdefault(u, []).append(v)
        nodes.add(u)
        nodes.add(v)

    index_counter = 0
    scc_counter = 0
    indices: dict[str, int] = {}
    lowlink: dict[str, int] = {}
    stack: list[str] = []
    on_stack: set[str] = set()
    node_scc: dict[str, int] = {}

    for start in sorted(nodes):
        if start in indices:
            continue
        call_stack: list[tuple[str, int]] = [(start, 0)]
        indices[start] = lowlink[start] = index_counter
        index_counter += 1
        stack.append(start)
        on_stack.add(start)

        while call_stack:
            v, ni = call_stack[-1]
            neighbors = adj.get(v, ())
            if ni < len(neighbors):
                call_stack[-1] = (v, ni + 1)
                w = neighbors[ni]
                if w not in indices:
                    indices[w] = lowlink[w] = index_counter
                    index_counter += 1
                    stack.append(w)
                    on_stack.add(w)
                    call_stack.append((w, 0))
                elif w in on_stack:
                    lowlink[v] = min(lowlink[v], indices[w])
            else:
                call_stack.pop()
                if call_stack:
                    parent = call_stack[-1][0]
                    lowlink[parent] = min(lowlink[parent], lowlink[v])
                if lowlink[v] == indices[v]:
                    comp: list[str] = []
                    while True:
                        w = stack.pop()
                        on_stack.remove(w)
                        comp.append(w)
                        if w == v:
                            break
                    if len(comp) >= 2 or (len(comp) == 1 and comp[0] in self_loops):
                        for member in comp:
                            node_scc[member] = scc_counter
                        scc_counter += 1
    return node_scc


def tarjan_scc_cycle_nodes(edges: list[tuple[str, str]]) -> set[str]:
    """Return all nodes participating in any directed cycle (SCC size >= 2 or self-loop)."""
    return set(tarjan_scc_cycle_map(edges))


def _snapshot_date_from_filename(name: str, fallback: date) -> date:
    m = re.search(r"(20\d{2}-\d{2}-\d{2})", name)
    if m:
        try:
            return date.fromisoformat(m.group(1))
        except ValueError:
            pass
    return fallback


@dataclass(frozen=True, slots=True)
class RorRelsConnector:
    """Declarative Wave 2C connector for ROR v2.16/v2.17 parent/child and successor links."""

    name: str = "ror_rels"
    version: str = "2c.1.0"
    export_tier: ExportTier = "public_clean"
    mint_tier: MintTier = "tier2_ref"
    emit_immediate_parent_tier2: bool = True
    include_related: bool = False
    statutory_wall_attestation: StatutoryWallAttestation = field(
        default_factory=lambda: StatutoryWallAttestation(
            excludes_52_usc_30111_a_4=True,
            excludes_5_usc_13107=True,
            excludes_daniel_anderl_pii=True,
            ein_never_merge_key=True,
            private_individuals_internal=True,
            notes=(
                "Reads pinned ROR curated organization relationship archive; obeys ADJUDICATION D6 "
                "(successors/withdrawn emit directed ror_successor_of edges, NEVER merge judgements); "
                "quarantines parent cycles via Tarjan SCC."
            ),
        )
    )
    raw_visual_review_ref: RawVisualReviewRef = field(
        default_factory=lambda: RawVisualReviewRef(
            ticket_id="ss-p5-ror",
            review_doc_path="evaluation/visual-reviews/p5-ror-visual-review.md",
            original_path="raw/ror/v2.16-2026-11-19-ror-data.zip",
            original_sha256="40bdfe53bcf8c5216ce9f1af35ab07b4851aa6083738654ac6c570834f98136b",
            locator_or_page="v2.16-2026-11-19-ror-data.json#id:03vek6s52,03wevmz92,05gxnyn08,0342vy561",
            viewed_image_path="evaluation/visual-reviews/p5-ror-records.png",
            sample_limits="10 raw ROR v2.16 JSON records plus full-dump scan across 152,297 records (P5 VISUAL-REVIEW.md 2026-12-04).",
            disposition="valid",
        )
    )
    lineage_entry_ref: str = "evaluation/lineage.md#ror-relationships"
    identifier_systems: tuple[str, ...] = ("ror",)
    relationship_types: tuple[str, ...] = ("ror_parent_of", "ror_successor_of")
    asserters: tuple[str, ...] = ("ror:relationships",)

    def extract(self, ctx: ConnectorContext) -> ConnectorOutput:
        """Extract deduplicated acyclic ror_parent_of and D6-safe ror_successor_of edges."""
        if "ror_data" not in ctx.input_pins:
            raise ValueError("RorRelsConnector requires pinned input 'ror_data' in ctx.input_pins")

        pin = ctx.input_pins["ror_data"]
        verify_input_pin(pin)
        now_utc = datetime(ctx.as_of.year, ctx.as_of.month, ctx.as_of.day, tzinfo=UTC)

        con = _open_duckdb()
        try:
            base_ror_ids = _load_base_ror_ids(con, ctx.base_tables)
        finally:
            con.close()

        member_name, records = _load_ror_records(Path(pin.path))
        snap_date = _snapshot_date_from_filename(member_name, ctx.as_of)

        # Index metadata per ROR ID for optional Tier-2 immediate parent admission and status tagging.
        meta_by_id: dict[str, dict[str, Any]] = {}
        # Directed edges with direction flags for canonical reciprocal folding:
        # parent_edges[(child_id, parent_id)] = {"from_child": bool, "from_parent": bool}
        parent_edges: dict[tuple[str, str], dict[str, bool]] = {}
        # successor_edges[(pred_id, succ_id)] = {"from_pred": bool, "from_succ": bool}
        successor_edges: dict[tuple[str, str], dict[str, bool]] = {}

        for rec in records:
            if not isinstance(rec, Mapping):
                continue
            rid = normalize_ror_id(rec.get("id"))
            if rid is None:
                continue
            status = _clean_text(rec.get("status")).lower() or "active"
            display_name = _extract_ror_display_name(rec)
            country = _extract_ror_country(rec)
            meta_by_id[rid] = {
                "name": display_name,
                "status": status,
                "country": country,
            }

            rels = rec.get("relationships")
            if not isinstance(rels, list):
                continue
            for rel in rels:
                if not isinstance(rel, Mapping):
                    continue
                rtype = _clean_text(rel.get("type")).lower()
                target_id = normalize_ror_id(rel.get("id"))
                if target_id is None or target_id == rid:
                    continue
                if rtype == "parent":
                    # rid is child, target_id is parent -> canonical (child -> parent)
                    entry = parent_edges.setdefault((rid, target_id), {"from_child": False, "from_parent": False})
                    entry["from_child"] = True
                elif rtype == "child":
                    # rid is parent, target_id is child -> fold into canonical (target_id -> rid)
                    entry = parent_edges.setdefault((target_id, rid), {"from_child": False, "from_parent": False})
                    entry["from_parent"] = True
                elif rtype == "successor":
                    # rid is predecessor, target_id is successor -> canonical (pred -> succ)
                    entry = successor_edges.setdefault((rid, target_id), {"from_pred": False, "from_succ": False})
                    entry["from_pred"] = True
                elif rtype == "predecessor":
                    # rid is successor, target_id is predecessor -> fold into canonical (target_id -> rid)
                    entry = successor_edges.setdefault((target_id, rid), {"from_pred": False, "from_succ": False})
                    entry["from_succ"] = True
                elif rtype == "related" and not self.include_related:
                    continue

        # Scope edges to base ROR IDs when base_tables is provided.
        tier2_parent_ids: set[str] = set()
        scoped_parent_edges: dict[tuple[str, str], dict[str, bool]] = {}
        for (child_id, parent_id), flags in parent_edges.items():
            if base_ror_ids is None:
                scoped_parent_edges[(child_id, parent_id)] = flags
            elif child_id in base_ror_ids and parent_id in base_ror_ids:
                scoped_parent_edges[(child_id, parent_id)] = flags
            elif (
                child_id in base_ror_ids
                and parent_id not in base_ror_ids
                and ctx.allow_tier2_mint
                and self.emit_immediate_parent_tier2
                and parent_id in meta_by_id
                and bool(normalize_name(meta_by_id[parent_id]["name"]))
            ):
                scoped_parent_edges[(child_id, parent_id)] = flags
                tier2_parent_ids.add(parent_id)

        scoped_successor_edges: dict[tuple[str, str], dict[str, bool]] = {}
        for (pred_id, succ_id), flags in successor_edges.items():
            if base_ror_ids is None or (pred_id in base_ror_ids and succ_id in base_ror_ids):
                scoped_successor_edges[(pred_id, succ_id)] = flags

        # Tarjan SCC cycle guard over the FULL ROR parent graph so base<->non-base cycles
        # cannot lose their back-edge during scoping (acyclic inter-SCC bridges still survive!).
        scc_map = tarjan_scc_cycle_map(list(parent_edges.keys()))
        rel_rows: list[dict[str, Any]] = []
        queue_rows: list[dict[str, Any]] = []
        admitted_tier2_parents: set[str] = set()

        for (child_id, parent_id), flags in sorted(scoped_parent_edges.items()):
            reciprocal = flags["from_child"] and flags["from_parent"]
            obs_count = int(flags["from_child"]) + int(flags["from_parent"])
            ev_locator = (
                f"ror:ror_relationships@sha256:{pin.sha256}"
                f"#{_compact_json({'member': member_name, 'child': child_id, 'parent': parent_id, 'reciprocal': reciprocal})}"
            )
            child_scc = scc_map.get(child_id)
            if child_scc is not None and child_scc == scc_map.get(parent_id):
                queue_rows.append({
                    "record_kind": "review_queue",
                    "entity_kind": "organization",
                    "left_source_system": "ror",
                    "left_source_identifier": child_id,
                    "right_source_system": "ror",
                    "right_source_identifier": parent_id,
                    "verdict_or_proposed": "held",
                    "evidence_grade": None,
                    "method_version": ROR_RELS_METHOD_VERSION,
                    "actor": "connector:ror_rels",
                    "created_at": now_utc,
                    "retracted_at": None,
                    "rationale_or_detail": f"Quarantined ROR parent cycle edge {child_id} -> {parent_id} (Tarjan SCC >= 2)",
                    "audience": "internal_evidence_only",
                    "category": "ror-parent-cycle-quarantined",
                    "reason": "ror_parent_of edge belongs to a strongly connected component cycle",
                    "locator": ev_locator,
                    "disposition": "held",
                    "ruling": ROR_RULING_PARENT_CYCLE,
                    "source_sha256": pin.sha256,
                })
                continue

            if parent_id in tier2_parent_ids:
                if parent_id in scc_map:
                    # Tier-2 parent participates in a quarantined cycle (present in open_held_keys):
                    # never emit entity_obs/label_claim or an edge targeting a held unminted Tier-2 anchor.
                    continue
                admitted_tier2_parents.add(parent_id)

            rel_rows.append({
                "relationship_type": "ror_parent_of",
                "subject_kind": "organization",
                "subject_system": "ror",
                "subject_identifier": child_id,
                "subject_mention_text": None,
                "object_kind": "organization",
                "object_system": "ror",
                "object_identifier": parent_id,
                "object_mention_text": None,
                "valid_from": snap_date,
                "valid_through": None,
                "validity_basis": "snapshot",
                "first_observed_on": snap_date,
                "last_observed_on": snap_date,
                "observation_count": obs_count,
                "role_detail": "parent_reciprocal" if reciprocal else "parent_one_sided",
                "asserted_by": "ror:relationships",
                "method_version": ROR_RELS_METHOD_VERSION,
                "evidence_locator": ev_locator,
                "assertion_basis": "publisher_stated",
                "audience": "publishable",
                "source_sha256": pin.sha256,
            })

        # ADJUDICATION D6: successor/predecessor emit ONLY directed ror_successor_of edges, NEVER merge judgements!
        for (pred_id, succ_id), flags in sorted(scoped_successor_edges.items()):
            reciprocal = flags["from_pred"] and flags["from_succ"]
            obs_count = int(flags["from_pred"]) + int(flags["from_succ"])
            pred_status = meta_by_id.get(pred_id, {}).get("status", "unknown")
            ev_locator = (
                f"ror:ror_relationships@sha256:{pin.sha256}"
                f"#{_compact_json({'member': member_name, 'predecessor': pred_id, 'successor': succ_id, 'predecessor_status': pred_status, 'reciprocal': reciprocal, 'd6_not_merge': True})}"
            )
            rel_rows.append({
                "relationship_type": "ror_successor_of",
                "subject_kind": "organization",
                "subject_system": "ror",
                "subject_identifier": pred_id,
                "subject_mention_text": None,
                "object_kind": "organization",
                "object_system": "ror",
                "object_identifier": succ_id,
                "object_mention_text": None,
                "valid_from": snap_date,
                "valid_through": None,
                "validity_basis": "snapshot",
                "first_observed_on": snap_date,
                "last_observed_on": snap_date,
                "observation_count": obs_count,
                "role_detail": f"predecessor_status:{pred_status}",
                "asserted_by": "ror:relationships",
                "method_version": ROR_RELS_METHOD_VERSION,
                "evidence_locator": ev_locator,
                "assertion_basis": "publisher_stated",
                "audience": "publishable",
                "source_sha256": pin.sha256,
            })

        # Emit Tier-2 ref_org observations ONLY for admitted immediate parents of spine ROR children
        entity_obs_rows: list[dict[str, Any]] = []
        id_claim_rows: list[dict[str, Any]] = []
        label_rows: list[dict[str, Any]] = []
        for parent_id in sorted(admitted_tier2_parents):
            meta = meta_by_id[parent_id]
            cname = meta["name"]
            norm_name = normalize_name(cname)
            if not cname or not norm_name:
                continue
            status_val = "inactive" if meta["status"] in {"inactive", "withdrawn"} else "active"
            ev_locator = (
                f"ror:ror_relationships@sha256:{pin.sha256}"
                f"#{_compact_json({'member': member_name, 'ror_id': parent_id, 'role': 'immediate_parent_tier2'})}"
            )
            entity_obs_rows.append({
                "obs_key": f"ror:parent_tier2:{parent_id}",
                "entity_kind": "organization",
                "anchor_system": "ror",
                "anchor_identifier": parent_id,
                "canonical_name": cname,
                "normalized_name": norm_name,
                "role_or_kind": "research_organization",
                "parent_anchor_system": None,
                "parent_anchor_identifier": None,
                "state": None,
                "country": meta["country"],
                "birth_year": None,
                "status": status_val,
                "audience": "publishable",
                "mint_tier": "tier2_ref",
                "source_sha256": pin.sha256,
                "evidence_locator": ev_locator,
            })
            id_claim_rows.append({
                "entity_kind": "organization",
                "anchor_system": "ror",
                "anchor_identifier": parent_id,
                "source_system": "ror",
                "source_identifier": parent_id,
                "is_primary": True,
                "valid_from": snap_date,
                "valid_through": None,
                "audience": "publishable",
                "evidence_grade": "E1",
                "method_version": ROR_RELS_METHOD_VERSION,
                "source_sha256": pin.sha256,
                "evidence_locator": ev_locator,
            })
            label_rows.append({
                "entity_kind": "organization",
                "anchor_system": "ror",
                "anchor_identifier": parent_id,
                "label_kind": "canonical",
                "label": cname,
                "tenure": 0,
                "valid_from": snap_date,
                "valid_through": None,
                "source_sha256": pin.sha256,
            })

        rel_rows.sort(
            key=lambda r: (
                r["relationship_type"],
                r["subject_identifier"],
                r["object_identifier"],
                r["valid_from"],
            )
        )
        queue_rows.sort(key=lambda r: (r["left_source_identifier"], r["right_source_identifier"] or ""))

        out = ConnectorOutput(
            entity_obs=_table_from_rows(entity_obs_rows, ENTITY_OBS_SCHEMA),
            id_claim=_table_from_rows(id_claim_rows, ID_CLAIM_SCHEMA),
            rel_claim=_table_from_rows(rel_rows, REL_CLAIM_SCHEMA),
            label_claim=_table_from_rows(label_rows, LABEL_CLAIM_SCHEMA),
            judgement_or_queue=_table_from_rows(queue_rows, JUDGEMENT_OR_QUEUE_SCHEMA),
            source_pins=(pin,),
        )
        validate_arrow_table_schema(out.entity_obs, ENTITY_OBS_SCHEMA, label="ror_rels.entity_obs")
        validate_arrow_table_schema(out.id_claim, ID_CLAIM_SCHEMA, label="ror_rels.id_claim")
        validate_arrow_table_schema(out.rel_claim, REL_CLAIM_SCHEMA, label="ror_rels.rel_claim")
        validate_arrow_table_schema(out.label_claim, LABEL_CLAIM_SCHEMA, label="ror_rels.label_claim")
        validate_arrow_table_schema(out.judgement_or_queue, JUDGEMENT_OR_QUEUE_SCHEMA, label="ror_rels.judgement_or_queue")
        return out


def _table_from_rows(rows: list[dict[str, Any]], schema: pa.Schema) -> pa.Table:
    if not rows:
        return schema.empty_table()
    return pa.Table.from_pylist(rows, schema=schema)


__all__ = [
    "ROR_ID_RE",
    "ROR_RELS_METHOD_VERSION",
    "ROR_RULING_PARENT_CYCLE",
    "ROR_SHORT_ID_RE",
    "ROR_URL_PREFIX",
    "RorRelsConnector",
    "normalize_ror_id",
    "tarjan_scc_cycle_map",
    "tarjan_scc_cycle_nodes",
]
