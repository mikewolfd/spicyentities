"""Declarative Wave 2C connector for U.S. Treasury OFAC Sanctions (SDN Enhanced XML).

Consumes pinned ``ofac_entity_observations`` (and optional ``ofac_snapshots``)
Parquet tables from ``data.spicygov.ai`` (``generations/ofac-sanctions/``).

Hard privacy & structural invariants:
1. Strict non-individual public export filter: ONLY
   ``LOWER(TRIM(entity_type_raw)) IN ('entity', 'organization', 'vessel', 'aircraft')``
   publish as ``tier2_ref`` ``ofac_uid`` organizations. Individual natural-person
   SDN entries stay strictly out of public export (never emitted as publishable
   entities, identifiers, labels, or relationship endpoints).
2. Zero personal ID PII: ONLY validated institutional ``LEI`` identifiers are
   emitted as ``id_claim`` (passports, national IDs, tax IDs, DOBs, and driver
   licenses are dropped).
3. Supports BOTH live OFAC Enhanced XML JSON-AST payloads (as stored in
   ``ofac_entity_observations.parquet``) AND normalized structured JSON lists.
4. Explicit ``ofac_related_to`` edges emit ONLY between two admitted non-individual
   ``ofac_uid``s, rejecting self-loops and cyclic edges (Tarjan SCC guard), and
   preserving verbatim ``source_locator_json`` fields in ``evidence_locator``.
"""

from __future__ import annotations

import json
import re
from collections.abc import Mapping
from dataclasses import dataclass, field
from datetime import date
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
    ConnectorInputPin,
    ConnectorOutput,
    ExportTier,
    MintTier,
    RawVisualReviewRef,
    StatutoryWallAttestation,
    validate_arrow_table_schema,
    verify_input_pin,
)
from spicyentities.names import normalize_name

OFAC_UID_RE = re.compile(r"^[0-9]{1,10}$")
LEI_RE = re.compile(r"^[A-Z0-9]{18}[0-9]{2}$")
OFAC_METHOD_VERSION = "ofac-connector@1.0"
ALLOWED_PUBLIC_ENTITY_TYPES: frozenset[str] = frozenset({"entity", "organization", "vessel", "aircraft"})

_CTRL_RE = re.compile(r"[\x00-\x1f\x7f]+")
_WS_RE = re.compile(r"\s+")


def _clean_text(value: object) -> str:
    if value is None:
        return ""
    return _WS_RE.sub(" ", _CTRL_RE.sub(" ", str(value).replace("\xa0", " "))).strip()


def _compact_json(payload: Mapping[str, Any]) -> str:
    return json.dumps(payload, separators=(",", ":"), sort_keys=True, ensure_ascii=True)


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


def _xml_local_name(tag: object) -> str:
    if not isinstance(tag, str):
        return ""
    if "}" in tag:
        return tag.rsplit("}", 1)[-1]
    return tag


def _xml_attrs(node: Mapping[str, Any]) -> dict[str, str]:
    attrs = node.get("attributes")
    if isinstance(attrs, Mapping):
        return {str(k): str(v) for k, v in attrs.items()}
    if isinstance(attrs, list):
        out: dict[str, str] = {}
        for item in attrs:
            if isinstance(item, (list, tuple)) and len(item) >= 2:
                out[str(item[0])] = str(item[1])
        return out
    return {}


def _xml_text(node: Any) -> str:
    if isinstance(node, str):
        return _clean_text(node)
    if isinstance(node, Mapping):
        content = node.get("content")
        if isinstance(content, list):
            parts = [part for part in content if isinstance(part, str)]
            return _clean_text(" ".join(parts))
        if isinstance(content, str):
            return _clean_text(content)
    return ""


def _iter_xml_nodes(obj: Any, target_local_name: str) -> list[Mapping[str, Any]]:
    found: list[Mapping[str, Any]] = []
    stack: list[Any] = [obj]
    while stack:
        cur = stack.pop()
        if isinstance(cur, list):
            stack.extend(reversed(cur))
        elif isinstance(cur, Mapping):
            if _xml_local_name(cur.get("name")) == target_local_name:
                found.append(cur)
            content = cur.get("content")
            if isinstance(content, list):
                stack.extend(reversed(content))
    return found


def _child_text(node: Mapping[str, Any], child_local_name: str) -> str:
    content = node.get("content")
    if not isinstance(content, list):
        return ""
    for item in content:
        if isinstance(item, Mapping) and _xml_local_name(item.get("name")) == child_local_name:
            return _xml_text(item)
    return ""


def _safe_json_loads(raw: object) -> Any:
    if raw is None:
        return None
    if not isinstance(raw, str):
        return raw
    stripped = raw.strip()
    if not stripped:
        return None
    try:
        return json.loads(stripped)
    except json.JSONDecodeError:
        return None


def extract_ofac_names(primary_names_json: object, names_json: object) -> tuple[str | None, list[str]]:
    """Return ``(canonical_name, aliases)`` from OFAC primary_names_json + names_json."""
    primary_list = _safe_json_loads(primary_names_json)
    canonical: str | None = None
    all_names: list[str] = []

    if isinstance(primary_list, list):
        for item in primary_list:
            cleaned = _clean_text(item)
            if cleaned:
                if canonical is None:
                    canonical = cleaned
                all_names.append(cleaned)

    parsed_names = _safe_json_loads(names_json)
    if parsed_names is not None:
        # Handle Enhanced XML AST (<name> -> <translations>/<translation> -> <formattedFullName>/<formattedLastName>)
        xml_translations = _iter_xml_nodes(parsed_names, "translation")
        for tr in xml_translations:
            candidate = _child_text(tr, "formattedFullName") or _child_text(tr, "formattedLastName")
            if candidate:
                if canonical is None and _child_text(tr, "isPrimary").lower() == "true":
                    canonical = candidate
                all_names.append(candidate)
        if not xml_translations:
            # Handle plain list of strings or dicts ({"name": ..., "is_primary": ...})
            if isinstance(parsed_names, list):
                for entry in parsed_names:
                    if isinstance(entry, str):
                        c = _clean_text(entry)
                        if c:
                            all_names.append(c)
                    elif isinstance(entry, Mapping):
                        c = _clean_text(
                            entry.get("name")
                            or entry.get("formattedFullName")
                            or entry.get("formattedLastName")
                            or entry.get("label")
                        )
                        if c:
                            if canonical is None and bool(entry.get("is_primary") or entry.get("isPrimary")):
                                canonical = c
                            all_names.append(c)

    if canonical is None and all_names:
        canonical = all_names[0]
    if canonical is None:
        return None, []

    seen: set[str] = {canonical}
    aliases: list[str] = []
    for name in all_names:
        if name not in seen:
            seen.add(name)
            aliases.append(name)
    return canonical, aliases


_OFAC_LEI_TYPE_NAMES: frozenset[str] = frozenset({
    "LEI",
    "LEGAL ENTITY IDENTIFIER",
    "LEGAL ENTITY NUMBER",
})


def _is_ofac_lei_type(id_type: str) -> bool:
    return "LEI" in id_type or id_type in _OFAC_LEI_TYPE_NAMES


def extract_ofac_institutional_leis(identifiers_json: object) -> list[str]:
    """Extract ONLY validated institutional LEIs from identifiers_json (zero personal ID PII)."""
    parsed = _safe_json_loads(identifiers_json)
    if parsed is None:
        return []
    leis: set[str] = set()

    xml_docs = _iter_xml_nodes(parsed, "identityDocument")
    for doc in xml_docs:
        id_type = _child_text(doc, "type").upper()
        doc_num = _child_text(doc, "documentNumber").upper()
        is_valid = _child_text(doc, "isValid").lower()
        if is_valid == "false":
            continue
        if _is_ofac_lei_type(id_type):
            candidate = re.sub(r"[^A-Z0-9]", "", doc_num)
            if LEI_RE.fullmatch(candidate):
                leis.add(candidate)

    if not xml_docs and isinstance(parsed, list):
        for item in parsed:
            if not isinstance(item, Mapping):
                continue
            id_type = _clean_text(item.get("type") or item.get("id_type")).upper()
            doc_num = _clean_text(item.get("value") or item.get("documentNumber") or item.get("id_number")).upper()
            if _is_ofac_lei_type(id_type):
                candidate = re.sub(r"[^A-Z0-9]", "", doc_num)
                if LEI_RE.fullmatch(candidate):
                    leis.add(candidate)

    return sorted(leis)


def extract_ofac_relationships(relationships_json: object) -> list[tuple[str, str]]:
    """Return list of ``(target_ofac_uid, relation_type)`` from OFAC relationships_json."""
    parsed = _safe_json_loads(relationships_json)
    if parsed is None:
        return []
    results: list[tuple[str, str]] = []

    xml_rels = _iter_xml_nodes(parsed, "relationship")
    for rel in xml_rels:
        rel_type = _child_text(rel, "type") or "related_to"
        content = rel.get("content")
        if isinstance(content, list):
            for child in content:
                if isinstance(child, Mapping) and _xml_local_name(child.get("name")) == "relatedEntity":
                    attrs = _xml_attrs(child)
                    target_id = _clean_text(attrs.get("entityId") or attrs.get("entity_id"))
                    if OFAC_UID_RE.fullmatch(target_id):
                        results.append((target_id, rel_type))

    if not xml_rels and isinstance(parsed, list):
        for item in parsed:
            if not isinstance(item, Mapping):
                continue
            target_id = _clean_text(
                item.get("related_entity_id")
                or item.get("entity_id")
                or item.get("entityId")
                or item.get("target_uid")
            )
            rel_type = _clean_text(item.get("type") or item.get("relation_type")) or "related_to"
            if OFAC_UID_RE.fullmatch(target_id):
                results.append((target_id, rel_type))

    return results


def _tarjan_scc_cycle_map(edges: list[tuple[str, str]]) -> dict[str, int]:
    """Map nodes participating in any directed cycle (SCC size >= 2 or self-loop) to their SCC ID."""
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


def _snapshot_date_from_locator(source_locator_json: object, fallback: date) -> date:
    parsed = _safe_json_loads(source_locator_json)
    if isinstance(parsed, Mapping):
        obs = parsed.get("observed_at")
        if isinstance(obs, str) and len(obs) >= 10:
            try:
                return date.fromisoformat(obs[:10])
            except ValueError:
                pass
    return fallback


@dataclass(frozen=True, slots=True)
class OfacConnector:
    """Declarative Wave 2C connector for Treasury OFAC non-individual sanctioned entities."""

    name: str = "ofac"
    version: str = "2c.1.0"
    export_tier: ExportTier = "public_clean"
    mint_tier: MintTier = "tier2_ref"
    statutory_wall_attestation: StatutoryWallAttestation = field(
        default_factory=lambda: StatutoryWallAttestation(
            excludes_52_usc_30111_a_4=True,
            excludes_5_usc_13107=True,
            excludes_daniel_anderl_pii=True,
            ein_never_merge_key=True,
            private_individuals_internal=True,
            notes=(
                "Strictly excludes Individual SDN entries from public export; only non-individual "
                "entities, vessels, and aircraft emit ofac_uid records, institutional LEIs, and "
                "non-individual-to-non-individual ofac_related_to edges."
            ),
        )
    )
    raw_visual_review_ref: RawVisualReviewRef = field(
        default_factory=lambda: RawVisualReviewRef(
            ticket_id="ss-wave2c-ofac",
            review_doc_path="artifacts/spicyentities-wave2-visual-reviews-20261223/VISUAL-REVIEW.md",
            original_path="corpora/spicyregs/raw/objects/sha256/09/09f9294dabe271155abbaa2ef66da31705706e823a5b918687ba8d28b63ec41d",
            original_sha256="09f9294dabe271155abbaa2ef66da31705706e823a5b918687ba8d28b63ec41d",
            locator_or_page="SDN_ENHANCED.XML#entity[@id=17013,7116,4632,4243,2676]",
            viewed_image_path="artifacts/spicyentities-wave2-visual-reviews-20261223/images/04_ofac_sdn.png",
            sample_limits=(
                "Visually inspected raw SDN_ENHANCED.XML (member SHA-256 b74d8027...): fixed P1 "
                "'Legal Entity Number' LEI label (186 LEIs); 7,541 Individual PII records excluded."
            ),
            disposition="corrected",
        )
    )
    lineage_entry_ref: str = "evaluation/lineage.md#treasury-ofac-sdn"
    identifier_systems: tuple[str, ...] = ("ofac_uid", "lei")
    relationship_types: tuple[str, ...] = ("ofac_related_to",)
    asserters: tuple[str, ...] = ("treasury:ofac-sdn",)

    def extract(self, ctx: ConnectorContext) -> ConnectorOutput:
        """Extract non-individual OFAC entities, LEI claims, aliases, and acyclic entity relationships."""
        if "ofac_entity_observations" not in ctx.input_pins:
            raise ValueError("OfacConnector requires pinned input 'ofac_entity_observations' in ctx.input_pins")

        obs_pin = ctx.input_pins["ofac_entity_observations"]
        verify_input_pin(obs_pin)
        used_pins: list[ConnectorInputPin] = [obs_pin]

        snap_pin = ctx.input_pins.get("ofac_snapshots")
        if snap_pin is not None:
            verify_input_pin(snap_pin)
            used_pins.append(snap_pin)

        con = _open_duckdb()
        try:
            _register_parquet_literal(con, "ofac_obs_raw", Path(obs_pin.path))
            # Filter strictly in DuckDB to non-individual types for public export;
            # individual SDN people NEVER leave this filter into public tables.
            rows = con.execute(
                """
                SELECT entity_id, entity_type_raw, primary_names_json, names_json,
                       identifiers_json, relationships_json, source_locator_json, source_record_id
                FROM ofac_obs_raw
                WHERE LOWER(TRIM(COALESCE(entity_type_raw, ''))) IN ('entity', 'organization', 'vessel', 'aircraft')
                ORDER BY entity_id ASC, COALESCE(source_record_id, '') ASC
                """
            ).fetchall()
        finally:
            con.close()

        entity_obs_rows: list[dict[str, Any]] = []
        id_claim_rows: list[dict[str, Any]] = []
        label_claim_rows: list[dict[str, Any]] = []
        admitted_uids: set[str] = set()
        raw_rel_candidates: list[tuple[str, str, str, date, str]] = []
        seen_id_claims: set[tuple[str, str, str, str]] = set()
        seen_labels: set[tuple[str, str, str, str]] = set()

        for entity_id, entity_type_raw, primary_json, names_json, ids_json, rels_json, loc_json, src_rec_id in rows:
            uid = _clean_text(entity_id)
            if not OFAC_UID_RE.fullmatch(uid):
                continue
            etype = _clean_text(entity_type_raw).lower()
            if etype not in ALLOWED_PUBLIC_ENTITY_TYPES:
                continue

            canonical_name, aliases = extract_ofac_names(primary_json, names_json)
            if not canonical_name:
                continue
            norm_name = normalize_name(canonical_name)
            if not norm_name:
                continue

            obs_date = _snapshot_date_from_locator(loc_json, ctx.as_of)
            parsed_loc = _safe_json_loads(loc_json)
            loc_payload: dict[str, Any] = {
                "entity_id": uid,
                "entity_type": etype,
            }
            if isinstance(parsed_loc, Mapping):
                for k in ("member_name", "source_xpath", "observed_at"):
                    if parsed_loc.get(k):
                        loc_payload[k] = _clean_text(parsed_loc[k])
            if src_rec_id:
                loc_payload["source_record_id"] = _clean_text(src_rec_id)
            ev_locator = (
                f"spicy-regs:ofac_entity_observations@sha256:{obs_pin.sha256}"
                f"#{_compact_json(loc_payload)}"
            )

            if uid not in admitted_uids:
                admitted_uids.add(uid)
                entity_obs_rows.append({
                    "obs_key": f"ofac:uid:{uid}",
                    "entity_kind": "organization",
                    "anchor_system": "ofac_uid",
                    "anchor_identifier": uid,
                    "canonical_name": canonical_name,
                    "normalized_name": norm_name,
                    "role_or_kind": "sanctioned_organization",
                    "parent_anchor_system": None,
                    "parent_anchor_identifier": None,
                    "state": None,
                    "country": None,
                    "birth_year": None,
                    "status": "active",
                    "audience": "publishable",
                    "mint_tier": "tier2_ref",
                    "source_sha256": obs_pin.sha256,
                    "evidence_locator": ev_locator,
                })

                pk = ("ofac_uid", uid, "ofac_uid", uid)
                if pk not in seen_id_claims:
                    seen_id_claims.add(pk)
                    id_claim_rows.append({
                        "entity_kind": "organization",
                        "anchor_system": "ofac_uid",
                        "anchor_identifier": uid,
                        "source_system": "ofac_uid",
                        "source_identifier": uid,
                        "is_primary": True,
                        "valid_from": obs_date,
                        "valid_through": None,
                        "audience": "publishable",
                        "evidence_grade": "E1",
                        "method_version": OFAC_METHOD_VERSION,
                        "source_sha256": obs_pin.sha256,
                        "evidence_locator": ev_locator,
                    })

                lk_canon = ("ofac_uid", uid, "canonical", canonical_name)
                if lk_canon not in seen_labels:
                    seen_labels.add(lk_canon)
                    label_claim_rows.append({
                        "entity_kind": "organization",
                        "anchor_system": "ofac_uid",
                        "anchor_identifier": uid,
                        "label_kind": "canonical",
                        "label": canonical_name,
                        "tenure": 0,
                        "valid_from": obs_date,
                        "valid_through": None,
                        "source_sha256": obs_pin.sha256,
                    })

            for alias in aliases:
                lk_alias = ("ofac_uid", uid, "alias", alias)
                if lk_alias not in seen_labels:
                    seen_labels.add(lk_alias)
                    label_claim_rows.append({
                        "entity_kind": "organization",
                        "anchor_system": "ofac_uid",
                        "anchor_identifier": uid,
                        "label_kind": "alias",
                        "label": alias,
                        "tenure": 0,
                        "valid_from": obs_date,
                        "valid_through": None,
                        "source_sha256": obs_pin.sha256,
                    })

            for lei in extract_ofac_institutional_leis(ids_json):
                ik = ("ofac_uid", uid, "lei", lei)
                if ik not in seen_id_claims:
                    seen_id_claims.add(ik)
                    id_claim_rows.append({
                        "entity_kind": "organization",
                        "anchor_system": "ofac_uid",
                        "anchor_identifier": uid,
                        "source_system": "lei",
                        "source_identifier": lei,
                        "is_primary": False,
                        "valid_from": obs_date,
                        "valid_through": None,
                        "audience": "publishable",
                        "evidence_grade": "E2",
                        "method_version": OFAC_METHOD_VERSION,
                        "source_sha256": obs_pin.sha256,
                        "evidence_locator": ev_locator,
                    })

            for target_uid, rel_type in extract_ofac_relationships(rels_json):
                if target_uid != uid:
                    raw_rel_candidates.append((uid, target_uid, rel_type, obs_date, ev_locator))

        # Keep ONLY edges where BOTH endpoints are admitted non-individual OFAC UIDs (no individual leaks!)
        filtered_edges = [
            cand for cand in raw_rel_candidates
            if cand[0] in admitted_uids and cand[1] in admitted_uids and cand[0] != cand[1]
        ]
        # Reject intra-SCC cyclic edges (Tarjan SCC >= 2) while preserving acyclic inter-SCC bridges!
        scc_map = _tarjan_scc_cycle_map([(u, v) for u, v, *_ in filtered_edges])

        rel_agg: dict[tuple[str, str, date], dict[str, Any]] = {}
        for subj_uid, obj_uid, rel_type, obs_date, ev_locator in filtered_edges:
            subj_scc = scc_map.get(subj_uid)
            if subj_scc is not None and subj_scc == scc_map.get(obj_uid):
                continue
            rkey = (subj_uid, obj_uid, obs_date)
            existing = rel_agg.get(rkey)
            if existing is None:
                rel_agg[rkey] = {
                    "relationship_type": "ofac_related_to",
                    "subject_kind": "organization",
                    "subject_system": "ofac_uid",
                    "subject_identifier": subj_uid,
                    "subject_mention_text": None,
                    "object_kind": "organization",
                    "object_system": "ofac_uid",
                    "object_identifier": obj_uid,
                    "object_mention_text": None,
                    "valid_from": obs_date,
                    "valid_through": None,
                    "validity_basis": "snapshot",
                    "first_observed_on": obs_date,
                    "last_observed_on": obs_date,
                    "observation_count": 1,
                    "role_detail": rel_type,
                    "asserted_by": "treasury:ofac-sdn",
                    "method_version": OFAC_METHOD_VERSION,
                    "evidence_locator": ev_locator,
                    "assertion_basis": "publisher_stated",
                    "audience": "publishable",
                    "source_sha256": obs_pin.sha256,
                }
            else:
                existing["observation_count"] += 1
                if rel_type and existing["role_detail"] and rel_type not in existing["role_detail"]:
                    existing["role_detail"] = " | ".join(sorted({*existing["role_detail"].split(" | "), rel_type}))

        rel_rows = sorted(
            rel_agg.values(),
            key=lambda r: (r["subject_identifier"], r["object_identifier"], r["valid_from"]),
        )
        entity_obs_rows.sort(key=lambda r: r["obs_key"])
        id_claim_rows.sort(key=lambda r: (r["anchor_identifier"], r["source_system"], r["source_identifier"]))
        label_claim_rows.sort(key=lambda r: (r["anchor_identifier"], r["label_kind"], r["label"], r["tenure"]))

        out = ConnectorOutput(
            entity_obs=_table_from_rows(entity_obs_rows, ENTITY_OBS_SCHEMA),
            id_claim=_table_from_rows(id_claim_rows, ID_CLAIM_SCHEMA),
            rel_claim=_table_from_rows(rel_rows, REL_CLAIM_SCHEMA),
            label_claim=_table_from_rows(label_claim_rows, LABEL_CLAIM_SCHEMA),
            judgement_or_queue=JUDGEMENT_OR_QUEUE_SCHEMA.empty_table(),
            source_pins=tuple(used_pins),
        )
        validate_arrow_table_schema(out.entity_obs, ENTITY_OBS_SCHEMA, label="ofac.entity_obs")
        validate_arrow_table_schema(out.id_claim, ID_CLAIM_SCHEMA, label="ofac.id_claim")
        validate_arrow_table_schema(out.rel_claim, REL_CLAIM_SCHEMA, label="ofac.rel_claim")
        validate_arrow_table_schema(out.label_claim, LABEL_CLAIM_SCHEMA, label="ofac.label_claim")
        validate_arrow_table_schema(out.judgement_or_queue, JUDGEMENT_OR_QUEUE_SCHEMA, label="ofac.judgement_or_queue")
        return out


def _table_from_rows(rows: list[dict[str, Any]], schema: pa.Schema) -> pa.Table:
    if not rows:
        return schema.empty_table()
    return pa.Table.from_pylist(rows, schema=schema)


__all__ = [
    "ALLOWED_PUBLIC_ENTITY_TYPES",
    "LEI_RE",
    "OFAC_METHOD_VERSION",
    "OFAC_UID_RE",
    "OfacConnector",
    "extract_ofac_institutional_leis",
    "extract_ofac_names",
    "extract_ofac_relationships",
]
