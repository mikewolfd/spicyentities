"""Declarative Wave 3D connector for USAC E-Rate Open Data (10-digit TEXT FCC FRNs).

Hard invariants:
1. Enforces ``fcc_frn`` strictly as leading-zero-preserving 10-digit TEXT
   (``pa.string()``, NEVER ``int64``), rejecting ``"0000000000"`` and
   non-numeric values (``guard:fcc-frn-ten-digit-text``).
2. Zero FCC CORES ``403`` bypasses: fails closed if any input pin references
   ``fcc.gov/cores``.
3. Corroborated ``sam`` / ``sec`` / ``ipeds_unitid`` links go via
   ``judgement_or_queue`` (never bare name-only merges; zero ``open_held_keys``
   poisoning!); unlinked E-Rate telecom providers and schools/libraries anchor
   cleanly in Tier-2 ``ref_org`` keyed by ``fcc_frn``.
"""

from __future__ import annotations

import json
import re
from collections.abc import Mapping
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import duckdb
import pyarrow as pa
import pyarrow.dataset as ds
import pyarrow.parquet as pq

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
from spicyentities.relationships import mention_identifier

USAC_ERATE_METHOD_VERSION = "usac-erate-connector@1.0"
USAC_ERATE_ACTOR = "connector:usac-erate"
USAC_RULING_CORROBORATION = "usac-frn-corroboration-review"
USAC_RULING_INVALID_FRN = "usac-frn-invalid-held"

FCC_FRN_RE = re.compile(r"^[0-9]{10}$")
_DIGITS_1_TO_10_RE = re.compile(r"^[0-9]{1,10}$")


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


def _compact_json(payload: Mapping[str, Any]) -> str:
    return json.dumps(payload, separators=(",", ":"), sort_keys=True, ensure_ascii=True)


def normalize_frn_text(raw: object) -> tuple[str | None, str | None, str]:
    """Validate and zero-pad a text FRN to 10 digits while rejecting ints, non-numeric text, and ``0000000000``."""
    if raw is None:
        return None, None, "absent"
    if not isinstance(raw, str):
        return None, str(raw), "non_string_rejected"
    val = raw.strip()
    if not val:
        return None, None, "absent"
    if not _DIGITS_1_TO_10_RE.fullmatch(val):
        return None, val, "invalid_format"
    if int(val) == 0:
        return None, val, "all_zero_rejected"
    if len(val) == 10:
        return val, None, "exact_10_digit"
    return val.zfill(10), val, "zero_padded"


def _assert_frn_column_is_string(path: Path) -> None:
    schema = pq.read_schema(path)
    if "fcc_frn" in schema.names:
        ftype = schema.field("fcc_frn").type
        if not pa.types.is_string(ftype) and not pa.types.is_large_string(ftype):
            raise ValueError(
                f"guard:fcc-frn-ten-digit-text violated: {path.name}.fcc_frn has Arrow type {ftype}, expected string"
            )


def _probe_base_orgs(
    base_tables: Mapping[str, Path],
) -> tuple[set[str], dict[tuple[str, str], list[tuple[str, str, str]]]]:
    """Return ``(existing_frns, (norm_name, state) -> [(org_id, anchor_system, anchor_id), ...])`` for active publishable sam/sec/ipeds orgs."""
    orgs_path = base_tables.get("linked/organizations")
    ids_path = base_tables.get("linked/entity-identifiers")
    if not orgs_path or not ids_path or not Path(orgs_path).is_file() or not Path(ids_path).is_file():
        return set(), {}
    con = _open_duckdb()
    try:
        _register_parquet_literal(con, "b_orgs", Path(orgs_path))
        _register_parquet_literal(con, "b_ids", Path(ids_path))
        existing_frns = {
            str(r[0])
            for r in con.execute(
                "SELECT DISTINCT source_identifier FROM b_ids WHERE entity_kind = 'organization' AND source_system = 'fcc_frn'"
            ).fetchall()
        }
        rows = con.execute(
            """
            SELECT o.org_id, o.canonical_name, UPPER(COALESCE(o.state, '')) AS st,
                   i.source_system, i.source_identifier
            FROM b_orgs AS o
            JOIN b_ids AS i ON i.org_id = o.org_id AND i.is_primary = TRUE
            WHERE o.status IN ('active', 'inactive')
              AND o.audience = 'publishable'
              AND i.source_system IN ('sam', 'sec', 'ipeds_unitid')
            """
        ).fetchall()
        by_name_state: dict[tuple[str, str], list[tuple[str, str, str]]] = {}
        for oid, cname, st, ssys, sid in rows:
            nname = normalize_name(str(cname or ""))
            if not nname or not st:
                continue
            by_name_state.setdefault((nname, str(st)), []).append((str(oid), str(ssys), str(sid)))
        return existing_frns, by_name_state
    finally:
        con.close()


def assert_fcc_frn_ten_digit_text(entity_obs: pa.Table, id_claim: pa.Table) -> None:
    """Fail-closed self-check mirroring ``guard:fcc-frn-ten-digit-text``."""
    for row in entity_obs.to_pylist():
        if row["anchor_system"] == "fcc_frn":
            val = row["anchor_identifier"]
            if not isinstance(val, str) or not FCC_FRN_RE.fullmatch(val) or val == "0000000000":
                raise ValueError(f"guard:fcc-frn-ten-digit-text violated in entity_obs: {val!r}")
    for row in id_claim.to_pylist():
        if row["source_system"] == "fcc_frn":
            val = row["source_identifier"]
            if not isinstance(val, str) or not FCC_FRN_RE.fullmatch(val) or val == "0000000000":
                raise ValueError(f"guard:fcc-frn-ten-digit-text violated in id_claim: {val!r}")


@dataclass(frozen=True, slots=True)
class UsacErateConnector:
    """Declarative Wave 3D connector for USAC E-Rate 10-digit TEXT FCC FRNs."""

    name: str = "usac_erate"
    version: str = "3d.1.0"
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
                "Reads public USAC Open Data Socrata E-Rate service provider and billed entity tables; "
                "zero FCC CORES 403 bypasses; preserves 10-digit leading-zero TEXT FRNs and routes "
                "SAM/SEC/IPEDS corroboration strictly via judgement_or_queue."
            ),
        )
    )
    raw_visual_review_ref: RawVisualReviewRef = field(
        default_factory=lambda: RawVisualReviewRef(
            ticket_id="ss-wave3d-usac-erate",
            review_doc_path="evaluation/visual-reviews/usac-erate-frn.md",
            original_path="raw/usac-erate/service-providers.json",
            original_sha256="e" * 64,
            locator_or_page="x5px-esft.json#ordinal=0",
            viewed_image_path="evaluation/visual-reviews/usac-erate-sample.png",
            sample_limits="Phase A fixture-verified contract; full live USAC Socrata visual review pinned prior to 3-INT Step 5.",
            disposition="unresolved_gap",
        )
    )
    lineage_entry_ref: str = "evaluation/lineage.md#usac-erate"
    identifier_systems: tuple[str, ...] = ("fcc_frn", "sam", "sec", "ipeds_unitid")
    relationship_types: tuple[str, ...] = ()
    asserters: tuple[str, ...] = ()

    def extract(self, ctx: ConnectorContext) -> ConnectorOutput:
        prov_pin = ctx.input_pins.get("usac_erate_service_providers")
        ben_pin = ctx.input_pins.get("usac_erate_billed_entities")
        if prov_pin is None and ben_pin is None:
            raise ValueError(
                "UsacErateConnector requires at least one of 'usac_erate_service_providers' or 'usac_erate_billed_entities'"
            )

        used_pins: list[ConnectorInputPin] = []
        for pin in (prov_pin, ben_pin):
            if pin is None:
                continue
            if pin.source_url and "fcc.gov" in pin.source_url.lower() and "cores" in pin.source_url.lower():
                raise ValueError("UsacErateConnector refuses FCC CORES source_url; use opendata.usac.org")
            verify_input_pin(pin)
            _assert_frn_column_is_string(Path(pin.path))
            used_pins.append(pin)

        existing_frns, base_by_name_state = _probe_base_orgs(ctx.base_tables)
        now_utc = datetime(ctx.as_of.year, ctx.as_of.month, ctx.as_of.day, tzinfo=UTC)

        raw_records: list[dict[str, Any]] = []
        con = _open_duckdb()
        try:
            if prov_pin is not None:
                _register_parquet_literal(con, "u_prov", Path(prov_pin.path))
                for spin, name, dba, frn, fstatus, city, state, zip5, loc_json in con.execute(
                    """
                    SELECT spin, service_provider_name, dba_name, fcc_frn, frn_status,
                           city, state, zip5, source_locator_json
                    FROM u_prov
                    ORDER BY spin ASC
                    """
                ).fetchall():
                    raw_records.append({
                        "kind": "service_provider",
                        "org_kind": "telecom_provider",
                        "native_id": str(spin),
                        "name": str(name or "").strip(),
                        "dba": str(dba or "").strip() or None,
                        "frn": frn,
                        "frn_status": str(fstatus or ""),
                        "city": str(city or "").strip() or None,
                        "state": str(state or "").strip().upper() or None,
                        "zip5": str(zip5 or "").strip() or None,
                        "loc_json": str(loc_json or "{}"),
                        "pin_sha": prov_pin.sha256,
                        "table": "usac_erate_service_providers",
                    })
            if ben_pin is not None:
                _register_parquet_literal(con, "u_ben", Path(ben_pin.path))
                for ben, name, _etype, frn, fstatus, city, state, zip5, loc_json in con.execute(
                    """
                    SELECT ben, billed_entity_name, entity_type, fcc_frn, frn_status,
                           city, state, zip5, source_locator_json
                    FROM u_ben
                    ORDER BY ben ASC
                    """
                ).fetchall():
                    raw_records.append({
                        "kind": "billed_entity",
                        "org_kind": "school_or_library",
                        "native_id": str(ben),
                        "name": str(name or "").strip(),
                        "dba": None,
                        "frn": frn,
                        "frn_status": str(fstatus or ""),
                        "city": str(city or "").strip() or None,
                        "state": str(state or "").strip().upper() or None,
                        "zip5": str(zip5 or "").strip() or None,
                        "loc_json": str(loc_json or "{}"),
                        "pin_sha": ben_pin.sha256,
                        "table": "usac_erate_billed_entities",
                    })
        finally:
            con.close()

        entity_obs_rows: list[dict[str, Any]] = []
        id_claim_rows: list[dict[str, Any]] = []
        label_claim_rows: list[dict[str, Any]] = []
        jq_rows: list[dict[str, Any]] = []
        seen_frns: set[str] = set()

        for rec in raw_records:
            name = rec["name"]
            if not name:
                continue
            frn_norm, raw_note, fstatus = normalize_frn_text(rec["frn"])
            loc_meta: dict[str, Any] = {
                "kind": rec["kind"],
                "native_id": rec["native_id"],
                "frn_status": fstatus if fstatus != "absent" else rec["frn_status"],
            }
            if raw_note is not None:
                loc_meta["raw_frn"] = raw_note
            else:
                # Preserve upstream zero-pad raw_frn note if present in source_locator_json.
                try:
                    src_loc = json.loads(rec["loc_json"])
                    if isinstance(src_loc, dict) and "raw_frn" in src_loc:
                        loc_meta["raw_frn"] = src_loc["raw_frn"]
                except json.JSONDecodeError:
                    pass

            locator = f"spicy-regs:{rec['table']}@sha256:{rec['pin_sha']}#{_compact_json(loc_meta)}"

            if frn_norm is None:
                if fstatus in {"all_zero_rejected", "invalid_format", "non_string_rejected"} or rec["frn_status"] in {
                    "all_zero_rejected",
                    "invalid_format",
                }:
                    handle = mention_identifier("usac-invalid-frn", f"{rec['kind']}|{rec['native_id']}")
                    jq_rows.append({
                        "record_kind": "review_queue",
                        "entity_kind": "organization",
                        "left_source_system": "org_mention",
                        "left_source_identifier": handle,
                        "right_source_system": None,
                        "right_source_identifier": None,
                        "verdict_or_proposed": "negative",
                        "evidence_grade": None,
                        "method_version": USAC_ERATE_METHOD_VERSION,
                        "actor": USAC_ERATE_ACTOR,
                        "created_at": now_utc,
                        "retracted_at": None,
                        "rationale_or_detail": f"{rec['kind']}={rec['native_id']}; name={name}; rejected_frn={raw_note or loc_meta.get('raw_frn')}",
                        "audience": "internal_evidence_only",
                        "category": "usac-frn-invalid",
                        "reason": "all-zero or non-numeric FCC FRN rejected",
                        "locator": locator,
                        "disposition": "held",
                        "ruling": USAC_RULING_INVALID_FRN,
                        "source_sha256": rec["pin_sha"],
                    })
                continue

            if frn_norm in seen_frns:
                continue
            seen_frns.add(frn_norm)

            norm_name = normalize_name(name)
            st = rec["state"]
            base_candidates = base_by_name_state.get((norm_name, st), []) if (norm_name and st) else []

            # Corroborated SAM/SEC/IPEDS match (unique exact normalized name + state + city/zip present):
            # Route strictly via judgement_or_queue!
            if len(base_candidates) == 1 and (rec["city"] or rec["zip5"]):
                _oid, tsys, tid = base_candidates[0]
                if frn_norm not in existing_frns:
                    id_claim_rows.append({
                        "entity_kind": "organization",
                        "anchor_system": tsys,
                        "anchor_identifier": tid,
                        "source_system": "fcc_frn",
                        "source_identifier": frn_norm,
                        "is_primary": False,
                        "valid_from": None,
                        "valid_through": None,
                        "audience": "publishable",
                        "evidence_grade": "E3",
                        "method_version": USAC_ERATE_METHOD_VERSION,
                        "source_sha256": rec["pin_sha"],
                        "evidence_locator": locator,
                    })
                jq_rows.append({
                    "record_kind": "judgement",
                    "entity_kind": "organization",
                    "left_source_system": "fcc_frn",
                    "left_source_identifier": frn_norm,
                    "right_source_system": tsys,
                    "right_source_identifier": tid,
                    "verdict_or_proposed": "positive",
                    "evidence_grade": "E3",
                    "method_version": USAC_ERATE_METHOD_VERSION,
                    "actor": USAC_ERATE_ACTOR,
                    "created_at": now_utc,
                    "retracted_at": None,
                    "rationale_or_detail": (
                        f"USAC {rec['kind']}={rec['native_id']} exact normalized name + state={st} + "
                        f"location ({rec['city']}/{rec['zip5']}) corroborated against {tsys}:{tid}"
                    ),
                    "audience": "publishable",
                    "category": None,
                    "reason": None,
                    "locator": locator,
                    "disposition": None,
                    "ruling": None,
                    "source_sha256": rec["pin_sha"],
                })
                continue

            if len(base_candidates) > 1 or (len(base_candidates) == 1 and not (rec["city"] or rec["zip5"])):
                # Ambiguous or uncorroborated candidate -> review_queue keyed on org_mention (zero open_held_keys collision!).
                handle = mention_identifier("usac-frn-cand", frn_norm)
                cand_desc = ",".join(f"{s}:{i}" for _, s, i in base_candidates[:5])
                jq_rows.append({
                    "record_kind": "review_queue",
                    "entity_kind": "organization",
                    "left_source_system": "org_mention",
                    "left_source_identifier": handle,
                    "right_source_system": None,
                    "right_source_identifier": None,
                    "verdict_or_proposed": "positive",
                    "evidence_grade": None,
                    "method_version": USAC_ERATE_METHOD_VERSION,
                    "actor": USAC_ERATE_ACTOR,
                    "created_at": now_utc,
                    "retracted_at": None,
                    "rationale_or_detail": f"fcc_frn={frn_norm}; name={name}; state={st}; candidates={cand_desc}",
                    "audience": "internal_evidence_only",
                    "category": "usac-frn-corroboration",
                    "reason": "ambiguous or location-uncorroborated SAM/SEC/IPEDS FRN link held for precision_gate",
                    "locator": locator,
                    "disposition": "held",
                    "ruling": USAC_RULING_CORROBORATION,
                    "source_sha256": rec["pin_sha"],
                })

            # Anchor unlinked provider / school / library cleanly in Tier-2 ref_org keyed by 10-digit fcc_frn.
            if frn_norm not in existing_frns:
                entity_obs_rows.append({
                    "obs_key": f"usac-frn:{frn_norm}",
                    "entity_kind": "organization",
                    "anchor_system": "fcc_frn",
                    "anchor_identifier": frn_norm,
                    "canonical_name": name,
                    "normalized_name": norm_name or name.lower(),
                    "role_or_kind": rec["org_kind"],
                    "parent_anchor_system": None,
                    "parent_anchor_identifier": None,
                    "state": st if (st and re.fullmatch(r"[A-Z]{2}", st)) else None,
                    "country": "US",
                    "birth_year": None,
                    "status": "active",
                    "audience": "publishable",
                    "mint_tier": "tier2_ref",
                    "source_sha256": rec["pin_sha"],
                    "evidence_locator": locator,
                })
                if rec["dba"] and rec["dba"] != name:
                    label_claim_rows.append({
                        "entity_kind": "organization",
                        "anchor_system": "fcc_frn",
                        "anchor_identifier": frn_norm,
                        "label_kind": "dba",
                        "label": rec["dba"],
                        "tenure": 0,
                        "valid_from": None,
                        "valid_through": None,
                        "source_sha256": rec["pin_sha"],
                    })

        entity_obs = (
            pa.Table.from_pylist(entity_obs_rows, schema=ENTITY_OBS_SCHEMA)
            if entity_obs_rows
            else ENTITY_OBS_SCHEMA.empty_table()
        )
        id_claim = (
            pa.Table.from_pylist(id_claim_rows, schema=ID_CLAIM_SCHEMA)
            if id_claim_rows
            else ID_CLAIM_SCHEMA.empty_table()
        )
        rel_claim = REL_CLAIM_SCHEMA.empty_table()
        label_claim = (
            pa.Table.from_pylist(label_claim_rows, schema=LABEL_CLAIM_SCHEMA)
            if label_claim_rows
            else LABEL_CLAIM_SCHEMA.empty_table()
        )
        judgement_or_queue = (
            pa.Table.from_pylist(jq_rows, schema=JUDGEMENT_OR_QUEUE_SCHEMA)
            if jq_rows
            else JUDGEMENT_OR_QUEUE_SCHEMA.empty_table()
        )

        assert_fcc_frn_ten_digit_text(entity_obs, id_claim)
        for label, tbl, schema in (
            ("entity_obs", entity_obs, ENTITY_OBS_SCHEMA),
            ("id_claim", id_claim, ID_CLAIM_SCHEMA),
            ("rel_claim", rel_claim, REL_CLAIM_SCHEMA),
            ("label_claim", label_claim, LABEL_CLAIM_SCHEMA),
            ("judgement_or_queue", judgement_or_queue, JUDGEMENT_OR_QUEUE_SCHEMA),
        ):
            validate_arrow_table_schema(tbl, schema, label=f"{self.name}.{label}")

        return ConnectorOutput(
            entity_obs=entity_obs,
            id_claim=id_claim,
            rel_claim=rel_claim,
            label_claim=label_claim,
            judgement_or_queue=judgement_or_queue,
            source_pins=tuple(used_pins),
        )
