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
from spicyentities.connectors._federal_agencies import (
    corp_match_key,
    corp_match_key_sql,
    is_safe_corporate_match_name,
)
from spicyentities.names import normalize_name
from spicyentities.relationships import mention_identifier

USAC_ERATE_METHOD_VERSION = "usac-erate-connector@1.0"
USAC_ERATE_1TO1_METHOD_VERSION = "usac-erate-name-state-1to1@1.0"
USAC_ERATE_ACTOR = "connector:usac-erate"
USAC_RULING_CORROBORATION = "usac-frn-corroboration-review"
USAC_RULING_INVALID_FRN = "usac-frn-invalid-held"

FCC_FRN_RE = re.compile(r"^[0-9]{10}$")
_DIGITS_1_TO_10_RE = re.compile(r"^[0-9]{1,10}$")

# P1-1: Generic school/institutional tokens that collide frequently within a state
# (e.g. "St. Mary Elementary School", "Central High School", "Trinity Lutheran School")
# and MUST NEVER auto-merge on bare (name, state) without verified zip5/city corroboration!
_GENERIC_SCHOOL_BLOCK_TOKENS: frozenset[str] = frozenset(
    {
        "catholic",
        "charter",
        "elementary",
        "high",
        "lutheran",
        "middle",
        "parish",
        "prep",
        "preparatory",
        "saint",
        "st",
    }
)


def _is_safe_usac_1to1_name(raw: str | None) -> bool:
    """Reject generic corporate names AND generic school names from address-absent 1:1 merges."""
    if not is_safe_corporate_match_name(raw):
        return False
    tokens = corp_match_key(raw).split()
    return not any(t in _GENERIC_SCHOOL_BLOCK_TOKENS for t in tokens)


def _open_duckdb() -> duckdb.DuckDBPyConnection:
    con = duckdb.connect(":memory:")
    con.execute("SET memory_limit = '2GB'")
    con.execute("SET threads = 3")
    con.execute("SET preserve_insertion_order = false")
    con.execute("SET TimeZone = 'UTC'")
    return con


def _register_parquet_literal(
    con: duckdb.DuckDBPyConnection, view_name: str, parquet_path: Path
) -> None:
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
    *,
    cand_ckeys: set[str] | None = None,
) -> tuple[
    dict[str, str],
    dict[tuple[str, str], list[tuple[str, str, str]]],
    dict[str, tuple[set[str], set[str]]],
]:
    """Return ``(existing_frn_to_org, (corp_match_key, state) -> [(org_id, anchor_sys, anchor_id)], org_id -> (norm_cities, zip5s))``
    for redirect-resolved active publishable ``sam`` / ``sec`` / ``ipeds_unitid`` orgs (including
    ``base_labels`` canonical/dba/alias entries via bounded SQL SEMI JOIN)."""
    orgs_path = base_tables.get("linked/organizations")
    ids_path = base_tables.get("linked/entity-identifiers")
    labels_path = base_tables.get("linked/entity-labels")
    redir_path = base_tables.get("linked/entity-redirects")
    if (
        not orgs_path
        or not ids_path
        or not Path(orgs_path).is_file()
        or not Path(ids_path).is_file()
    ):
        return {}, {}, {}
    con = _open_duckdb()
    try:
        _register_parquet_literal(con, "b_orgs", Path(orgs_path))
        _register_parquet_literal(con, "b_ids", Path(ids_path))
        if redir_path and Path(redir_path).is_file():
            _register_parquet_literal(con, "b_redir", Path(redir_path))
            redir_join = "LEFT JOIN b_redir AS r ON r.superseded_id = i.org_id"
            resolved_org = "COALESCE(r.current_id, i.org_id)"
        else:
            redir_join = ""
            resolved_org = "i.org_id"

        existing_frn_to_org: dict[str, str] = {}
        for frn_val, oid in con.execute(
            f"""
            SELECT i.source_identifier, {resolved_org} AS resolved_org_id
            FROM b_ids AS i
            {redir_join}
            WHERE i.entity_kind = 'organization' AND i.source_system = 'fcc_frn' AND i.org_id IS NOT NULL
            """
        ).fetchall():
            existing_frn_to_org[str(frn_val)] = str(oid)

        o_ckey_sql = corp_match_key_sql("o.canonical_name")
        if cand_ckeys is not None:
            con.register(
                "u_cand_ckeys",
                pa.table({"k": pa.array(sorted(cand_ckeys), type=pa.string())}),
            )
            ckey_filter_orgs = f"AND {o_ckey_sql} IN (SELECT k FROM u_cand_ckeys)"
        else:
            ckey_filter_orgs = ""

        rows = con.execute(
            f"""
            SELECT o.org_id, o.canonical_name, UPPER(COALESCE(o.state, '')) AS st,
                   i.source_system, i.source_identifier
            FROM b_ids AS i
            {redir_join}
            JOIN b_orgs AS o ON o.org_id = {resolved_org}
            WHERE i.is_primary = TRUE
              AND o.status IN ('active', 'inactive')
              AND o.audience = 'publishable'
              AND i.source_system IN ('sam', 'sec', 'ipeds_unitid')
              {ckey_filter_orgs}
            """
        ).fetchall()
        by_name_state: dict[tuple[str, str], list[tuple[str, str, str]]] = {}
        seen_name_state: set[tuple[str, str, str]] = set()
        anchor_to_org: dict[tuple[str, str], str] = {}
        for oid, cname, st, ssys, sid in rows:
            oid_s, ssys_s, sid_s, st_s = str(oid), str(ssys), str(sid), str(st)
            anchor_to_org[(ssys_s, sid_s)] = oid_s
            nname = corp_match_key(str(cname or ""))
            if not nname or not st_s:
                continue
            if (nname, st_s, oid_s) not in seen_name_state:
                seen_name_state.add((nname, st_s, oid_s))
                by_name_state.setdefault((nname, st_s), []).append(
                    (oid_s, ssys_s, sid_s)
                )

        # P1-1: Also check base_labels (canonical/dba/alias) so label collisions block false 1:1 merges!
        if labels_path and Path(labels_path).is_file():
            _register_parquet_literal(con, "b_labels", Path(labels_path))
            l_ckey_sql = corp_match_key_sql("l.label")
            ckey_filter_lbls = (
                f"AND {l_ckey_sql} IN (SELECT k FROM u_cand_ckeys)"
                if cand_ckeys is not None
                else ""
            )
            for oid, lbl, st, ssys, sid in con.execute(
                f"""
                SELECT o.org_id, l.label, UPPER(COALESCE(o.state, '')) AS st,
                       i.source_system, i.source_identifier
                FROM b_labels AS l
                JOIN b_orgs AS o ON o.org_id = l.entity_id
                JOIN b_ids AS i ON i.org_id = o.org_id AND i.entity_kind = 'organization' AND i.is_primary = TRUE
                WHERE l.entity_kind = 'organization'
                  AND l.label_kind IN ('canonical', 'dba', 'alias')
                  AND o.status IN ('active', 'inactive')
                  AND o.audience = 'publishable'
                  AND i.source_system IN ('sam', 'sec', 'ipeds_unitid')
                  {ckey_filter_lbls}
                """
            ).fetchall():
                oid_s, ssys_s, sid_s, st_s = str(oid), str(ssys), str(sid), str(st)
                anchor_to_org[(ssys_s, sid_s)] = oid_s
                nname = corp_match_key(str(lbl or ""))
                if not nname or not st_s:
                    continue
                if (nname, st_s, oid_s) not in seen_name_state:
                    seen_name_state.add((nname, st_s, oid_s))
                    by_name_state.setdefault((nname, st_s), []).append(
                        (oid_s, ssys_s, sid_s)
                    )

        # Probe verified base source address tables when present (sam-entities-ref / ipeds-institutions-ref).
        org_locations: dict[str, tuple[set[str], set[str]]] = {}

        def _ingest_source_locations(
            alias_key: str, sys_name: str, id_cols: tuple[str, ...]
        ) -> None:
            src_path = base_tables.get(alias_key)
            if not src_path or not Path(src_path).is_file():
                return
            wanted_ids = sorted(
                sid for (s_n, sid) in anchor_to_org if s_n == sys_name
            )
            if not wanted_ids:
                return
            view = f"src_loc_{sys_name}"
            _register_parquet_literal(con, view, Path(src_path))
            cols = {
                str(r[0]).lower(): str(r[0])
                for r in con.execute(f"DESCRIBE {view}").fetchall()
            }
            id_col = next((cols[c] for c in id_cols if c in cols), None)
            city_col = next(
                (
                    cols[c]
                    for c in ("city", "physical_city", "mailing_city")
                    if c in cols
                ),
                None,
            )
            zip_col = next(
                (
                    cols[c]
                    for c in ("zip5", "zip", "zip_code", "physical_zip", "postal_code")
                    if c in cols
                ),
                None,
            )
            if not id_col or (not city_col and not zip_col):
                return
            con.register(
                f"wanted_{sys_name}",
                pa.table({"sid": pa.array(wanted_ids, type=pa.string())}),
            )
            city_expr = f"CAST({city_col} AS VARCHAR)" if city_col else "NULL::VARCHAR"
            zip_expr = f"CAST({zip_col} AS VARCHAR)" if zip_col else "NULL::VARCHAR"
            for src_id, raw_city, raw_zip in con.execute(
                f"""
                SELECT CAST({id_col} AS VARCHAR), {city_expr}, {zip_expr}
                FROM {view}
                WHERE TRIM(CAST({id_col} AS VARCHAR)) IN (SELECT sid FROM wanted_{sys_name})
                """
            ).fetchall():
                oid = anchor_to_org.get((sys_name, str(src_id or "").strip()))
                if not oid:
                    continue
                cities, zips = org_locations.setdefault(oid, (set(), set()))
                ncity = normalize_name(str(raw_city or ""))
                if ncity:
                    cities.add(ncity)
                zdigits = re.sub(r"[^0-9]", "", str(raw_zip or ""))
                if len(zdigits) >= 5:
                    zips.add(zdigits[:5])

        _ingest_source_locations("source/sam-entities-ref", "sam", ("uei",))
        _ingest_source_locations(
            "source/ipeds-institutions-ref", "ipeds_unitid", ("unitid", "ipeds_unitid")
        )
        return existing_frn_to_org, by_name_state, org_locations
    finally:
        con.close()


def assert_fcc_frn_ten_digit_text(entity_obs: pa.Table, id_claim: pa.Table) -> None:
    """Fail-closed self-check mirroring ``guard:fcc-frn-ten-digit-text``."""
    for row in entity_obs.to_pylist():
        if row["anchor_system"] == "fcc_frn":
            val = row["anchor_identifier"]
            if (
                not isinstance(val, str)
                or not FCC_FRN_RE.fullmatch(val)
                or val == "0000000000"
            ):
                raise ValueError(
                    f"guard:fcc-frn-ten-digit-text violated in entity_obs: {val!r}"
                )
    for row in id_claim.to_pylist():
        if row["source_system"] == "fcc_frn":
            val = row["source_identifier"]
            if (
                not isinstance(val, str)
                or not FCC_FRN_RE.fullmatch(val)
                or val == "0000000000"
            ):
                raise ValueError(
                    f"guard:fcc-frn-ten-digit-text violated in id_claim: {val!r}"
                )


@dataclass(frozen=True, slots=True)
class UsacErateConnector:
    """Declarative Wave 3D connector for USAC E-Rate 10-digit TEXT FCC FRNs."""

    # P1-1: Keep address-absent 1:1 `(corp_name, state)` E3 promotions gated behind an explicit
    # opt-in flag until blind audit for `usac-erate-name-state-1to1@1.0` clears org_precision_gate().
    allow_unverified_name_state_1to1: bool = False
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
            if (
                pin.source_url
                and "fcc.gov" in pin.source_url.lower()
                and "cores" in pin.source_url.lower()
            ):
                raise ValueError(
                    "UsacErateConnector refuses FCC CORES source_url; use opendata.usac.org"
                )
            verify_input_pin(pin)
            _assert_frn_column_is_string(Path(pin.path))
            used_pins.append(pin)

        now_utc = datetime(ctx.as_of.year, ctx.as_of.month, ctx.as_of.day, tzinfo=UTC)

        raw_records: list[dict[str, Any]] = []
        con = _open_duckdb()
        try:
            if prov_pin is not None:
                _register_parquet_literal(con, "u_prov", Path(prov_pin.path))
                for (
                    spin,
                    name,
                    dba,
                    frn,
                    fstatus,
                    city,
                    state,
                    zip5,
                    loc_json,
                ) in con.execute(
                    """
                    SELECT spin, service_provider_name, dba_name, fcc_frn, frn_status,
                           city, state, zip5, source_locator_json
                    FROM u_prov
                    ORDER BY spin ASC
                    """
                ).fetchall():
                    raw_records.append(
                        {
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
                        }
                    )
            if ben_pin is not None:
                _register_parquet_literal(con, "u_ben", Path(ben_pin.path))
                for (
                    ben,
                    name,
                    _etype,
                    frn,
                    fstatus,
                    city,
                    state,
                    zip5,
                    loc_json,
                ) in con.execute(
                    """
                    SELECT ben, billed_entity_name, entity_type, fcc_frn, frn_status,
                           city, state, zip5, source_locator_json
                    FROM u_ben
                    ORDER BY ben ASC
                    """
                ).fetchall():
                    raw_records.append(
                        {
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
                        }
                    )
        finally:
            con.close()

        cand_ckeys = {
            corp_match_key(rec["name"])
            for rec in raw_records
            if rec["name"] and corp_match_key(rec["name"])
        }
        existing_frn_to_org, base_by_name_state, base_org_locations = _probe_base_orgs(
            ctx.base_tables,
            cand_ckeys=cand_ckeys,
        )

        entity_obs_rows: list[dict[str, Any]] = []
        id_claim_rows: list[dict[str, Any]] = []
        label_claim_rows: list[dict[str, Any]] = []
        jq_rows: list[dict[str, Any]] = []
        seen_frns: set[str] = set()

        # Pre-pass: detect conflicting normalized organization names sharing one 10-digit FRN
        # AND count distinct non-conflicting FRNs per (corp_match_key, state) to enforce strict 1:1!
        frn_distinct_names: dict[str, set[str]] = {}
        for rec in raw_records:
            name = rec["name"]
            if not name:
                continue
            fn, _, _ = normalize_frn_text(rec["frn"])
            if fn is not None:
                frn_distinct_names.setdefault(fn, set()).add(
                    normalize_name(name) or name.lower()
                )
        conflicting_frns = {
            fn for fn, names in frn_distinct_names.items() if len(names) > 1
        }
        # P1-1: Count ALL USAC rows (including blank-FRN rows!) per (corp_match_key, state)
        # so an entity appearing with multiple distinct SPIN/BEN or FRN records is NEVER treated as 1:1!
        usac_entities_per_name_state: dict[tuple[str, str], set[str]] = {}
        for rec in raw_records:
            name = rec["name"]
            st_pre = rec["state"]
            if not name or not st_pre:
                continue
            ck = corp_match_key(name)
            if not ck:
                continue
            fn, _, _ = normalize_frn_text(rec["frn"])
            ent_key = f"frn:{fn}" if fn is not None else f"{rec['kind']}:{rec['native_id']}"
            usac_entities_per_name_state.setdefault((ck, st_pre), set()).add(ent_key)
        queued_conflicts: set[str] = set()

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
                try:
                    src_loc = json.loads(rec["loc_json"])
                    if isinstance(src_loc, dict) and "raw_frn" in src_loc:
                        loc_meta["raw_frn"] = src_loc["raw_frn"]
                except json.JSONDecodeError:
                    pass

            locator = f"spicy-regs:{rec['table']}@sha256:{rec['pin_sha']}#{_compact_json(loc_meta)}"

            if frn_norm is None:
                if fstatus in {
                    "all_zero_rejected",
                    "invalid_format",
                    "non_string_rejected",
                    "invalid_integer_type",
                } or rec["frn_status"] in {
                    "all_zero_rejected",
                    "invalid_format",
                    "invalid_integer_type",
                }:
                    handle = mention_identifier(
                        "usac-invalid-frn", f"{rec['kind']}|{rec['native_id']}"
                    )
                    jq_rows.append(
                        {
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
                            "reason": "all-zero, integer-coerced, or non-numeric FCC FRN rejected",
                            "locator": locator,
                            "disposition": "held",
                            "ruling": USAC_RULING_INVALID_FRN,
                            "source_sha256": rec["pin_sha"],
                        }
                    )
                continue

            if frn_norm in conflicting_frns:
                if frn_norm not in queued_conflicts:
                    queued_conflicts.add(frn_norm)
                    handle = mention_identifier("usac-frn-conflict", frn_norm)
                    names_csv = "; ".join(sorted(frn_distinct_names[frn_norm])[:5])
                    jq_rows.append(
                        {
                            "record_kind": "review_queue",
                            "entity_kind": "organization",
                            "left_source_system": "org_mention",
                            "left_source_identifier": handle,
                            "right_source_system": None,
                            "right_source_identifier": None,
                            "verdict_or_proposed": "unsure",
                            "evidence_grade": None,
                            "method_version": USAC_ERATE_METHOD_VERSION,
                            "actor": USAC_ERATE_ACTOR,
                            "created_at": now_utc,
                            "retracted_at": None,
                            "rationale_or_detail": f"fcc_frn={frn_norm}; conflicting_names={names_csv}",
                            "audience": "internal_evidence_only",
                            "category": "usac-frn-corroboration",
                            "reason": "duplicate FCC FRN carries conflicting organization names in snapshot",
                            "locator": locator,
                            "disposition": "held",
                            "ruling": USAC_RULING_CORROBORATION,
                            "source_sha256": rec["pin_sha"],
                        }
                    )
                continue

            if frn_norm in seen_frns:
                continue
            seen_frns.add(frn_norm)

            norm_name = normalize_name(name)
            ckey_name = corp_match_key(name)
            st = rec["state"]
            base_candidates = (
                base_by_name_state.get((ckey_name, st), [])
                if (ckey_name and st)
                else []
            )
            existing_oid = existing_frn_to_org.get(frn_norm)

            # J0-8 / P1-1 1:1 SAM/IPEDS promotion with fail-closed address contradiction,
            # generic-school exclusion, and org_precision_gate() opt-in safety:
            # 1) When base source address metadata exists for the candidate org, require zip5 or city
            #    agreement (contradicting address ALWAYS holds!).
            # 2) When base has NO address metadata for the candidate org, promote ONLY when
            #    allow_unverified_name_state_1to1=True AND strict 1:1 (name, state) SAM/IPEDS match
            #    passes _is_safe_usac_1to1_name across ALL USAC rows (incl. blank-FRN) + base_labels!
            corroboration_mode = ""
            corrob_method = USAC_ERATE_METHOD_VERSION
            strict_1to1_candidate = False
            if len(base_candidates) == 1:
                cand_oid, cand_sys, _tid = base_candidates[0]
                is_1to1_usac = (
                    len(usac_entities_per_name_state.get((ckey_name, st or ""), set())) == 1
                )
                if is_1to1_usac and (existing_oid is None or existing_oid == cand_oid):
                    base_cities, base_zips = base_org_locations.get(
                        cand_oid, (set(), set())
                    )
                    norm_city = normalize_name(rec["city"] or "")
                    zip5 = rec["zip5"]
                    if base_cities or base_zips:
                        if (zip5 and zip5 in base_zips) or (
                            norm_city and norm_city in base_cities
                        ):
                            corroboration_mode = "address_verified"
                    elif (
                        cand_sys in {"sam", "ipeds_unitid"}
                        and _is_safe_usac_1to1_name(name)
                    ):
                        strict_1to1_candidate = True
                        if self.allow_unverified_name_state_1to1:
                            corroboration_mode = "strict_1to1_name_state"
                            corrob_method = USAC_ERATE_1TO1_METHOD_VERSION

            if len(base_candidates) == 1 and corroboration_mode:
                cand_oid, tsys, tid = base_candidates[0]
                if existing_oid is None:
                    id_claim_rows.append(
                        {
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
                            "method_version": corrob_method,
                            "source_sha256": rec["pin_sha"],
                            "evidence_locator": locator,
                        }
                    )
                rationale_detail = (
                    f"USAC {rec['kind']}={rec['native_id']} exact normalized name + state={st} + "
                    f"base-verified city/zip5 ({rec['city']}/{rec['zip5']}) corroborated against {tsys}:{tid}"
                    if corroboration_mode == "address_verified"
                    else (
                        f"USAC {rec['kind']}={rec['native_id']} strict 1:1 non-generic "
                        f"(corp_name, state={st}) match corroborated against {tsys}:{tid}"
                    )
                )
                jq_rows.append(
                    {
                        "record_kind": "judgement",
                        "entity_kind": "organization",
                        "left_source_system": "fcc_frn",
                        "left_source_identifier": frn_norm,
                        "right_source_system": tsys,
                        "right_source_identifier": tid,
                        "verdict_or_proposed": "positive",
                        "evidence_grade": "E3",
                        "method_version": corrob_method,
                        "actor": USAC_ERATE_ACTOR,
                        "created_at": now_utc,
                        "retracted_at": None,
                        "rationale_or_detail": rationale_detail,
                        "audience": "publishable",
                        "category": None,
                        "reason": None,
                        "locator": locator,
                        "disposition": None,
                        "ruling": None,
                        "source_sha256": rec["pin_sha"],
                    }
                )
                continue

            if base_candidates:
                # Name+state-only (unverified address), multi-target ambiguity, or existing FRN on another org ->
                # route strictly to review_queue keyed on org_mention (zero open_held_keys collision!).
                handle = mention_identifier("usac-frn-cand", frn_norm)
                cand_desc = ",".join(f"{s}:{i}" for _, s, i in base_candidates[:5])
                jq_rows.append(
                    {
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
                        "rationale_or_detail": (
                            f"fcc_frn={frn_norm}; name={name}; state={st}; existing_org={existing_oid}; "
                            f"candidates={cand_desc}; strict_1to1_candidate={str(strict_1to1_candidate).lower()}"
                        ),
                        "audience": "internal_evidence_only",
                        "category": "usac-frn-corroboration",
                        "reason": "unverified address, ambiguous target, or existing-FRN mismatch held for precision_gate",
                        "locator": locator,
                        "disposition": "held",
                        "ruling": USAC_RULING_CORROBORATION,
                        "source_sha256": rec["pin_sha"],
                    }
                )

            # Anchor unlinked provider / school / library cleanly in Tier-2 ref_org keyed by 10-digit fcc_frn.
            if existing_oid is None:
                entity_obs_rows.append(
                    {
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
                    }
                )
                if rec["dba"] and rec["dba"] != name:
                    label_claim_rows.append(
                        {
                            "entity_kind": "organization",
                            "anchor_system": "fcc_frn",
                            "anchor_identifier": frn_norm,
                            "label_kind": "dba",
                            "label": rec["dba"],
                            "tenure": 0,
                            "valid_from": None,
                            "valid_through": None,
                            "source_sha256": rec["pin_sha"],
                        }
                    )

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
