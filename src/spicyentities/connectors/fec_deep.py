"""Declarative Wave 2C connector for FEC Deep Committee & Lobbyist Registrations.

Consumes STRICTLY allowlisted FEC registration tables from ``data.spicygov.ai``
(``generations/fec-query/``):
- ``fec_lobbyist_registrations`` (Form 3L / lobbyist-bundling PAC flag)
- ``fec_registration_statements`` (Form 1 affiliated committee statements)

HARD STATUTORY WALL (52 U.S.C. 30111(a)(4) & 5 U.S.C. 13107 — FAIL-CLOSED):
1. Explicitly REFUSES any receipt, contribution, individual-donor, disbursement,
   financial-disclosure, commenter, or ``org_committee_links`` input pin by key,
   system, filename, or forbidden column signature!
2. NEVER reads or emits ``treasurer_name``, ``committee_email``,
   ``committee_street_1/2``, ``candidate_city/state/zip``, or any
   ``person_mention`` endpoint on ``fec:%``.
3. Accepts validated FEC committee IDs (``committee_id_status IN ('valid', 'source_id_shape')``
   AND ``^C[0-9]{8}$``), collapsing contiguous cycles in DuckDB into
   ``lobbyist_bundled_committee`` metadata labels and dated
   ``affiliated_committee`` org-mention edges (filtering ``NO_VALUE_NAMES`` and
   self-references).
"""

from __future__ import annotations

import fnmatch
import json
import re
from collections.abc import Mapping
from dataclasses import dataclass, field
from datetime import date, datetime
from pathlib import Path
from typing import Any

import duckdb
import pyarrow as pa
import pyarrow.dataset as ds

from spicyentities.connector_engine import StatutoryWallViolationError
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
from spicyentities.guards import (
    CONTRIBUTION_TABLE_PATTERNS,
    DISCLOSURE_TABLE_PATTERNS,
)
from spicyentities.names import normalize_name
from spicyentities.relationships import NO_VALUE_NAMES, mention_identifier

FEC_COMMITTEE_ID_RE = re.compile(r"^C[0-9]{8}$")
FEC_DEEP_METHOD_VERSION = "fec-deep-connector@1.0"
ALLOWED_FEC_DEEP_TABLES: frozenset[str] = frozenset({
    "fec_lobbyist_registrations",
    "fec_registration_statements",
})
ALLOWED_COMMITTEE_ID_STATUSES: frozenset[str] = frozenset({"valid", "source_id_shape"})
DISALLOWED_AFFILIATION_STATUSES: frozenset[str] = frozenset({"source_reported_none", "source_empty"})

_EXTRA_FORBIDDEN_PATTERNS: tuple[str, ...] = (
    "*disbursement*",
    "*schedule_a*",
    "*sched_a*",
    "*contributor*",
    "*donor*",
    "*donation*",
    "*expenditure*",
)
_FORBIDDEN_COLUMNS: frozenset[str] = frozenset({
    "contributor_name",
    "contribution_receipt_amount",
    "contributor_first_name",
    "contributor_last_name",
    "donor_name",
    "indiv_name",
})
_CTRL_RE = re.compile(r"[\x00-\x1f\x7f]+")
_WS_RE = re.compile(r"\s+")
_NO_VALUE_SET = frozenset(NO_VALUE_NAMES)


def _clean_text(value: object) -> str:
    if value is None:
        return ""
    return _WS_RE.sub(" ", _CTRL_RE.sub(" ", str(value).replace("\xa0", " "))).strip()


def _compact_json(payload: Mapping[str, Any]) -> str:
    return json.dumps(payload, separators=(",", ":"), sort_keys=True, ensure_ascii=True)


def _parse_date(value: object) -> date | None:
    if value is None:
        return None
    if isinstance(value, datetime):
        return value.date()
    if isinstance(value, date):
        return value
    raw = _clean_text(value)
    if not raw:
        return None
    for fmt in ("%Y-%m-%d", "%m/%d/%Y", "%Y/%m/%d"):
        try:
            return datetime.strptime(raw[:10], fmt).date()
        except ValueError:
            continue
    return None


def _matches_forbidden_pattern(token: str) -> bool:
    norm = token.strip().lower().replace("-", "_")
    for pat in (*CONTRIBUTION_TABLE_PATTERNS, *DISCLOSURE_TABLE_PATTERNS):
        if fnmatch.fnmatchcase(norm, pat.lower().replace("%", "*")):
            return True
    return any(fnmatch.fnmatchcase(norm, pat) for pat in _EXTRA_FORBIDDEN_PATTERNS)


def assert_fec_pin_allowed(pin_key: str, pin: ConnectorInputPin) -> None:
    """Statutory Wall Layer 1: fail closed on any forbidden or non-allowlisted FEC input pin."""
    stem = Path(pin.path).stem
    candidates = (pin_key, pin.system, stem, Path(pin.path).name)
    for token in candidates:
        if _matches_forbidden_pattern(token):
            raise StatutoryWallViolationError(
                f"52 U.S.C. 30111(a)(4) / 5 U.S.C. 13107 statutory wall violation: "
                f"FecDeepConnector refuses forbidden table/pin {token!r}"
            )
    if pin_key not in ALLOWED_FEC_DEEP_TABLES:
        raise StatutoryWallViolationError(
            f"FecDeepConnector refuses non-allowlisted input pin {pin_key!r}; "
            f"allowed pins are strictly {sorted(ALLOWED_FEC_DEEP_TABLES)}"
        )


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


def _assert_no_forbidden_columns(con: duckdb.DuckDBPyConnection, view_name: str) -> None:
    cols = {str(row[0]).lower() for row in con.execute(f"DESCRIBE {view_name}").fetchall()}
    bad = sorted(cols & _FORBIDDEN_COLUMNS)
    if bad:
        raise StatutoryWallViolationError(
            f"52 U.S.C. 30111(a)(4) statutory wall violation: forbidden contributor column(s) {bad} in {view_name}"
        )


def _load_base_fec_committees(con: duckdb.DuckDBPyConnection, base_tables: Mapping[str, Path]) -> set[str] | None:
    """Return active publishable base fec_committee IDs, or None when running without base_tables."""
    ids_path = base_tables.get("linked/entity-identifiers")
    if ids_path is None or not Path(ids_path).is_file():
        return None
    _register_parquet_literal(con, "base_fec_ids", Path(ids_path))
    rows = con.execute(
        """
        SELECT DISTINCT source_identifier
        FROM base_fec_ids
        WHERE entity_kind = 'organization'
          AND source_system = 'fec_committee'
          AND audience = 'publishable'
        """
    ).fetchall()
    return {str(r[0]) for r in rows if r[0]}


@dataclass(frozen=True, slots=True)
class FecDeepConnector:
    """Declarative Wave 2C connector for FEC lobbyist PAC registrations & Form 1 statements."""

    name: str = "fec_deep"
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
                "Strictly honors 52 U.S.C. 30111(a)(4): allowlists ONLY fec_lobbyist_registrations "
                "and fec_registration_statements; refuses receipts/contributions/individuals/disbursements/"
                "org_committee_links fail-closed; never emits person_mention or treasurer PII."
            ),
        )
    )
    raw_visual_review_ref: RawVisualReviewRef = field(
        default_factory=lambda: RawVisualReviewRef(
            ticket_id="ss-wave2c-fec-deep",
            review_doc_path="evaluation/visual-reviews/fec-deep-visual-review.md",
            original_path="generations/fec-query/a5d5bd3c4bcdbe047e6d0a7fe23e215b5e6d127b69017ba236a80fc676c5842f/fec_registration_statements.parquet",
            original_sha256="5fb052f747a364a1c07e598d3a4eada35484cd983e5d4996fc3e86e71426efbb",
            locator_or_page="fec_registration_statements.parquet#committee_id=C00894600;fec_lobbyist_registrations.parquet",
            viewed_image_path="evaluation/visual-reviews/fec-deep-sample.png",
            sample_limits="Live schema/status audit across 14,013 lobbyist registrations and 21,447 registration statements; full visual sign-off tracked for 2-INT Step 4.",
            disposition="unresolved_gap",
        )
    )
    lineage_entry_ref: str = "evaluation/lineage.md#fec-deep-registrations"
    identifier_systems: tuple[str, ...] = ("fec_committee",)
    relationship_types: tuple[str, ...] = ("affiliated_committee",)
    asserters: tuple[str, ...] = ("fec:registration-statements",)

    def extract(self, ctx: ConnectorContext) -> ConnectorOutput:
        """Extract lobbyist-bundling committee flags and Form 1 affiliated_committee edges."""
        if not ctx.input_pins:
            raise ValueError(
                "FecDeepConnector requires at least one allowlisted pin "
                "('fec_lobbyist_registrations' or 'fec_registration_statements')"
            )

        # Statutory Wall Layer 1: inspect EVERY pin passed in ctx.input_pins before reading anything!
        for pin_key, pin in ctx.input_pins.items():
            assert_fec_pin_allowed(pin_key, pin)

        lob_pin = ctx.input_pins.get("fec_lobbyist_registrations")
        reg_pin = ctx.input_pins.get("fec_registration_statements")
        used_pins: list[ConnectorInputPin] = []
        for pin in (lob_pin, reg_pin):
            if pin is not None:
                verify_input_pin(pin)
                used_pins.append(pin)

        label_rows: list[dict[str, Any]] = []
        rel_rows: list[dict[str, Any]] = []
        seen_labels: set[tuple[str, str, str, int]] = set()

        con = _open_duckdb()
        try:
            base_committees = _load_base_fec_committees(con, ctx.base_tables)

            # 1. Lobbyist-bundled committees (Form 3L / fec_lobbyist_registrations)
            if lob_pin is not None:
                _register_parquet_literal(con, "fec_lob_raw", Path(lob_pin.path))
                _assert_no_forbidden_columns(con, "fec_lob_raw")
                # Collapse contiguous 2-year FEC election cycles via gaps-and-islands in DuckDB.
                lob_cycles = con.execute(
                    """
                    WITH clean AS (
                        SELECT DISTINCT
                            UPPER(TRIM(committee_id)) AS committee_id,
                            TRIM(COALESCE(committee_name, '')) AS committee_name,
                            CAST(source_cycle AS INTEGER) AS cycle
                        FROM fec_lob_raw
                        WHERE LOWER(TRIM(COALESCE(committee_id_status, ''))) IN ('valid', 'source_id_shape')
                          AND regexp_full_match(UPPER(TRIM(COALESCE(committee_id, ''))), '^C[0-9]{8}$')
                          AND is_lobbyist IS TRUE
                          AND source_cycle IS NOT NULL
                          AND source_cycle BETWEEN 1976 AND 2030
                    ),
                    distinct_cycles AS (
                        SELECT committee_id, cycle,
                               MAX(committee_name) AS committee_name
                        FROM clean
                        GROUP BY 1, 2
                    ),
                    islands AS (
                        SELECT committee_id, cycle, committee_name,
                               cycle - 2 * ROW_NUMBER() OVER (PARTITION BY committee_id ORDER BY cycle) AS grp
                        FROM distinct_cycles
                    )
                    SELECT committee_id,
                           MIN(cycle) AS min_cycle,
                           MAX(cycle) AS max_cycle,
                           arg_max(committee_name, cycle) AS rep_name,
                           ROW_NUMBER() OVER (PARTITION BY committee_id ORDER BY MIN(cycle)) - 1 AS tenure
                    FROM islands
                    GROUP BY committee_id, grp
                    ORDER BY committee_id ASC, min_cycle ASC
                    """
                ).fetchall()

                for cmte_id, min_cycle, max_cycle, rep_name, tenure in lob_cycles:
                    cid = str(cmte_id)
                    if base_committees is not None and cid not in base_committees:
                        continue
                    v_from = date(int(min_cycle) - 1, 1, 1)
                    v_through = date(int(max_cycle), 12, 31)
                    tenure_int = int(tenure)

                    flag_key = (cid, "matching_alias", "lobbyist_bundled_committee", tenure_int)
                    if flag_key not in seen_labels:
                        seen_labels.add(flag_key)
                        label_rows.append({
                            "entity_kind": "organization",
                            "anchor_system": "fec_committee",
                            "anchor_identifier": cid,
                            "label_kind": "matching_alias",
                            "label": "lobbyist_bundled_committee",
                            "tenure": tenure_int,
                            "valid_from": v_from,
                            "valid_through": v_through,
                            "source_sha256": lob_pin.sha256,
                        })

                    cleaned_name = _clean_text(rep_name)
                    if cleaned_name and normalize_name(cleaned_name) not in _NO_VALUE_SET:
                        name_key = (cid, "alias", cleaned_name, tenure_int)
                        if name_key not in seen_labels:
                            seen_labels.add(name_key)
                            label_rows.append({
                                "entity_kind": "organization",
                                "anchor_system": "fec_committee",
                                "anchor_identifier": cid,
                                "label_kind": "alias",
                                "label": cleaned_name,
                                "tenure": tenure_int,
                                "valid_from": v_from,
                                "valid_through": v_through,
                                "source_sha256": lob_pin.sha256,
                            })

            # 2. Form 1 Registration Statements -> affiliated_committee (strictly NO PII columns!)
            if reg_pin is not None:
                _register_parquet_literal(con, "fec_reg_raw", Path(reg_pin.path))
                _assert_no_forbidden_columns(con, "fec_reg_raw")
                # Strictly select non-PII organizational columns only (never treasurer_name / email / street).
                stmt_rows = con.execute(
                    """
                    SELECT UPPER(TRIM(committee_id)) AS committee_id,
                           committee_name,
                           affiliated_committee_name,
                           affiliation_status,
                           filed_committee_type,
                           filed_committee_designation,
                           organization_type,
                           receipt_date,
                           source_cycle,
                           record_id
                    FROM fec_reg_raw
                    WHERE LOWER(TRIM(COALESCE(committee_id_status, ''))) IN ('valid', 'source_id_shape')
                      AND regexp_full_match(UPPER(TRIM(COALESCE(committee_id, ''))), '^C[0-9]{8}$')
                      AND NULLIF(TRIM(COALESCE(affiliated_committee_name, '')), '') IS NOT NULL
                      AND LOWER(TRIM(COALESCE(affiliation_status, ''))) NOT IN ('source_reported_none', 'source_empty')
                    ORDER BY committee_id ASC, COALESCE(source_cycle, 0) ASC
                    """
                ).fetchall()

                rel_agg: dict[tuple[str, str], dict[str, Any]] = {}
                for (
                    cmte_id,
                    cmte_name,
                    aff_name,
                    aff_status,
                    cmte_type,
                    cmte_desig,
                    org_type,
                    receipt_d_raw,
                    source_cycle,
                    record_id,
                ) in stmt_rows:
                    cid = str(cmte_id)
                    if base_committees is not None and cid not in base_committees:
                        continue
                    aff_clean = _clean_text(aff_name)
                    aff_norm = normalize_name(aff_clean)
                    if not aff_clean or not aff_norm or aff_norm in _NO_VALUE_SET:
                        continue
                    cmte_norm = normalize_name(_clean_text(cmte_name))
                    if cmte_norm and aff_norm == cmte_norm:
                        continue  # Drop committee self-references

                    rec_date = _parse_date(receipt_d_raw)
                    cyc = int(source_cycle) if source_cycle is not None else None
                    if rec_date is not None:
                        obs_start = rec_date
                        obs_end = rec_date
                    elif cyc is not None and 1976 <= cyc <= 2030:
                        obs_start = date(cyc - 1, 1, 1)
                        obs_end = date(cyc, 12, 31)
                    else:
                        obs_start = ctx.as_of
                        obs_end = ctx.as_of

                    obj_mention_id = mention_identifier("fec-affiliated-cmte", aff_norm)
                    role_parts = [
                        _clean_text(p)
                        for p in (org_type, cmte_type, cmte_desig)
                        if _clean_text(p)
                    ]
                    role_detail = ":".join(role_parts) if role_parts else None

                    loc_payload: dict[str, Any] = {
                        "committee_id": cid,
                        "affiliation_status": _clean_text(aff_status) or "stated",
                    }
                    if cyc is not None:
                        loc_payload["source_cycle"] = cyc
                    if _clean_text(record_id):
                        loc_payload["record_id"] = _clean_text(record_id)
                    ev_locator = (
                        f"spicy-regs:fec_registration_statements@sha256:{reg_pin.sha256}"
                        f"#{_compact_json(loc_payload)}"
                    )

                    rkey = (cid, obj_mention_id)
                    existing = rel_agg.get(rkey)
                    if existing is None:
                        rel_agg[rkey] = {
                            "relationship_type": "affiliated_committee",
                            "subject_kind": "organization",
                            "subject_system": "fec_committee",
                            "subject_identifier": cid,
                            "subject_mention_text": None,
                            "object_kind": "organization",
                            "object_system": "org_mention",
                            "object_identifier": obj_mention_id,
                            "object_mention_text": aff_clean,
                            "valid_from": obs_start,
                            "valid_through": obs_end,
                            "validity_basis": "filing_period",
                            "first_observed_on": obs_start,
                            "last_observed_on": obs_end,
                            "observation_count": 1,
                            "role_detail": role_detail,
                            "asserted_by": "fec:registration-statements",
                            "method_version": FEC_DEEP_METHOD_VERSION,
                            "evidence_locator": ev_locator,
                            "assertion_basis": "publisher_stated_name_endpoint",
                            "audience": "publishable",
                            "source_sha256": reg_pin.sha256,
                        }
                    else:
                        existing["observation_count"] += 1
                        if obs_start < existing["valid_from"]:
                            existing["valid_from"] = obs_start
                            existing["first_observed_on"] = obs_start
                        if obs_end > existing["valid_through"]:
                            existing["valid_through"] = obs_end
                            existing["last_observed_on"] = obs_end

                rel_rows = sorted(
                    rel_agg.values(),
                    key=lambda r: (r["subject_identifier"], r["object_identifier"], r["valid_from"]),
                )
        finally:
            con.close()

        # Statutory Wall Layer 2 assertion: ZERO person_mention endpoints ever emitted on fec:%.
        for row in rel_rows:
            if row["subject_system"] == "person_mention" or row["object_system"] == "person_mention":
                raise StatutoryWallViolationError(
                    "52 U.S.C. 30111(a)(4) statutory wall violation: FEC edge attempted person_mention endpoint"
                )

        label_rows.sort(key=lambda r: (r["anchor_identifier"], r["label_kind"], r["label"], r["tenure"]))

        out = ConnectorOutput(
            entity_obs=ENTITY_OBS_SCHEMA.empty_table(),
            id_claim=ID_CLAIM_SCHEMA.empty_table(),
            rel_claim=_table_from_rows(rel_rows, REL_CLAIM_SCHEMA),
            label_claim=_table_from_rows(label_rows, LABEL_CLAIM_SCHEMA),
            judgement_or_queue=JUDGEMENT_OR_QUEUE_SCHEMA.empty_table(),
            source_pins=tuple(used_pins),
        )
        validate_arrow_table_schema(out.entity_obs, ENTITY_OBS_SCHEMA, label="fec_deep.entity_obs")
        validate_arrow_table_schema(out.id_claim, ID_CLAIM_SCHEMA, label="fec_deep.id_claim")
        validate_arrow_table_schema(out.rel_claim, REL_CLAIM_SCHEMA, label="fec_deep.rel_claim")
        validate_arrow_table_schema(out.label_claim, LABEL_CLAIM_SCHEMA, label="fec_deep.label_claim")
        validate_arrow_table_schema(out.judgement_or_queue, JUDGEMENT_OR_QUEUE_SCHEMA, label="fec_deep.judgement_or_queue")
        return out


def _table_from_rows(rows: list[dict[str, Any]], schema: pa.Schema) -> pa.Table:
    if not rows:
        return schema.empty_table()
    return pa.Table.from_pylist(rows, schema=schema)


__all__ = [
    "ALLOWED_COMMITTEE_ID_STATUSES",
    "ALLOWED_FEC_DEEP_TABLES",
    "FEC_COMMITTEE_ID_RE",
    "FEC_DEEP_METHOD_VERSION",
    "FecDeepConnector",
    "assert_fec_pin_allowed",
]
