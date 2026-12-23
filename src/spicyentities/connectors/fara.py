"""Declarative Wave 2C connector for DOJ Foreign Agents Registration Act (FARA).

Consumes pinned Parquet snapshots of ``fara_registrants``,
``fara_foreign_principals``, optional ``fara_short_forms``, and optional
``fara_filings`` (already live on ``data.spicygov.ai`` under ``generations/fara/``).

Verified live quirks handled fail-closed:
1. ``cp1252`` / C1 control byte repair, NUL stripping, and leading/trailing
   whitespace trimming (e.g. ``' Washington'``, ``'20006 '``, ``'Friess, Katherine '``).
2. ``native_principal_id IS NULL`` (100% of live foreign-principal rows):
   deterministic composite key ``(registration_number, normalized_principal_name)``
   and ``org_mention`` key ``fara-principal:<sha16>``.
3. Blank ``termination_date`` is NEVER treated as proven open:
   - If status indicates termination/inactivity with NULL ``termination_date``,
     ``validity_basis='observed_span'`` and ``valid_through = last_observed_on``.
   - If status is ``no_termination_reported`` / blank with NULL ``termination_date``,
     ``validity_basis='observed_span'`` with ``open_status_basis='assumed_open'``
     and ``recheck_on_refresh=True`` recorded in ``evidence_locator`` JSON.
4. Solo-individual registrants (short-form self-name match or ``Last, First``
   personal name without corporate suffix) are held in ``review_queue`` and
   NEVER minted as publishable organizations.
5. Short-form residential address columns (``address_1/2``, ``city``, ``state``,
   ``zip``) are NEVER read or emitted; ``fara_agent_at`` publishes ONLY when a
   short-form individual resolves unambiguously to an already-publishable person
   in ``ctx.base_tables``.
"""

from __future__ import annotations

import json
import re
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
from spicyentities.relationships import NO_VALUE_NAMES, mention_identifier

FARA_REG_ID_RE = re.compile(r"^[0-9]{1,6}$")
FARA_METHOD_VERSION = "fara-connector@1.0"
FARA_OPEN_STATUS_BASIS = "assumed_open"
FARA_RULING_SOLO_INDIVIDUAL = "fara-solo-individual-held"
FARA_RULING_INVERTED_DATES = "fara-inverted-dates-held"

_CP1252_C1_MAP: dict[int, str] = {
    code: bytes([code]).decode("cp1252", errors="ignore")
    for code in range(0x80, 0xA0)
}
_CTRL_CHARS_RE = re.compile(r"[\x00-\x1f\x7f]+")
_MULTI_SPACE_RE = re.compile(r"\s+")
_LAST_FIRST_RE = re.compile(r"^[A-Za-z][A-Za-z' -]{1,40},\s+[A-Za-z][A-Za-z.' -]{1,40}$")
_HONORIFIC_RE = re.compile(r"(?i)^(mr|mrs|ms|miss|dr|hon|prof)\.?\s+")
_CORP_SUFFIX_RE = re.compile(
    r"(?i)\b(llc|llp|lp|inc|corp|corporation|incorporated|company|co|pc|pa|pllc|"
    r"ltd|limited|group|partners|associates|strategies|advisors|advisers|counsel|"
    r"consulting|foundation|association|coalition|council|institute|federation|"
    r"society|union|chamber|alliance|network|committee|board|bureau|agency|office|"
    r"authority|commission|ministry|embassy|consulate|government|republic|kingdom|"
    r"bank|trust|fund|holdings|ventures|communications|media|public|relations|"
    r"international|global|enterprises|services|solutions|law|firm|office|center|"
    r"centre|university|college|hospital|airlines|airways|tourism|travel|trade|"
    r"development|board|mission|delegation|party|congress|front)\b"
)
_TERMINATED_STATUSES = frozenset({"terminated", "inactive", "ended", "closed", "withdrawn"})
_PUBLISHABLE_PERSON_ROLES = frozenset({
    "legislator",
    "executive_official",
    "lobbyist",
    "hearing_witness",
    "witness",
    "federal_candidate",
    "candidate",
})
_NO_VALUE_SET = frozenset(NO_VALUE_NAMES)


def clean_fara_text(value: object) -> str:
    """Repair leaked cp1252 C1 bytes, strip control/NUL bytes, and normalize whitespace."""
    if value is None:
        return ""
    text = str(value)
    if any(0x80 <= ord(ch) <= 0x9F for ch in text):
        text = "".join(_CP1252_C1_MAP.get(ord(ch), ch) for ch in text)
    text = text.replace("\xa0", " ")
    text = _CTRL_CHARS_RE.sub(" ", text)
    return _MULTI_SPACE_RE.sub(" ", text).strip()


def _parse_date(value: object) -> date | None:
    if value is None:
        return None
    if isinstance(value, datetime):
        return value.date()
    if isinstance(value, date):
        return value
    raw = clean_fara_text(value)
    if not raw:
        return None
    for fmt in ("%Y-%m-%d", "%m/%d/%Y", "%Y/%m/%d"):
        try:
            return datetime.strptime(raw[:10], fmt).date()
        except ValueError:
            continue
    return None


def _open_duckdb() -> duckdb.DuckDBPyConnection:
    con = duckdb.connect(":memory:")
    con.execute("SET memory_limit = '2GB'")
    con.execute("SET threads = 3")
    con.execute("SET preserve_insertion_order = false")
    con.execute("SET TimeZone = 'UTC'")
    return con


def _register_parquet_literal(con: duckdb.DuckDBPyConnection, view_name: str, parquet_path: Path) -> None:
    """Register one Parquet file without DuckDB glob expansion on metacharacters."""
    raw = str(parquet_path)
    if any(ch in raw for ch in "*?[]"):
        con.register(view_name, ds.dataset(parquet_path, format="parquet"))
    else:
        con.register(view_name, con.read_parquet(raw))


def _is_solo_individual_registrant(
    registrant_name: str,
    short_form_name_tokens: set[frozenset[str]],
) -> bool:
    """Return True if a FARA registrant appears to be a natural person rather than an organization."""
    if _CORP_SUFFIX_RE.search(registrant_name):
        return False
    if _HONORIFIC_RE.match(registrant_name) or _LAST_FIRST_RE.match(registrant_name):
        return True
    norm = normalize_name(registrant_name)
    tokens = frozenset(tok for tok in norm.split() if len(tok) > 1)
    return bool(tokens) and tokens in short_form_name_tokens


def _compact_json(payload: Mapping[str, Any]) -> str:
    return json.dumps(payload, separators=(",", ":"), sort_keys=True, ensure_ascii=True)


def _load_publishable_people_index(
    con: duckdb.DuckDBPyConnection,
    base_tables: Mapping[str, Path],
    *,
    as_of: date,
) -> dict[str, tuple[str, str]]:
    """Map unambiguous normalized full names of publishable non-judicial spine people to (anchor_system, anchor_id).

    Name multiplicity is computed across ALL active/inactive ``base_people`` (including
    judges and ``internal_evidence_only`` records) BEFORE filtering to publishable
    non-judicial roles so a namesake collision with a judge or internal person is
    never treated as unambiguous. Identifiers are filtered to ``as_of`` validity.
    """
    people_path = base_tables.get("linked/people")
    ids_path = base_tables.get("linked/entity-identifiers")
    if people_path is None or ids_path is None:
        return {}
    if not Path(people_path).is_file() or not Path(ids_path).is_file():
        return {}
    _register_parquet_literal(con, "base_people", Path(people_path))
    _register_parquet_literal(con, "base_ids", Path(ids_path))
    # Step 1: count distinct people per normalized name across ALL active/inactive base_people.
    all_people_rows = con.execute(
        """
        SELECT person_id, canonical_name, normalized_name, primary_role, audience
        FROM base_people
        WHERE status IN ('active', 'inactive')
        """
    ).fetchall()
    all_by_name: dict[str, set[str]] = {}
    eligible_people: dict[str, str] = {}
    for person_id, canonical_name, normalized_name, primary_role, audience in all_people_rows:
        key = normalize_name(normalized_name or canonical_name)
        if not key or len(key.split()) < 2:
            continue
        pid = str(person_id)
        all_by_name.setdefault(key, set()).add(pid)
        if audience == "publishable" and primary_role in _PUBLISHABLE_PERSON_ROLES:
            eligible_people[pid] = key

    # Step 2: load as_of-valid primary identifiers for eligible publishable people.
    id_rows = con.execute(
        """
        SELECT person_id, source_system, source_identifier
        FROM (
            SELECT person_id, source_system, source_identifier,
                   ROW_NUMBER() OVER (
                       PARTITION BY person_id
                       ORDER BY is_primary DESC, source_system ASC, source_identifier ASC
                   ) AS rn
            FROM base_ids
            WHERE entity_kind = 'person'
              AND audience = 'publishable'
              AND person_id IS NOT NULL
              AND (valid_from IS NULL OR valid_from <= ?)
              AND (valid_through IS NULL OR valid_through >= ?)
              AND source_system IN ('bioguide', 'lda_lobbyist', 'ct_witness_appearance', 'senate_nomination', 'fec_candidate')
        )
        WHERE rn = 1
        """,
        [as_of, as_of],
    ).fetchall()
    anchor_by_pid = {str(pid): (str(src_sys), str(src_id)) for pid, src_sys, src_id in id_rows}

    unique_map: dict[str, tuple[str, str]] = {}
    for pid, key in eligible_people.items():
        if len(all_by_name.get(key, ())) == 1 and pid in anchor_by_pid:
            unique_map[key] = anchor_by_pid[pid]
    return unique_map


@dataclass(frozen=True, slots=True)
class FaraConnector:
    """Declarative Wave 2C connector for DOJ FARA registrants, principals, and short forms."""

    name: str = "fara"
    version: str = "2c.1.0"
    export_tier: ExportTier = "public_clean"
    mint_tier: MintTier = "tier1_minted"
    statutory_wall_attestation: StatutoryWallAttestation = field(
        default_factory=lambda: StatutoryWallAttestation(
            excludes_52_usc_30111_a_4=True,
            excludes_5_usc_13107=True,
            excludes_daniel_anderl_pii=True,
            ein_never_merge_key=True,
            private_individuals_internal=True,
            notes=(
                "Reads DOJ FARA statutory bulk exports only; solo-individual registrants stay held, "
                "short-form residential addresses are never read or emitted, and short-form agents "
                "publish only when unambiguously cross-linked to already-publishable spine people."
            ),
        )
    )
    raw_visual_review_ref: RawVisualReviewRef = field(
        default_factory=lambda: RawVisualReviewRef(
            ticket_id="ss-wave2c-fara",
            review_doc_path="artifacts/spicyentities-wave2-visual-reviews-20261223/VISUAL-REVIEW.md",
            original_path="corpora/spicyregs/raw/objects/sha256/0c/0c650be59a4be4427e7befa7e5413b923d90662aee55ed9db6c852e7495f9255",
            original_sha256="0c650be59a4be4427e7befa7e5413b923d90662aee55ed9db6c852e7495f9255",
            locator_or_page="FARA_All_Registrants.csv#L1,L2,L100;FARA_All_ForeignPrincipals.csv#L1,L2,L7,L668,L1053",
            viewed_image_path="artifacts/spicyentities-wave2-visual-reviews-20261223/images/03_doj_fara.png",
            sample_limits=(
                "Visually inspected DOJ FARA Registrants CSV, ForeignPrincipals CSV/XML, and RegistrantDocs CSV "
                "(14 quote-shifted CSV rows with non-numeric registration_number excluded by ^[0-9]{1,6}$; cp1252 0x92 normalized; short-form PII excluded)."
            ),
            disposition="corrected",
        )
    )
    lineage_entry_ref: str = "evaluation/lineage.md#doj-fara"
    identifier_systems: tuple[str, ...] = ("fara_reg",)
    relationship_types: tuple[str, ...] = ("fara_represents_principal", "fara_agent_at")
    asserters: tuple[str, ...] = ("doj:fara-principals", "doj:fara-short-forms")

    def extract(self, ctx: ConnectorContext) -> ConnectorOutput:
        """Extract FARA corporate registrants, foreign-principal edges, and cross-linked agent edges."""
        required_keys = ("fara_registrants", "fara_foreign_principals")
        for key in required_keys:
            if key not in ctx.input_pins:
                raise ValueError(f"FaraConnector requires pinned input {key!r} in ctx.input_pins")

        used_pins: list[ConnectorInputPin] = []
        reg_pin = ctx.input_pins["fara_registrants"]
        fp_pin = ctx.input_pins["fara_foreign_principals"]
        sf_pin = ctx.input_pins.get("fara_short_forms")
        filings_pin = ctx.input_pins.get("fara_filings")

        for pin in (reg_pin, fp_pin, sf_pin, filings_pin):
            if pin is not None:
                verify_input_pin(pin)
                used_pins.append(pin)

        now_utc = datetime(ctx.as_of.year, ctx.as_of.month, ctx.as_of.day, tzinfo=UTC)
        con = _open_duckdb()
        try:
            _register_parquet_literal(con, "fara_reg_raw", Path(reg_pin.path))
            _register_parquet_literal(con, "fara_fp_raw", Path(fp_pin.path))

            # Optional filings table: compute max stamped_date per (reg_num, norm_principal) and reg_num.
            max_filing_by_reg: dict[str, date] = {}
            max_filing_by_reg_principal: dict[tuple[str, str], date] = {}
            if filings_pin is not None:
                _register_parquet_literal(con, "fara_filings_raw", Path(filings_pin.path))
                for r_num, p_name, stamped in con.execute(
                    """
                    SELECT registration_number, principal_name, MAX(stamped_date) AS max_d
                    FROM fara_filings_raw
                    WHERE stamped_date IS NOT NULL
                    GROUP BY 1, 2
                    """
                ).fetchall():
                    reg_clean = clean_fara_text(r_num)
                    st_d = _parse_date(stamped)
                    if not reg_clean or not FARA_REG_ID_RE.fullmatch(reg_clean) or st_d is None:
                        continue
                    prev_r = max_filing_by_reg.get(reg_clean)
                    if prev_r is None or st_d > prev_r:
                        max_filing_by_reg[reg_clean] = st_d
                    p_norm = normalize_name(clean_fara_text(p_name))
                    if p_norm:
                        prev_p = max_filing_by_reg_principal.get((reg_clean, p_norm))
                        if prev_p is None or st_d > prev_p:
                            max_filing_by_reg_principal[(reg_clean, p_norm)] = st_d

            # Optional short forms table: strictly select NON-ADDRESS columns only!
            sf_rows: list[tuple[Any, ...]] = []
            sf_tokens_by_reg: dict[str, set[frozenset[str]]] = {}
            if sf_pin is not None:
                _register_parquet_literal(con, "fara_sf_raw", Path(sf_pin.path))
                sf_rows = con.execute(
                    """
                    SELECT registration_number, short_form_first_name, short_form_last_name,
                           short_form_date, termination_date, short_form_status, source_record_id
                    FROM fara_sf_raw
                    """
                ).fetchall()
                for r_num, first_n, last_n, *_ in sf_rows:
                    reg_clean = clean_fara_text(r_num)
                    if not FARA_REG_ID_RE.fullmatch(reg_clean):
                        continue
                    full_clean = clean_fara_text(f"{clean_fara_text(first_n)} {clean_fara_text(last_n)}")
                    norm_full = normalize_name(full_clean)
                    toks = frozenset(t for t in norm_full.split() if len(t) > 1)
                    if reg_clean and toks:
                        sf_tokens_by_reg.setdefault(reg_clean, set()).add(toks)

            # 1. Process registrants -> entity_obs, id_claim, label_claim, or solo-individual review_queue
            reg_rows = con.execute(
                """
                SELECT registration_number, registrant_name, registration_date,
                       termination_date, registration_status, source_record_id
                FROM fara_reg_raw
                """
            ).fetchall()

            entity_obs_rows: list[dict[str, Any]] = []
            id_claim_rows: list[dict[str, Any]] = []
            label_claim_rows: list[dict[str, Any]] = []
            queue_rows: list[dict[str, Any]] = []
            admitted_regs: dict[str, tuple[str, date | None, date | None]] = {}
            seen_reg_nums: set[str] = set()

            for r_num, r_name, r_date, t_date, r_status, src_rec_id in reg_rows:
                reg_clean = clean_fara_text(r_num)
                if not FARA_REG_ID_RE.fullmatch(reg_clean):
                    continue
                if reg_clean in seen_reg_nums:
                    continue
                seen_reg_nums.add(reg_clean)

                name_clean = clean_fara_text(r_name)
                norm_name = normalize_name(name_clean)
                if not name_clean or not norm_name or norm_name in _NO_VALUE_SET:
                    continue

                reg_d = _parse_date(r_date)
                raw_term_d = _parse_date(t_date)
                term_d = raw_term_d
                status_clean = clean_fara_text(r_status).lower()

                # Solo-individual registrant guard
                if _is_solo_individual_registrant(name_clean, sf_tokens_by_reg.get(reg_clean, set())):
                    solo_payload: dict[str, Any] = {
                        "registration_number": reg_clean,
                        "registration_status": status_clean or "unknown",
                    }
                    if src_rec_id:
                        solo_payload["source_record_id"] = clean_fara_text(src_rec_id)
                    solo_locator = (
                        f"spicy-regs:fara_registrants@sha256:{reg_pin.sha256}"
                        f"#{_compact_json(solo_payload)}"
                    )
                    queue_rows.append({
                        "record_kind": "review_queue",
                        "entity_kind": "organization",
                        "left_source_system": "fara_reg",
                        "left_source_identifier": reg_clean,
                        "right_source_system": None,
                        "right_source_identifier": None,
                        "verdict_or_proposed": "held",
                        "evidence_grade": None,
                        "method_version": FARA_METHOD_VERSION,
                        "actor": "connector:fara",
                        "created_at": now_utc,
                        "retracted_at": None,
                        "rationale_or_detail": f"Solo individual FARA registrant held out of org minting: {name_clean}",
                        "audience": "internal_evidence_only",
                        "category": "fara-solo-individual-registrant",
                        "reason": "registrant name matches solo individual pattern or short-form agent name without corporate suffix",
                        "locator": solo_locator,
                        "disposition": "held",
                        "ruling": FARA_RULING_SOLO_INDIVIDUAL,
                        "source_sha256": reg_pin.sha256,
                    })
                    continue

                inverted_reg_dates = reg_d is not None and term_d is not None and term_d < reg_d
                if inverted_reg_dates:
                    term_d = None  # Hold inverted date in review_queue; never emit valid_from > valid_through.

                is_terminated = (term_d is not None) or (status_clean in _TERMINATED_STATUSES)
                effective_valid_through = term_d
                if is_terminated and effective_valid_through is None:
                    candidates = [d for d in (reg_d, max_filing_by_reg.get(reg_clean)) if d is not None]
                    effective_valid_through = max(candidates) if candidates else None

                # Compute reg_locator AFTER date normalization so metadata accurately reflects normalized dates.
                locator_payload: dict[str, Any] = {
                    "registration_number": reg_clean,
                    "registration_status": status_clean or "unknown",
                }
                if src_rec_id:
                    locator_payload["source_record_id"] = clean_fara_text(src_rec_id)
                if inverted_reg_dates and raw_term_d is not None:
                    locator_payload["inverted_termination_held"] = True
                    locator_payload["raw_reg_date"] = str(reg_d)
                    locator_payload["raw_termination_date"] = str(raw_term_d)
                if effective_valid_through is None and status_clean not in _TERMINATED_STATUSES:
                    locator_payload["open_status_basis"] = FARA_OPEN_STATUS_BASIS
                    locator_payload["recheck_on_refresh"] = True
                reg_locator = (
                    f"spicy-regs:fara_registrants@sha256:{reg_pin.sha256}"
                    f"#{_compact_json(locator_payload)}"
                )

                if inverted_reg_dates:
                    queue_rows.append({
                        "record_kind": "review_queue",
                        "entity_kind": "organization",
                        "left_source_system": "fara_reg",
                        "left_source_identifier": reg_clean,
                        "right_source_system": None,
                        "right_source_identifier": None,
                        "verdict_or_proposed": "held",
                        "evidence_grade": None,
                        "method_version": FARA_METHOD_VERSION,
                        "actor": "connector:fara",
                        "created_at": now_utc,
                        "retracted_at": None,
                        "rationale_or_detail": f"Inverted FARA registrant dates ({reg_d} > {raw_term_d}) for {name_clean}",
                        "audience": "internal_evidence_only",
                        "category": "fara-inverted-dates",
                        "reason": "registrant termination_date precedes registration_date",
                        "locator": reg_locator,
                        "disposition": "held",
                        "ruling": FARA_RULING_INVERTED_DATES,
                        "source_sha256": reg_pin.sha256,
                    })
                    continue

                admitted_regs[reg_clean] = (name_clean, reg_d, effective_valid_through)
                entity_obs_rows.append({
                    "obs_key": f"fara:registrant:{reg_clean}",
                    "entity_kind": "organization",
                    "anchor_system": "fara_reg",
                    "anchor_identifier": reg_clean,
                    "canonical_name": name_clean,
                    "normalized_name": norm_name,
                    "role_or_kind": "fara_registrant",
                    "parent_anchor_system": None,
                    "parent_anchor_identifier": None,
                    "state": None,
                    "country": "US",
                    "birth_year": None,
                    "status": "inactive" if is_terminated else "active",
                    "audience": "publishable",
                    "mint_tier": "tier1_minted",
                    "source_sha256": reg_pin.sha256,
                    "evidence_locator": reg_locator,
                })
                id_claim_rows.append({
                    "entity_kind": "organization",
                    "anchor_system": "fara_reg",
                    "anchor_identifier": reg_clean,
                    "source_system": "fara_reg",
                    "source_identifier": reg_clean,
                    "is_primary": True,
                    "valid_from": reg_d,
                    "valid_through": effective_valid_through,
                    "audience": "publishable",
                    "evidence_grade": "E1",
                    "method_version": FARA_METHOD_VERSION,
                    "source_sha256": reg_pin.sha256,
                    "evidence_locator": reg_locator,
                })
                label_claim_rows.append({
                    "entity_kind": "organization",
                    "anchor_system": "fara_reg",
                    "anchor_identifier": reg_clean,
                    "label_kind": "canonical",
                    "label": name_clean,
                    "tenure": 0,
                    "valid_from": reg_d,
                    "valid_through": effective_valid_through,
                    "source_sha256": reg_pin.sha256,
                })

            # 2. Process foreign principals -> fara_represents_principal
            fp_rows = con.execute(
                """
                SELECT registration_number, native_principal_id, principal_name, country,
                       registration_date, termination_date, relationship_status, source_record_id
                FROM fara_fp_raw
                """
            ).fetchall()

            fp_agg: dict[tuple[str, str, date], dict[str, Any]] = {}
            for r_num, nat_pid, p_name, country, p_reg_d, p_term_d, rel_status, src_rec_id in fp_rows:
                reg_clean = clean_fara_text(r_num)
                if not FARA_REG_ID_RE.fullmatch(reg_clean) or reg_clean not in admitted_regs:
                    continue
                p_clean = clean_fara_text(p_name)
                p_norm = normalize_name(p_clean)
                if not p_clean or not p_norm or p_norm in _NO_VALUE_SET:
                    continue

                country_clean = clean_fara_text(country) or None
                nat_pid_clean = clean_fara_text(nat_pid)
                composite_key = f"{reg_clean}|{p_norm}"
                principal_key_mode = "native_principal_id" if nat_pid_clean else "composite_reg_norm_name"
                obj_mention_id = mention_identifier("fara-principal", p_norm)

                valid_from = _parse_date(p_reg_d) or admitted_regs[reg_clean][1] or ctx.as_of
                term_d = _parse_date(p_term_d)
                status_clean = clean_fara_text(rel_status).lower()

                if term_d is not None and term_d < valid_from:
                    inv_loc = (
                        f"spicy-regs:fara_foreign_principals@sha256:{fp_pin.sha256}"
                        f"#{_compact_json({'registration_number': reg_clean, 'composite_key': composite_key, 'raw_reg_date': str(valid_from), 'raw_term_date': str(term_d)})}"
                    )
                    queue_rows.append({
                        "record_kind": "review_queue",
                        "entity_kind": "organization",
                        "left_source_system": "org_mention",
                        "left_source_identifier": obj_mention_id,
                        "right_source_system": None,
                        "right_source_identifier": None,
                        "verdict_or_proposed": "held",
                        "evidence_grade": None,
                        "method_version": FARA_METHOD_VERSION,
                        "actor": "connector:fara",
                        "created_at": now_utc,
                        "retracted_at": None,
                        "rationale_or_detail": (
                            f"Inverted FARA principal dates ({valid_from} > {term_d}) "
                            f"for reg={reg_clean} principal={p_clean}"
                        ),
                        "audience": "internal_evidence_only",
                        "category": "fara-inverted-dates",
                        "reason": "termination_date precedes registration_date",
                        "locator": inv_loc,
                        "disposition": "held",
                        "ruling": FARA_RULING_INVERTED_DATES,
                        "source_sha256": fp_pin.sha256,
                    })
                    continue

                last_obs = max_filing_by_reg_principal.get((reg_clean, p_norm)) or max_filing_by_reg.get(reg_clean)
                if term_d is not None:
                    valid_through: date | None = term_d
                    validity_basis = "stated"
                    open_basis: str | None = None
                    recheck = False
                    last_obs_eff = max(d for d in (valid_from, term_d, last_obs) if d is not None)
                elif status_clean in _TERMINATED_STATUSES:
                    # Terminated status with missing termination_date: NEVER assume open!
                    last_obs_eff = max(d for d in (valid_from, last_obs) if d is not None)
                    valid_through = last_obs_eff
                    validity_basis = "observed_span"
                    open_basis = None
                    recheck = True
                else:
                    # Blank termination_date / no_termination_reported: never claim stated active without assumed_open + recheck
                    valid_through = None
                    validity_basis = "observed_span"
                    open_basis = FARA_OPEN_STATUS_BASIS
                    recheck = True
                    last_obs_eff = max(d for d in (valid_from, last_obs) if d is not None)

                loc_obj: dict[str, Any] = {
                    "registration_number": reg_clean,
                    "principal_key_mode": principal_key_mode,
                    "composite_key": composite_key,
                    "relationship_status": status_clean or "unknown",
                    "recheck_on_refresh": recheck,
                }
                if nat_pid_clean:
                    loc_obj["native_principal_id"] = nat_pid_clean
                if open_basis is not None:
                    loc_obj["open_status_basis"] = open_basis
                if src_rec_id:
                    loc_obj["source_record_id"] = clean_fara_text(src_rec_id)
                fp_locator = (
                    f"spicy-regs:fara_foreign_principals@sha256:{fp_pin.sha256}"
                    f"#{_compact_json(loc_obj)}"
                )

                agg_key = (reg_clean, obj_mention_id, valid_from)
                existing = fp_agg.get(agg_key)
                if existing is None:
                    fp_agg[agg_key] = {
                        "relationship_type": "fara_represents_principal",
                        "subject_kind": "organization",
                        "subject_system": "fara_reg",
                        "subject_identifier": reg_clean,
                        "subject_mention_text": None,
                        "object_kind": "organization",
                        "object_system": "org_mention",
                        "object_identifier": obj_mention_id,
                        "object_mention_text": p_clean,
                        "valid_from": valid_from,
                        "valid_through": valid_through,
                        "validity_basis": validity_basis,
                        "first_observed_on": valid_from,
                        "last_observed_on": last_obs_eff,
                        "observation_count": 1,
                        "role_detail": country_clean,
                        "asserted_by": "doj:fara-principals",
                        "method_version": FARA_METHOD_VERSION,
                        "evidence_locator": fp_locator,
                        "assertion_basis": "publisher_stated_name_endpoint",
                        "audience": "publishable",
                        "source_sha256": fp_pin.sha256,
                    }
                else:
                    existing["observation_count"] += 1
                    if last_obs_eff > existing["last_observed_on"]:
                        existing["last_observed_on"] = last_obs_eff
                    if existing["valid_through"] is not None:
                        if valid_through is None:
                            existing["valid_through"] = None
                            existing["validity_basis"] = "observed_span"
                            existing["evidence_locator"] = fp_locator
                        elif valid_through > existing["valid_through"]:
                            existing["valid_through"] = valid_through
                    if existing["role_detail"] is None and country_clean is not None:
                        existing["role_detail"] = country_clean

            rel_rows: list[dict[str, Any]] = list(fp_agg.values())

            # 3. Optional short forms -> fara_agent_at ONLY for unambiguous already-publishable spine people
            if sf_pin is not None and sf_rows:
                pub_people = _load_publishable_people_index(con, ctx.base_tables, as_of=ctx.as_of)
                if pub_people:
                    sf_agg: dict[tuple[str, str, str, date], dict[str, Any]] = {}
                    for r_num, first_n, last_n, sf_date, t_date, sf_status, src_rec_id in sf_rows:
                        reg_clean = clean_fara_text(r_num)
                        if not FARA_REG_ID_RE.fullmatch(reg_clean) or reg_clean not in admitted_regs:
                            continue
                        first_clean = clean_fara_text(first_n)
                        last_clean = clean_fara_text(last_n)
                        if not first_clean or not last_clean:
                            continue
                        norm_full = normalize_name(f"{first_clean} {last_clean}")
                        matched = pub_people.get(norm_full)
                        if matched is None:
                            continue
                        subj_sys, subj_id = matched

                        valid_from = _parse_date(sf_date) or admitted_regs[reg_clean][1] or ctx.as_of
                        term_d = _parse_date(t_date)
                        status_clean = clean_fara_text(sf_status).lower()
                        if term_d is not None and term_d < valid_from:
                            inv_sf_loc = (
                                f"spicy-regs:fara_short_forms@sha256:{sf_pin.sha256}"
                                f"#{_compact_json({'registration_number': reg_clean, 'subject': f'{subj_sys}:{subj_id}', 'raw_sf_date': str(valid_from), 'raw_term_date': str(term_d)})}"
                            )
                            queue_rows.append({
                                "record_kind": "review_queue",
                                "entity_kind": "person",
                                "left_source_system": subj_sys,
                                "left_source_identifier": subj_id,
                                "right_source_system": None,
                                "right_source_identifier": None,
                                "verdict_or_proposed": "held",
                                "evidence_grade": None,
                                "method_version": FARA_METHOD_VERSION,
                                "actor": "connector:fara",
                                "created_at": now_utc,
                                "retracted_at": None,
                                "rationale_or_detail": f"Inverted FARA short-form dates ({valid_from} > {term_d}) on reg {reg_clean}",
                                "audience": "internal_evidence_only",
                                "category": "fara-inverted-dates",
                                "reason": "short-form termination_date precedes short_form_date",
                                "locator": inv_sf_loc,
                                "disposition": "held",
                                "ruling": FARA_RULING_INVERTED_DATES,
                                "source_sha256": sf_pin.sha256,
                            })
                            continue

                        last_obs = max_filing_by_reg.get(reg_clean)
                        if term_d is not None:
                            valid_through = term_d
                            validity_basis = "stated"
                            open_basis = None
                            recheck = False
                            last_obs_eff = max(d for d in (valid_from, term_d, last_obs) if d is not None)
                        elif status_clean in _TERMINATED_STATUSES:
                            last_obs_eff = max(d for d in (valid_from, last_obs) if d is not None)
                            valid_through = last_obs_eff
                            validity_basis = "observed_span"
                            open_basis = None
                            recheck = True
                        else:
                            valid_through = None
                            validity_basis = "observed_span"
                            open_basis = FARA_OPEN_STATUS_BASIS
                            recheck = True
                            last_obs_eff = max(d for d in (valid_from, last_obs) if d is not None)

                        sf_loc_obj: dict[str, Any] = {
                            "registration_number": reg_clean,
                            "short_form_status": status_clean or "unknown",
                            "recheck_on_refresh": recheck,
                        }
                        if open_basis is not None:
                            sf_loc_obj["open_status_basis"] = open_basis
                        if src_rec_id:
                            sf_loc_obj["source_record_id"] = clean_fara_text(src_rec_id)
                        sf_locator = (
                            f"spicy-regs:fara_short_forms@sha256:{sf_pin.sha256}"
                            f"#{_compact_json(sf_loc_obj)}"
                        )

                        key = (subj_sys, subj_id, reg_clean, valid_from)
                        existing_sf = sf_agg.get(key)
                        if existing_sf is None:
                            sf_agg[key] = {
                                "relationship_type": "fara_agent_at",
                                "subject_kind": "person",
                                "subject_system": subj_sys,
                                "subject_identifier": subj_id,
                                "subject_mention_text": None,
                                "object_kind": "organization",
                                "object_system": "fara_reg",
                                "object_identifier": reg_clean,
                                "object_mention_text": None,
                                "valid_from": valid_from,
                                "valid_through": valid_through,
                                "validity_basis": validity_basis,
                                "first_observed_on": valid_from,
                                "last_observed_on": last_obs_eff,
                                "observation_count": 1,
                                "role_detail": "short_form_foreign_agent",
                                "asserted_by": "doj:fara-short-forms",
                                "method_version": FARA_METHOD_VERSION,
                                "evidence_locator": sf_locator,
                                "assertion_basis": "derived",
                                "audience": "publishable",
                                "source_sha256": sf_pin.sha256,
                            }
                        else:
                            existing_sf["observation_count"] += 1
                            if last_obs_eff > existing_sf["last_observed_on"]:
                                existing_sf["last_observed_on"] = last_obs_eff
                            if existing_sf["valid_through"] is not None:
                                if valid_through is None:
                                    existing_sf["valid_through"] = None
                                    existing_sf["validity_basis"] = "observed_span"
                                    existing_sf["evidence_locator"] = sf_locator
                                elif valid_through > existing_sf["valid_through"]:
                                    existing_sf["valid_through"] = valid_through
                    rel_rows.extend(sf_agg.values())
        finally:
            con.close()

        entity_obs_rows.sort(key=lambda r: r["obs_key"])
        id_claim_rows.sort(key=lambda r: (r["anchor_system"], r["anchor_identifier"], r["source_system"], r["source_identifier"]))
        label_claim_rows.sort(key=lambda r: (r["anchor_system"], r["anchor_identifier"], r["label_kind"], r["label"], r["tenure"]))
        rel_rows.sort(key=lambda r: (r["relationship_type"], r["subject_system"], r["subject_identifier"], r["object_system"], r["object_identifier"], r["valid_from"]))
        queue_rows.sort(key=lambda r: (r["category"] or "", r["left_source_system"], r["left_source_identifier"], r["locator"]))

        out = ConnectorOutput(
            entity_obs=_table_from_rows(entity_obs_rows, ENTITY_OBS_SCHEMA),
            id_claim=_table_from_rows(id_claim_rows, ID_CLAIM_SCHEMA),
            rel_claim=_table_from_rows(rel_rows, REL_CLAIM_SCHEMA),
            label_claim=_table_from_rows(label_claim_rows, LABEL_CLAIM_SCHEMA),
            judgement_or_queue=_table_from_rows(queue_rows, JUDGEMENT_OR_QUEUE_SCHEMA),
            source_pins=tuple(used_pins),
        )
        validate_arrow_table_schema(out.entity_obs, ENTITY_OBS_SCHEMA, label="fara.entity_obs")
        validate_arrow_table_schema(out.id_claim, ID_CLAIM_SCHEMA, label="fara.id_claim")
        validate_arrow_table_schema(out.rel_claim, REL_CLAIM_SCHEMA, label="fara.rel_claim")
        validate_arrow_table_schema(out.label_claim, LABEL_CLAIM_SCHEMA, label="fara.label_claim")
        validate_arrow_table_schema(out.judgement_or_queue, JUDGEMENT_OR_QUEUE_SCHEMA, label="fara.judgement_or_queue")
        return out


def _table_from_rows(rows: list[dict[str, Any]], schema: pa.Schema) -> pa.Table:
    if not rows:
        return schema.empty_table()
    return pa.Table.from_pylist(rows, schema=schema)


__all__ = [
    "FARA_METHOD_VERSION",
    "FARA_OPEN_STATUS_BASIS",
    "FARA_REG_ID_RE",
    "FARA_RULING_INVERTED_DATES",
    "FARA_RULING_SOLO_INDIVIDUAL",
    "FaraConnector",
    "clean_fara_text",
]
