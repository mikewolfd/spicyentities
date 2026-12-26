"""Declarative Wave 3B connector for DOL OLMS Labor Persuaders (``LM-20``, ``LM-21``, ``LM-10``).

Consumes official primary U.S. Department of Labor Office of Labor-Management
Standards (OLMS) JSON/JSONL filings (``olms_lm2021_all_engagement_details.jsonl.gz``,
``olms_lm2021_additional_employers.jsonl.gz``, ``olms_lm2021_consultant_filers.json``,
``olms_lm10_efiled_employer_details.jsonl``, ``olms_lm10_employer_filers.json``),
enforcing:

1. **Cross-series ``olms_file_num`` prefix discipline (``NON_MERGE_KEY_SYSTEMS``):**
   bare OLMS integers collide across filing series (e.g., ``42`` is both a
   labor union ``F_NUM`` and an ``LM-10`` employer ``srNum``). Always prefixes
   consultant file numbers as ``C-xxxxx`` and employer file numbers as
   ``E-xxxxx``, rejecting zero/all-zero bodies and never emitting
   ``olms_file_num`` as a primary merge key or ``entity_obs`` anchor.
2. **Exact directed ``union_persuader_for`` semantics:**
   ``subject = persuader/consultant firm``, ``object = client employer``,
   handling the inverted OLMS API field naming between ``LM-20/21``
   (``empLabOrg = consultant``, ``subLabOrg + additional_employers = employer``)
   and ``LM-10`` (``empLabOrg = employer``, ``subLabOrg1/2 = persuader``).
3. **Street/postal PII stripping:** drops ``address1``, ``address2``, and
   ``zip`` from all public and review-queue outputs; suppresses self-loops and
   placeholder targets (``Not Available``, blank).
"""

from __future__ import annotations

import gzip
import json
import re
from collections.abc import Iterator, Mapping
from dataclasses import dataclass, field
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any

import pyarrow as pa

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
from spicyentities.connectors._io import (
    clean_text,
    compact_json,
    open_bounded_duckdb,
    register_parquet_view,
    table_from_rows,
)
from spicyentities.connectors._wave3b_zip import validate_local_path
from spicyentities.names import normalize_name
from spicyentities.relationships import NO_VALUE_NAMES, mention_identifier

DOL_OLMS_METHOD_VERSION = "dol-olms-persuaders-connector@1.0"
DOL_OLMS_ACTOR = "connector:dol-olms-persuaders"
DOL_OLMS_ASSERTER = "dol:olms-persuaders"
DOL_OLMS_RULING_UNCORROBORATED = "e3-s13-held"

OLMS_FILE_NUM_RE = re.compile(r"^(?:[CELS]-[0-9]{1,6}|[0-9]{3}-[0-9]{3}|[1-9][0-9]{0,6})$")
_PREFIXED_OLMS_RE = re.compile(r"^([CELS])-([0-9]{1,6})$")
_STATE_2_RE = re.compile(r"^[A-Z]{2}$")
_PLUS_RECORDS_RE = re.compile(r"\s*\+\s*\d+\s+RECORDS?\s*$", re.I)
_NO_VALUE_SET = frozenset(NO_VALUE_NAMES) | frozenset(
    {"not available", "none", "n/a", "na", "unknown", "other"}
)


def normalize_olms_file_num(raw: object, *, prefix: str) -> str | None:
    """Format an OLMS ``srNum`` into a series-prefixed ``olms_file_num`` (``C-xxxxx`` or ``E-xxxxx``).

    Rejects zero/negative/all-zero bodies AND cross-series prefix mismatches fail-closed.
    """
    pfx = prefix.strip().upper()
    if pfx not in ("C", "E", "L", "S"):
        raise ValueError(f"Unsupported OLMS file-number prefix: {prefix!r}")
    if raw is None or isinstance(raw, bool):
        return None
    if isinstance(raw, int):
        if raw <= 0 or raw > 999_999:
            return None
        formatted = f"{pfx}-{raw:05d}" if raw <= 99_999 else f"{pfx}-{raw}"
        return formatted if OLMS_FILE_NUM_RE.fullmatch(formatted) else None

    text = clean_text(raw).upper()
    if not text:
        return None
    m_pref = _PREFIXED_OLMS_RE.fullmatch(text)
    if m_pref:
        if m_pref.group(1) != pfx:
            return None  # Reject cross-series prefix mismatch (e.g. C-00042 when prefix='E')!
        digits = m_pref.group(2)
        if int(digits) <= 0:
            return None
        num = int(digits)
        return f"{pfx}-{num:05d}" if num <= 99_999 else f"{pfx}-{num}"

    if text.isdigit():
        num = int(text)
        if num <= 0 or num > 999_999:
            return None
        return f"{pfx}-{num:05d}" if num <= 99_999 else f"{pfx}-{num}"

    return None


def _parse_olms_year(raw: object) -> int | None:
    if isinstance(raw, bool):
        return None
    if isinstance(raw, int):
        yr = raw
    elif isinstance(raw, str):
        s = raw.strip()
        if not s.isascii() or not s.isdigit():
            return None
        yr = int(s)
    else:
        return None
    return yr if 1959 <= yr <= 2100 else None


def _parse_epoch_ms_date(raw: object) -> date | None:
    if raw is None or isinstance(raw, bool):
        return None
    if isinstance(raw, (int, float)):
        val = float(raw)
        # OLMS timestamps are Unix epoch milliseconds (allow negative pre-1970? clamp >= 1959 LMRDA).
        if abs(val) > 1e10:
            val = val / 1000.0
        try:
            dt = datetime.fromtimestamp(val, tz=UTC).date()
        except (OSError, OverflowError, ValueError):
            return None
        return dt if date(1959, 1, 1) <= dt <= date(2100, 12, 31) else None
    text = clean_text(raw)
    if not text:
        return None
    if text.lstrip("-").isdigit():
        return _parse_epoch_ms_date(int(text))
    return None


def _clean_org_name(raw: object) -> str:
    text = clean_text(raw)
    if not text:
        return ""
    text = _PLUS_RECORDS_RE.sub("", text).strip()
    if not text or normalize_name(text) in _NO_VALUE_SET:
        return ""
    return text


def _iter_jsonl_objects(path: Path) -> Iterator[Mapping[str, Any]]:
    is_gz = path.name.lower().endswith(".gz")
    opener = gzip.open if is_gz else Path.open
    with opener(path, "rt", encoding="utf-8-sig", errors="replace") as handle:  # type: ignore[operator]
        for line in handle:
            s = line.strip()
            if not s:
                continue
            obj = json.loads(s)
            if isinstance(obj, Mapping):
                yield obj


def _load_additional_employers(paths: list[Path]) -> dict[str, list[dict[str, str]]]:
    """Index additional client employers by ``rptId`` from ``olms_lm2021_additional_employers``."""
    by_rpt: dict[str, list[dict[str, str]]] = {}
    for p in paths:
        for obj in _iter_jsonl_objects(p):
            rpt_raw = obj.get("_rptId") or obj.get("rptId")
            if rpt_raw is None:
                continue
            rpt_id = str(rpt_raw).strip()
            items = obj.get("additionalEmployerList") or obj.get("employers") or []
            if not isinstance(items, list):
                continue
            for item in items:
                if not isinstance(item, Mapping):
                    continue
                emp_name = _clean_org_name(item.get("empLabOrg") or item.get("employerName"))
                if not emp_name:
                    continue
                st = clean_text(item.get("state")).upper()
                by_rpt.setdefault(rpt_id, []).append(
                    {
                        "name": emp_name,
                        "state": st if _STATE_2_RE.fullmatch(st) else "",
                        "city": clean_text(item.get("city")),
                    }
                )
    return by_rpt


def _build_olms_label_probe_sql(
    *,
    has_redirects: bool,
    aud_sql: str,
    vf_sql: str,
    vt_sql: str,
) -> str:
    l_ckey_sql = corp_match_key_sql("l.label")
    lbl_redir_join = (
        "LEFT JOIN b_redir AS rl ON rl.superseded_id = l.entity_id" if has_redirects else ""
    )
    lbl_resolved_org = "COALESCE(rl.current_id, l.entity_id)" if has_redirects else "l.entity_id"
    id_redir_join = (
        "LEFT JOIN b_redir AS r ON r.superseded_id = i.org_id" if has_redirects else ""
    )
    id_resolved_org = "COALESCE(r.current_id, i.org_id)" if has_redirects else "i.org_id"
    return f"""
        WITH matched_labels AS (
            SELECT {lbl_resolved_org} AS resolved_org_id, l.label
            FROM b_labels AS l
            {lbl_redir_join}
            WHERE l.entity_kind = 'organization'
              AND l.label_kind IN ('canonical', 'dba', 'alias')
              AND {l_ckey_sql} IN (SELECT k FROM olms_ckeys)
        ),
        ids_resolved AS (
            SELECT {id_resolved_org} AS resolved_org_id,
                   i.source_system, i.source_identifier
            FROM b_ids AS i
            {id_redir_join}
            WHERE i.entity_kind = 'organization'
              AND i.is_primary = TRUE
              AND i.source_system IN ('sec', 'sam', 'state_charter')
              {aud_sql} {vf_sql} {vt_sql}
              AND {id_resolved_org} IN (SELECT resolved_org_id FROM matched_labels)
        )
        SELECT o.org_id, ml.label, UPPER(COALESCE(o.state, '')) AS st,
               i.source_system, i.source_identifier
        FROM matched_labels AS ml
        JOIN b_orgs AS o ON o.org_id = ml.resolved_org_id
        JOIN ids_resolved AS i ON i.resolved_org_id = o.org_id
        WHERE o.status IN ('active', 'inactive')
          AND o.audience = 'publishable'
    """


def _probe_base_orgs_for_olms(
    base_tables: Mapping[str, Path],
    *,
    as_of: date,
    cand_ckeys: set[str],
) -> tuple[
    dict[str, list[tuple[str, str, str, str]]],
    dict[tuple[str, str], list[tuple[str, str, str]]],
    dict[str, set[str]],
]:
    orgs_path = base_tables.get("linked/organizations")
    ids_path = base_tables.get("linked/entity-identifiers")
    labels_path = base_tables.get("linked/entity-labels")
    redir_path = base_tables.get("linked/entity-redirects")
    if (
        not orgs_path
        or not ids_path
        or not cand_ckeys
        or not Path(orgs_path).is_file()
        or not Path(ids_path).is_file()
    ):
        return {}, {}, {}

    con = open_bounded_duckdb()
    try:
        register_parquet_view(con, "b_orgs", Path(orgs_path), reject_symlinks=True)
        register_parquet_view(con, "b_ids", Path(ids_path), reject_symlinks=True)
        if redir_path and Path(redir_path).is_file():
            register_parquet_view(con, "b_redir", Path(redir_path), reject_symlinks=True)
            redir_join = "LEFT JOIN b_redir AS r ON r.superseded_id = i.org_id"
            resolved_org = "COALESCE(r.current_id, i.org_id)"
        else:
            redir_join = ""
            resolved_org = "i.org_id"

        b_ids_cols = {str(r[0]).lower() for r in con.execute("DESCRIBE b_ids").fetchall()}
        as_of_iso = as_of.isoformat()
        aud_sql = "AND i.audience = 'publishable'" if "audience" in b_ids_cols else ""
        vf_sql = (
            f"AND (i.valid_from IS NULL OR i.valid_from <= CAST('{as_of_iso}' AS DATE))"
            if "valid_from" in b_ids_cols
            else ""
        )
        vt_sql = (
            f"AND (i.valid_through IS NULL OR i.valid_through >= CAST('{as_of_iso}' AS DATE))"
            if "valid_through" in b_ids_cols
            else ""
        )

        con.register(
            "olms_ckeys",
            pa.table({"k": pa.array(sorted(cand_ckeys), type=pa.string())}),
        )
        o_ckey_sql = corp_match_key_sql("o.canonical_name")
        rows = con.execute(
            f"""
            SELECT o.org_id, o.canonical_name, UPPER(COALESCE(o.state, '')) AS st,
                   i.source_system, i.source_identifier
            FROM b_ids AS i
            {redir_join}
            JOIN b_orgs AS o ON o.org_id = {resolved_org}
            WHERE i.entity_kind = 'organization'
              AND i.is_primary = TRUE
              AND o.status IN ('active', 'inactive')
              AND o.audience = 'publishable'
              AND i.source_system IN ('sec', 'sam', 'state_charter')
              {aud_sql} {vf_sql} {vt_sql}
              AND {o_ckey_sql} IN (SELECT k FROM olms_ckeys)
            """
        ).fetchall()

        by_ckey: dict[str, list[tuple[str, str, str, str]]] = {}
        by_ckey_state: dict[tuple[str, str], list[tuple[str, str, str]]] = {}
        seen_ckey: set[tuple[str, str, str]] = set()
        seen_ckey_state: set[tuple[str, str, str]] = set()

        def _add(raw_name: str, oid: str, ssys: str, sid: str, st: str) -> None:
            ckey = corp_match_key(raw_name)
            if not ckey:
                return
            if (ckey, ssys, oid) not in seen_ckey:
                seen_ckey.add((ckey, ssys, oid))
                by_ckey.setdefault(ckey, []).append((oid, ssys, sid, st))
            if st and (ckey, st, oid) not in seen_ckey_state:
                seen_ckey_state.add((ckey, st, oid))
                by_ckey_state.setdefault((ckey, st), []).append((oid, ssys, sid))

        for oid_raw, cname, st_raw, ssys_raw, sid_raw in rows:
            _add(str(cname or ""), str(oid_raw), str(ssys_raw), str(sid_raw), str(st_raw or ""))

        if labels_path and Path(labels_path).is_file():
            register_parquet_view(con, "b_labels", Path(labels_path), reject_symlinks=True)
            label_sql = _build_olms_label_probe_sql(
                has_redirects=bool(redir_join),
                aud_sql=aud_sql,
                vf_sql=vf_sql,
                vt_sql=vt_sql,
            )
            for oid_raw, lbl, st_raw, ssys_raw, sid_raw in con.execute(label_sql).fetchall():
                _add(str(lbl or ""), str(oid_raw), str(ssys_raw), str(sid_raw), str(st_raw or ""))

        base_olms_owners: dict[str, set[str]] = {}
        for sid_raw, oid_raw in con.execute(
            f"""
            SELECT DISTINCT i.source_identifier, {resolved_org} AS org_id
            FROM b_ids AS i
            {redir_join}
            WHERE i.entity_kind = 'organization'
              AND i.source_system = 'olms_file_num'
              AND i.source_identifier IS NOT NULL
              AND i.org_id IS NOT NULL
            """
        ).fetchall():
            base_olms_owners.setdefault(str(sid_raw), set()).add(str(oid_raw))

        return by_ckey, by_ckey_state, base_olms_owners
    finally:
        con.close()


def _resolve_olms_org(
    name: str,
    state: str | None,
    *,
    by_ckey: Mapping[str, list[tuple[str, str, str, str]]],
    by_ckey_state: Mapping[tuple[str, str], list[tuple[str, str, str]]],
) -> tuple[str, tuple[str, str], str] | None:
    ckey = corp_match_key(name)
    if not ckey:
        return None
    if state:
        st_hits = by_ckey_state.get((ckey, state), [])
        for tier_sys, mode in (
            ("sec", "exact_name+state_sec"),
            ("sam", "exact_name+state_sam"),
            ("state_charter", "exact_name+state_state_charter"),
        ):
            tier_matches = [h for h in st_hits if h[1] == tier_sys]
            oids = {h[0] for h in tier_matches}
            if len(oids) == 1:
                oid, tsys, tid = tier_matches[0]
                return oid, (tsys, tid), mode
            if len(oids) > 1:
                return None

    if is_safe_corporate_match_name(name):
        all_hits = by_ckey.get(ckey, [])
        for tier_sys, mode in (
            ("sec", "unique_safe_corp_sec"),
            ("sam", "unique_safe_corp_sam"),
        ):
            tier_matches = [h for h in all_hits if h[1] == tier_sys]
            oids = {h[0] for h in tier_matches}
            if len(oids) == 1:
                oid, tsys, tid, _ = tier_matches[0]
                return oid, (tsys, tid), mode
            if len(oids) > 1:
                return None
    return None


@dataclass(frozen=True, slots=True)
class DolOlmsPersuadersConnector:
    """Declarative Wave 3B connector for DOL OLMS LM-20, LM-21, and LM-10 labor persuader filings."""

    name: str = "dol_olms_persuaders"
    version: str = "73.1.0"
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
                "Reads official DOL OLMS LM-20/21/10 labor-persuader filings; enforces series-prefixed "
                "non-merge-key olms_file_num (C-xxxxx / E-xxxxx) to prevent bare-integer cross-series "
                "collisions; strips street/zip fields; emits directed union_persuader_for edges."
            ),
        )
    )
    raw_visual_review_ref: RawVisualReviewRef = field(
        default_factory=lambda: RawVisualReviewRef(
            ticket_id="ss-57ph",
            review_doc_path="artifacts/spicyentities-v73-visual-reviews/wave3b/05-dol-olms-persuaders.md",
            original_path="artifacts/spicyentities-greedy-goal-20261225/lane_g3_revolving_door/dol_olms/olms_lm2021_all_engagement_details.jsonl.gz",
            original_sha256="1c1fd05bd48927d83a474f783343bca8abe1c6100f6028c4a5892582dcdad098",
            locator_or_page="olms_lm2021_all_engagement_details.jsonl.gz#L1..L5;olms_lm2021_additional_employers.jsonl.gz#L1..L3;olms_lm10_efiled_employer_details.jsonl#L1..L3",
            viewed_image_path="artifacts/spicyentities-v73-visual-reviews/wave3b/images/05_dol_olms_persuaders.png",
            sample_limits=(
                "Verified all 12,267 LM-20/21 engagement details, 351 LM-10 details, 824 consultant filers, "
                "and 5,953 employer filers; verified inverted empLabOrg/subLabOrg orientation across LM-20/21 "
                "vs LM-10, epoch-ms date parsing, and C-/E- prefix collision guard."
            ),
            disposition="corrected",
        )
    )
    lineage_entry_ref: str = "evaluation/lineage.md#dol-olms-persuaders"
    identifier_systems: tuple[str, ...] = (
        "olms_file_num",
        "sam",
        "sec",
        "state_charter",
    )
    relationship_types: tuple[str, ...] = ("union_persuader_for",)
    asserters: tuple[str, ...] = (DOL_OLMS_ASSERTER,)

    def extract(self, ctx: ConnectorContext) -> ConnectorOutput:
        """Extract directed ``union_persuader_for`` edges and corroborated ``olms_file_num`` claims."""
        lm2021_pins: list[ConnectorInputPin] = []
        addl_emp_pins: list[ConnectorInputPin] = []
        lm10_detail_pins: list[ConnectorInputPin] = []
        filer_pins: list[ConnectorInputPin] = []

        for key, pin in sorted(ctx.input_pins.items()):
            kl = key.lower()
            fn = pin.path.name.lower()
            if not ("olms" in kl or "lm20" in kl or "lm21" in kl or "lm10" in kl):
                continue
            validate_local_path(pin.path, label=f"dol_olms:{key}")
            verify_input_pin(pin)
            if "additional_employer" in kl or "additional_employer" in fn:
                addl_emp_pins.append(pin)
            elif "filer" in kl or fn.endswith("_filers.json"):
                filer_pins.append(pin)
            elif "lm10" in kl or "lm10" in fn:
                lm10_detail_pins.append(pin)
            else:
                lm2021_pins.append(pin)

        used_pins = [*lm2021_pins, *addl_emp_pins, *lm10_detail_pins, *filer_pins]
        if not used_pins:
            raise ValueError(
                "DolOlmsPersuadersConnector requires at least one OLMS pinned input "
                "(e.g., 'olms_lm2021_engagements', 'olms_lm10_details') in ctx.input_pins"
            )

        now_utc = datetime(ctx.as_of.year, ctx.as_of.month, ctx.as_of.day, tzinfo=UTC)
        addl_by_rpt = _load_additional_employers([p.path for p in addl_emp_pins])

        # Stage 1: Parse all LM-20/21 and LM-10 engagements with per-record formFiled orientation dispatch.
        engagements: list[dict[str, Any]] = []
        cand_ckeys: set[str] = set()

        def _ingest_lm2021_record(rec: Mapping[str, Any], pin_sha: str, form_type: str) -> None:
            rpt_id = clean_text(rec.get("rptId"))
            c_file_num = normalize_olms_file_num(
                rec.get("srNum") or rec.get("_filer_srNum"), prefix="C"
            )
            consultant_name = _clean_org_name(
                rec.get("empLabOrg") or rec.get("_filer_companyName")
            )
            if not consultant_name:
                return
            c_state_raw = clean_text(rec.get("state")).upper()
            c_state = c_state_raw if _STATE_2_RE.fullmatch(c_state_raw) else None

            yr = _parse_olms_year(rec.get("yrCovered"))
            begin_dt = _parse_epoch_ms_date(rec.get("beginDate"))
            end_dt = _parse_epoch_ms_date(rec.get("endDate"))
            reg_dt = _parse_epoch_ms_date(rec.get("registerDate"))
            fallback_dt = date(yr, 1, 1) if yr is not None else ctx.as_of
            valid_from = begin_dt or reg_dt or fallback_dt
            valid_through = (
                end_dt
                if (end_dt is not None and end_dt >= valid_from)
                else (date(yr, 12, 31) if yr is not None and date(yr, 12, 31) >= valid_from else None)
            )

            employers: list[tuple[str, str | None]] = []
            primary_emp = _clean_org_name(rec.get("subLabOrg"))
            if primary_emp:
                employers.append((primary_emp, None))
            for extra in addl_by_rpt.get(rpt_id, []):
                employers.append((extra["name"], extra["state"] or None))

            for emp_name, emp_state in employers:
                if normalize_name(emp_name) == normalize_name(consultant_name):
                    continue  # Suppress self-loops!
                engagements.append(
                    {
                        "form": form_type,
                        "rpt_id": rpt_id,
                        "pin_sha": pin_sha,
                        "consultant_name": consultant_name,
                        "consultant_state": c_state,
                        "consultant_olms": c_file_num,
                        "employer_name": emp_name,
                        "employer_state": emp_state,
                        "employer_olms": None,
                        "valid_from": valid_from,
                        "valid_through": valid_through,
                        "yr_covered": yr,
                    }
                )
                for nm in (consultant_name, emp_name):
                    ck = corp_match_key(nm)
                    if ck:
                        cand_ckeys.add(ck)

        def _ingest_lm10_record(rec: Mapping[str, Any], pin_sha: str, form_type: str) -> None:
            rpt_id = clean_text(rec.get("rptId"))
            e_file_num = normalize_olms_file_num(
                rec.get("srNum") or rec.get("_filer_srNum"), prefix="E"
            )
            employer_name = _clean_org_name(
                rec.get("empLabOrg") or rec.get("_filer_companyName")
            )
            persuader_name = (
                _clean_org_name(rec.get("subLabOrg1"))
                or _clean_org_name(rec.get("subLabOrg2"))
            )
            if not employer_name or not persuader_name:
                return
            if normalize_name(employer_name) == normalize_name(persuader_name):
                return
            e_state_raw = clean_text(rec.get("state")).upper()
            e_state = e_state_raw if _STATE_2_RE.fullmatch(e_state_raw) else None

            yr = _parse_olms_year(rec.get("yrCovered"))
            begin_dt = _parse_epoch_ms_date(rec.get("beginDate"))
            end_dt = _parse_epoch_ms_date(rec.get("endDate"))
            reg_dt = _parse_epoch_ms_date(rec.get("registerDate"))
            fallback_dt = date(yr, 1, 1) if yr is not None else ctx.as_of
            valid_from = begin_dt or reg_dt or fallback_dt
            valid_through = (
                end_dt
                if (end_dt is not None and end_dt >= valid_from)
                else (date(yr, 12, 31) if yr is not None and date(yr, 12, 31) >= valid_from else None)
            )

            engagements.append(
                {
                    "form": form_type,
                    "rpt_id": rpt_id,
                    "pin_sha": pin_sha,
                    "consultant_name": persuader_name,
                    "consultant_state": None,
                    "consultant_olms": None,
                    "employer_name": employer_name,
                    "employer_state": e_state,
                    "employer_olms": e_file_num,
                    "valid_from": valid_from,
                    "valid_through": valid_through,
                    "yr_covered": yr,
                }
            )
            for nm in (persuader_name, employer_name):
                ck = corp_match_key(nm)
                if ck:
                    cand_ckeys.add(ck)

        for pin, default_form in (
            *((p, "LM-20") for p in lm2021_pins),
            *((p, "LM-10") for p in lm10_detail_pins),
        ):
            for rec in _iter_jsonl_objects(pin.path):
                raw_form = clean_text(rec.get("formFiled")).upper()
                form_type = raw_form or default_form
                if form_type == "LM-10":
                    _ingest_lm10_record(rec, pin.sha256, form_type)
                elif form_type in ("LM-20", "LM-21"):
                    _ingest_lm2021_record(rec, pin.sha256, form_type)
                else:
                    raise ValueError(
                        f"DolOlmsPersuadersConnector refuses unknown OLMS formFiled={raw_form!r} "
                        f"in {pin.path.name!r} (expected LM-10, LM-20, or LM-21)"
                    )

        # Also support standalone consultant/employer filer lists for corroborated olms_file_num id_claims.
        filer_records: list[tuple[str, str, str | None, str, str]] = []
        for pin in filer_pins:
            doc = json.loads(pin.path.read_text(encoding="utf-8-sig", errors="replace"))
            filer_list = doc.get("filerList", []) if isinstance(doc, Mapping) else doc
            if not isinstance(filer_list, list):
                continue
            for item in filer_list:
                if not isinstance(item, Mapping):
                    continue
                ftype = clean_text(item.get("filerType")).upper()
                prefix = "E" if "10" in ftype else "C"
                olms_num = normalize_olms_file_num(item.get("srNum"), prefix=prefix)
                cname = _clean_org_name(item.get("companyName"))
                if not olms_num or not cname:
                    continue
                # Multi-name slash entries (e.g. "A/B/C") only corroborate the single exact name if unambiguous.
                if "/" in cname:
                    continue
                st_raw = clean_text(item.get("companyState")).upper()
                st = st_raw if _STATE_2_RE.fullmatch(st_raw) else None
                filer_records.append((olms_num, cname, st, ftype or prefix, pin.sha256))
                ck = corp_match_key(cname)
                if ck:
                    cand_ckeys.add(ck)

        by_ckey, by_ckey_state, base_olms_owners = _probe_base_orgs_for_olms(
            ctx.base_tables, as_of=ctx.as_of, cand_ckeys=cand_ckeys
        )

        id_claim_rows: list[dict[str, Any]] = []
        seen_id_claims: set[str] = set()
        pending_id_claims: list[tuple[str, str, str, str, str, str]] = []
        batch_olms_oids: dict[str, set[str]] = {}
        rel_agg: dict[tuple[str, str, str, str, date], dict[str, Any]] = {}
        jq_rows: list[dict[str, Any]] = []
        queued_mentions: set[str] = set()

        def _queue_olms_id_claim(
            oid: str,
            anchor_sys: str,
            anchor_id: str,
            olms_num: str,
            *,
            pin_sha: str,
            loc_meta: Mapping[str, Any],
        ) -> None:
            batch_olms_oids.setdefault(olms_num, set()).add(oid)
            ev_loc = (
                f"dol-olms:dol_olms_persuaders@sha256:{pin_sha}"
                f"#{compact_json(loc_meta)}"
            )
            pending_id_claims.append((oid, anchor_sys, anchor_id, olms_num, pin_sha, ev_loc))

        for olms_num, cname, st, ftype, pin_sha in filer_records:
            hit = _resolve_olms_org(
                cname, st, by_ckey=by_ckey, by_ckey_state=by_ckey_state
            )
            if hit is not None:
                oid, (asys, aid), mode = hit
                _queue_olms_id_claim(
                    oid,
                    asys,
                    aid,
                    olms_num,
                    pin_sha=pin_sha,
                    loc_meta={
                        "olms_file_num": olms_num,
                        "filer_type": ftype,
                        "corroboration": mode,
                    },
                )

        for eng in engagements:
            c_name = eng["consultant_name"]
            c_state = eng["consultant_state"]
            c_olms = eng["consultant_olms"]
            e_name = eng["employer_name"]
            e_state = eng["employer_state"]
            e_olms = eng["employer_olms"]
            pin_sha = eng["pin_sha"]

            loc_meta: dict[str, Any] = {
                "form": eng["form"],
                "rpt_id": eng["rpt_id"],
            }
            if c_olms:
                loc_meta["consultant_olms"] = c_olms
            if e_olms:
                loc_meta["employer_olms"] = e_olms
            if eng["yr_covered"] is not None:
                loc_meta["year"] = eng["yr_covered"]

            # Subject = persuader / consultant
            c_hit = _resolve_olms_org(
                c_name, c_state, by_ckey=by_ckey, by_ckey_state=by_ckey_state
            )
            if c_hit is not None:
                c_oid, (subj_sys, subj_id), c_mode = c_hit
                subj_mention: str | None = None
                if c_olms:
                    _queue_olms_id_claim(
                        c_oid,
                        subj_sys,
                        subj_id,
                        c_olms,
                        pin_sha=pin_sha,
                        loc_meta={**loc_meta, "corroboration": c_mode},
                    )
            elif c_olms is not None:
                subj_sys = "olms_file_num"
                subj_id = c_olms
                subj_mention = None
            else:
                norm_c = normalize_name(c_name)
                if not norm_c:
                    continue
                subj_sys = "org_mention"
                subj_id = mention_identifier("olms-consultant", f"{norm_c}|{c_state or ''}")
                subj_mention = c_name

            # Object = client employer
            e_hit = _resolve_olms_org(
                e_name, e_state, by_ckey=by_ckey, by_ckey_state=by_ckey_state
            )
            if e_hit is not None:
                e_oid, (obj_sys, obj_id), e_mode = e_hit
                obj_mention: str | None = None
                if e_olms:
                    _queue_olms_id_claim(
                        e_oid,
                        obj_sys,
                        obj_id,
                        e_olms,
                        pin_sha=pin_sha,
                        loc_meta={**loc_meta, "corroboration": e_mode},
                    )
            elif e_olms is not None:
                obj_sys = "olms_file_num"
                obj_id = e_olms
                obj_mention = None
            else:
                norm_e = normalize_name(e_name)
                if not norm_e:
                    continue
                obj_sys = "org_mention"
                obj_id = mention_identifier("olms-employer", f"{norm_e}|{e_state or ''}")
                obj_mention = e_name

            if subj_sys == obj_sys and subj_id == obj_id:
                continue

            ev_locator = (
                f"dol-olms:dol_olms_persuaders@sha256:{pin_sha}#{compact_json(loc_meta)}"
            )
            assertion_basis = (
                "publisher_stated_name_endpoint"
                if (subj_sys == "org_mention" or obj_sys == "org_mention")
                else "publisher_stated"
            )
            valid_from: date = eng["valid_from"]
            valid_through: date | None = eng["valid_through"]
            last_obs = max(valid_from, valid_through) if valid_through is not None else valid_from

            for m_sys, m_id, m_name, m_role in (
                (subj_sys, subj_id, c_name, "consultant"),
                (obj_sys, obj_id, e_name, "employer"),
            ):
                if m_sys == "org_mention" and m_id not in queued_mentions:
                    queued_mentions.add(m_id)
                    jq_rows.append(
                        {
                            "record_kind": "review_queue",
                            "entity_kind": "organization",
                            "left_source_system": "org_mention",
                            "left_source_identifier": m_id,
                            "right_source_system": None,
                            "right_source_identifier": None,
                            "verdict_or_proposed": "held",
                            "evidence_grade": None,
                            "method_version": DOL_OLMS_METHOD_VERSION,
                            "actor": DOL_OLMS_ACTOR,
                            "created_at": now_utc,
                            "retracted_at": None,
                            "rationale_or_detail": (
                                f"DOL OLMS {eng['form']} {m_role}={m_name!r} "
                                "(rpt_id=" + eng["rpt_id"] + ") kept as org_mention without bare-name merge"
                            ),
                            "audience": "internal_evidence_only",
                            "category": f"dol-olms-{m_role}-uncorroborated",
                            "reason": "DOL OLMS party lacks corroborated base org anchor",
                            "locator": ev_locator,
                            "disposition": "held",
                            "ruling": DOL_OLMS_RULING_UNCORROBORATED,
                            "source_sha256": pin_sha,
                        }
                    )

            role_parts = [
                f"form={eng['form']}",
                f"consultant={c_name}",
                f"employer={e_name}",
            ]
            if c_olms:
                role_parts.append(f"consultant_file={c_olms}")
            if e_olms:
                role_parts.append(f"employer_file={e_olms}")
            role_detail = ";".join(role_parts)[:500]

            rkey = (subj_sys, subj_id, obj_sys, obj_id, valid_from)
            existing = rel_agg.get(rkey)
            if existing is None:
                rel_agg[rkey] = {
                    "relationship_type": "union_persuader_for",
                    "subject_kind": "organization",
                    "subject_system": subj_sys,
                    "subject_identifier": subj_id,
                    "subject_mention_text": subj_mention,
                    "object_kind": "organization",
                    "object_system": obj_sys,
                    "object_identifier": obj_id,
                    "object_mention_text": obj_mention,
                    "valid_from": valid_from,
                    "valid_through": valid_through,
                    "validity_basis": "filing_period",
                    "first_observed_on": valid_from,
                    "last_observed_on": last_obs,
                    "observation_count": 1,
                    "role_detail": role_detail,
                    "asserted_by": DOL_OLMS_ASSERTER,
                    "method_version": DOL_OLMS_METHOD_VERSION,
                    "evidence_locator": ev_locator,
                    "assertion_basis": assertion_basis,
                    "audience": "publishable",
                    "source_sha256": pin_sha,
                }
            else:
                existing["observation_count"] += 1
                if last_obs > existing["last_observed_on"]:
                    existing["last_observed_on"] = last_obs

        # Emit secondary olms_file_num id_claims ONLY when 1-entity unique in-batch AND absent from base_identifiers!
        for _oid, anchor_sys, anchor_id, olms_num, p_sha, ev_loc in sorted(
            pending_id_claims, key=lambda item: (item[3], item[1], item[2], item[5])
        ):
            if len(batch_olms_oids.get(olms_num, ())) > 1:
                continue
            if base_olms_owners.get(olms_num):
                continue
            if olms_num in seen_id_claims:
                continue
            seen_id_claims.add(olms_num)
            id_claim_rows.append(
                {
                    "entity_kind": "organization",
                    "anchor_system": anchor_sys,
                    "anchor_identifier": anchor_id,
                    "source_system": "olms_file_num",
                    "source_identifier": olms_num,
                    "is_primary": False,
                    "valid_from": None,
                    "valid_through": None,
                    "audience": "publishable",
                    "evidence_grade": "E3",
                    "method_version": DOL_OLMS_METHOD_VERSION,
                    "source_sha256": p_sha,
                    "evidence_locator": ev_loc,
                }
            )

        id_claim_rows.sort(
            key=lambda r: (r["anchor_system"], r["anchor_identifier"], r["source_identifier"])
        )
        rel_rows = sorted(
            rel_agg.values(),
            key=lambda r: (
                r["subject_system"],
                r["subject_identifier"],
                r["object_system"],
                r["object_identifier"],
                r["valid_from"],
            ),
        )
        jq_rows.sort(key=lambda r: (r["left_source_identifier"], r["locator"]))

        out = ConnectorOutput(
            entity_obs=ENTITY_OBS_SCHEMA.empty_table(),
            id_claim=table_from_rows(id_claim_rows, ID_CLAIM_SCHEMA),
            rel_claim=table_from_rows(rel_rows, REL_CLAIM_SCHEMA),
            label_claim=LABEL_CLAIM_SCHEMA.empty_table(),
            judgement_or_queue=table_from_rows(jq_rows, JUDGEMENT_OR_QUEUE_SCHEMA),
            source_pins=tuple(used_pins),
        )
        validate_arrow_table_schema(
            out.entity_obs, ENTITY_OBS_SCHEMA, label="dol_olms_persuaders.entity_obs"
        )
        validate_arrow_table_schema(
            out.id_claim, ID_CLAIM_SCHEMA, label="dol_olms_persuaders.id_claim"
        )
        validate_arrow_table_schema(
            out.rel_claim, REL_CLAIM_SCHEMA, label="dol_olms_persuaders.rel_claim"
        )
        validate_arrow_table_schema(
            out.label_claim, LABEL_CLAIM_SCHEMA, label="dol_olms_persuaders.label_claim"
        )
        validate_arrow_table_schema(
            out.judgement_or_queue,
            JUDGEMENT_OR_QUEUE_SCHEMA,
            label="dol_olms_persuaders.judgement_or_queue",
        )
        return out


__all__ = [
    "DOL_OLMS_ASSERTER",
    "DOL_OLMS_METHOD_VERSION",
    "OLMS_FILE_NUM_RE",
    "DolOlmsPersuadersConnector",
    "normalize_olms_file_num",
]
