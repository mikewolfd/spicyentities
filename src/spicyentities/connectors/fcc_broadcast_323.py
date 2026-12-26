"""Declarative Wave 3B connector for FCC Form 323 & 323-E Broadcast Ownership Spreadsheets.

Consumes official FCC Media Bureau ``323-spreadsheets.zip`` (Commercial AM/FM/
Class A/LP/TV) and ``323-e-spreadsheets.zip`` (Noncommercial Educational AM/FM/
Class A/LP/TV) workbooks under strict demographic-stripping invariants:

1. **Row indexing:** Row index ``0`` holds table banner labels (``Table 1``);
   row index ``1`` holds the true column headers; data rows start at index ``2``.
2. **Strict 10-column allowlist:** retains ONLY the 10 station/call-sign/FCC ID/
   city/state/metro-DMA/licensee columns (columns ``0..9``), stripping ALL
   30–46 race, ethnicity, and gender demographic columns both by column bound
   and by explicit header allowlist + demographic denylist.
3. **Cancelled-license exclusion:** drops any row where the current licensee is
   blank or contains ``LICENSE CANCELLED`` / ``LICENSE CANCELED``.
4. **Canonical schema alignment:** keys stations by ``fcc_facility_id``
   (``NON_MERGE_KEY_SYSTEMS``, ``^[1-9][0-9]{0,8}$``), emits
   ``broadcast_licensee_of`` (``asserted_by='fcc:form323-ownership'``), and
   attaches ``fcc_facility_id`` as a non-primary ``id_claim`` only on
   corroborated base organizations.
"""

from __future__ import annotations

import re
import zipfile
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
from spicyentities.connectors._wave3b_zip import (
    DEFAULT_MAX_XLSX_BYTES,
    open_bounded_xlsx,
    read_zip_member_bounded,
    validate_local_path,
    validate_zip_archive,
)
from spicyentities.names import normalize_name
from spicyentities.relationships import NO_VALUE_NAMES, mention_identifier

FCC_323_METHOD_VERSION = "fcc-broadcast-323-connector@1.0"
FCC_323_ACTOR = "connector:fcc-broadcast-323"
FCC_323_ASSERTER = "fcc:form323-ownership"
FCC_323_RULING_UNCORROBORATED = "e3-s13-held"

FCC_FACILITY_ID_RE = re.compile(r"^[1-9][0-9]{0,8}$")
_STATE_2_RE = re.compile(r"^[A-Z]{2}$")
_CANCELLED_RE = re.compile(r"(?i)\blicense\s+cancell?ed\b")
_NO_VALUE_SET = frozenset(NO_VALUE_NAMES)

CURRENT_SNAPSHOT_DATE = date(2024, 12, 1)
PRIOR_SNAPSHOT_DATE = date(2023, 10, 1)
PRIOR_TRANSFER_END_DATE = date(2024, 11, 30)

# Strict 10-column header allowlist (normalized lowercase single-spaced patterns).
# Put call_sign_prior BEFORE call_sign_current and exclude "if different" from call_sign_current
# so unprefixed "Call Sign (If Different)" never shadows the current Call Sign!
ALLOWED_FCC_323_COLUMN_ROLES: tuple[tuple[str, re.Pattern[str]], ...] = (
    ("call_sign_prior", re.compile(r"^(?:10/1/2023\s+)?call sign\s*\(if different\)$")),
    ("call_sign_current", re.compile(r"^call sign(?:\s*\((?!.*if different).*\))?$")),
    ("fcc_id", re.compile(r"^fcc\s*id$")),
    ("city", re.compile(r"^city$")),
    ("state", re.compile(r"^state$")),
    ("market_tier_1", re.compile(r"^(?:metro\s*1-100|dma\s*1-50)$")),
    ("market_tier_2", re.compile(r"^(?:metro\s*101\+|dma\s*51-100)$")),
    ("market_tier_3", re.compile(r"^(?:outside\s*metro|dma\s*101\+)$")),
    ("licensee_current", re.compile(r"^licensee(?:\s*\(.*\))?$")),
    ("licensee_prior", re.compile(r"^10/1/2023\s+licensee$")),
)

FORBIDDEN_DEMOGRAPHIC_HEADER_RE = re.compile(
    r"(?i)\b(?:female|male|hispanic|non-hispanic|asian|black|african\s+american|"
    r"white|american\s+indian|alaska\s+native|native\s+hawaiian|pacific\s+islander|"
    r"two\s+or\s+more|race|ethnicity|gender|minority|no\s+majority)\b"
)


def normalize_fcc_facility_id(raw: object) -> str | None:
    """Normalize an FCC Media Bureau Facility ID (stripping Excel ``.0`` float suffix)."""
    if raw is None or isinstance(raw, bool):
        return None
    if isinstance(raw, int):
        val = str(raw)
    elif isinstance(raw, float):
        if not raw.is_integer():
            return None
        val = str(int(raw))
    else:
        val = clean_text(raw)
        if val.endswith(".0"):
            val = val[:-2]
    if not FCC_FACILITY_ID_RE.fullmatch(val):
        return None
    return val


def _classify_header_column(raw_header: object) -> str | None:
    """Map an allowlisted column header to its canonical role, stripping ALL demographic columns."""
    norm = clean_text(raw_header).lower()
    if not norm:
        return None
    if FORBIDDEN_DEMOGRAPHIC_HEADER_RE.search(norm):
        return None
    for role, pattern in ALLOWED_FCC_323_COLUMN_ROLES:
        if pattern.fullmatch(norm):
            return role
    return None


def _is_cancelled_licensee(value: str) -> bool:
    return bool(_CANCELLED_RE.search(value))


def _iter_workbook_station_rows(
    wb_bytes: bytes,
    *,
    member_name: str,
    form_kind: str,
) -> Iterator[dict[str, Any]]:
    """Extract allowlisted 10-column station rows from one FCC 323 / 323-E XLSX workbook.

    Reads ONLY the first 10 columns (``max_col=10``) of the primary sheet
    (deduplicating identical station rows across ``Tables 1 and 2`` / ``Tables 3 and 4``),
    uses row index 1 as header (skipping row index 0 banner), strips ALL demographic
    columns, and excludes ``LICENSE CANCELLED`` rows.
    """
    wb = open_bounded_xlsx(wb_bytes, label=f"fcc_broadcast_323:{member_name}")
    try:
        seen_station_keys: set[tuple[str, str, str]] = set()
        for sheet_name in wb.sheetnames:
            ws = wb[sheet_name]
            rows_iter = ws.iter_rows(max_col=10, values_only=True)
            _banner_row = next(rows_iter, None)  # Row index 0: table banner label
            header_row = next(rows_iter, None)   # Row index 1: column headers
            if not header_row:
                continue

            role_to_idx: dict[str, int] = {}
            for idx, cell in enumerate(header_row[:10]):
                role = _classify_header_column(cell)
                if role is not None and role not in role_to_idx:
                    role_to_idx[role] = idx

            if "fcc_id" not in role_to_idx or "licensee_current" not in role_to_idx:
                continue

            for excel_row_num, row in enumerate(rows_iter, start=3):
                if not row:
                    continue

                def _get(role: str) -> Any:
                    pos = role_to_idx.get(role)
                    if pos is None or pos >= len(row):
                        return None
                    return row[pos]

                fac_id = normalize_fcc_facility_id(_get("fcc_id"))
                if fac_id is None:
                    continue

                lic_cur = clean_text(_get("licensee_current"))
                if not lic_cur or _is_cancelled_licensee(lic_cur):
                    continue
                if normalize_name(lic_cur) in _NO_VALUE_SET:
                    continue

                lic_prior_raw = clean_text(_get("licensee_prior"))
                lic_prior = (
                    ""
                    if (
                        not lic_prior_raw
                        or _is_cancelled_licensee(lic_prior_raw)
                        or normalize_name(lic_prior_raw) in _NO_VALUE_SET
                    )
                    else lic_prior_raw
                )

                call_cur = clean_text(_get("call_sign_current")).upper()
                call_prior = clean_text(_get("call_sign_prior")).upper()
                city = clean_text(_get("city"))
                st_raw = clean_text(_get("state")).upper()
                state = st_raw if _STATE_2_RE.fullmatch(st_raw) else None

                market_bucket = ""
                if _get("market_tier_1") in (1, "1", True):
                    market_bucket = "tier_1"
                elif _get("market_tier_2") in (1, "1", True):
                    market_bucket = "tier_2"
                elif _get("market_tier_3") in (1, "1", True):
                    market_bucket = "tier_3"

                dedup_key = (fac_id, normalize_name(lic_cur), normalize_name(lic_prior))
                if dedup_key in seen_station_keys:
                    continue
                seen_station_keys.add(dedup_key)

                yield {
                    "fcc_facility_id": fac_id,
                    "call_sign_current": call_cur,
                    "call_sign_prior": call_prior,
                    "city": city,
                    "state": state,
                    "market_bucket": market_bucket,
                    "licensee_current": lic_cur,
                    "licensee_prior": lic_prior,
                    "service": Path(member_name).stem,
                    "form_kind": form_kind,
                    "sheet_name": sheet_name,
                    "excel_row": excel_row_num,
                }
    finally:
        wb.close()


def iter_fcc_323_records(
    source_path: Path | str,
    *,
    form_kind: str = "323",
) -> Iterator[dict[str, Any]]:
    """Yield strict 10-column station/licensee records from an FCC 323/323-E ZIP or XLSX file."""
    path = validate_local_path(source_path, label="fcc_broadcast_323")
    if not path.is_file():
        raise FileNotFoundError(f"FCC Form 323 input missing: {path}")

    if path.suffix.lower() == ".xlsx":
        yield from _iter_workbook_station_rows(
            path.read_bytes(), member_name=path.name, form_kind=form_kind
        )
        return

    if zipfile.is_zipfile(path):
        with zipfile.ZipFile(path, "r") as zf:
            infos = validate_zip_archive(zf, label=f"fcc_broadcast_323:{path.name}")
            for info in sorted(infos, key=lambda i: i.filename):
                member_path = Path(info.filename)
                if info.is_dir() or not member_path.name.lower().endswith(".xlsx"):
                    continue
                if member_path.name.startswith("~$") or "__MACOSX" in member_path.parts:
                    continue
                wb_bytes = read_zip_member_bounded(
                    zf,
                    info,
                    label=f"fcc_broadcast_323:{path.name}",
                    max_bytes=DEFAULT_MAX_XLSX_BYTES,
                )
                yield from _iter_workbook_station_rows(
                    wb_bytes,
                    member_name=info.filename,
                    form_kind=form_kind,
                )
        return

    raise ValueError(f"Unsupported FCC Form 323 input format (expected .zip or .xlsx): {path.name}")


def _build_fcc_label_probe_sql(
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
              AND {l_ckey_sql} IN (SELECT k FROM fcc_ckeys)
        ),
        ids_resolved AS (
            SELECT {id_resolved_org} AS resolved_org_id,
                   i.source_system, i.source_identifier
            FROM b_ids AS i
            {id_redir_join}
            WHERE i.entity_kind = 'organization'
              AND i.is_primary = TRUE
              AND i.source_system IN ('fcc_frn', 'sec', 'sam', 'lei', 'state_charter')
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


def _probe_base_orgs_for_fcc(
    base_tables: Mapping[str, Path],
    *,
    as_of: date,
    cand_ckeys: set[str],
) -> tuple[
    dict[str, list[tuple[str, str, str, str]]],
    dict[tuple[str, str], list[tuple[str, str, str]]],
    dict[str, set[str]],
]:
    """Semi-join candidate FCC 323 licensee names against active publishable base organizations."""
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
            "fcc_ckeys",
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
              AND i.source_system IN ('fcc_frn', 'sec', 'sam', 'lei', 'state_charter')
              {aud_sql} {vf_sql} {vt_sql}
              AND {o_ckey_sql} IN (SELECT k FROM fcc_ckeys)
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
            label_sql = _build_fcc_label_probe_sql(
                has_redirects=bool(redir_join),
                aud_sql=aud_sql,
                vf_sql=vf_sql,
                vt_sql=vt_sql,
            )
            for oid_raw, lbl, st_raw, ssys_raw, sid_raw in con.execute(label_sql).fetchall():
                _add(str(lbl or ""), str(oid_raw), str(ssys_raw), str(sid_raw), str(st_raw or ""))

        base_fac_owners: dict[str, set[str]] = {}
        for sid_raw, oid_raw in con.execute(
            f"""
            SELECT DISTINCT i.source_identifier, {resolved_org} AS org_id
            FROM b_ids AS i
            {redir_join}
            WHERE i.entity_kind = 'organization'
              AND i.source_system = 'fcc_facility_id'
              AND i.source_identifier IS NOT NULL
              AND i.org_id IS NOT NULL
            """
        ).fetchall():
            base_fac_owners.setdefault(str(sid_raw), set()).add(str(oid_raw))

        return by_ckey, by_ckey_state, base_fac_owners
    finally:
        con.close()


def _resolve_fcc_licensee_anchor(
    licensee_name: str,
    state: str | None,
    *,
    by_ckey: Mapping[str, list[tuple[str, str, str, str]]],
    by_ckey_state: Mapping[tuple[str, str], list[tuple[str, str, str]]],
) -> tuple[str, tuple[str, str], str] | None:
    ckey = corp_match_key(licensee_name)
    if not ckey:
        return None
    if state:
        st_hits = by_ckey_state.get((ckey, state), [])
        for tier_sys, mode in (
            ("fcc_frn", "exact_name+state_fcc_frn"),
            ("sec", "exact_name+state_sec"),
            ("sam", "exact_name+state_sam"),
            ("lei", "exact_name+state_lei"),
            ("state_charter", "exact_name+state_charter"),
        ):
            tier_matches = [h for h in st_hits if h[1] == tier_sys]
            oids = {h[0] for h in tier_matches}
            if len(oids) == 1:
                oid, tsys, tid = tier_matches[0]
                return oid, (tsys, tid), mode
            if len(oids) > 1:
                return None

    if is_safe_corporate_match_name(licensee_name):
        all_hits = by_ckey.get(ckey, [])
        for tier_sys, mode in (
            ("fcc_frn", "unique_safe_corp_fcc_frn"),
            ("sec", "unique_safe_corp_sec"),
            ("sam", "unique_safe_corp_sam"),
            ("lei", "unique_safe_corp_lei"),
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
class FccBroadcast323Connector:
    """Declarative Wave 3B connector for FCC Form 323 & 323-E broadcast station ownership."""

    name: str = "fcc_broadcast_323"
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
                "Reads FCC Form 323 & 323-E ownership spreadsheets with strict 10-column allowlist "
                "(row index 1 header, row index 0 banner), stripping ALL 30-46 race/ethnicity/gender "
                "demographic columns and dropping LICENSE CANCELLED rows; keys stations on non-merge-key "
                "fcc_facility_id and emits broadcast_licensee_of."
            ),
        )
    )
    raw_visual_review_ref: RawVisualReviewRef = field(
        default_factory=lambda: RawVisualReviewRef(
            ticket_id="ss-57ph",
            review_doc_path="artifacts/spicyentities-v73-visual-reviews/wave3b/02-fcc-broadcast-323.md",
            original_path="artifacts/spicyentities-seed-v73-inputs/chrome_beta_20261224/323-spreadsheets.zip",
            original_sha256="76f9dbb2307cdd6041f2abf7d648df4948d665ac143a424bf5bea25b1fa23f82",
            locator_or_page="323 Spreadsheets/AM Commercial.xlsx#row[0..5];Class A Commercial.xlsx#row[0..5];323-e-spreadsheets.zip",
            viewed_image_path="artifacts/spicyentities-v73-visual-reviews/wave3b/images/02_fcc_broadcast_323.png",
            sample_limits=(
                "Inspected headers and row counts across all 20 sheets in all 10 commercial & noncommercial "
                "workbooks; confirmed row 0 banner, row 1 headers, 30-46 demographic cols stripped, 174 "
                "LICENSE CANCELLED rows dropped."
            ),
            disposition="corrected",
        )
    )
    lineage_entry_ref: str = "evaluation/lineage.md#fcc-form323-broadcast-ownership"
    identifier_systems: tuple[str, ...] = (
        "fcc_facility_id",
        "fcc_frn",
        "sam",
        "sec",
        "lei",
        "state_charter",
    )
    relationship_types: tuple[str, ...] = ("broadcast_licensee_of",)
    asserters: tuple[str, ...] = (FCC_323_ASSERTER,)

    def extract(self, ctx: ConnectorContext) -> ConnectorOutput:
        """Extract ``broadcast_licensee_of`` edges and corroborated ``fcc_facility_id`` claims."""
        pin_specs: list[tuple[ConnectorInputPin, str]] = []
        for key, form_kind in (
            ("fcc_323_commercial", "323"),
            ("fcc_323_spreadsheets", "323"),
            ("fcc_323e_noncommercial", "323-E"),
            ("fcc_323e_spreadsheets", "323-E"),
        ):
            pin = ctx.input_pins.get(key)
            if pin is not None:
                validate_local_path(pin.path, label=f"fcc_broadcast_323:{key}")
                verify_input_pin(pin)
                pin_specs.append((pin, form_kind))

        if not pin_specs:
            raise ValueError(
                "FccBroadcast323Connector requires at least one pinned input "
                "('fcc_323_commercial' and/or 'fcc_323e_noncommercial') in ctx.input_pins"
            )

        now_utc = datetime(ctx.as_of.year, ctx.as_of.month, ctx.as_of.day, tzinfo=UTC)
        parsed_rows: list[tuple[dict[str, Any], str]] = []
        cand_ckeys: set[str] = set()

        for pin, form_kind in pin_specs:
            for rec in iter_fcc_323_records(pin.path, form_kind=form_kind):
                parsed_rows.append((rec, pin.sha256))
                for field_name in ("licensee_current", "licensee_prior"):
                    nm = rec.get(field_name, "")
                    if nm:
                        ckey = corp_match_key(nm)
                        if ckey:
                            cand_ckeys.add(ckey)

        by_ckey, by_ckey_state, base_fac_owners = _probe_base_orgs_for_fcc(
            ctx.base_tables, as_of=ctx.as_of, cand_ckeys=cand_ckeys
        )

        id_claim_rows: list[dict[str, Any]] = []
        seen_id_claims: set[str] = set()
        pending_id_claims: list[tuple[str, str, str, str, date, date | None, str, str]] = []
        batch_fac_oids: dict[str, set[str]] = {}
        rel_agg: dict[tuple[str, str, str, date], dict[str, Any]] = {}
        jq_rows: list[dict[str, Any]] = []
        queued_mentions: set[str] = set()
        rel_subject_oids: dict[tuple[str, str, str, date], str] = {}

        def _emit_licensee_edge(
            licensee_name: str,
            fac_id: str,
            *,
            rec: Mapping[str, Any],
            pin_sha: str,
            valid_from: date,
            valid_through: date | None,
            first_obs: date,
            last_obs: date,
            snapshot_tag: str,
        ) -> None:
            state = rec["state"]
            resolved = _resolve_fcc_licensee_anchor(
                licensee_name, state, by_ckey=by_ckey, by_ckey_state=by_ckey_state
            )
            loc_meta: dict[str, Any] = {
                "fcc_facility_id": fac_id,
                "call_sign": rec["call_sign_current"] or rec["call_sign_prior"],
                "form": rec["form_kind"],
                "service": rec["service"],
                "snapshot": snapshot_tag,
            }
            if state:
                loc_meta["state"] = state

            if resolved is not None:
                oid, (subj_sys, subj_id), mode = resolved
                subj_oid: str | None = oid
                subj_mention: str | None = None
                assertion_basis = "publisher_stated"
                loc_meta["corroboration"] = mode
                ev_locator = (
                    f"fcc:fcc_form323_ownership@sha256:{pin_sha}#{compact_json(loc_meta)}"
                )
                if snapshot_tag == "current":
                    batch_fac_oids.setdefault(fac_id, set()).add(oid)
                    pending_id_claims.append(
                        (oid, subj_sys, subj_id, fac_id, valid_from, valid_through, pin_sha, ev_locator)
                    )
            else:
                subj_oid = None
                norm = normalize_name(licensee_name)
                if not norm:
                    return
                subj_sys = "org_mention"
                subj_id = mention_identifier("fcc-323-licensee", f"{norm}|{state or ''}")
                subj_mention = licensee_name
                assertion_basis = "publisher_stated_name_endpoint"
                ev_locator = (
                    f"fcc:fcc_form323_ownership@sha256:{pin_sha}#{compact_json(loc_meta)}"
                )
                if subj_id not in queued_mentions:
                    queued_mentions.add(subj_id)
                    jq_rows.append(
                        {
                            "record_kind": "review_queue",
                            "entity_kind": "organization",
                            "left_source_system": "org_mention",
                            "left_source_identifier": subj_id,
                            "right_source_system": None,
                            "right_source_identifier": None,
                            "verdict_or_proposed": "held",
                            "evidence_grade": None,
                            "method_version": FCC_323_METHOD_VERSION,
                            "actor": FCC_323_ACTOR,
                            "created_at": now_utc,
                            "retracted_at": None,
                            "rationale_or_detail": (
                                f"FCC Form {rec['form_kind']} licensee={licensee_name!r} "
                                f"(fcc_facility_id={fac_id}, state={state or ''}) lacks corroborated base org match"
                            ),
                            "audience": "internal_evidence_only",
                            "category": "fcc-323-licensee-uncorroborated",
                            "reason": "FCC Form 323 licensee kept as org_mention without bare-name merge",
                            "locator": ev_locator,
                            "disposition": "held",
                            "ruling": FCC_323_RULING_UNCORROBORATED,
                            "source_sha256": pin_sha,
                        }
                    )

            role_parts = [
                p
                for p in (
                    f"form={rec['form_kind']}",
                    f"service={rec['service']}",
                    f"call_sign={rec['call_sign_current']}" if rec["call_sign_current"] else "",
                    f"city={rec['city']}" if rec["city"] else "",
                    f"state={state}" if state else "",
                )
                if p
            ]
            rkey = (subj_sys, subj_id, fac_id, valid_from)
            if subj_oid is not None:
                rel_subject_oids[rkey] = subj_oid
            existing = rel_agg.get(rkey)
            if existing is None:
                rel_agg[rkey] = {
                    "relationship_type": "broadcast_licensee_of",
                    "subject_kind": "organization",
                    "subject_system": subj_sys,
                    "subject_identifier": subj_id,
                    "subject_mention_text": subj_mention,
                    "object_kind": "organization",
                    "object_system": "fcc_facility_id",
                    "object_identifier": fac_id,
                    "object_mention_text": None,
                    "valid_from": valid_from,
                    "valid_through": valid_through,
                    "validity_basis": "snapshot",
                    "first_observed_on": first_obs,
                    "last_observed_on": last_obs,
                    "observation_count": 1,
                    "role_detail": ";".join(role_parts) if role_parts else None,
                    "asserted_by": FCC_323_ASSERTER,
                    "method_version": FCC_323_METHOD_VERSION,
                    "evidence_locator": ev_locator,
                    "assertion_basis": assertion_basis,
                    "audience": "publishable",
                    "source_sha256": pin_sha,
                }
            else:
                existing["observation_count"] += 1
                if first_obs < existing["first_observed_on"]:
                    existing["first_observed_on"] = first_obs
                if last_obs > existing["last_observed_on"]:
                    existing["last_observed_on"] = last_obs

        for rec, pin_sha in parsed_rows:
            fac_id = rec["fcc_facility_id"]
            lic_cur = rec["licensee_current"]
            lic_prior = rec["licensee_prior"]
            same_licensee = bool(lic_prior) and (
                normalize_name(lic_prior) == normalize_name(lic_cur)
            )
            if same_licensee:
                _emit_licensee_edge(
                    lic_cur,
                    fac_id,
                    rec=rec,
                    pin_sha=pin_sha,
                    valid_from=PRIOR_SNAPSHOT_DATE,
                    valid_through=None,
                    first_obs=PRIOR_SNAPSHOT_DATE,
                    last_obs=CURRENT_SNAPSHOT_DATE,
                    snapshot_tag="current",
                )
            else:
                _emit_licensee_edge(
                    lic_cur,
                    fac_id,
                    rec=rec,
                    pin_sha=pin_sha,
                    valid_from=CURRENT_SNAPSHOT_DATE,
                    valid_through=None,
                    first_obs=CURRENT_SNAPSHOT_DATE,
                    last_obs=CURRENT_SNAPSHOT_DATE,
                    snapshot_tag="current",
                )
                if lic_prior:
                    _emit_licensee_edge(
                        lic_prior,
                        fac_id,
                        rec=rec,
                        pin_sha=pin_sha,
                        valid_from=PRIOR_SNAPSHOT_DATE,
                        valid_through=PRIOR_TRANSFER_END_DATE,
                        first_obs=PRIOR_SNAPSHOT_DATE,
                        last_obs=PRIOR_SNAPSHOT_DATE,
                        snapshot_tag="prior_2023_10_01",
                    )

        # Emit secondary fcc_facility_id id_claims ONLY when 1-entity unique in-batch AND absent from base_identifiers!
        claimed_fac_owners: dict[str, str] = {}
        for oid, subj_sys, subj_id, fac_id, v_from, v_through, p_sha, ev_loc in sorted(
            pending_id_claims, key=lambda item: (item[3], item[1], item[2], item[7])
        ):
            if len(batch_fac_oids.get(fac_id, ())) > 1:
                continue
            if base_fac_owners.get(fac_id):
                continue
            if fac_id in seen_id_claims:
                continue
            seen_id_claims.add(fac_id)
            claimed_fac_owners[fac_id] = oid
            id_claim_rows.append(
                {
                    "entity_kind": "organization",
                    "anchor_system": subj_sys,
                    "anchor_identifier": subj_id,
                    "source_system": "fcc_facility_id",
                    "source_identifier": fac_id,
                    "is_primary": False,
                    "valid_from": v_from,
                    "valid_through": v_through,
                    "audience": "publishable",
                    "evidence_grade": "E3",
                    "method_version": FCC_323_METHOD_VERSION,
                    "source_sha256": p_sha,
                    "evidence_locator": ev_loc,
                }
            )

        id_claim_rows.sort(
            key=lambda r: (r["anchor_system"], r["anchor_identifier"], r["source_identifier"])
        )
        # Drop self-loops where subject and object fcc_facility_id resolve to the same canonical entity
        # (guard:relationship-self-loop); single-licensee ownership is carried via id_claim above.
        rel_rows = sorted(
            (
                row
                for rkey, row in rel_agg.items()
                if not (
                    (s_oid := rel_subject_oids.get(rkey)) is not None
                    and (
                        s_oid in base_fac_owners.get(row["object_identifier"], ())
                        or claimed_fac_owners.get(row["object_identifier"]) == s_oid
                    )
                )
            ),
            key=lambda r: (
                r["subject_system"],
                r["subject_identifier"],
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
            source_pins=tuple(p for p, _ in pin_specs),
        )
        validate_arrow_table_schema(
            out.entity_obs, ENTITY_OBS_SCHEMA, label="fcc_broadcast_323.entity_obs"
        )
        validate_arrow_table_schema(
            out.id_claim, ID_CLAIM_SCHEMA, label="fcc_broadcast_323.id_claim"
        )
        validate_arrow_table_schema(
            out.rel_claim, REL_CLAIM_SCHEMA, label="fcc_broadcast_323.rel_claim"
        )
        validate_arrow_table_schema(
            out.label_claim, LABEL_CLAIM_SCHEMA, label="fcc_broadcast_323.label_claim"
        )
        validate_arrow_table_schema(
            out.judgement_or_queue,
            JUDGEMENT_OR_QUEUE_SCHEMA,
            label="fcc_broadcast_323.judgement_or_queue",
        )
        return out


__all__ = [
    "ALLOWED_FCC_323_COLUMN_ROLES",
    "FCC_323_ASSERTER",
    "FCC_323_METHOD_VERSION",
    "FCC_FACILITY_ID_RE",
    "FORBIDDEN_DEMOGRAPHIC_HEADER_RE",
    "FccBroadcast323Connector",
    "iter_fcc_323_records",
    "normalize_fcc_facility_id",
]
