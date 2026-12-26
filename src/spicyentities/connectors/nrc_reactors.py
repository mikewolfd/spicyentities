"""Declarative Wave 3B connector for U.S. NRC Operating Nuclear Power Reactors.

Consumes official NRC ``reactors-operating.xlsx`` ONLY, enforcing:
1. **Fail-closed exclusion of ``commercial-nuclear-power-plant-licensing-history.xlsx``:**
   explicitly refuses any pin referencing ``licensing-history`` / ``licensing_history``
   and refuses any workbook containing internal NRC staff ``Modified By`` PII columns
   or lacking ``Docket Number`` + ``Licensee`` columns.
2. **Upstream Excel apostrophe normalization:** cleans stray Excel leading-zero
   apostrophes such as ``"0'5000529"`` -> ``"05000529"`` (Palo Verde Unit 2),
   rejects all-zero sentinels (``05000000``, ``05200000``), and validates strictly
   against RefSpec ``nrc-docket`` (``^05[02]00[0-9]{3}$``).
3. **Co-licensee & HTML owner/operator splitting:** splits co-licensees joined by
   ``' and '`` (e.g., ``'Energy Harbor Nuclear Generation LLC and Energy Harbor Nuclear Corp.'``)
   and HTML ``<br>`` Owner/Operator entries while never splitting single corporate
   names like ``'Pacific Gas and Electric Co.'`` or ``'Florida Power and Light Co.'``.
4. **Canonical schema alignment:** keys reactors on ``nrc_docket``
   (``NON_MERGE_KEY_SYSTEMS``), emits ``nuclear_licensee_of``
   (``asserted_by='nrc:operating-reactors'``), and attaches ``nrc_docket`` as a
   non-primary ``id_claim`` only on corroborated base organizations.
"""

from __future__ import annotations

import html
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
    parse_date,
    register_parquet_view,
    table_from_rows,
)
from spicyentities.connectors._wave3b_zip import (
    open_bounded_xlsx,
    validate_local_path,
)
from spicyentities.names import normalize_name
from spicyentities.relationships import mention_identifier

NRC_REACTORS_METHOD_VERSION = "nrc-reactors-connector@1.0"
NRC_REACTORS_ACTOR = "connector:nrc-reactors"
NRC_REACTORS_ASSERTER = "nrc:operating-reactors"
NRC_RULING_UNCORROBORATED = "e3-s13-held"

NRC_DOCKET_RE = re.compile(r"^05[02]00[0-9]{3}$")
NRC_FORBIDDEN_SENTINELS: frozenset[str] = frozenset({"05000000", "05200000"})
_REFUSED_NRC_RE = re.compile(r"(?i)licensing[-_\s]?history")
_FORBIDDEN_STAFF_PII_COLS: frozenset[str] = frozenset({"modified by", "created by", "author"})

_BR_SPLIT_RE = re.compile(r"(?i)<br\s*/?>")
_ROLE_SUFFIX_RE = re.compile(r"\s*[–—-]\s*(Owner|Operator|Co-Licensee)\s*$", re.I)
# Split co-licensees on ' and ' ONLY when the left-hand side terminates with a corporate legal ending.
_CORP_LEFT_AND_SPLIT_RE = re.compile(
    r"(?i)\b(?:llc|inc\.?|corp\.?|corporation|incorporated|co\.?|company|ltd\.?|limited|lp|llp|authority|electric\s+power|power\s+company)\s+and\s+"
)
_LOCATION_STATE_RE = re.compile(r",\s*([A-Z]{2})\b")
_MIN_NRC_DATE = date(1900, 1, 1)
_MAX_NRC_DATE = date(2100, 12, 31)


def _parse_4digit_year(raw: object) -> int | None:
    if raw is None or isinstance(raw, bool):
        return None
    if isinstance(raw, int):
        return raw if 1900 <= raw <= 2100 else None
    if isinstance(raw, float):
        if not raw.is_integer():
            return None
        yr = int(raw)
        return yr if 1900 <= yr <= 2100 else None
    s = clean_text(raw)
    if s.endswith(".0"):
        s = s[:-2]
    if len(s) == 4 and s.isdigit():
        yr = int(s)
        return yr if 1900 <= yr <= 2100 else None
    return None


def _assert_not_licensing_history(name_or_path: str, *, label: str) -> None:
    if _REFUSED_NRC_RE.search(name_or_path):
        raise ValueError(
            f"NrcReactorsConnector refuses {name_or_path!r} ({label}): "
            "commercial-nuclear-power-plant-licensing-history.xlsx contains non-entity aggregate "
            "counts and internal NRC staff 'Modified By' PII"
        )


def normalize_nrc_docket(raw: object) -> str | None:
    """Normalize an NRC reactor docket number, repairing Excel apostrophe escapes like ``0'5000529``."""
    if raw is None or isinstance(raw, bool):
        return None
    if isinstance(raw, int):
        text = str(raw)
    elif isinstance(raw, float):
        if not raw.is_integer():
            return None
        text = str(int(raw))
    else:
        text = clean_text(raw)
    # Strip Excel leading-zero escape apostrophes and internal spaces.
    cleaned = re.sub(r"[\'\u2018\u2019\s]+", "", text)
    if not cleaned:
        return None
    if len(cleaned) == 7 and cleaned.startswith(("5000", "5200")) and cleaned.isdigit():
        cleaned = f"0{cleaned}"
    if cleaned in NRC_FORBIDDEN_SENTINELS:
        return None
    if not NRC_DOCKET_RE.fullmatch(cleaned):
        return None
    return cleaned


def split_nrc_co_licensees(raw: object) -> list[tuple[str, str | None]]:
    """Split NRC co-licensee cells into ``[(licensee_name, role_tag_or_None), ...]``.

    Handles both HTML ``<br>`` Owner/Operator pairs (e.g., Calvert Cliffs, Nine Mile Point)
    and ``' and '`` co-licensees (e.g., ``'Energy Harbor Nuclear Generation LLC and Energy Harbor Nuclear Corp.'``),
    without splitting single utility names containing ``'Gas and Electric'`` or ``'Power and Light'``.
    """
    text = html.unescape(clean_text(raw))
    if not text:
        return []

    out: list[tuple[str, str | None]] = []
    seen: set[str] = set()

    for br_part in _BR_SPLIT_RE.split(text):
        part = clean_text(br_part)
        if not part:
            continue
        role_tag: str | None = None
        m_role = _ROLE_SUFFIX_RE.search(part)
        if m_role:
            role_tag = m_role.group(1).lower()
            part = clean_text(part[: m_role.start()])
        if not part:
            continue

        # Iteratively split on ' and ' strictly after a legal-entity suffix.
        pieces: list[str] = []
        cursor = part
        while True:
            m_and = _CORP_LEFT_AND_SPLIT_RE.search(cursor)
            if not m_and:
                pieces.append(cursor)
                break
            and_pos = cursor.lower().rfind(" and ", m_and.start(), m_and.end())
            if and_pos < 0:
                pieces.append(cursor)
                break
            left = clean_text(cursor[:and_pos])
            right = clean_text(cursor[and_pos + 5 :])
            if left and right:
                pieces.append(left)
                cursor = right
            else:
                pieces.append(cursor)
                break

        for piece in pieces:
            piece_clean = clean_text(piece).rstrip(",;")
            norm = normalize_name(piece_clean)
            if piece_clean and norm and norm not in seen:
                seen.add(norm)
                out.append((piece_clean, role_tag))

    return out


def _extract_state_from_location(raw: object) -> str | None:
    text = clean_text(raw)
    if not text:
        return None
    m = _LOCATION_STATE_RE.search(text)
    return m.group(1) if m else None


def iter_nrc_operating_reactors(source_path: Path | str) -> Iterator[dict[str, Any]]:
    """Yield validated reactor rows from ``reactors-operating.xlsx``; refuses licensing-history files fail-closed."""
    path = validate_local_path(source_path, label="nrc_reactors")
    _assert_not_licensing_history(path.name, label="source_path")
    if not path.is_file():
        raise FileNotFoundError(f"NRC operating reactors workbook missing: {path}")

    wb = open_bounded_xlsx(path, label=f"nrc_reactors:{path.name}")
    try:
        ws = wb[wb.sheetnames[0]]
        rows_iter = ws.iter_rows(values_only=True)
        header_raw = next(rows_iter, None)
        if not header_raw:
            raise ValueError(f"Empty NRC workbook: {path.name}")

        header_norm = [clean_text(col).lower() for col in header_raw]
        col_idx = {name: idx for idx, name in enumerate(header_norm) if name}

        leaked_staff = set(col_idx) & _FORBIDDEN_STAFF_PII_COLS
        if leaked_staff:
            raise ValueError(
                f"NrcReactorsConnector refuses workbook containing internal NRC staff PII column(s) "
                f"{sorted(leaked_staff)} (licensing-history / internal metadata sheet)"
            )
        if "docket number" not in col_idx or "licensee" not in col_idx:
            raise ValueError(
                f"NrcReactorsConnector refuses {path.name!r}: missing required 'Docket Number' "
                "and 'Licensee' columns"
            )

        def _col(row: tuple[Any, ...], name: str) -> Any:
            idx = col_idx.get(name)
            if idx is None or idx >= len(row):
                return None
            return row[idx]

        for row_num, row in enumerate(rows_iter, start=2):
            if not row:
                continue
            docket = normalize_nrc_docket(_col(row, "docket number"))
            if docket is None:
                continue
            licensees = split_nrc_co_licensees(_col(row, "licensee"))
            if not licensees:
                continue
            plant_name = clean_text(_col(row, "plant name, unit number"))
            license_num = clean_text(_col(row, "license number"))
            parent_utility = clean_text(_col(row, "parent company utility name"))
            state = _extract_state_from_location(_col(row, "location"))
            year_update = _parse_4digit_year(_col(row, "year of update"))
            issued_date = parse_date(
                _col(row, "operating license issued"),
                min_date=_MIN_NRC_DATE,
                max_date=_MAX_NRC_DATE,
            )
            expires_date = parse_date(
                _col(row, "operating license expires"),
                min_date=_MIN_NRC_DATE,
                max_date=_MAX_NRC_DATE,
            )

            yield {
                "excel_row": row_num,
                "nrc_docket": docket,
                "plant_name": plant_name,
                "license_number": license_num,
                "parent_utility": parent_utility,
                "state": state,
                "year_of_update": year_update,
                "issued_date": issued_date,
                "expires_date": expires_date,
                "licensees": licensees,
            }
    finally:
        wb.close()


def _build_nrc_label_probe_sql(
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
              AND {l_ckey_sql} IN (SELECT k FROM nrc_ckeys)
        ),
        ids_resolved AS (
            SELECT {id_resolved_org} AS resolved_org_id,
                   i.source_system, i.source_identifier
            FROM b_ids AS i
            {id_redir_join}
            WHERE i.entity_kind = 'organization'
              AND i.is_primary = TRUE
              AND i.source_system IN ('ferc_cid', 'sec', 'sam', 'lei')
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


def _probe_base_orgs_for_nrc(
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
            "nrc_ckeys",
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
              AND i.source_system IN ('ferc_cid', 'sec', 'sam', 'lei')
              {aud_sql} {vf_sql} {vt_sql}
              AND {o_ckey_sql} IN (SELECT k FROM nrc_ckeys)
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
            label_sql = _build_nrc_label_probe_sql(
                has_redirects=bool(redir_join),
                aud_sql=aud_sql,
                vf_sql=vf_sql,
                vt_sql=vt_sql,
            )
            for oid_raw, lbl, st_raw, ssys_raw, sid_raw in con.execute(label_sql).fetchall():
                _add(str(lbl or ""), str(oid_raw), str(ssys_raw), str(sid_raw), str(st_raw or ""))

        base_docket_owners: dict[str, set[str]] = {}
        for sid_raw, oid_raw in con.execute(
            f"""
            SELECT DISTINCT i.source_identifier, {resolved_org} AS org_id
            FROM b_ids AS i
            {redir_join}
            WHERE i.entity_kind = 'organization'
              AND i.source_system = 'nrc_docket'
              AND i.source_identifier IS NOT NULL
              AND i.org_id IS NOT NULL
            """
        ).fetchall():
            base_docket_owners.setdefault(str(sid_raw), set()).add(str(oid_raw))

        return by_ckey, by_ckey_state, base_docket_owners
    finally:
        con.close()


def _resolve_nrc_licensee_anchor(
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
            ("ferc_cid", "exact_name+state_ferc_cid"),
            ("sec", "exact_name+state_sec"),
            ("sam", "exact_name+state_sam"),
            ("lei", "exact_name+state_lei"),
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
            ("ferc_cid", "unique_safe_corp_ferc_cid"),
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
class NrcReactorsConnector:
    """Declarative Wave 3B connector for U.S. NRC operating commercial nuclear power reactors."""

    name: str = "nrc_reactors"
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
                "Reads official NRC reactors-operating.xlsx ONLY; explicitly refuses "
                "commercial-nuclear-power-plant-licensing-history.xlsx and any Modified By staff PII; "
                "normalizes upstream Excel apostrophe docket typos (0'5000529 -> 05000529), splits "
                "co-licensees cleanly, keys on non-merge-key nrc_docket, and emits nuclear_licensee_of."
            ),
        )
    )
    raw_visual_review_ref: RawVisualReviewRef = field(
        default_factory=lambda: RawVisualReviewRef(
            ticket_id="ss-57ph",
            review_doc_path="artifacts/spicyentities-v73-visual-reviews/wave3b/03-nrc-reactors.md",
            original_path="artifacts/spicyentities-seed-v73-inputs/chrome_beta_20261224/reactors-operating.xlsx",
            original_sha256="de4407197363bc30de150e275ddb8c1e3c7890869c83d297f119cf8a35fb4760",
            locator_or_page="query (1)#L2..L94 (incl. L4 co-licensee & L58 Palo Verde Unit 2 0'5000529)",
            viewed_image_path="artifacts/spicyentities-v73-visual-reviews/wave3b/images/03_nrc_reactors.png",
            sample_limits=(
                "100% inspection of all 93 operating reactor rows and 30 unique licensee strings in "
                "reactors-operating.xlsx; verified Palo Verde Unit 2 apostrophe repair, Energy Harbor "
                "' and ' co-licensee split, Calvert Cliffs/Nine Mile Point <br> Owner/Operator split, "
                "and hard refusal of licensing-history.xlsx."
            ),
            disposition="corrected",
        )
    )
    lineage_entry_ref: str = "evaluation/lineage.md#nrc-operating-reactors"
    identifier_systems: tuple[str, ...] = (
        "nrc_docket",
        "sam",
        "sec",
        "lei",
        "ferc_cid",
    )
    relationship_types: tuple[str, ...] = ("nuclear_licensee_of",)
    asserters: tuple[str, ...] = (NRC_REACTORS_ASSERTER,)

    def extract(self, ctx: ConnectorContext) -> ConnectorOutput:
        """Extract ``nuclear_licensee_of`` edges and corroborated ``nrc_docket`` non-primary claims."""
        for key, p in ctx.input_pins.items():
            _assert_not_licensing_history(key, label="input_pins key")
            _assert_not_licensing_history(Path(str(p.path)).name, label=f"input_pins[{key!r}].path")

        pin: ConnectorInputPin | None = (
            ctx.input_pins.get("nrc_operating_reactors")
            or ctx.input_pins.get("nrc_reactors")
        )
        if pin is None:
            raise ValueError(
                "NrcReactorsConnector requires pinned input 'nrc_operating_reactors' "
                "(or 'nrc_reactors') in ctx.input_pins"
            )

        local_path = validate_local_path(pin.path, label="nrc_reactors")
        pin_sha, _ = verify_input_pin(pin)
        now_utc = datetime(ctx.as_of.year, ctx.as_of.month, ctx.as_of.day, tzinfo=UTC)

        reactor_rows = list(iter_nrc_operating_reactors(local_path))
        cand_ckeys: set[str] = set()
        for rec in reactor_rows:
            for lic_name, _ in rec["licensees"]:
                ckey = corp_match_key(lic_name)
                if ckey:
                    cand_ckeys.add(ckey)

        by_ckey, by_ckey_state, base_docket_owners = _probe_base_orgs_for_nrc(
            ctx.base_tables, as_of=ctx.as_of, cand_ckeys=cand_ckeys
        )

        id_claim_rows: list[dict[str, Any]] = []
        seen_id_claims: set[str] = set()
        pending_id_claims: list[tuple[str, str, str, str, date, date | None, str]] = []
        batch_docket_oids: dict[str, set[str]] = {}
        rel_agg: dict[tuple[str, str, str, date], dict[str, Any]] = {}
        rel_subject_oids: dict[tuple[str, str, str, date], str] = {}
        jq_rows: list[dict[str, Any]] = []
        queued_mentions: set[str] = set()

        for rec in reactor_rows:
            docket = rec["nrc_docket"]
            state = rec["state"]
            issued = rec["issued_date"]
            expires = rec["expires_date"]
            fallback_date = (
                date(rec["year_of_update"], 1, 1)
                if rec["year_of_update"] is not None
                else ctx.as_of
            )
            valid_from = issued or fallback_date
            valid_through = expires if (expires is not None and expires >= valid_from) else None
            validity_basis = "stated" if issued is not None else "snapshot"
            obs_date = fallback_date if fallback_date >= valid_from else valid_from

            for lic_name, role_tag in rec["licensees"]:
                resolved = _resolve_nrc_licensee_anchor(
                    lic_name, state, by_ckey=by_ckey, by_ckey_state=by_ckey_state
                )
                loc_meta: dict[str, Any] = {
                    "nrc_docket": docket,
                    "plant": rec["plant_name"],
                    "license_number": rec["license_number"],
                }
                if role_tag:
                    loc_meta["licensee_role"] = role_tag
                if state:
                    loc_meta["state"] = state

                if resolved is not None:
                    oid, (subj_sys, subj_id), mode = resolved
                    subj_oid: str | None = oid
                    subj_mention: str | None = None
                    assertion_basis = "publisher_stated"
                    loc_meta["corroboration"] = mode
                    ev_locator = (
                        f"nrc:nrc_operating_reactors@sha256:{pin_sha}#{compact_json(loc_meta)}"
                    )
                    batch_docket_oids.setdefault(docket, set()).add(oid)
                    pending_id_claims.append(
                        (oid, subj_sys, subj_id, docket, valid_from, valid_through, ev_locator)
                    )
                else:
                    subj_oid = None
                    norm = normalize_name(lic_name)
                    if not norm:
                        continue
                    subj_sys = "org_mention"
                    subj_id = mention_identifier("nrc-licensee", f"{norm}|{state or ''}")
                    subj_mention = lic_name
                    assertion_basis = "publisher_stated_name_endpoint"
                    ev_locator = (
                        f"nrc:nrc_operating_reactors@sha256:{pin_sha}#{compact_json(loc_meta)}"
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
                                "method_version": NRC_REACTORS_METHOD_VERSION,
                                "actor": NRC_REACTORS_ACTOR,
                                "created_at": now_utc,
                                "retracted_at": None,
                                "rationale_or_detail": (
                                    f"NRC reactor licensee={lic_name!r} (docket={docket}, "
                                    f"plant={rec['plant_name']!r}) lacks corroborated base org match"
                                ),
                                "audience": "internal_evidence_only",
                                "category": "nrc-licensee-uncorroborated",
                                "reason": "NRC reactor licensee kept as org_mention without bare-name merge",
                                "locator": ev_locator,
                                "disposition": "held",
                                "ruling": NRC_RULING_UNCORROBORATED,
                                "source_sha256": pin_sha,
                            }
                        )

                detail_parts = [
                    p
                    for p in (
                        f"plant={rec['plant_name']}" if rec["plant_name"] else "",
                        f"license={rec['license_number']}" if rec["license_number"] else "",
                        f"role={role_tag}" if role_tag else "",
                        f"parent_utility={rec['parent_utility']}" if rec["parent_utility"] else "",
                    )
                    if p
                ]
                rkey = (subj_sys, subj_id, docket, valid_from)
                if subj_oid is not None:
                    rel_subject_oids[rkey] = subj_oid
                existing = rel_agg.get(rkey)
                if existing is None:
                    rel_agg[rkey] = {
                        "relationship_type": "nuclear_licensee_of",
                        "subject_kind": "organization",
                        "subject_system": subj_sys,
                        "subject_identifier": subj_id,
                        "subject_mention_text": subj_mention,
                        "object_kind": "organization",
                        "object_system": "nrc_docket",
                        "object_identifier": docket,
                        "object_mention_text": None,
                        "valid_from": valid_from,
                        "valid_through": valid_through,
                        "validity_basis": validity_basis,
                        "first_observed_on": valid_from,
                        "last_observed_on": obs_date,
                        "observation_count": 1,
                        "role_detail": ";".join(detail_parts) if detail_parts else None,
                        "asserted_by": NRC_REACTORS_ASSERTER,
                        "method_version": NRC_REACTORS_METHOD_VERSION,
                        "evidence_locator": ev_locator,
                        "assertion_basis": assertion_basis,
                        "audience": "publishable",
                        "source_sha256": pin_sha,
                    }
                else:
                    existing["observation_count"] += 1

        # Emit secondary nrc_docket id_claims ONLY when 1-entity unique in-batch AND absent from base_identifiers!
        claimed_docket_owners: dict[str, str] = {}
        for oid, subj_sys, subj_id, docket, v_from, v_through, ev_loc in sorted(
            pending_id_claims, key=lambda item: (item[3], item[1], item[2], item[6])
        ):
            if len(batch_docket_oids.get(docket, ())) > 1:
                continue
            if base_docket_owners.get(docket):
                continue
            if docket in seen_id_claims:
                continue
            seen_id_claims.add(docket)
            claimed_docket_owners[docket] = oid
            id_claim_rows.append(
                {
                    "entity_kind": "organization",
                    "anchor_system": subj_sys,
                    "anchor_identifier": subj_id,
                    "source_system": "nrc_docket",
                    "source_identifier": docket,
                    "is_primary": False,
                    "valid_from": v_from,
                    "valid_through": v_through,
                    "audience": "publishable",
                    "evidence_grade": "E3",
                    "method_version": NRC_REACTORS_METHOD_VERSION,
                    "source_sha256": pin_sha,
                    "evidence_locator": ev_loc,
                }
            )

        id_claim_rows.sort(
            key=lambda r: (r["anchor_system"], r["anchor_identifier"], r["source_identifier"])
        )
        # Drop self-loops where subject and object nrc_docket resolve to the same canonical entity
        # (guard:relationship-self-loop); single-licensee ownership is carried via id_claim above.
        rel_rows = sorted(
            (
                row
                for rkey, row in rel_agg.items()
                if not (
                    (s_oid := rel_subject_oids.get(rkey)) is not None
                    and (
                        s_oid in base_docket_owners.get(row["object_identifier"], ())
                        or claimed_docket_owners.get(row["object_identifier"]) == s_oid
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
            source_pins=(pin,),
        )
        validate_arrow_table_schema(
            out.entity_obs, ENTITY_OBS_SCHEMA, label="nrc_reactors.entity_obs"
        )
        validate_arrow_table_schema(
            out.id_claim, ID_CLAIM_SCHEMA, label="nrc_reactors.id_claim"
        )
        validate_arrow_table_schema(
            out.rel_claim, REL_CLAIM_SCHEMA, label="nrc_reactors.rel_claim"
        )
        validate_arrow_table_schema(
            out.label_claim, LABEL_CLAIM_SCHEMA, label="nrc_reactors.label_claim"
        )
        validate_arrow_table_schema(
            out.judgement_or_queue,
            JUDGEMENT_OR_QUEUE_SCHEMA,
            label="nrc_reactors.judgement_or_queue",
        )
        return out


__all__ = [
    "NRC_DOCKET_RE",
    "NRC_FORBIDDEN_SENTINELS",
    "NRC_REACTORS_ASSERTER",
    "NRC_REACTORS_METHOD_VERSION",
    "NrcReactorsConnector",
    "iter_nrc_operating_reactors",
    "normalize_nrc_docket",
    "split_nrc_co_licensees",
]
