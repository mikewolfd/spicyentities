"""Declarative Wave 3A connector for DOL EBSA Form 5500 & Schedule C Service Providers.

Ingests official Department of Labor EBSA Form 5500 filings
(``dol_ebsa_f_5500_*_latest.zip``) and Schedule C Part 1 service provider tables
(``dol_ebsa_f_sch_c_part1_item1_*``, ``item2_*``, ``item3_*``) to emit:
- Non-primary ``dol_ebsa_ein_pn`` (``<9-digit EIN>-<3-digit PN>``) and corporate
  sponsor ``ein`` attributes attached strictly to corroborated base spine orgs
  (``sec``, ``sam``, ``lei``, ``sec_crd``) — ZERO bare-EIN merges and ZERO
  ``NON_MERGE_KEY_SYSTEMS`` anchoring!
- Directed ``plan_service_provider_for`` edges (``service_provider -> plan/sponsor``)
  asserted by ``dol:ebsa-form5500-sch-c`` with ``dol-ebsa:dol_form5500_schedule_c``
  evidence locators.

Hard PII & statutory invariants enforced fail-closed:
1. Explicitly strips ALL Form 5500 personal signer, care-of, preparer, and phone
   columns (``ADMIN_SIGNED_NAME``, ``SPONS_SIGNED_NAME``, ``DFE_SIGNED_NAME``,
   ``PREPARER_NAME``, ``*_CARE_OF_NAME``, ``*_PHONE_NUM*``).
2. Enforces ``dol_ebsa_ein_pn`` and ``ein`` strictly as ``NON_MERGE_KEY_SYSTEMS``
   (``is_primary=False``, never ``anchor_system``, never in positive judgements).
3. Sets ``audience='publishable'`` on ``plan_service_provider_for`` ONLY when both
   endpoints resolve to publishable indexed organizations; edges with ``org_mention``
   or unattached ``ein`` / ``dol_ebsa_ein_pn`` endpoints stay strictly
   ``internal_evidence_only``.
"""

from __future__ import annotations

import csv
import io
import re
import sys
from collections.abc import Iterator, Mapping
from dataclasses import dataclass, field
from datetime import date
from pathlib import Path
from typing import Any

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
from spicyentities.connectors._federal_agencies import corp_match_key
from spicyentities.connectors._io import (
    clean_text,
    compact_json,
    open_bounded_duckdb,
    parse_date,
    parse_iso_date,
    register_parquet_view,
    table_from_rows,
)
from spicyentities.connectors._wave3a_zip import (
    DEFAULT_MAX_STREAM_MEMBER_BYTES,
    DEFAULT_MAX_TOTAL_BYTES,
    open_bounded_zip_member,
    open_safe_zip,
)
from spicyentities.names import normalize_name
from spicyentities.relationships import mention_identifier

DOL_FORM5500_METHOD_VERSION = "dol-form5500-connector@1.0"
DOL_FORM5500_ACTOR = "connector:dol-form5500"
DOL_FORM5500_ASSERTER = "dol:ebsa-form5500-sch-c"

DOL_F5500_STRIPPED_PII_COLUMNS: frozenset[str] = frozenset(
    {
        "SPONS_DFE_CARE_OF_NAME",
        "SPONS_DFE_PHONE_NUM",
        "SPONS_DFE_PHONE_NUM_FOREIGN",
        "ADMIN_CARE_OF_NAME",
        "ADMIN_PHONE_NUM",
        "ADMIN_PHONE_NUM_FOREIGN",
        "ADMIN_SIGNED_NAME",
        "SPONS_SIGNED_NAME",
        "DFE_SIGNED_NAME",
        "ADMIN_MANUAL_SIGNED_NAME",
        "SPONS_MANUAL_SIGNED_NAME",
        "DFE_MANUAL_SIGNED_NAME",
        "PREPARER_NAME",
        "PREPARER_PHONE_NUM",
        "PREPARER_PHONE_NUM_FOREIGN",
    }
)

_EIN_RE = re.compile(r"^[0-9]{9}$")
_PN_RE = re.compile(r"^[0-9]{3}$")
_STATE_US_RE = re.compile(r"^[A-Z]{2}$")
_REMOTE_SCHEME_RE = re.compile(r"(?i)^\s*(?:[a-z][a-z0-9+.-]+:/{1,2}|(?:md|motherduck):)")
_MIN_VALID_DATE = date(1900, 1, 1)
_MAX_VALID_DATE = date(2100, 12, 31)
_CSV_FIELD_SIZE_LIMIT = min(sys.maxsize, 10 * 1024 * 1024)


def _ensure_csv_field_size_limit() -> None:
    if csv.field_size_limit() < _CSV_FIELD_SIZE_LIMIT:
        csv.field_size_limit(_CSV_FIELD_SIZE_LIMIT)


_ensure_csv_field_size_limit()

_PLACEHOLDER_EINS: frozenset[str] = frozenset(
    {
        "000000000",
        "111111111",
        "222222222",
        "333333333",
        "444444444",
        "555555555",
        "666666666",
        "777777777",
        "888888888",
        "999999999",
        "123456789",
        "987654321",
        "012345678",
    }
)

_ALLOWED_PIN_KEYS: frozenset[str] = frozenset(
    {
        "dol_f5500",
        "dol_sch_c_item1",
        "dol_sch_c_item2",
        "dol_sch_c_item3",
    }
)
_PROVIDER_SPINE_SYSTEMS: frozenset[str] = frozenset({"sec", "sec_crd", "lei", "sam"})
_SPONSOR_SPINE_SYSTEMS: frozenset[str] = frozenset({"sec", "sam"})


def _assert_safe_local_pin(pin_key: str, pin: ConnectorInputPin) -> Path:
    raw = str(pin.path)
    if _REMOTE_SCHEME_RE.match(raw):
        raise ValueError(f"DolForm5500Connector refuses remote URI path on {pin_key!r}: {raw!r}")
    if pin_key not in _ALLOWED_PIN_KEYS:
        raise ValueError(
            f"DolForm5500Connector received unexpected pin key {pin_key!r}; allowed={sorted(_ALLOWED_PIN_KEYS)}"
        )
    path = Path(raw)
    if path.is_symlink():
        raise ValueError(f"DolForm5500Connector refuses symlink input on {pin_key!r}: {path}")
    if not path.is_file():
        raise FileNotFoundError(f"DolForm5500Connector missing pinned input file {pin_key!r}: {path}")
    return path


def _iter_csv_dict(path: Path) -> Iterator[tuple[int, dict[str, str]]]:
    if path.suffix.lower() == ".zip":
        with open_safe_zip(
            path,
            max_member_bytes=DEFAULT_MAX_STREAM_MEMBER_BYTES,
            max_total_bytes=DEFAULT_MAX_TOTAL_BYTES,
        ) as zf:
            members = sorted(
                m for m in zf.namelist() if m.lower().endswith(".csv") and not m.startswith("__MACOSX/")
            )
            if not members:
                raise ValueError(f"DOL Form 5500 ZIP contains no CSV member: {path.name}")
            with open_bounded_zip_member(
                zf, members[0], max_bytes=DEFAULT_MAX_STREAM_MEMBER_BYTES
            ) as fh:
                yield from _yield_rows(io.TextIOWrapper(fh, encoding="utf-8-sig", errors="replace", newline=""))
    else:
        with path.open("r", encoding="utf-8-sig", errors="replace", newline="") as fh:
            yield from _yield_rows(fh)


def _yield_rows(fh: io.TextIOBase) -> Iterator[tuple[int, dict[str, str]]]:
    _ensure_csv_field_size_limit()
    reader = csv.DictReader(fh)
    if not reader.fieldnames:
        return
    reader.fieldnames = [f.lstrip("\ufeff").strip().upper() for f in reader.fieldnames]
    for row_num, row in enumerate(reader, start=2):
        if row is None:
            continue
        yield row_num, {k: (v or "").strip() for k, v in row.items() if k is not None}


def _normalize_ein(raw: str | None) -> str | None:
    digits = re.sub(r"[^0-9]", "", (raw or "").strip())
    if not digits or len(digits) > 9 or int(digits) == 0:
        return None
    padded = digits.zfill(9)
    if padded in _PLACEHOLDER_EINS or len(set(padded)) == 1:
        return None
    return padded if _EIN_RE.fullmatch(padded) else None


def _normalize_pn(raw: str | None) -> str | None:
    digits = re.sub(r"[^0-9]", "", (raw or "").strip())
    if not digits or len(digits) > 3:
        return None
    padded = digits.zfill(3)
    return padded if _PN_RE.fullmatch(padded) else None


def _probe_base_corporate_orgs(
    base_tables: Mapping[str, Path],
    *,
    as_of: date,
) -> tuple[
    dict[tuple[str, str], list[tuple[str, str, str]]],
    dict[tuple[str, str], list[tuple[str, str, str]]],
    dict[tuple[str, str], set[str]],
]:
    """Index active publishable ``sec`` / ``sam`` / ``lei`` / ``sec_crd`` orgs plus base ``ein``/``dol_ebsa_ein_pn`` owners."""
    orgs_path = base_tables.get("linked/organizations")
    ids_path = base_tables.get("linked/entity-identifiers")
    redir_path = base_tables.get("linked/entity-redirects")
    if (
        not orgs_path
        or not ids_path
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

        cols = {str(r[0]).lower() for r in con.execute("DESCRIBE b_ids").fetchall()}
        as_of_iso = as_of.isoformat()
        aud_sql = "AND i.audience = 'publishable'" if "audience" in cols else ""
        vf_sql = (
            f"AND (i.valid_from IS NULL OR i.valid_from <= CAST('{as_of_iso}' AS DATE))"
            if "valid_from" in cols
            else ""
        )
        vt_sql = (
            f"AND (i.valid_through IS NULL OR i.valid_through >= CAST('{as_of_iso}' AS DATE))"
            if "valid_through" in cols
            else ""
        )

        rows = con.execute(
            f"""
            WITH resolved_ids AS (
                SELECT {resolved_org} AS org_id, i.source_system, i.source_identifier, i.is_primary
                FROM b_ids AS i
                {redir_join}
                JOIN b_orgs AS o ON o.org_id = {resolved_org}
                WHERE i.entity_kind = 'organization'
                  AND o.status IN ('active', 'inactive')
                  AND o.audience = 'publishable'
                  {aud_sql}
                  {vf_sql}
                  {vt_sql}
            ),
            prim AS (
                SELECT org_id, source_system AS anchor_sys, source_identifier AS anchor_id
                FROM resolved_ids
                WHERE is_primary = TRUE AND source_system IN ('sec', 'sec_crd', 'lei', 'sam')
            ),
            eins AS (
                SELECT DISTINCT org_id, source_identifier AS ein
                FROM resolved_ids
                WHERE source_system = 'ein'
            )
            SELECT p.org_id, p.anchor_sys, p.anchor_id, o.canonical_name,
                   UPPER(COALESCE(o.state, '')) AS st, e.ein
            FROM prim AS p
            JOIN b_orgs AS o ON o.org_id = p.org_id
            LEFT JOIN eins AS e ON e.org_id = p.org_id
            """
        ).fetchall()

        sec_owner_rows = con.execute(
            f"""
            SELECT DISTINCT i.source_system, i.source_identifier, {resolved_org} AS org_id
            FROM b_ids AS i
            {redir_join}
            WHERE i.entity_kind = 'organization'
              AND i.source_system IN ('ein', 'dol_ebsa_ein_pn')
              AND i.source_identifier IS NOT NULL
              AND i.org_id IS NOT NULL
            """
        ).fetchall()

        by_ein_name: dict[tuple[str, str], list[tuple[str, str, str]]] = {}
        by_name_state: dict[tuple[str, str], list[tuple[str, str, str]]] = {}
        base_sec_owners: dict[tuple[str, str], set[str]] = {}
        for ssys_r, sid_r, oid_r in sec_owner_rows:
            base_sec_owners.setdefault((str(ssys_r), str(sid_r)), set()).add(str(oid_r))

        seen_en: set[tuple[str, str, str]] = set()
        seen_ns: set[tuple[str, str, str]] = set()
        for oid_r, asys_r, aid_r, cname_r, st_r, ein_r in rows:
            oid, asys, aid = str(oid_r), str(asys_r), str(aid_r)
            ckey = corp_match_key(str(cname_r or ""))
            st = str(st_r or "")
            ein = str(ein_r or "")
            if not ckey:
                continue
            if ein and (ein, ckey, oid) not in seen_en:
                seen_en.add((ein, ckey, oid))
                by_ein_name.setdefault((ein, ckey), []).append((oid, asys, aid))
            if st and (ckey, st, oid) not in seen_ns:
                seen_ns.add((ckey, st, oid))
                by_name_state.setdefault((ckey, st), []).append((oid, asys, aid))
        return by_ein_name, by_name_state, base_sec_owners
    finally:
        con.close()


def _match_base_org(
    name: str,
    *,
    ein: str | None,
    state: str | None,
    allowed_systems: frozenset[str],
    by_ein_name: Mapping[tuple[str, str], list[tuple[str, str, str]]],
    by_name_state: Mapping[tuple[str, str], list[tuple[str, str, str]]],
) -> tuple[str, str, str] | None:
    ckey = corp_match_key(name)
    if not ckey:
        return None
    if ein:
        hits = [h for h in by_ein_name.get((ein, ckey), ()) if h[1] in allowed_systems]
        if len({h[0] for h in hits}) == 1:
            return hits[0][0], hits[0][1], hits[0][2]
    if state:
        hits = [h for h in by_name_state.get((ckey, state), ()) if h[1] in allowed_systems]
        if len({h[0] for h in hits}) == 1:
            return hits[0][0], hits[0][1], hits[0][2]
    return None


@dataclass(frozen=True, slots=True)
class DolForm5500Connector:
    """Declarative Wave 3A connector for DOL EBSA Form 5500 plans and Schedule C service providers."""

    name: str = "dol_form5500"
    version: str = "v73.1.0"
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
                "Reads public DOL EBSA Form 5500 plan filings and Schedule C Part 1 service-provider tables; "
                "strips all signer/care-of/preparer/phone PII columns; keeps dol_ebsa_ein_pn and ein strictly "
                "as non-primary NON_MERGE_KEY_SYSTEMS attributes (never primary anchors or merge keys)."
            ),
        )
    )
    raw_visual_review_ref: RawVisualReviewRef = field(
        default_factory=lambda: RawVisualReviewRef(
            ticket_id="ss-y509",
            review_doc_path="evaluation/visual-reviews/wave3a-dol-form5500.md",
            original_path="raw/dol-ebsa/dol_ebsa_f_5500_2025_latest.zip",
            original_sha256="8ea27104ea504e12f66f56eb2f67fdd93a543e2e85d7719f2e9d2abbba7a2d2d",
            locator_or_page="f_5500_2025_latest.csv#L1-L4;F_SCH_C_PART1_ITEM1_2025_latest.csv#L1-L4;F_SCH_C_PART1_ITEM2_2025_latest.csv#L1-L4",
            viewed_image_path="artifacts/spicyentities-v73-visual-reviews/wave3a/dol_form5500_review.md",
            sample_limits=(
                "Bounded raw visual review across DOL EBSA 2025 Form 5500 (191,015 filings, 140 cols) and "
                "Schedule C Part 1 Items 1-3 (508,487 service-provider records); verified SPONS_DFE_EIN + SPONS_DFE_PN "
                "plan key formation and explicit stripping of 15 signer/care-of/preparer/phone PII columns."
            ),
            disposition="valid",
        )
    )
    lineage_entry_ref: str = "evaluation/lineage.md#dol-form5500"
    identifier_systems: tuple[str, ...] = (
        "dol_ebsa_ein_pn",
        "ein",
        "sec",
        "sec_crd",
        "lei",
        "sam",
    )
    relationship_types: tuple[str, ...] = ("plan_service_provider_for",)
    asserters: tuple[str, ...] = (DOL_FORM5500_ASSERTER,)

    def extract(self, ctx: ConnectorContext) -> ConnectorOutput:
        if "dol_f5500" not in ctx.input_pins:
            raise ValueError("DolForm5500Connector requires pinned input 'dol_f5500'")

        used_pins: list[ConnectorInputPin] = []
        pin_shas: dict[str, str] = {}
        for pin_key in sorted(ctx.input_pins):
            pin = ctx.input_pins[pin_key]
            _assert_safe_local_pin(pin_key, pin)
            sha, _ = verify_input_pin(pin)
            pin_shas[pin_key] = sha
            used_pins.append(pin)

        by_ein_name, by_name_state, base_sec_owners = _probe_base_corporate_orgs(
            ctx.base_tables, as_of=ctx.as_of
        )

        # 1. Index Form 5500 filings by ACK_ID (strictly allowlisted corporate columns; zero signer/care-of PII!).
        f5500_pin = ctx.input_pins["dol_f5500"]
        f_sha = pin_shas["dol_f5500"]
        plans_by_ack: dict[str, dict[str, Any]] = {}
        id_claim_rows: list[dict[str, Any]] = []
        seen_id_claims: set[tuple[str, str, str, str]] = set()
        pending_sec_claims: list[tuple[str, str, str, str, str, str]] = []
        batch_sec_orgs: dict[tuple[str, str], set[str]] = {}

        for row_num, row in _iter_csv_dict(Path(f5500_pin.path)):
            ack_id = clean_text(row.get("ACK_ID"))
            spons_ein = _normalize_ein(row.get("SPONS_DFE_EIN"))
            spons_pn = _normalize_pn(row.get("SPONS_DFE_PN"))
            spons_name = clean_text(row.get("SPONSOR_DFE_NAME"))
            plan_name = clean_text(row.get("PLAN_NAME"))
            if not ack_id or not spons_ein or not spons_pn or not spons_name:
                continue
            st_raw = clean_text(
                row.get("SPONS_DFE_LOC_US_STATE") or row.get("SPONS_DFE_MAIL_US_STATE")
            ).upper()
            state = st_raw if _STATE_US_RE.fullmatch(st_raw) else None
            plan_key = f"{spons_ein}-{spons_pn}"
            vf = (
                parse_iso_date(
                    row.get("FORM_PLAN_YEAR_BEGIN_DATE"),
                    min_date=_MIN_VALID_DATE,
                    max_date=_MAX_VALID_DATE,
                )
                or parse_date(
                    row.get("FORM_PLAN_YEAR_BEGIN_DATE"),
                    min_date=_MIN_VALID_DATE,
                    max_date=_MAX_VALID_DATE,
                )
                or date(ctx.as_of.year, 1, 1)
            )
            vt = (
                parse_iso_date(
                    row.get("FORM_TAX_PRD"),
                    min_date=_MIN_VALID_DATE,
                    max_date=_MAX_VALID_DATE,
                )
                or parse_date(
                    row.get("FORM_TAX_PRD"),
                    min_date=_MIN_VALID_DATE,
                    max_date=_MAX_VALID_DATE,
                )
            )
            if vt is not None and vt < vf:
                vt = vf

            matched_sponsor = _match_base_org(
                spons_name,
                ein=spons_ein,
                state=state,
                allowed_systems=_SPONSOR_SPINE_SYSTEMS,
                by_ein_name=by_ein_name,
                by_name_state=by_name_state,
            )
            plans_by_ack[ack_id] = {
                "ack_id": ack_id,
                "plan_key": plan_key,
                "spons_ein": spons_ein,
                "spons_name": spons_name,
                "plan_name": plan_name,
                "state": state,
                "valid_from": vf,
                "valid_through": vt,
                "matched_sponsor": matched_sponsor,
            }

            if matched_sponsor is not None:
                s_oid, asys, aid = matched_sponsor
                loc = f"dol-ebsa:dol_form5500_schedule_c@sha256:{f_sha}#{compact_json({'ack_id': ack_id, 'plan': plan_key, 'row': row_num})}"
                batch_sec_orgs.setdefault(("dol_ebsa_ein_pn", plan_key), set()).add(s_oid)
                pending_sec_claims.append((s_oid, asys, aid, "dol_ebsa_ein_pn", plan_key, loc))
                batch_sec_orgs.setdefault(("ein", spons_ein), set()).add(s_oid)
                pending_sec_claims.append((s_oid, asys, aid, "ein", spons_ein, loc))

        # Emit non-primary dol_ebsa_ein_pn and ein id_claims ONLY when 1-entity unique across batch AND base!
        # Keep valid_from=None, valid_through=None on id_claim so Stage 4D admits 2025 filings at as_of > 2025
        # and Stage 4F keeps plan_service_provider_for edges publishable!
        publishable_plan_owners: dict[str, str] = {}
        claimed_ein_owners: dict[str, str] = {}
        for s_oid, asys, aid, ssys, sid, loc in pending_sec_claims:
            if len(batch_sec_orgs.get((ssys, sid), ())) > 1:
                continue
            existing_owners = base_sec_owners.get((ssys, sid), set())
            if existing_owners - {s_oid}:
                continue
            if ssys == "dol_ebsa_ein_pn":
                publishable_plan_owners[sid] = s_oid
            elif ssys == "ein":
                claimed_ein_owners[sid] = s_oid
            if s_oid in existing_owners:
                continue  # Already owned by this exact base org; no redundant id_claim needed.
            ckey = (asys, aid, ssys, sid)
            if ckey in seen_id_claims:
                continue
            seen_id_claims.add(ckey)
            id_claim_rows.append(
                {
                    "entity_kind": "organization",
                    "anchor_system": asys,
                    "anchor_identifier": aid,
                    "source_system": ssys,
                    "source_identifier": sid,
                    "is_primary": False,
                    "valid_from": None,
                    "valid_through": None,
                    "audience": "publishable",
                    "evidence_grade": "E1",
                    "method_version": DOL_FORM5500_METHOD_VERSION,
                    "source_sha256": f_sha,
                    "evidence_locator": loc,
                }
            )

        # 2. Join Schedule C Part 1 service providers (Items 1, 2, 3) onto Form 5500 plans by ACK_ID.
        rel_agg: dict[tuple[str, str, str, str, date], dict[str, Any]] = {}
        sch_c_specs = (
            ("dol_sch_c_item1", "PROVIDER_ELIGIBLE_NAME", "PROVIDER_ELIGIBLE_EIN", "PROVIDER_ELIGIBLE_US_STATE", None, "item1_eligible"),
            ("dol_sch_c_item2", "PROVIDER_OTHER_NAME", "PROVIDER_OTHER_EIN", "PROVIDER_OTHER_US_STATE", "PROVIDER_OTHER_SRVC_CODES", "item2_other"),
            ("dol_sch_c_item3", "PROVIDER_INDIRECT_NAME", "PROVIDER_PAYOR_EIN", "PROVIDER_PAYOR_US_STATE", "PROVIDER_INDIRECT_SRVC_CODES", "item3_indirect"),
        )
        for pin_key, name_col, ein_col, st_col, srvc_col, item_tag in sch_c_specs:
            sch_pin = ctx.input_pins.get(pin_key)
            if sch_pin is None:
                continue
            s_sha = pin_shas[pin_key]
            for row_num, row in _iter_csv_dict(Path(sch_pin.path)):
                ack_id = clean_text(row.get("ACK_ID"))
                plan = plans_by_ack.get(ack_id)
                if plan is None:
                    continue
                prov_name = clean_text(row.get(name_col))
                if not prov_name:
                    continue
                prov_ein = _normalize_ein(row.get(ein_col))
                prov_st_raw = clean_text(row.get(st_col)).upper()
                prov_state = prov_st_raw if _STATE_US_RE.fullmatch(prov_st_raw) else None
                srvc_codes = clean_text(row.get(srvc_col)) if srvc_col else ""

                # Resolve service provider subject.
                matched_prov = _match_base_org(
                    prov_name,
                    ein=prov_ein,
                    state=prov_state,
                    allowed_systems=_PROVIDER_SPINE_SYSTEMS,
                    by_ein_name=by_ein_name,
                    by_name_state=by_name_state,
                )
                subj_pub = False
                subj_mention: str | None = None
                if matched_prov is not None:
                    _p_oid, subj_sys, subj_id = matched_prov
                    subj_pub = True
                elif prov_ein is not None and prov_ein != plan["spons_ein"]:
                    subj_sys, subj_id = "ein", prov_ein
                else:
                    norm_prov = normalize_name(prov_name)
                    if not norm_prov:
                        continue
                    subj_sys = "org_mention"
                    subj_id = mention_identifier("dol-service-provider", norm_prov)
                    subj_mention = prov_name

                # Resolve plan/sponsor object.
                matched_sponsor = plan["matched_sponsor"]
                obj_sys, obj_id = "dol_ebsa_ein_pn", plan["plan_key"]
                obj_pub = (
                    matched_sponsor is not None
                    and publishable_plan_owners.get(plan["plan_key"]) == matched_sponsor[0]
                )

                # Drop self-loops (same corroborated entity, same EIN, or provider EIN owned
                # by the same canonical org that actually owns plan_key via base_identifiers or
                # admitted post-filter in-batch claims).
                if (subj_sys, subj_id) == (obj_sys, obj_id):
                    continue
                if matched_prov is not None and matched_sponsor is not None and matched_prov[0] == matched_sponsor[0]:
                    continue
                if prov_ein is not None and prov_ein == plan["spons_ein"] and matched_prov is None:
                    continue
                plan_owners = set(base_sec_owners.get(("dol_ebsa_ein_pn", plan["plan_key"]), ()))
                if plan["plan_key"] in publishable_plan_owners:
                    plan_owners.add(publishable_plan_owners[plan["plan_key"]])
                if matched_prov is not None:
                    subj_owners: set[str] = {matched_prov[0]}
                elif subj_sys == "ein":
                    subj_owners = set(base_sec_owners.get(("ein", subj_id), ()))
                    if subj_id in claimed_ein_owners:
                        subj_owners.add(claimed_ein_owners[subj_id])
                else:
                    subj_owners = set()
                if subj_owners & plan_owners:
                    continue

                vf = plan["valid_from"]
                vt = plan["valid_through"]
                loc = (
                    f"dol-ebsa:dol_form5500_schedule_c@sha256:{s_sha}"
                    f"#{compact_json({'ack_id': ack_id, 'plan': plan['plan_key'], 'item': item_tag, 'row': row_num})}"
                )
                detail = f"item={item_tag};plan={plan['plan_key']}" + (
                    f";srvc_codes={srvc_codes}" if srvc_codes else ""
                )
                uses_mention = subj_sys == "org_mention"
                edge_aud = "publishable" if (subj_pub and obj_pub and not uses_mention) else "internal_evidence_only"

                ekey = (subj_sys, subj_id, obj_sys, obj_id, vf)
                cur = rel_agg.get(ekey)
                if cur is None:
                    rel_agg[ekey] = {
                        "subj_sys": subj_sys,
                        "subj_id": subj_id,
                        "subj_mention": subj_mention,
                        "obj_sys": obj_sys,
                        "obj_id": obj_id,
                        "valid_from": vf,
                        "valid_through": vt,
                        "count": 1,
                        "detail": detail,
                        "locator": loc,
                        "assertion_basis": "publisher_stated_name_endpoint" if uses_mention else "publisher_stated",
                        "audience": edge_aud,
                        "sha": s_sha,
                    }
                else:
                    cur["count"] += 1
                    if vt is not None and (cur["valid_through"] is None or vt > cur["valid_through"]):
                        cur["valid_through"] = vt
                    if edge_aud == "internal_evidence_only":
                        cur["audience"] = "internal_evidence_only"

        rel_claim_rows: list[dict[str, Any]] = []
        for ekey in sorted(rel_agg):
            e = rel_agg[ekey]
            rel_claim_rows.append(
                {
                    "relationship_type": "plan_service_provider_for",
                    "subject_kind": "organization",
                    "subject_system": e["subj_sys"],
                    "subject_identifier": e["subj_id"],
                    "subject_mention_text": e["subj_mention"],
                    "object_kind": "organization",
                    "object_system": e["obj_sys"],
                    "object_identifier": e["obj_id"],
                    "object_mention_text": None,
                    "valid_from": e["valid_from"],
                    "valid_through": e["valid_through"],
                    "validity_basis": "filing_period",
                    "first_observed_on": e["valid_from"],
                    "last_observed_on": e["valid_through"] or max(e["valid_from"], ctx.as_of),
                    "observation_count": e["count"],
                    "role_detail": e["detail"],
                    "asserted_by": DOL_FORM5500_ASSERTER,
                    "method_version": DOL_FORM5500_METHOD_VERSION,
                    "evidence_locator": e["locator"],
                    "assertion_basis": e["assertion_basis"],
                    "audience": e["audience"],
                    "source_sha256": e["sha"],
                }
            )

        entity_obs = ENTITY_OBS_SCHEMA.empty_table()
        id_claim = table_from_rows(id_claim_rows, ID_CLAIM_SCHEMA)
        rel_claim = table_from_rows(rel_claim_rows, REL_CLAIM_SCHEMA)
        label_claim = LABEL_CLAIM_SCHEMA.empty_table()
        judgement_or_queue = JUDGEMENT_OR_QUEUE_SCHEMA.empty_table()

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


__all__ = [
    "DOL_F5500_STRIPPED_PII_COLUMNS",
    "DOL_FORM5500_ACTOR",
    "DOL_FORM5500_ASSERTER",
    "DOL_FORM5500_METHOD_VERSION",
    "DolForm5500Connector",
]
