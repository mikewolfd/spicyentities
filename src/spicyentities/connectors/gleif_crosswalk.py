"""Declarative Wave 3A connector for GLEIF 8/8 Crosswalks + Zenodo 25470584 CIK<->LEI Bridge.

Ingests official GLEIF Golden Copy external-identifier mappings (BIC, GEM, ISIN,
MIC, OpenCorporates, OSID, PermID, QCC) alongside Zenodo 25470584's curated
``01_firm_directory`` exact ``SEC CIK <-> GLEIF LEI`` bridge.

Hard invariants:
1. **Strict ``NON_MERGE_KEY_SYSTEMS`` enforcement**: ``qcc`` (and any other
   system listed in ``guards.NON_MERGE_KEY_SYSTEMS``) is emitted strictly as a
   non-primary ``id_claim`` (``is_primary=False``), NEVER as an ``anchor_system``
   and NEVER inside a positive ``judgement``.
2. **``once_per_entity`` collision quarantine**: ``permid``, ``lei``, and ``sec``
   collisions (many-to-one or one-to-many within a crosswalk or contradicting an
   existing base entity's ``once_per_entity`` ID) route fail-closed to
   ``review_queue`` (``e3-s13-held``).
3. **Registered-system filtering**: only emits identifier systems registered in
   ``guards.SYSTEM_DEFINITIONS`` (so ``gleif_osid`` validates cleanly and skips
   unregistered ``osid`` emissions until RefSpec registers it).
4. **Zero ``repex`` leakage**: refuses any pin referencing GLEIF reporting
   exceptions (``repex``) fail-closed.
5. **Exact Zenodo CIK<->LEI gating**: restricts Zenodo ``CIK <-> LEI`` bridges
   to exact match tiers with strict 1:1 bijection and zero name-only merges.
"""

from __future__ import annotations

import csv
import io
import re
import sys
import tempfile
from collections.abc import Iterator, Mapping
from dataclasses import dataclass, field
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any

from spicyentities import guards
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
from spicyentities.connectors._io import (
    clean_text,
    compact_json,
    open_bounded_duckdb,
    register_parquet_view,
    table_from_rows,
)
from spicyentities.connectors._wave3a_zip import (
    DEFAULT_MAX_STREAM_MEMBER_BYTES,
    DEFAULT_MAX_TOTAL_BYTES,
    DEFAULT_MAX_ZENODO_MEMBER_BYTES,
    DEFAULT_MAX_ZENODO_TOTAL_BYTES,
    extract_zip_member_to_file,
    open_bounded_zip_member,
    open_safe_zip,
)
from spicyentities.relationships import mention_identifier

GLEIF_CROSSWALK_METHOD_VERSION = "gleif-crosswalk-connector@1.0"
GLEIF_CROSSWALK_ACTOR = "connector:gleif-crosswalk"
GLEIF_CROSSWALK_RULING_CONFLICT = "e3-s13-held"

_REMOTE_SCHEME_RE = re.compile(r"(?i)^\s*(?:[a-z][a-z0-9+.-]+:/{1,2}|(?:md|motherduck):)")
_LEI_RE = re.compile(r"^[A-Z0-9]{18}[0-9]{2}$")
_SEC_CIK_RE = re.compile(r"^[0-9]{10}$")
_CSV_FIELD_SIZE_LIMIT = min(sys.maxsize, 10 * 1024 * 1024)


def _ensure_csv_field_size_limit() -> None:
    if csv.field_size_limit() < _CSV_FIELD_SIZE_LIMIT:
        csv.field_size_limit(_CSV_FIELD_SIZE_LIMIT)


_ensure_csv_field_size_limit()

# Pin key -> (expected CSV target column aliases, SpicyEntities source_system)
_GLEIF_CROSSWALK_SPEC: Mapping[str, tuple[tuple[str, ...], str]] = {
    "gleif_bic": (("BIC",), "bic"),
    "gleif_gem": (("GEM", "GEM_ENTITY_ID"), "gem_entity_id"),
    "gleif_isin": (("ISIN",), "isin"),
    "gleif_mic": (("MIC",), "mic"),
    "gleif_oc": (("OPENCORPORATESID", "OPENCORPORATES_ID"), "opencorporates_id"),
    "gleif_osid": (("OPENSUPPLYHUBID", "OSID"), "osid"),
    "gleif_permid": (("PERMID",), "permid"),
    "gleif_qcc": (("QCC",), "qcc"),
}

_ALLOWED_PIN_KEYS: frozenset[str] = frozenset((*_GLEIF_CROSSWALK_SPEC, "zenodo_25470584"))
_EXACT_EDGAR_TIERS: frozenset[str] = frozenset(
    {"uspto_own_assignee_exact", "company_name_exact_edgar"}
)
_EXACT_GLEIF_TIERS: frozenset[str] = frozenset(
    {"edgar_name_exact_gleif", "uspto_own_exact_gleif"}
)


def _assert_safe_local_pin(pin_key: str, pin: ConnectorInputPin) -> Path:
    raw_path = str(pin.path)
    if _REMOTE_SCHEME_RE.match(raw_path):
        raise ValueError(f"GleifCrosswalkConnector refuses remote URI path on {pin_key!r}: {raw_path!r}")
    for probe in (pin_key, raw_path, pin.source_url or "", pin.scope):
        if "repex" in probe.lower():
            raise ValueError(f"GleifCrosswalkConnector refuses audit-only repex input: {probe!r}")
    path = Path(raw_path)
    if path.is_symlink():
        raise ValueError(f"GleifCrosswalkConnector refuses symlink input on {pin_key!r}: {path}")
    if not path.is_file():
        raise FileNotFoundError(f"GleifCrosswalkConnector missing pinned input file {pin_key!r}: {path}")
    return path


def _iter_csv_from_pin(path: Path) -> Iterator[tuple[int, dict[str, str]]]:
    if path.suffix.lower() == ".zip":
        with open_safe_zip(
            path,
            max_member_bytes=DEFAULT_MAX_STREAM_MEMBER_BYTES,
            max_total_bytes=DEFAULT_MAX_TOTAL_BYTES,
        ) as zf:
            csv_members = sorted(
                m for m in zf.namelist() if m.lower().endswith(".csv") and not m.startswith("__MACOSX/")
            )
            if not csv_members:
                raise ValueError(f"GLEIF ZIP archive contains no CSV member: {path.name}")
            with open_bounded_zip_member(
                zf, csv_members[0], max_bytes=DEFAULT_MAX_STREAM_MEMBER_BYTES
            ) as fh:
                yield from _iter_dict_rows(io.TextIOWrapper(fh, encoding="utf-8-sig", errors="replace", newline=""))
    else:
        with path.open("r", encoding="utf-8-sig", errors="replace", newline="") as fh:
            yield from _iter_dict_rows(fh)


def _iter_dict_rows(fh: io.TextIOBase) -> Iterator[tuple[int, dict[str, str]]]:
    _ensure_csv_field_size_limit()
    reader = csv.reader(fh)
    try:
        header = next(reader)
    except StopIteration:
        return
    cols = [c.strip().upper() for c in header]
    for row_num, row in enumerate(reader, start=2):
        if not row or not any(cell.strip() for cell in row):
            continue
        yield row_num, {cols[i]: (row[i].strip() if i < len(row) else "") for i in range(len(cols))}


def _read_zenodo_firm_directory(path: Path) -> list[dict[str, str]]:
    """Read Zenodo 25470584 ``01_firm_directory`` from its ``.zip``, ``.parquet``, or ``.csv`` file."""
    if path.suffix.lower() == ".zip":
        with open_safe_zip(
            path,
            max_member_bytes=DEFAULT_MAX_ZENODO_MEMBER_BYTES,
            max_total_bytes=DEFAULT_MAX_ZENODO_TOTAL_BYTES,
        ) as zf:
            pq_members = sorted(
                m for m in zf.namelist() if m.endswith("01_firm_directory.parquet") and not m.startswith("__MACOSX/")
            )
            csv_members = sorted(
                m for m in zf.namelist() if m.endswith("01_firm_directory.csv") and not m.startswith("__MACOSX/")
            )
            if pq_members:
                with tempfile.TemporaryDirectory() as td:
                    extracted = Path(td) / "01_firm_directory.parquet"
                    extract_zip_member_to_file(
                        zf,
                        pq_members[0],
                        extracted,
                        max_bytes=DEFAULT_MAX_ZENODO_MEMBER_BYTES,
                    )
                    return _read_zenodo_parquet(extracted)
            if csv_members:
                with open_bounded_zip_member(
                    zf, csv_members[0], max_bytes=DEFAULT_MAX_ZENODO_MEMBER_BYTES
                ) as fh:
                    return [
                        row
                        for _, row in _iter_dict_rows(
                            io.TextIOWrapper(fh, encoding="utf-8-sig", errors="replace", newline="")
                        )
                    ]
            raise ValueError(f"Zenodo ZIP lacks 01_firm_directory.parquet/.csv: {path.name}")
    if path.suffix.lower() == ".parquet":
        return _read_zenodo_parquet(path)
    return [row for _, row in _iter_csv_from_pin(path)]


def _read_zenodo_parquet(path: Path) -> list[dict[str, str]]:
    con = open_bounded_duckdb()
    try:
        register_parquet_view(con, "z_firms", path, reject_symlinks=True)
        cols = {str(r[0]).lower(): str(r[0]) for r in con.execute("DESCRIBE z_firms").fetchall()}
        wanted = [
            "firm_id",
            "edgar_cik_10",
            "edgar_official_name",
            "edgar_match_tier",
            "gleif_lei",
            "gleif_legal_name",
            "gleif_match_tier",
        ]
        sel = [f'CAST("{cols[c]}" AS VARCHAR) AS {c}' if c in cols else f"CAST(NULL AS VARCHAR) AS {c}" for c in wanted]
        out: list[dict[str, str]] = []
        for row in con.execute(
            f"""
            SELECT {", ".join(sel)}
            FROM z_firms
            WHERE edgar_cik_10 IS NOT NULL AND gleif_lei IS NOT NULL
            """
        ).fetchall():
            out.append({wanted[i].upper(): clean_text(row[i]) for i in range(len(wanted))})
        return out
    finally:
        con.close()


def _probe_base_lei_sec(
    base_tables: Mapping[str, Path],
    *,
    as_of: date,
) -> tuple[
    dict[str, tuple[str, str, str]],
    dict[str, tuple[str, str, str]],
    dict[str, dict[str, set[str]]],
    dict[tuple[str, str], set[str]],
]:
    """Index active publishable base ``lei``/``sec`` organizations plus ALL crosswalk ID owners."""
    orgs_path = base_tables.get("linked/organizations")
    ids_path = base_tables.get("linked/entity-identifiers")
    redir_path = base_tables.get("linked/entity-redirects")
    if (
        not orgs_path
        or not ids_path
        or not Path(orgs_path).is_file()
        or not Path(ids_path).is_file()
    ):
        return {}, {}, {}, {}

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
                WHERE is_primary = TRUE
            )
            SELECT r.source_system, r.source_identifier, r.org_id, p.anchor_sys, p.anchor_id
            FROM resolved_ids AS r
            JOIN prim AS p ON p.org_id = r.org_id
            WHERE r.source_system IN (
                'lei', 'sec', 'permid', 'bic', 'gem_entity_id',
                'isin', 'mic', 'opencorporates_id', 'qcc'
            )
            """
        ).fetchall()

        lei_to_anchor: dict[str, tuple[str, str, str]] = {}
        sec_to_anchor: dict[str, tuple[str, str, str]] = {}
        org_once_ids: dict[str, dict[str, set[str]]] = {}
        base_id_owners: dict[tuple[str, str], set[str]] = {}
        for ssys, sid, oid, asys, aid in rows:
            ss = str(ssys)
            si = str(sid)
            oid_s = str(oid)
            triple = (oid_s, str(asys), str(aid))
            org_once_ids.setdefault(oid_s, {}).setdefault(ss, set()).add(si)
            base_id_owners.setdefault((ss, si), set()).add(oid_s)
            if ss == "lei":
                lei_to_anchor[si] = triple
            elif ss == "sec":
                sec_to_anchor[si] = triple
        return lei_to_anchor, sec_to_anchor, org_once_ids, base_id_owners
    finally:
        con.close()


def _normalize_target_value(system: str, raw: str) -> str | None:
    s = clean_text(raw)
    if not s:
        return None
    if system in {"bic", "gem_entity_id", "isin", "mic", "qcc"}:
        s = s.upper()
    elif system == "opencorporates_id":
        s = s.lower()
    pattern = guards.system_pattern(system)
    if pattern and not re.fullmatch(pattern, s):
        return None
    return s


@dataclass(frozen=True, slots=True)
class GleifCrosswalkConnector:
    """Declarative Wave 3A connector for GLEIF 8/8 external-ID crosswalks and Zenodo 25470584 CIK<->LEI bridge."""

    name: str = "gleif_crosswalk"
    version: str = "v73.1.0"
    export_tier: ExportTier = "public_clean"
    mint_tier: MintTier = "tier2_ref"
    exact_zenodo_only: bool = True
    statutory_wall_attestation: StatutoryWallAttestation = field(
        default_factory=lambda: StatutoryWallAttestation(
            excludes_52_usc_30111_a_4=True,
            excludes_5_usc_13107=True,
            excludes_daniel_anderl_pii=True,
            ein_never_merge_key=True,
            private_individuals_internal=True,
            notes=(
                "Reads official GLEIF Golden Copy external identifier crosswalks (BIC/GEM/ISIN/MIC/OC/PermID/QCC) "
                "and Zenodo 25470584 exact CIK<->LEI firm directory; strictly enforces NON_MERGE_KEY_SYSTEMS on qcc "
                "and once_per_entity conflict quarantine on permid/lei/sec; refuses repex inputs fail-closed."
            ),
        )
    )
    raw_visual_review_ref: RawVisualReviewRef = field(
        default_factory=lambda: RawVisualReviewRef(
            ticket_id="ss-y509",
            review_doc_path="evaluation/visual-reviews/wave3a-gleif-crosswalk.md",
            original_path="raw/gleif/gleif_permid_lei_LEI-PERMID-20261221.zip",
            original_sha256="b8cbb021b7d53d52628103e70c4db28be6d819f67528cc66540464f7d8e94d97",
            locator_or_page="lei-permid-20261221T070000.csv#L1-L5;01_firm_directory.parquet#row=1-5",
            viewed_image_path="artifacts/spicyentities-v73-visual-reviews/wave3a/gleif_crosswalk_review.md",
            sample_limits=(
                "Bounded raw visual review across all 8 GLEIF crosswalk ZIPs (BIC 38.9K, GEM 6.9K, ISIN 9.56M, "
                "MIC 1.0K, OC 1.74M, OSID 68.5K, PermID 3.22M, QCC 2.03M) and Zenodo 25470584 01_firm_directory.parquet "
                "(16,611 firms; 2,446 exact CIK<->LEI pairs)."
            ),
            disposition="valid",
        )
    )
    lineage_entry_ref: str = "evaluation/lineage.md#gleif-crosswalk"
    identifier_systems: tuple[str, ...] = (
        "lei",
        "sec",
        "bic",
        "gem_entity_id",
        "isin",
        "mic",
        "opencorporates_id",
        "permid",
        "qcc",
    )
    relationship_types: tuple[str, ...] = ()
    asserters: tuple[str, ...] = ()

    def extract(self, ctx: ConnectorContext) -> ConnectorOutput:
        if not ctx.input_pins:
            raise ValueError(
                "GleifCrosswalkConnector requires at least one GLEIF crosswalk pin or 'zenodo_25470584'"
            )
        for pin_key, pin in ctx.input_pins.items():
            _assert_safe_local_pin(pin_key, pin)
            if pin_key not in _ALLOWED_PIN_KEYS:
                raise ValueError(
                    f"GleifCrosswalkConnector received unexpected pin key {pin_key!r}; "
                    f"allowed={sorted(_ALLOWED_PIN_KEYS)}"
                )

        used_pins: list[ConnectorInputPin] = []
        pin_shas: dict[str, str] = {}
        for pin_key in sorted(ctx.input_pins):
            pin = ctx.input_pins[pin_key]
            sha, _ = verify_input_pin(pin)
            pin_shas[pin_key] = sha
            used_pins.append(pin)

        lei_to_anchor, sec_to_anchor, org_once_ids, base_id_owners = _probe_base_lei_sec(
            ctx.base_tables, as_of=ctx.as_of
        )
        now_utc = datetime(ctx.as_of.year, ctx.as_of.month, ctx.as_of.day, tzinfo=UTC)

        id_claim_rows: list[dict[str, Any]] = []
        jq_rows: list[dict[str, Any]] = []
        seen_id_claims: set[tuple[str, str, str, str]] = set()
        seen_merge_proposals: set[tuple[str, str]] = set()
        once_systems = set(guards.once_per_entity_systems())

        # 1. Process GLEIF 8/8 crosswalk files.
        for pin_key, (col_aliases, target_sys) in sorted(_GLEIF_CROSSWALK_SPEC.items()):
            pin = ctx.input_pins.get(pin_key)
            if pin is None:
                continue
            sha = pin_shas[pin_key]
            if target_sys not in guards.SYSTEM_DEFINITIONS:
                # Validate CSV readability cleanly while skipping unregistered schemes (e.g. OSID).
                for _rn, _rec in _iter_csv_from_pin(Path(pin.path)):
                    break
                continue

            is_once = target_sys in once_systems
            target_family_slug = target_sys.replace("_", "-")
            # Collect candidate pairs filtered to active base LEIs first (bounded memory).
            pairs_by_lei: dict[str, set[str]] = {}
            pairs_by_val_orgs: dict[str, set[str]] = {}
            first_row_for_pair: dict[tuple[str, str], int] = {}
            for row_num, rec in _iter_csv_from_pin(Path(pin.path)):
                lei = rec.get("LEI", "").upper()
                if not lei or not _LEI_RE.fullmatch(lei) or lei not in lei_to_anchor:
                    continue
                raw_val = ""
                for alias in col_aliases:
                    if alias in rec and rec[alias]:
                        raw_val = rec[alias]
                        break
                val = _normalize_target_value(target_sys, raw_val)
                if not val:
                    continue
                oid = lei_to_anchor[lei][0]
                pairs_by_lei.setdefault(lei, set()).add(val)
                pairs_by_val_orgs.setdefault(val, set()).add(oid)
                first_row_for_pair.setdefault((lei, val), row_num)

            for lei in sorted(pairs_by_lei):
                oid, anchor_sys, anchor_id = lei_to_anchor[lei]
                vals = sorted(pairs_by_lei[lei])
                if is_once and len(vals) > 1:
                    handle = mention_identifier(f"gleif-{target_family_slug}-multi", lei)
                    loc = f"gleif:{pin_key}@sha256:{sha}#{compact_json({'lei': lei, 'count': len(vals)})}"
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
                            "method_version": GLEIF_CROSSWALK_METHOD_VERSION,
                            "actor": GLEIF_CROSSWALK_ACTOR,
                            "created_at": now_utc,
                            "retracted_at": None,
                            "rationale_or_detail": f"LEI {lei} maps to {len(vals)} distinct once_per_entity {target_sys} values",
                            "audience": "internal_evidence_only",
                            "category": "identifier-conflict",
                            "reason": f"GLEIF crosswalk assigns multiple {target_sys} values to one LEI",
                            "locator": loc,
                            "disposition": "held",
                            "ruling": GLEIF_CROSSWALK_RULING_CONFLICT,
                            "source_sha256": sha,
                        }
                    )
                    continue

                for val in vals:
                    row_num = first_row_for_pair[(lei, val)]
                    loc = f"gleif:{pin_key}@sha256:{sha}#{compact_json({'lei': lei, target_sys: val, 'row': row_num})}"
                    # Stage 4A enforces 1-entity ownership across ALL secondary systems (not only once_per_entity!).
                    other_orgs = pairs_by_val_orgs.get(val, set())
                    existing_owners = base_id_owners.get((target_sys, val), set())
                    has_multi_holder = len(other_orgs) > 1 or bool(existing_owners - {oid})
                    if is_once:
                        existing_org_vals = org_once_ids.get(oid, {}).get(target_sys, set())
                        if has_multi_holder or (existing_org_vals and val not in existing_org_vals):
                            handle = mention_identifier(f"gleif-{target_family_slug}-clash", f"{lei}|{val}")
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
                                    "method_version": GLEIF_CROSSWALK_METHOD_VERSION,
                                    "actor": GLEIF_CROSSWALK_ACTOR,
                                    "created_at": now_utc,
                                    "retracted_at": None,
                                    "rationale_or_detail": (
                                        f"once_per_entity clash for ({target_sys}={val}, lei={lei}, org={oid})"
                                    ),
                                    "audience": "internal_evidence_only",
                                    "category": "identifier-conflict",
                                    "reason": f"GLEIF {target_sys} violates once_per_entity uniqueness",
                                    "locator": loc,
                                    "disposition": "held",
                                    "ruling": GLEIF_CROSSWALK_RULING_CONFLICT,
                                    "source_sha256": sha,
                                }
                            )
                            continue
                    elif has_multi_holder:
                        # Skip shared non-once secondary IDs (e.g. shared BIC/QCC/ISIN/MIC/OC/GEM) so Stage 4A never poisons open_held_keys!
                        continue
                    ckey = (anchor_sys, anchor_id, target_sys, val)
                    if ckey in seen_id_claims:
                        continue
                    seen_id_claims.add(ckey)
                    id_claim_rows.append(
                        {
                            "entity_kind": "organization",
                            "anchor_system": anchor_sys,
                            "anchor_identifier": anchor_id,
                            "source_system": target_sys,
                            "source_identifier": val,
                            "is_primary": False,
                            "valid_from": None,
                            "valid_through": None,
                            "audience": "publishable",
                            "evidence_grade": "E1",
                            "method_version": GLEIF_CROSSWALK_METHOD_VERSION,
                            "source_sha256": sha,
                            "evidence_locator": loc,
                        }
                    )

        # 2. Process Zenodo 25470584 exact CIK <-> LEI bridge.
        zen_pin = ctx.input_pins.get("zenodo_25470584")
        if zen_pin is not None:
            z_sha = pin_shas["zenodo_25470584"]
            z_rows = _read_zenodo_firm_directory(Path(zen_pin.path))
            cik_to_leis: dict[str, set[str]] = {}
            lei_to_ciks: dict[str, set[str]] = {}
            pair_meta: dict[tuple[str, str], dict[str, str]] = {}

            for rec in z_rows:
                cik_raw = re.sub(r"[^0-9]", "", rec.get("EDGAR_CIK_10", ""))
                if not cik_raw or int(cik_raw) == 0 or len(cik_raw) > 10:
                    continue
                cik = cik_raw.zfill(10)
                lei = rec.get("GLEIF_LEI", "").upper()
                if not _SEC_CIK_RE.fullmatch(cik) or not _LEI_RE.fullmatch(lei):
                    continue
                e_tier = rec.get("EDGAR_MATCH_TIER", "")
                g_tier = rec.get("GLEIF_MATCH_TIER", "")
                if self.exact_zenodo_only and (
                    e_tier not in _EXACT_EDGAR_TIERS or g_tier not in _EXACT_GLEIF_TIERS
                ):
                    continue
                cik_to_leis.setdefault(cik, set()).add(lei)
                lei_to_ciks.setdefault(lei, set()).add(cik)
                pair_meta.setdefault((cik, lei), rec)

            for (cik, lei), rec in sorted(pair_meta.items()):
                firm_id = rec.get("FIRM_ID", "")
                loc = (
                    f"zenodo:zenodo_25470584_firm_directory@sha256:{z_sha}"
                    f"#{compact_json({'firm_id': firm_id, 'cik': cik, 'lei': lei})}"
                )
                if len(cik_to_leis[cik]) > 1 or len(lei_to_ciks[lei]) > 1:
                    handle = mention_identifier("zenodo-cik-lei-multi", f"{cik}|{lei}")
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
                            "method_version": GLEIF_CROSSWALK_METHOD_VERSION,
                            "actor": GLEIF_CROSSWALK_ACTOR,
                            "created_at": now_utc,
                            "retracted_at": None,
                            "rationale_or_detail": f"Non-bijective Zenodo 25470584 pair cik={cik} lei={lei}",
                            "audience": "internal_evidence_only",
                            "category": "identifier-conflict",
                            "reason": "Zenodo 25470584 CIK<->LEI pair is not strictly 1:1",
                            "locator": loc,
                            "disposition": "held",
                            "ruling": GLEIF_CROSSWALK_RULING_CONFLICT,
                            "source_sha256": z_sha,
                        }
                    )
                    continue

                sec_hit = sec_to_anchor.get(cik)
                lei_hit = lei_to_anchor.get(lei)

                if sec_hit is not None and lei_hit is None:
                    oid, asys, aid = sec_hit
                    existing_leis = org_once_ids.get(oid, {}).get("lei", set())
                    existing_lei_owners = base_id_owners.get(("lei", lei), set())
                    if (existing_leis and lei not in existing_leis) or bool(existing_lei_owners - {oid}):
                        handle = mention_identifier("zenodo-cik-lei-clash", f"{cik}|{lei}")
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
                                "method_version": GLEIF_CROSSWALK_METHOD_VERSION,
                                "actor": GLEIF_CROSSWALK_ACTOR,
                                "created_at": now_utc,
                                "retracted_at": None,
                                "rationale_or_detail": (
                                    f"SEC {cik} ({oid}) already holds LEI {sorted(existing_leis)}, clashes with Zenodo {lei}"
                                ),
                                "audience": "internal_evidence_only",
                                "category": "identifier-conflict",
                                "reason": "Zenodo 25470584 LEI conflicts with existing base org LEI",
                                "locator": loc,
                                "disposition": "held",
                                "ruling": GLEIF_CROSSWALK_RULING_CONFLICT,
                                "source_sha256": z_sha,
                            }
                        )
                        continue
                    ckey = (asys, aid, "lei", lei)
                    if ckey not in seen_id_claims:
                        seen_id_claims.add(ckey)
                        id_claim_rows.append(
                            {
                                "entity_kind": "organization",
                                "anchor_system": asys,
                                "anchor_identifier": aid,
                                "source_system": "lei",
                                "source_identifier": lei,
                                "is_primary": False,
                                "valid_from": None,
                                "valid_through": None,
                                "audience": "publishable",
                                "evidence_grade": "E3",
                                "method_version": GLEIF_CROSSWALK_METHOD_VERSION,
                                "source_sha256": z_sha,
                                "evidence_locator": loc,
                            }
                        )
                elif lei_hit is not None and sec_hit is None:
                    oid, asys, aid = lei_hit
                    existing_secs = org_once_ids.get(oid, {}).get("sec", set())
                    existing_sec_owners = base_id_owners.get(("sec", cik), set())
                    if (existing_secs and cik not in existing_secs) or bool(existing_sec_owners - {oid}):
                        handle = mention_identifier("zenodo-lei-cik-clash", f"{lei}|{cik}")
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
                                "method_version": GLEIF_CROSSWALK_METHOD_VERSION,
                                "actor": GLEIF_CROSSWALK_ACTOR,
                                "created_at": now_utc,
                                "retracted_at": None,
                                "rationale_or_detail": (
                                    f"LEI {lei} ({oid}) already holds SEC {sorted(existing_secs)}, clashes with Zenodo {cik}"
                                ),
                                "audience": "internal_evidence_only",
                                "category": "identifier-conflict",
                                "reason": "Zenodo 25470584 SEC CIK conflicts with existing base org CIK",
                                "locator": loc,
                                "disposition": "held",
                                "ruling": GLEIF_CROSSWALK_RULING_CONFLICT,
                                "source_sha256": z_sha,
                            }
                        )
                        continue
                    ckey = (asys, aid, "sec", cik)
                    if ckey not in seen_id_claims:
                        seen_id_claims.add(ckey)
                        id_claim_rows.append(
                            {
                                "entity_kind": "organization",
                                "anchor_system": asys,
                                "anchor_identifier": aid,
                                "source_system": "sec",
                                "source_identifier": cik,
                                "is_primary": False,
                                "valid_from": None,
                                "valid_through": None,
                                "audience": "publishable",
                                "evidence_grade": "E3",
                                "method_version": GLEIF_CROSSWALK_METHOD_VERSION,
                                "source_sha256": z_sha,
                                "evidence_locator": loc,
                            }
                        )
                elif sec_hit is not None and lei_hit is not None and sec_hit[0] != lei_hit[0]:
                    sec_oid = sec_hit[0]
                    lei_oid = lei_hit[0]
                    sec_has_other_lei = bool(org_once_ids.get(sec_oid, {}).get("lei", set()) - {lei})
                    lei_has_other_sec = bool(org_once_ids.get(lei_oid, {}).get("sec", set()) - {cik})
                    if sec_has_other_lei or lei_has_other_sec:
                        handle = mention_identifier("zenodo-merge-clash", f"{cik}|{lei}")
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
                                "method_version": GLEIF_CROSSWALK_METHOD_VERSION,
                                "actor": GLEIF_CROSSWALK_ACTOR,
                                "created_at": now_utc,
                                "retracted_at": None,
                                "rationale_or_detail": (
                                    f"Zenodo 25470584 merge ({cik} <-> {lei}) conflicts with existing once_per_entity values"
                                ),
                                "audience": "internal_evidence_only",
                                "category": "identifier-conflict",
                                "reason": "Zenodo 25470584 CIK<->LEI merge would violate once_per_entity",
                                "locator": loc,
                                "disposition": "held",
                                "ruling": GLEIF_CROSSWALK_RULING_CONFLICT,
                                "source_sha256": z_sha,
                            }
                        )
                        continue
                    # Route verified cross-entity CIK <-> LEI merge candidates to non-poisoning org_mention
                    # review_queue proposals so Stage 4C emits 0 quarantines and 0 open_held_keys poisoning!
                    mkey = (lei, cik)
                    if mkey not in seen_merge_proposals:
                        seen_merge_proposals.add(mkey)
                        handle = mention_identifier("zenodo-cik-lei-merge", f"{lei}|{cik}")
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
                                "method_version": GLEIF_CROSSWALK_METHOD_VERSION,
                                "actor": GLEIF_CROSSWALK_ACTOR,
                                "created_at": now_utc,
                                "retracted_at": None,
                                "rationale_or_detail": (
                                    f"Zenodo 25470584 exact 1:1 CIK<->LEI merge candidate: "
                                    f"lei={lei}; cik={cik}; lei_org_id={lei_oid}; sec_org_id={sec_oid}; "
                                    f"firm_id={firm_id}; edgar_tier={rec.get('EDGAR_MATCH_TIER')}; "
                                    f"gleif_tier={rec.get('GLEIF_MATCH_TIER')}"
                                ),
                                "audience": "internal_evidence_only",
                                "category": "zenodo-cik-lei-merge-proposal",
                                "reason": "Zenodo 25470584 exact 1:1 CIK<->LEI cross-entity merge candidate held for adjudication",
                                "locator": loc,
                                "disposition": "held",
                                "ruling": GLEIF_CROSSWALK_RULING_CONFLICT,
                                "source_sha256": z_sha,
                            }
                        )

        entity_obs = ENTITY_OBS_SCHEMA.empty_table()
        id_claim = table_from_rows(id_claim_rows, ID_CLAIM_SCHEMA)
        rel_claim = REL_CLAIM_SCHEMA.empty_table()
        label_claim = LABEL_CLAIM_SCHEMA.empty_table()
        judgement_or_queue = table_from_rows(jq_rows, JUDGEMENT_OR_QUEUE_SCHEMA)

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
    "GLEIF_CROSSWALK_ACTOR",
    "GLEIF_CROSSWALK_METHOD_VERSION",
    "GleifCrosswalkConnector",
]
