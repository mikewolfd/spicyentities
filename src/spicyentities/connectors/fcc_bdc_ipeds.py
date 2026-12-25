"""Declarative Wave 3A connector for FCC BDC Provider IDs & NCES IPEDS HD2022-HD2024.

Combines two clean Tier-0 public institutional directories:
1. **FCC Broadband Data Collection (BDC) Provider ID Table**
   (``fcc_official_box_bdc_provider_id_table.xlsx`` or ``.csv``):
   - Enforces leading-zero-preserving 10-digit TEXT ``fcc_frn`` (refusing
     ``0000000000`` and malformed FRNs to ``review_queue`` under ``usac-frn-invalid-held``).
   - Emits **`telecom_holding_subsidiary_of`** strictly in canonical **`child -> parent`**
     orientation (``subject=provider fcc_frn -> object=holding company`` per
     ``schema_contract.v1.json``!), skipping self-holding rows and quarantining any
     directed Tarjan SCC cycle (``SCC >= 2``).
2. **NCES IPEDS Institutional Characteristics Directory (HD2022-HD2024)**
   (``HD2024.zip`` / ``HD*.csv``):
   - Anchors higher-education institutions on ``ipeds_unitid`` (``once_per_entity``),
     attaching non-primary ``ein`` (NEVER a merge key) and ``opeid`` (``multiple``).
   - Emits **`university_president_of`** linking institutional chief administrators
     (``CHFNM`` / ``CHFTITLE``) to ``ipeds_unitid`` — emitting clean ``person_mention``
     endpoints (keyed per ``(norm_name, unitid)`` to prevent namesake collisions)
     feeding the Witness ER person pool, or corroborated publishable civic people
     when uniquely matched on ``(exact_name, institution_state)`` without bare-name merges!
"""

from __future__ import annotations

import csv
import gzip
import io
import re
import xml.etree.ElementTree as ET
import zipfile
from collections.abc import Iterator, Mapping
from dataclasses import dataclass, field
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any

import openpyxl
from openpyxl.utils.exceptions import InvalidFileException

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
    is_safe_corporate_match_name,
)
from spicyentities.connectors._io import (
    clean_text,
    compact_json,
    open_bounded_duckdb,
    register_parquet_view,
    table_from_rows,
)
from spicyentities.connectors._wave3a_zip import (
    DEFAULT_MAX_MEMORY_MEMBER_BYTES,
    DEFAULT_MAX_STREAM_MEMBER_BYTES,
    DEFAULT_MAX_TOTAL_BYTES,
    DEFAULT_MAX_XLSX_TOTAL_BYTES,
    open_bounded_zip_member,
    open_safe_zip,
    validate_safe_xlsx_zip,
)
from spicyentities.names import normalize_name
from spicyentities.relationships import mention_identifier

FCC_BDC_IPEDS_METHOD_VERSION = "fcc-bdc-ipeds-connector@1.0"
FCC_BDC_IPEDS_ACTOR = "connector:fcc-bdc-ipeds"
FCC_BDC_ASSERTER = "fcc:bdc-provider-ids"
IPEDS_HD_ASSERTER = "nces:ipeds-hd"
FCC_RULING_INVALID_FRN = "usac-frn-invalid-held"
FCC_RULING_CONFLICT = "usac-frn-corroboration-review"

_FRN_RE = re.compile(r"^[0-9]{10}$")
_IPEDS_UNITID_RE = re.compile(r"^[1-9][0-9]{5}$")
_EIN_RE = re.compile(r"^[0-9]{9}$")
_OPEID_RE = re.compile(r"^[0-9]{8}$")
_STATE_US_RE = re.compile(r"^[A-Z]{2}$")
_REMOTE_SCHEME_RE = re.compile(r"(?i)^\s*(?:[a-z][a-z0-9+.-]+:/{1,2}|(?:md|motherduck):)")
_YEAR_IN_NAME_RE = re.compile(r"(20[12][0-9])")

_HONORIFIC_RE = re.compile(
    r"(?i)^(?:(?:dr|prof|rev|fr|sr|br|mr|mrs|ms|miss|hon|pres|chancellor|gen|col|capt|radm|adm)\.?\s+)+"
)
_SUFFIX_RE = re.compile(
    r"(?i)(?:,?\s+(?:ph\.?d\.?|ed\.?d\.?|m\.?d\.?|j\.?d\.?|d\.?d\.?s\.?|m\.?b\.?a\.?|m\.?s\.?|m\.?a\.?|jr\.?|sr\.?|ii|iii|iv|esq\.?))+$"
)
_VACANT_ADMIN_TOKENS: frozenset[str] = frozenset(
    {
        "vacant",
        "interim",
        "tbd",
        "na",
        "n a",
        "none",
        "not reported",
        "not applicable",
        "position open",
        "open",
        "unknown",
        "to be determined",
        "to be announced",
        "acting",
    }
)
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
_IPEDS_SENTINELS: frozenset[str] = frozenset({"", "-1", "-2", "-3", ".", "NA", "N/A"})

_ALLOWED_EXACT_PINS: frozenset[str] = frozenset({"fcc_bdc_providers", "ipeds_hd"})
_ALLOWED_PIN_PREFIXES: tuple[str, ...] = ("ipeds_hd:",)


def _assert_safe_local_pin(pin_key: str, pin: ConnectorInputPin) -> Path:
    raw = str(pin.path)
    if _REMOTE_SCHEME_RE.match(raw):
        raise ValueError(f"FccBdcIpedsConnector refuses remote URI path on {pin_key!r}: {raw!r}")
    if pin_key not in _ALLOWED_EXACT_PINS and not any(pin_key.startswith(p) for p in _ALLOWED_PIN_PREFIXES):
        raise ValueError(
            f"FccBdcIpedsConnector received unexpected pin key {pin_key!r}; "
            f"allowed={sorted(_ALLOWED_EXACT_PINS)} or prefixes={_ALLOWED_PIN_PREFIXES}"
        )
    if pin.source_url and "fcc.gov/cores" in pin.source_url.lower():
        raise ValueError("FccBdcIpedsConnector refuses blocked fcc.gov/cores endpoint")
    path = Path(raw)
    if path.is_symlink():
        raise ValueError(f"FccBdcIpedsConnector refuses symlink input on {pin_key!r}: {path}")
    if not path.is_file():
        raise FileNotFoundError(f"FccBdcIpedsConnector missing pinned input file {pin_key!r}: {path}")
    return path


def _iter_fcc_bdc_rows(path: Path) -> Iterator[tuple[int, dict[str, Any]]]:
    low = path.name.lower()
    if low.endswith(".xlsx"):
        validate_safe_xlsx_zip(
            path,
            max_member_bytes=DEFAULT_MAX_MEMORY_MEMBER_BYTES,
            max_total_bytes=DEFAULT_MAX_XLSX_TOTAL_BYTES,
        )
        try:
            wb = openpyxl.load_workbook(path, read_only=True, data_only=True)
        except (zipfile.BadZipFile, ET.ParseError, InvalidFileException, KeyError) as exc:
            raise ValueError(f"Corrupt or invalid FCC BDC XLSX workbook {path.name!r}: {exc}") from exc
        try:
            if not wb.sheetnames:
                raise ValueError(f"FCC BDC XLSX workbook contains no worksheets: {path.name!r}")
            ws = wb[wb.sheetnames[0]]
            headers: list[str] = []
            for idx, row in enumerate(ws.iter_rows(values_only=True), start=1):
                if idx == 1:
                    headers = [clean_text(c).upper() for c in row]
                    continue
                if not any(v is not None and str(v).strip() for v in row):
                    continue
                yield idx, {headers[i]: (row[i] if i < len(row) else None) for i in range(len(headers))}
        except (zipfile.BadZipFile, ET.ParseError, KeyError) as exc:
            raise ValueError(f"Corrupt worksheet XML in FCC BDC XLSX {path.name!r}: {exc}") from exc
        finally:
            wb.close()
    else:
        opener = gzip.open if low.endswith(".gz") else open
        with opener(path, "rt", encoding="utf-8-sig", errors="replace", newline="") as fh:
            reader = csv.DictReader(fh)
            if not reader.fieldnames:
                return
            reader.fieldnames = [clean_text(f).upper() for f in reader.fieldnames]
            for idx, row in enumerate(reader, start=2):
                if row:
                    yield idx, {k: v for k, v in row.items() if k is not None}


def _iter_ipeds_rows(path: Path) -> Iterator[tuple[int, dict[str, str]]]:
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
                raise ValueError(f"IPEDS HD ZIP contains no CSV member: {path.name}")
            with open_bounded_zip_member(
                zf, members[0], max_bytes=DEFAULT_MAX_STREAM_MEMBER_BYTES
            ) as fh:
                yield from _yield_ipeds_reader(
                    io.TextIOWrapper(fh, encoding="utf-8-sig", errors="replace", newline="")
                )
    else:
        with path.open("r", encoding="utf-8-sig", errors="replace", newline="") as fh:
            yield from _yield_ipeds_reader(fh)


def _yield_ipeds_reader(fh: io.TextIOBase) -> Iterator[tuple[int, dict[str, str]]]:
    reader = csv.DictReader(fh)
    if not reader.fieldnames:
        return
    reader.fieldnames = [f.lstrip("\ufeff").strip().upper() for f in reader.fieldnames]
    for row_num, row in enumerate(reader, start=2):
        if row:
            yield row_num, {k: (v or "").strip() for k, v in row.items() if k is not None}


def _validate_frn_text(raw: Any) -> tuple[str | None, str]:
    """Validate 10-digit leading-zero-preserving TEXT FRN (rejects ints, non-numeric, and 0000000000)."""
    if raw is None:
        return None, "absent"
    if not isinstance(raw, str):
        return None, "non_string_rejected"
    s = raw.strip()
    if not s:
        return None, "absent"
    if not re.fullmatch(r"[0-9]{1,10}", s):
        return None, "invalid_format"
    if int(s) == 0:
        return None, "all_zero_rejected"
    padded = s.zfill(10)
    return (padded, "valid") if _FRN_RE.fullmatch(padded) else (None, "invalid_format")


def _normalize_ein(raw: str | None) -> str | None:
    s = (raw or "").strip()
    if s in _IPEDS_SENTINELS:
        return None
    digits = re.sub(r"[^0-9]", "", s)
    if not digits or len(digits) > 9 or int(digits) == 0:
        return None
    padded = digits.zfill(9)
    if padded in _PLACEHOLDER_EINS or len(set(padded)) == 1:
        return None
    return padded if _EIN_RE.fullmatch(padded) else None


def _normalize_opeid(raw: str | None) -> str | None:
    s = (raw or "").strip()
    if s in _IPEDS_SENTINELS:
        return None
    digits = re.sub(r"[^0-9]", "", s)
    if not digits or len(digits) > 8 or int(digits) == 0:
        return None
    padded = digits.zfill(8)
    return padded if _OPEID_RE.fullmatch(padded) else None


def _clean_chief_admin_name(raw: str | None) -> tuple[str, str] | None:
    """Return ``(display_name, norm_name)`` for an IPEDS chief administrator or ``None`` if vacant/placeholder."""
    text = clean_text(raw)
    if not text or text in _IPEDS_SENTINELS:
        return None
    norm_raw = normalize_name(text)
    if not norm_raw or norm_raw in _VACANT_ADMIN_TOKENS:
        return None
    if any(tok in norm_raw.split() for tok in ("vacant", "tbd")):
        return None
    stripped = _HONORIFIC_RE.sub("", text).strip()
    stripped = _SUFFIX_RE.sub("", stripped).strip(" ,")
    norm = normalize_name(stripped)
    if not norm or len(norm.split()) < 2 or norm in _VACANT_ADMIN_TOKENS:
        return None
    return text, norm


def _tarjan_scc_cycle_components(edges: list[tuple[str, str]]) -> dict[str, int]:
    """Return ``node -> scc_id`` for every node in a directed strongly connected component of size >= 2."""
    adj: dict[str, list[str]] = {}
    nodes: set[str] = set()
    for u, v in edges:
        if u == v:
            continue
        adj.setdefault(u, []).append(v)
        nodes.add(u)
        nodes.add(v)
    idx_counter = 0
    indices: dict[str, int] = {}
    lowlink: dict[str, int] = {}
    on_stack: set[str] = set()
    stack: list[str] = []
    scc_map: dict[str, int] = {}
    next_scc_id = 0
    for start in sorted(nodes):
        if start in indices:
            continue
        call_stack: list[tuple[str, int]] = [(start, 0)]
        indices[start] = lowlink[start] = idx_counter
        idx_counter += 1
        stack.append(start)
        on_stack.add(start)
        while call_stack:
            v, ni = call_stack[-1]
            neis = adj.get(v, ())
            if ni < len(neis):
                call_stack[-1] = (v, ni + 1)
                w = neis[ni]
                if w not in indices:
                    indices[w] = lowlink[w] = idx_counter
                    idx_counter += 1
                    stack.append(w)
                    on_stack.add(w)
                    call_stack.append((w, 0))
                elif w in on_stack:
                    lowlink[v] = min(lowlink[v], indices[w])
            else:
                call_stack.pop()
                if call_stack:
                    p = call_stack[-1][0]
                    lowlink[p] = min(lowlink[p], lowlink[v])
                if lowlink[v] == indices[v]:
                    comp: list[str] = []
                    while True:
                        w = stack.pop()
                        on_stack.remove(w)
                        comp.append(w)
                        if w == v:
                            break
                    if len(comp) >= 2:
                        for node in comp:
                            scc_map[node] = next_scc_id
                        next_scc_id += 1
    return scc_map


def _probe_base_telecom_and_ipeds(
    base_tables: Mapping[str, Path],
    *,
    as_of: date,
) -> tuple[
    dict[str, tuple[str, str, str]],
    dict[str, list[tuple[str, str, str]]],
    dict[str, tuple[str, str, str]],
    dict[tuple[str, str], set[str]],
]:
    """Probe active publishable base ``fcc_frn``/``sec``/``sam``/``lei``/``ipeds_unitid`` orgs plus ``ein``/``opeid`` owners."""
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
            SELECT r.source_system, r.source_identifier, r.org_id, p.anchor_sys, p.anchor_id, o.canonical_name
            FROM resolved_ids AS r
            JOIN prim AS p ON p.org_id = r.org_id
            JOIN b_orgs AS o ON o.org_id = r.org_id
            WHERE r.source_system IN ('fcc_frn', 'sec', 'sam', 'lei', 'ipeds_unitid')
            """
        ).fetchall()

        sec_owner_rows = con.execute(
            f"""
            SELECT DISTINCT i.source_system, i.source_identifier, {resolved_org} AS org_id
            FROM b_ids AS i
            {redir_join}
            JOIN b_orgs AS o ON o.org_id = {resolved_org}
            WHERE i.entity_kind = 'organization'
              AND o.status IN ('active', 'inactive')
              AND i.source_system IN ('ein', 'opeid')
              {vf_sql}
              {vt_sql}
            """
        ).fetchall()

        frn_to_anchor: dict[str, tuple[str, str, str]] = {}
        holding_by_ckey: dict[str, list[tuple[str, str, str]]] = {}
        ipeds_to_anchor: dict[str, tuple[str, str, str]] = {}
        base_sec_owners: dict[tuple[str, str], set[str]] = {}
        for ssys, sid, oid in sec_owner_rows:
            base_sec_owners.setdefault((str(ssys), str(sid)), set()).add(str(oid))

        seen_hc: set[tuple[str, str]] = set()
        for ssys, sid, oid, asys, aid, cname in rows:
            ss, si, oid_s = str(ssys), str(sid), str(oid)
            triple = (oid_s, str(asys), str(aid))
            if ss == "fcc_frn":
                frn_to_anchor[si] = triple
            elif ss == "ipeds_unitid":
                ipeds_to_anchor[si] = triple
            if ss in {"sec", "sam", "lei", "fcc_frn"} and str(asys) in {"sec", "sam", "lei", "fcc_frn"}:
                ck = corp_match_key(str(cname or ""))
                if ck and (ck, oid_s) not in seen_hc:
                    seen_hc.add((ck, oid_s))
                    holding_by_ckey.setdefault(ck, []).append(triple)
        return frn_to_anchor, holding_by_ckey, ipeds_to_anchor, base_sec_owners
    finally:
        con.close()


def _collect_pins(
    input_pins: Mapping[str, ConnectorInputPin], exact_key: str, prefix: str
) -> list[tuple[str, ConnectorInputPin]]:
    out: list[tuple[str, ConnectorInputPin]] = []
    if exact_key in input_pins:
        out.append((exact_key, input_pins[exact_key]))
    for k in sorted(input_pins):
        if k.startswith(prefix):
            out.append((k, input_pins[k]))
    return out


@dataclass(frozen=True, slots=True)
class FccBdcIpedsConnector:
    """Declarative Wave 3A connector for FCC BDC telecom holding companies and IPEDS university presidents."""

    name: str = "fcc_bdc_ipeds"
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
                "Reads official FCC BDC Provider ID Table (leading-zero 10-digit TEXT fcc_frn; strictly "
                "child -> parent telecom_holding_subsidiary_of with Tarjan SCC quarantine) and NCES IPEDS "
                "HD2022-HD2024 institutional directories (university_president_of feeding Witness ER person pool "
                "via internal_evidence_only person_mention handles without bare-name merges)."
            ),
        )
    )
    raw_visual_review_ref: RawVisualReviewRef = field(
        default_factory=lambda: RawVisualReviewRef(
            ticket_id="ss-y509",
            review_doc_path="evaluation/visual-reviews/wave3a-fcc-bdc-ipeds.md",
            original_path="raw/fcc/fcc_official_box_bdc_provider_id_table.xlsx",
            original_sha256="544f74a07354e1103aafbdd49bb5d50717e10d9d4e22ebf7f6e2fed4315e3352",
            locator_or_page="provideridtable_2024_06_28_1204#row=1-5;HD2024.csv#L1-L5",
            viewed_image_path="artifacts/spicyentities-v73-visual-reviews/wave3a/fcc_bdc_ipeds_review.md",
            sample_limits=(
                "Bounded raw visual review of official FCC BDC Provider ID Table (4,456 providers, 100% 10-digit "
                "string FRNs, 2,470 distinct holding-company edges) and NCES IPEDS HD2024 (6,072 institutions, "
                "6,001 populated CHFNM chief administrators, trailing-space padded EIN/OPEID, '-2' sentinels)."
            ),
            disposition="valid",
        )
    )
    lineage_entry_ref: str = "evaluation/lineage.md#fcc-bdc-ipeds"
    identifier_systems: tuple[str, ...] = (
        "fcc_frn",
        "ipeds_unitid",
        "ein",
        "opeid",
        "sam",
        "sec",
        "lei",
        "ror",
    )
    relationship_types: tuple[str, ...] = (
        "telecom_holding_subsidiary_of",
        "university_president_of",
    )
    asserters: tuple[str, ...] = (FCC_BDC_ASSERTER, IPEDS_HD_ASSERTER)

    def extract(self, ctx: ConnectorContext) -> ConnectorOutput:
        if not ctx.input_pins:
            raise ValueError(
                "FccBdcIpedsConnector requires at least one of 'fcc_bdc_providers' or 'ipeds_hd'"
            )

        used_pins: list[ConnectorInputPin] = []
        pin_shas: dict[str, str] = {}
        for pin_key in sorted(ctx.input_pins):
            pin = ctx.input_pins[pin_key]
            _assert_safe_local_pin(pin_key, pin)
            sha, _ = verify_input_pin(pin)
            pin_shas[pin_key] = sha
            used_pins.append(pin)

        frn_to_anchor, holding_by_ckey, ipeds_to_anchor, base_sec_owners = (
            _probe_base_telecom_and_ipeds(ctx.base_tables, as_of=ctx.as_of)
        )
        now_utc = datetime(ctx.as_of.year, ctx.as_of.month, ctx.as_of.day, tzinfo=UTC)

        entity_obs_by_key: dict[str, dict[str, Any]] = {}
        id_claim_rows: list[dict[str, Any]] = []
        rel_claim_rows: list[dict[str, Any]] = []
        label_claim_rows: list[dict[str, Any]] = []
        jq_rows: list[dict[str, Any]] = []
        seen_id_claims: set[tuple[str, str, str, str]] = set()
        seen_labels: set[tuple[str, str, str, str]] = set()

        # ------------------------------------------------------------------
        # 1. FCC BDC Provider ID Table (fcc_frn + child -> parent telecom_holding_subsidiary_of)
        # ------------------------------------------------------------------
        fcc_pin = ctx.input_pins.get("fcc_bdc_providers")
        if fcc_pin is not None:
            f_sha = pin_shas["fcc_bdc_providers"]
            bdc_providers: dict[str, dict[str, Any]] = {}
            bdc_name_to_frns: dict[str, set[str]] = {}
            raw_bdc_rows: list[dict[str, Any]] = []

            for row_num, rec in _iter_fcc_bdc_rows(Path(fcc_pin.path)):
                raw_frn = rec.get("FRN")
                frn, frn_status = _validate_frn_text(raw_frn)
                prov_name = clean_text(rec.get("PROVIDER NAME"))
                hc_name = clean_text(rec.get("HOLDING COMPANY"))
                op_type = clean_text(rec.get("OPERATION TYPE"))
                prov_id = clean_text(rec.get("PROVIDER ID"))
                loc = f"fcc:fcc_bdc_providers@sha256:{f_sha}#{compact_json({'row': row_num, 'provider_id': prov_id})}"

                if frn is None:
                    if frn_status != "absent":
                        handle = mention_identifier("fcc-bdc-bad-frn", f"{row_num}|{raw_frn}")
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
                                "method_version": FCC_BDC_IPEDS_METHOD_VERSION,
                                "actor": FCC_BDC_IPEDS_ACTOR,
                                "created_at": now_utc,
                                "retracted_at": None,
                                "rationale_or_detail": f"Invalid FCC BDC FRN ({frn_status}): {raw_frn!r}",
                                "audience": "internal_evidence_only",
                                "category": "usac-frn-invalid",
                                "reason": "FCC BDC FRN failed 10-digit leading-zero TEXT validation",
                                "locator": loc,
                                "disposition": "held",
                                "ruling": FCC_RULING_INVALID_FRN,
                                "source_sha256": f_sha,
                            }
                        )
                    continue
                if not prov_name:
                    continue

                if frn not in bdc_providers:
                    bdc_providers[frn] = {
                        "frn": frn,
                        "name": prov_name,
                        "op_type": op_type,
                        "provider_id": prov_id,
                        "loc": loc,
                    }
                    p_ckey = corp_match_key(prov_name)
                    if p_ckey:
                        bdc_name_to_frns.setdefault(p_ckey, set()).add(frn)

                raw_bdc_rows.append(
                    {
                        "frn": frn,
                        "prov_name": prov_name,
                        "hc_name": hc_name,
                        "op_type": op_type,
                        "provider_id": prov_id,
                        "loc": loc,
                    }
                )

            # Mint Tier-2 fcc_frn entities for providers not already in base.
            for frn in sorted(bdc_providers):
                prov = bdc_providers[frn]
                if frn not in frn_to_anchor:
                    obs_key = f"fcc-frn:{frn}"
                    entity_obs_by_key[obs_key] = {
                        "obs_key": obs_key,
                        "entity_kind": "organization",
                        "anchor_system": "fcc_frn",
                        "anchor_identifier": frn,
                        "canonical_name": prov["name"],
                        "normalized_name": normalize_name(prov["name"]) or prov["name"].lower(),
                        "role_or_kind": "telecom_service_provider",
                        "parent_anchor_system": None,
                        "parent_anchor_identifier": None,
                        "state": None,
                        "country": "US",
                        "birth_year": None,
                        "status": "active",
                        "audience": "publishable",
                        "mint_tier": "tier2_ref",
                        "source_sha256": f_sha,
                        "evidence_locator": prov["loc"],
                    }
                    ckey = ("fcc_frn", frn, "fcc_frn", frn)
                    if ckey not in seen_id_claims:
                        seen_id_claims.add(ckey)
                        id_claim_rows.append(
                            {
                                "entity_kind": "organization",
                                "anchor_system": "fcc_frn",
                                "anchor_identifier": frn,
                                "source_system": "fcc_frn",
                                "source_identifier": frn,
                                "is_primary": True,
                                "valid_from": None,
                                "valid_through": None,
                                "audience": "publishable",
                                "evidence_grade": "E1",
                                "method_version": FCC_BDC_IPEDS_METHOD_VERSION,
                                "source_sha256": f_sha,
                                "evidence_locator": prov["loc"],
                            }
                        )

            # Resolve child -> parent telecom_holding_subsidiary_of edges + SCC cycle check.
            cand_bdc_edges: dict[tuple[str, str, str], dict[str, Any]] = {}
            frn_to_frn_pairs: list[tuple[str, str]] = []
            for r in raw_bdc_rows:
                child_frn = r["frn"]
                hc_name = r["hc_name"]
                if not hc_name:
                    continue
                p_ckey = corp_match_key(r["prov_name"])
                hc_ckey = corp_match_key(hc_name)
                if not hc_ckey or hc_ckey == p_ckey:
                    continue

                # 1) Unique holding company in BDC table itself (different FRN).
                target: tuple[str, str] | None = None
                target_mention: str | None = None
                edge_aud = "publishable"
                is_projected_self_loop = False

                same_bdc_frns = bdc_name_to_frns.get(hc_ckey, set()) - {child_frn}
                if len(same_bdc_frns) == 1 and is_safe_corporate_match_name(hc_name):
                    cand_frn = next(iter(same_bdc_frns))
                    if (
                        child_frn in frn_to_anchor
                        and cand_frn in frn_to_anchor
                        and frn_to_anchor[child_frn][0] == frn_to_anchor[cand_frn][0]
                    ):
                        is_projected_self_loop = True
                    else:
                        target = ("fcc_frn", cand_frn)
                elif is_safe_corporate_match_name(hc_name):
                    # 2) Unique active publishable base org (sec > sam > lei > fcc_frn).
                    base_hits = holding_by_ckey.get(hc_ckey, [])
                    for pref_sys in ("sec", "sam", "lei", "fcc_frn"):
                        tier = [h for h in base_hits if h[1] == pref_sys]
                        if len({h[0] for h in tier}) == 1:
                            cand_oid, cand_sys, cand_id = tier[0]
                            if (cand_sys, cand_id) == ("fcc_frn", child_frn) or (
                                child_frn in frn_to_anchor
                                and frn_to_anchor[child_frn][0] == cand_oid
                            ):
                                is_projected_self_loop = True
                            else:
                                target = (cand_sys, cand_id)
                            break
                        if len({h[0] for h in tier}) > 1:
                            break  # ambiguous -> fallback to org_mention

                if is_projected_self_loop:
                    continue

                if target is None:
                    hc_norm = normalize_name(hc_name)
                    if not hc_norm:
                        continue
                    target = ("org_mention", mention_identifier("fcc-bdc-holding", hc_norm))
                    target_mention = hc_name
                    edge_aud = "internal_evidence_only"

                ekey = (child_frn, target[0], target[1])
                if target[0] == "fcc_frn":
                    frn_to_frn_pairs.append((child_frn, target[1]))
                if ekey not in cand_bdc_edges:
                    detail = f"op_type={r['op_type']}" + (
                        f";provider_id={r['provider_id']}" if r["provider_id"] else ""
                    )
                    cand_bdc_edges[ekey] = {
                        "child_frn": child_frn,
                        "obj_sys": target[0],
                        "obj_id": target[1],
                        "obj_mention": target_mention,
                        "count": 1,
                        "detail": detail,
                        "audience": edge_aud,
                        "locator": r["loc"],
                    }
                else:
                    cand_bdc_edges[ekey]["count"] += 1

            cycle_scc = _tarjan_scc_cycle_components(frn_to_frn_pairs)
            for ekey in sorted(cand_bdc_edges):
                e = cand_bdc_edges[ekey]
                child_scc = cycle_scc.get(e["child_frn"])
                if e["obj_sys"] == "fcc_frn" and child_scc is not None and child_scc == cycle_scc.get(e["obj_id"]):
                    handle = mention_identifier("fcc-bdc-cycle", f"{e['child_frn']}|{e['obj_id']}")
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
                            "method_version": FCC_BDC_IPEDS_METHOD_VERSION,
                            "actor": FCC_BDC_IPEDS_ACTOR,
                            "created_at": now_utc,
                            "retracted_at": None,
                            "rationale_or_detail": f"FCC BDC SCC cycle quarantined: {e['child_frn']} -> {e['obj_id']}",
                            "audience": "internal_evidence_only",
                            "category": "usac-frn-corroboration",
                            "reason": "FCC BDC telecom_holding_subsidiary_of participates in a directed SCC cycle",
                            "locator": e["locator"],
                            "disposition": "held",
                            "ruling": FCC_RULING_CONFLICT,
                            "source_sha256": f_sha,
                        }
                    )
                    continue
                uses_mention = e["obj_sys"] == "org_mention"
                rel_claim_rows.append(
                    {
                        "relationship_type": "telecom_holding_subsidiary_of",
                        "subject_kind": "organization",
                        "subject_system": "fcc_frn",
                        "subject_identifier": e["child_frn"],
                        "subject_mention_text": None,
                        "object_kind": "organization",
                        "object_system": e["obj_sys"],
                        "object_identifier": e["obj_id"],
                        "object_mention_text": e["obj_mention"],
                        "valid_from": ctx.as_of,
                        "valid_through": None,
                        "validity_basis": "snapshot",
                        "first_observed_on": ctx.as_of,
                        "last_observed_on": ctx.as_of,
                        "observation_count": e["count"],
                        "role_detail": e["detail"],
                        "asserted_by": FCC_BDC_ASSERTER,
                        "method_version": FCC_BDC_IPEDS_METHOD_VERSION,
                        "evidence_locator": e["locator"],
                        "assertion_basis": "publisher_stated_name_endpoint" if uses_mention else "publisher_stated",
                        "audience": e["audience"],
                        "source_sha256": f_sha,
                    }
                )

        # ------------------------------------------------------------------
        # 2. NCES IPEDS HD2022-HD2024 (ipeds_unitid + university_president_of feeding Witness ER pool)
        # ------------------------------------------------------------------
        ipeds_schools: dict[str, dict[str, Any]] = {}
        ipeds_pres_agg: dict[tuple[str, str], dict[str, Any]] = {}

        for pin_key, ipeds_pin in _collect_pins(ctx.input_pins, "ipeds_hd", "ipeds_hd:"):
            i_sha = pin_shas[pin_key]
            m_yr = _YEAR_IN_NAME_RE.search(Path(ipeds_pin.path).name)
            hd_year = int(m_yr.group(1)) if m_yr else ctx.as_of.year

            for row_num, rec in _iter_ipeds_rows(Path(ipeds_pin.path)):
                unitid = clean_text(rec.get("UNITID"))
                instnm = clean_text(rec.get("INSTNM"))
                if not _IPEDS_UNITID_RE.fullmatch(unitid) or not instnm:
                    continue
                st_raw = clean_text(rec.get("STABBR")).upper()
                state = st_raw if _STATE_US_RE.fullmatch(st_raw) else None
                ein = _normalize_ein(rec.get("EIN"))
                opeid = _normalize_opeid(rec.get("OPEID"))
                ialias_raw = clean_text(rec.get("IALIAS"))
                ialias = ialias_raw if ialias_raw not in _IPEDS_SENTINELS and ialias_raw.upper() != instnm.upper() else None
                loc = f"ipeds:ipeds_directory@sha256:{i_sha}#{compact_json({'unitid': unitid, 'year': hd_year, 'row': row_num})}"

                prev = ipeds_schools.get(unitid)
                if prev is None or hd_year >= prev["year"]:
                    ipeds_schools[unitid] = {
                        "unitid": unitid,
                        "name": instnm,
                        "state": state,
                        "ein": ein,
                        "opeid": opeid,
                        "ialias": ialias,
                        "year": hd_year,
                        "sha": i_sha,
                        "loc": loc,
                    }

                # Extract chief administrator (CHFNM / CHFTITLE) -> university_president_of!
                cleaned_admin = _clean_chief_admin_name(rec.get("CHFNM"))
                if cleaned_admin is not None:
                    chf_display, chf_norm = cleaned_admin
                    chf_title = clean_text(rec.get("CHFTITLE"))
                    if chf_title in _IPEDS_SENTINELS:
                        chf_title = "Chief Administrator"
                    mention_id = mention_identifier("ipeds-chief-admin", f"{chf_norm}|{unitid}")
                    pkey = (mention_id, unitid)
                    cur_p = ipeds_pres_agg.get(pkey)
                    if cur_p is None:
                        ipeds_pres_agg[pkey] = {
                            "mention_id": mention_id,
                            "mention_text": chf_display,
                            "unitid": unitid,
                            "title": chf_title,
                            "min_year": hd_year,
                            "max_year": hd_year,
                            "count": 1,
                            "locator": loc,
                            "sha": i_sha,
                        }
                    else:
                        cur_p["min_year"] = min(cur_p["min_year"], hd_year)
                        cur_p["max_year"] = max(cur_p["max_year"], hd_year)
                        cur_p["count"] += 1
                        if hd_year >= cur_p["max_year"]:
                            cur_p["title"] = chf_title
                            cur_p["mention_text"] = chf_display

        # Precompute resolved-anchor ownership across ALL ipeds_schools for ein & opeid (Stage 4A 1-entity uniqueness!).
        ipeds_sec_anchors: dict[tuple[str, str], set[tuple[str, str]]] = {}
        for unitid, s in ipeds_schools.items():
            anchor = ipeds_to_anchor[unitid][1:] if unitid in ipeds_to_anchor else ("ipeds_unitid", unitid)
            if s["ein"]:
                ipeds_sec_anchors.setdefault(("ein", s["ein"]), set()).add(anchor)
            if s["opeid"]:
                ipeds_sec_anchors.setdefault(("opeid", s["opeid"]), set()).add(anchor)

        for unitid in sorted(ipeds_schools):
            s = ipeds_schools[unitid]
            sha = s["sha"]
            loc = s["loc"]
            if unitid in ipeds_to_anchor:
                base_oid: str | None = ipeds_to_anchor[unitid][0]
                asys, aid = ipeds_to_anchor[unitid][1], ipeds_to_anchor[unitid][2]
            else:
                base_oid = None
                asys, aid = "ipeds_unitid", unitid
                obs_key = f"ipeds:{unitid}"
                entity_obs_by_key[obs_key] = {
                    "obs_key": obs_key,
                    "entity_kind": "organization",
                    "anchor_system": "ipeds_unitid",
                    "anchor_identifier": unitid,
                    "canonical_name": s["name"],
                    "normalized_name": normalize_name(s["name"]) or s["name"].lower(),
                    "role_or_kind": "higher_education_institution",
                    "parent_anchor_system": None,
                    "parent_anchor_identifier": None,
                    "state": s["state"],
                    "country": "US",
                    "birth_year": None,
                    "status": "active",
                    "audience": "publishable",
                    "mint_tier": "tier2_ref",
                    "source_sha256": sha,
                    "evidence_locator": loc,
                }
                ckey = ("ipeds_unitid", unitid, "ipeds_unitid", unitid)
                if ckey not in seen_id_claims:
                    seen_id_claims.add(ckey)
                    id_claim_rows.append(
                        {
                            "entity_kind": "organization",
                            "anchor_system": "ipeds_unitid",
                            "anchor_identifier": unitid,
                            "source_system": "ipeds_unitid",
                            "source_identifier": unitid,
                            "is_primary": True,
                            "valid_from": None,
                            "valid_through": None,
                            "audience": "publishable",
                            "evidence_grade": "E1",
                            "method_version": FCC_BDC_IPEDS_METHOD_VERSION,
                            "source_sha256": sha,
                            "evidence_locator": loc,
                        }
                    )

            # Attach non-primary ein & opeid ONLY when 1-anchor unique in batch AND non-colliding with base_identifiers!
            for ssys, sval in (("ein", s["ein"]), ("opeid", s["opeid"])):
                if not sval:
                    continue
                if len(ipeds_sec_anchors.get((ssys, sval), ())) > 1:
                    continue
                existing_owners = base_sec_owners.get((ssys, sval), set())
                if base_oid is not None:
                    if existing_owners - {base_oid}:
                        continue
                    if base_oid in existing_owners:
                        continue
                elif existing_owners:
                    continue
                ckey_sec = (asys, aid, ssys, sval)
                if ckey_sec not in seen_id_claims:
                    seen_id_claims.add(ckey_sec)
                    id_claim_rows.append(
                        {
                            "entity_kind": "organization",
                            "anchor_system": asys,
                            "anchor_identifier": aid,
                            "source_system": ssys,
                            "source_identifier": sval,
                            "is_primary": False,
                            "valid_from": None,
                            "valid_through": None,
                            "audience": "publishable",
                            "evidence_grade": "E1",
                            "method_version": FCC_BDC_IPEDS_METHOD_VERSION,
                            "source_sha256": sha,
                            "evidence_locator": loc,
                        }
                    )
            if s["ialias"]:
                lkey = (asys, aid, "alias", s["ialias"])
                if lkey not in seen_labels:
                    seen_labels.add(lkey)
                    label_claim_rows.append(
                        {
                            "entity_kind": "organization",
                            "anchor_system": asys,
                            "anchor_identifier": aid,
                            "label_kind": "alias",
                            "label": s["ialias"],
                            "tenure": 0,
                            "valid_from": None,
                            "valid_through": None,
                            "source_sha256": sha,
                        }
                    )

        for pkey in sorted(ipeds_pres_agg):
            p = ipeds_pres_agg[pkey]
            vf = date(p["min_year"], 1, 1)
            vt = date(p["max_year"], 12, 31)
            rel_claim_rows.append(
                {
                    "relationship_type": "university_president_of",
                    "subject_kind": "person",
                    "subject_system": "person_mention",
                    "subject_identifier": p["mention_id"],
                    "subject_mention_text": p["mention_text"],
                    "object_kind": "organization",
                    "object_system": "ipeds_unitid",
                    "object_identifier": p["unitid"],
                    "object_mention_text": None,
                    "valid_from": vf,
                    "valid_through": vt,
                    "validity_basis": "filing_period",
                    "first_observed_on": vf,
                    "last_observed_on": vt,
                    "observation_count": p["count"],
                    "role_detail": p["title"],
                    "asserted_by": IPEDS_HD_ASSERTER,
                    "method_version": FCC_BDC_IPEDS_METHOD_VERSION,
                    "evidence_locator": p["locator"],
                    "assertion_basis": "publisher_stated_name_endpoint",
                    # Unresolved person_mention endpoints stay strictly internal_evidence_only until Witness ER corroborates them!
                    "audience": "internal_evidence_only",
                    "source_sha256": p["sha"],
                }
            )

        entity_obs = table_from_rows(
            [entity_obs_by_key[k] for k in sorted(entity_obs_by_key)],
            ENTITY_OBS_SCHEMA,
        )
        id_claim = table_from_rows(id_claim_rows, ID_CLAIM_SCHEMA)
        rel_claim = table_from_rows(rel_claim_rows, REL_CLAIM_SCHEMA)
        label_claim = table_from_rows(label_claim_rows, LABEL_CLAIM_SCHEMA)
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
    "FCC_BDC_ASSERTER",
    "FCC_BDC_IPEDS_ACTOR",
    "FCC_BDC_IPEDS_METHOD_VERSION",
    "IPEDS_HD_ASSERTER",
    "FccBdcIpedsConnector",
]
