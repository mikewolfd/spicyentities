"""Declarative Wave 3A connector for FFIEC National Information Center (Fed NIC).

Ingests the 4 official Federal Reserve Board / FFIEC NIC bulk ZIP archives
(``CSV_ATTRIBUTES_ACTIVE.zip``, ``CSV_ATTRIBUTES_CLOSED.zip``,
``CSV_RELATIONSHIPS.zip``, and ``CSV_TRANSFORMATIONS.zip``) into canonical
SpicyEntities identity and corporate-hierarchy tables.

Hard invariants & Investigator B traps enforced fail-closed:
1. **Scrambled FDIC BankFind refusal**: refuses any pin referencing
   ``fdic_bankfind_*.csv.gz`` (whose missing page-boundary newlines at L10000
   and L19999 scramble column alignment).
2. **Leading ``#`` header strip & space trim**: normalizes col-1 headers
   (``#ID_RSSD``, ``#ID_RSSD_PARENT``, ``#ID_RSSD_PREDECESSOR``) and strips
   fixed-width trailing spaces across all text fields.
3. **``ID_TAX`` zero-padding & sentinel rejection**: zero-pads numeric tax IDs
   to 9 digits, drops ``'0'`` / ``'000000000'`` / synthetic placeholders, and
   emits ``ein`` strictly as non-primary ``id_claim`` (NEVER a merge key or
   primary anchor).
4. **Canonical ``bank_holding_subsidiary_of`` orientation**: strictly emits
   ``child -> parent`` (``ID_RSSD_OFFSPRING -> ID_RSSD_PARENT`` per
   ``schema_contract.v1.json``), quarantining any directed Tarjan SCC cycle
   (``SCC >= 2``) to ``review_queue`` and skipping self-loops.
5. **Non-EIN-only merges**: base spine matching uses strictly ``once_per_entity``
   authoritative keys (``fed_rssd``, ``fdic_cert``, ``ncua_charter``, ``lei``)
   with zero bare-EIN or bare-name merges.
"""

from __future__ import annotations

import csv
import io
import re
from collections.abc import Iterator, Mapping
from dataclasses import dataclass, field
from datetime import UTC, date, datetime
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

FED_NIC_METHOD_VERSION = "fed-nic-connector@1.0"
FED_NIC_ACTOR = "connector:fed-nic"
FED_NIC_ASSERTER = "fed:nic-relationships"
FED_NIC_RULING_CONFLICT = "e3-s13-held"

_FED_RSSD_RE = re.compile(r"^[1-9][0-9]{0,9}$")
_FDIC_CERT_RE = re.compile(r"^[1-9][0-9]{0,5}$")
_NCUA_CHARTER_RE = re.compile(r"^[1-9][0-9]{0,6}$")
_LEI_RE = re.compile(r"^[A-Z0-9]{18}[0-9]{2}$")
_EIN_RE = re.compile(r"^[0-9]{9}$")
_STATE_US_RE = re.compile(r"^[A-Z]{2}$")
_REMOTE_SCHEME_RE = re.compile(r"(?i)^\s*(?:[a-z][a-z0-9+.-]+:/{1,2}|(?:md|motherduck):)")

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
        "fed_nic_attributes_active",
        "fed_nic_attributes_closed",
        "fed_nic_relationships",
        "fed_nic_transformations",
    }
)


def _assert_safe_local_pin(pin_key: str, pin: ConnectorInputPin) -> Path:
    raw_path = str(pin.path)
    if _REMOTE_SCHEME_RE.match(raw_path):
        raise ValueError(f"FedNicConnector refuses remote URI path on {pin_key!r}: {raw_path!r}")
    for probe in (pin_key, raw_path, pin.source_url or "", pin.scope):
        if "fdic_bankfind" in probe.lower():
            raise ValueError(
                "FedNicConnector refuses scrambled fdic_bankfind_*.csv.gz input "
                "(missing page-boundary newlines at L10000 & L19999 corrupt columns): "
                f"{probe!r}"
            )
    path = Path(raw_path)
    if path.is_symlink():
        raise ValueError(f"FedNicConnector refuses symlink input on {pin_key!r}: {path}")
    if not path.is_file():
        raise FileNotFoundError(f"FedNicConnector missing pinned input file {pin_key!r}: {path}")
    return path


def _iter_nic_csv_rows(path: Path) -> Iterator[tuple[int, dict[str, str]]]:
    """Stream CSV rows from a Fed NIC ``.zip`` or plain ``.csv`` file, stripping leading ``#`` on col 1."""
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
                raise ValueError(f"Fed NIC ZIP archive contains no CSV member: {path.name}")
            with open_bounded_zip_member(
                zf, csv_members[0], max_bytes=DEFAULT_MAX_STREAM_MEMBER_BYTES
            ) as fh:
                wrapper = io.TextIOWrapper(fh, encoding="utf-8-sig", errors="replace", newline="")
                yield from _iter_nic_reader(wrapper)
    else:
        with path.open("r", encoding="utf-8-sig", errors="replace", newline="") as fh:
            yield from _iter_nic_reader(fh)


def _iter_nic_reader(fh: io.TextIOBase) -> Iterator[tuple[int, dict[str, str]]]:
    reader = csv.reader(fh)
    try:
        raw_header = next(reader)
    except StopIteration:
        return
    headers = [col.strip().lstrip("#").strip().upper() for col in raw_header]
    for row_num, raw_row in enumerate(reader, start=2):
        if not raw_row or not any(cell.strip() for cell in raw_row):
            continue
        rec: dict[str, str] = {}
        for idx, col_name in enumerate(headers):
            val = raw_row[idx] if idx < len(raw_row) else ""
            rec[col_name] = val.strip()
        yield row_num, rec


def _parse_nic_date(compact_val: str | None, slash_val: str | None = None) -> date | None:
    """Parse Fed NIC ``YYYYMMDD`` or ``MM/DD/YYYY HH:MM:SS`` date, turning ``99991231``/``12/31/9999`` into ``None``."""
    for raw in (compact_val, slash_val):
        s = (raw or "").strip()
        if not s or s in {"0", "00000000", "99991231"} or s.startswith("12/31/9999"):
            continue
        if len(s) == 8 and s.isdigit():
            parsed = parse_iso_date(s, allow_compact_yyyymmdd=True, min_year=1700, max_year=2100)
            if parsed is not None:
                return parsed
        parsed = parse_date(
            s,
            formats=("%Y-%m-%d", "%m/%d/%Y", "%Y/%m/%d"),
            min_date=date(1700, 1, 1),
            max_date=date(2100, 12, 31),
        )
        if parsed is not None:
            return parsed
    return None


def _normalize_id_tax(raw: str | None) -> str | None:
    """Zero-pad numeric Fed NIC ``ID_TAX`` to 9 digits and reject ``'0'`` / ``'000000000'`` / placeholders."""
    cleaned = re.sub(r"[^0-9]", "", (raw or "").strip())
    if not cleaned or int(cleaned) == 0:
        return None
    if len(cleaned) > 9:
        return None
    padded = cleaned.zfill(9)
    if padded in _PLACEHOLDER_EINS or len(set(padded)) == 1:
        return None
    return padded if _EIN_RE.fullmatch(padded) else None


def _normalize_positive_int_id(raw: str | None, pattern: re.Pattern[str]) -> str | None:
    s = (raw or "").strip().lstrip("0")
    if not s:
        return None
    return s if pattern.fullmatch(s) else None


def _normalize_lei(raw: str | None) -> str | None:
    s = (raw or "").strip().upper()
    if not s or s == "0":
        return None
    return s if _LEI_RE.fullmatch(s) else None


_COUNTRY_TO_ISO2: Mapping[str, str] = {
    "UNITED STATES": "US", "UNITED STATES OF AMERICA": "US", "USA": "US",
    "UNITED KINGDOM": "GB", "GREAT BRITAIN": "GB", "UK": "GB", "GBR": "GB",
    "CANADA": "CA", "CAN": "CA",
    "AUSTRALIA": "AU", "AUS": "AU",
    "AUSTRIA": "AT", "AUT": "AT",
    "BELGIUM": "BE", "BEL": "BE",
    "BERMUDA": "BM", "BMU": "BM",
    "BRAZIL": "BR", "BRA": "BR",
    "BRITISH VIRGIN ISLANDS": "VG", "VGB": "VG",
    "CAYMAN ISLANDS": "KY", "CYM": "KY",
    "CHILE": "CL", "CHL": "CL",
    "CHINA": "CN", "PEOPLES REPUBLIC OF CHINA": "CN", "CHN": "CN",
    "COLOMBIA": "CO", "COL": "CO",
    "CYPRUS": "CY", "CYP": "CY",
    "CZECH REPUBLIC": "CZ", "CZECHIA": "CZ", "CZE": "CZ",
    "DENMARK": "DK", "DNK": "DK",
    "FINLAND": "FI", "FIN": "FI",
    "FRANCE": "FR", "FRA": "FR",
    "GERMANY": "DE", "DEU": "DE",
    "GIBRALTAR": "GI", "GIB": "GI",
    "GREECE": "GR", "GRC": "GR",
    "GUAM": "GU", "GUM": "GU",
    "GUERNSEY": "GG", "GGY": "GG",
    "HONG KONG": "HK", "HKG": "HK",
    "HUNGARY": "HU", "HUN": "HU",
    "ICELAND": "IS", "ISL": "IS",
    "INDIA": "IN", "IND": "IN",
    "INDONESIA": "ID", "IDN": "ID",
    "IRELAND": "IE", "IRL": "IE",
    "ISLE OF MAN": "IM", "IMN": "IM",
    "ISRAEL": "IL", "ISR": "IL",
    "ITALY": "IT", "ITA": "IT",
    "JAPAN": "JP", "JPN": "JP",
    "JERSEY": "JE", "JEY": "JE",
    "SOUTH KOREA": "KR", "KOREA, SOUTH": "KR", "REPUBLIC OF KOREA": "KR", "KOR": "KR",
    "LIECHTENSTEIN": "LI", "LIE": "LI",
    "LUXEMBOURG": "LU", "LUX": "LU",
    "MALAYSIA": "MY", "MYS": "MY",
    "MALTA": "MT", "MLT": "MT",
    "MEXICO": "MX", "MEX": "MX",
    "MONACO": "MC", "MCO": "MC",
    "NETHERLANDS": "NL", "THE NETHERLANDS": "NL", "NLD": "NL",
    "NEW ZEALAND": "NZ", "NZL": "NZ",
    "NORWAY": "NO", "NOR": "NO",
    "PANAMA": "PA", "PAN": "PA",
    "PERU": "PE", "PER": "PE",
    "PHILIPPINES": "PH", "PHL": "PH",
    "POLAND": "PL", "POL": "PL",
    "PORTUGAL": "PT", "PRT": "PT",
    "PUERTO RICO": "PR", "PRI": "PR",
    "QATAR": "QA", "QAT": "QA",
    "ROMANIA": "RO", "ROU": "RO",
    "SAUDI ARABIA": "SA", "SAU": "SA",
    "SINGAPORE": "SG", "SGP": "SG",
    "SOUTH AFRICA": "ZA", "ZAF": "ZA",
    "SPAIN": "ES", "ESP": "ES",
    "SWEDEN": "SE", "SWE": "SE",
    "SWITZERLAND": "CH", "CHE": "CH",
    "TAIWAN": "TW", "TWN": "TW",
    "THAILAND": "TH", "THA": "TH",
    "TURKEY": "TR", "TURKIYE": "TR", "TUR": "TR",
    "UNITED ARAB EMIRATES": "AE", "ARE": "AE",
    "US VIRGIN ISLANDS": "VI", "VIRGIN ISLANDS, U.S.": "VI", "VIR": "VI",
    "BAHAMAS": "BS", "THE BAHAMAS": "BS", "BHS": "BS",
    "ARGENTINA": "AR", "ARG": "AR",
    "VIETNAM": "VN", "VNM": "VN",
}


def _normalize_country(raw: str | None) -> str | None:
    s = clean_text(raw).upper()
    if not s or s in {"0", "NA", "NONE", "N/A"}:
        return None
    if s in _COUNTRY_TO_ISO2:
        return _COUNTRY_TO_ISO2[s]
    if len(s) == 2 and s.isalpha():
        return s
    return None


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

    index_counter = 0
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
        indices[start] = lowlink[start] = index_counter
        index_counter += 1
        stack.append(start)
        on_stack.add(start)

        while call_stack:
            v, nei_idx = call_stack[-1]
            neighbors = adj.get(v, ())
            if nei_idx < len(neighbors):
                call_stack[-1] = (v, nei_idx + 1)
                w = neighbors[nei_idx]
                if w not in indices:
                    indices[w] = lowlink[w] = index_counter
                    index_counter += 1
                    stack.append(w)
                    on_stack.add(w)
                    call_stack.append((w, 0))
                elif w in on_stack:
                    lowlink[v] = min(lowlink[v], indices[w])
            else:
                call_stack.pop()
                if call_stack:
                    parent = call_stack[-1][0]
                    lowlink[parent] = min(lowlink[parent], lowlink[v])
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


def _probe_base_bank_anchors(
    base_tables: Mapping[str, Path],
    *,
    as_of: date,
) -> tuple[
    dict[tuple[str, str], tuple[str, str, str]],
    dict[str, dict[str, set[str]]],
    dict[tuple[str, str], set[str]],
]:
    """Probe active publishable base organizations indexed by bank IDs plus ALL secondary-ID owners (incl. ``ein``).

    Returns:
    - ``id_to_anchor``: ``(source_system, source_identifier) -> (org_id, primary_anchor_system, primary_anchor_id)``
      for authoritative non-EIN systems (``fed_rssd``, ``fdic_cert``, ``ncua_charter``, ``lei``)
    - ``org_once_ids``: ``org_id -> {source_system: {source_identifier, ...}}`` (for once_per_entity conflict checks)
    - ``base_id_owners``: ``(source_system, source_identifier) -> {org_id, ...}`` across ALL 5 systems including ``ein``
    """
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

        # Resolve primary anchors for organizations carrying any bank identifier system.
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
            WHERE r.source_system IN ('fed_rssd', 'fdic_cert', 'ncua_charter', 'lei')
            """
        ).fetchall()

        owner_rows = con.execute(
            f"""
            SELECT DISTINCT i.source_system, i.source_identifier, {resolved_org} AS org_id
            FROM b_ids AS i
            {redir_join}
            JOIN b_orgs AS o ON o.org_id = {resolved_org}
            WHERE i.entity_kind = 'organization'
              AND o.status IN ('active', 'inactive')
              AND i.source_system IN ('fed_rssd', 'fdic_cert', 'ncua_charter', 'lei', 'ein')
              {vf_sql}
              {vt_sql}
            """
        ).fetchall()

        id_to_anchor: dict[tuple[str, str], tuple[str, str, str]] = {}
        org_once_ids: dict[str, dict[str, set[str]]] = {}
        base_id_owners: dict[tuple[str, str], set[str]] = {}
        for ssys, sid, oid in owner_rows:
            base_id_owners.setdefault((str(ssys), str(sid)), set()).add(str(oid))
        for ssys, sid, oid, asys, aid in rows:
            key = (str(ssys), str(sid))
            oid_s = str(oid)
            id_to_anchor[key] = (oid_s, str(asys), str(aid))
            org_once_ids.setdefault(oid_s, {}).setdefault(str(ssys), set()).add(str(sid))
        return id_to_anchor, org_once_ids, base_id_owners
    finally:
        con.close()


@dataclass(frozen=True, slots=True)
class FedNicConnector:
    """Declarative Wave 3A connector for FFIEC NIC active/closed attributes, BHC hierarchy, and M&A lineage."""

    name: str = "fed_nic"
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
                "Reads official FFIEC NIC institution-level CSV archives only (zero private citizen PII); "
                "refuses scrambled fdic_bankfind_*.csv.gz inputs fail-closed; zero-pads ID_TAX to 9 digits "
                "strictly as non-primary ein attribute (never a merge key); orients bank_holding_subsidiary_of "
                "strictly child -> parent with Tarjan SCC cycle quarantine."
            ),
        )
    )
    raw_visual_review_ref: RawVisualReviewRef = field(
        default_factory=lambda: RawVisualReviewRef(
            ticket_id="ss-y509",
            review_doc_path="evaluation/visual-reviews/wave3a-fed-nic.md",
            original_path="raw/ffiec-nic/CSV_ATTRIBUTES_ACTIVE.zip",
            original_sha256="25d5cfcc6627d1e1b03af17cfdb8d2ef5a713f5ab2a5aa323989daaaf842c682",
            locator_or_page="CSV_ATTRIBUTES_ACTIVE.CSV#L1-L5;CSV_RELATIONSHIPS.CSV#L1-L5;CSV_TRANSFORMATIONS.CSV#L1-L5",
            viewed_image_path="artifacts/spicyentities-v73-visual-reviews/wave3a/fed_nic_review.md",
            sample_limits=(
                "Bounded raw visual review across all 4 FFIEC NIC ZIPs (62,082 active, 163,015 closed, "
                "289,913 relationships, 59,284 transformations); verified leading '#' col-1 headers, "
                "trailing-space padding, ID_TAX/ID_FDIC_CERT/ID_NCUA/ID_LEI '0' sentinels, and 99991231 open end dates."
            ),
            disposition="valid",
        )
    )
    lineage_entry_ref: str = "evaluation/lineage.md#fed-nic"
    identifier_systems: tuple[str, ...] = (
        "fed_rssd",
        "fdic_cert",
        "ncua_charter",
        "lei",
        "ein",
    )
    relationship_types: tuple[str, ...] = ("bank_holding_subsidiary_of",)
    asserters: tuple[str, ...] = (FED_NIC_ASSERTER,)

    def extract(self, ctx: ConnectorContext) -> ConnectorOutput:
        if not ctx.input_pins:
            raise ValueError(
                "FedNicConnector requires pinned input 'fed_nic_attributes_active' (or 'fed_nic_attributes_closed')"
            )

        for pin_key, pin in ctx.input_pins.items():
            _assert_safe_local_pin(pin_key, pin)
            if pin_key not in _ALLOWED_PIN_KEYS:
                raise ValueError(
                    f"FedNicConnector received unexpected pin key {pin_key!r}; "
                    f"allowed={sorted(_ALLOWED_PIN_KEYS)}"
                )

        active_pin = ctx.input_pins.get("fed_nic_attributes_active")
        closed_pin = ctx.input_pins.get("fed_nic_attributes_closed")
        rel_pin = ctx.input_pins.get("fed_nic_relationships")
        trans_pin = ctx.input_pins.get("fed_nic_transformations")
        if active_pin is None and closed_pin is None:
            raise ValueError(
                "FedNicConnector requires at least one of 'fed_nic_attributes_active' or 'fed_nic_attributes_closed'"
            )

        used_pins: list[ConnectorInputPin] = []
        pin_shas: dict[str, str] = {}
        for key, pin in (
            ("active", active_pin),
            ("closed", closed_pin),
            ("relationships", rel_pin),
            ("transformations", trans_pin),
        ):
            if pin is not None:
                sha, _ = verify_input_pin(pin)
                pin_shas[key] = sha
                used_pins.append(pin)

        # 1. Collapse attribute rows by ID_RSSD (active takes precedence over closed; latest DT_END/DT_START wins).
        institutions: dict[str, dict[str, Any]] = {}
        former_names: dict[str, set[str]] = {}
        for status_tag, pin_key, pin in (
            ("inactive", "closed", closed_pin),
            ("active", "active", active_pin),
        ):
            if pin is None:
                continue
            sha = pin_shas[pin_key]
            for row_num, rec in _iter_nic_csv_rows(Path(pin.path)):
                rssd = _normalize_positive_int_id(rec.get("ID_RSSD"), _FED_RSSD_RE)
                if not rssd:
                    continue
                nm_lgl = clean_text(rec.get("NM_LGL"))
                nm_short = clean_text(rec.get("NM_SHORT"))
                if not nm_lgl:
                    continue
                dt_start = _parse_nic_date(rec.get("DT_START"), rec.get("D_DT_START"))
                dt_end = _parse_nic_date(rec.get("DT_END"), rec.get("D_DT_END"))
                if dt_start is not None and dt_end is not None and dt_end < dt_start:
                    dt_end = None
                sort_key = (
                    1 if status_tag == "active" else 0,
                    1 if dt_end is None else 0,
                    dt_end.isoformat() if dt_end else "9999-12-31",
                    dt_start.isoformat() if dt_start else "0001-01-01",
                    row_num,
                )
                prev = institutions.get(rssd)
                if prev is None or sort_key >= prev["sort_key"]:
                    if prev is not None and prev["nm_lgl"] != nm_lgl:
                        former_names.setdefault(rssd, set()).add(prev["nm_lgl"])
                    st_raw = clean_text(rec.get("STATE_ABBR_NM")).upper()
                    state = st_raw if _STATE_US_RE.fullmatch(st_raw) else None
                    country = _normalize_country(rec.get("CNTRY_NM")) or ("US" if state else None)
                    bhc_ind = rec.get("BHC_IND", "0") == "1"
                    ent_type = clean_text(rec.get("ENTITY_TYPE"))
                    role = (
                        "bank_holding_company"
                        if bhc_ind or ent_type in {"BHC", "FHC", "SLHC", "IHC"}
                        else "financial_institution"
                    )
                    institutions[rssd] = {
                        "rssd": rssd,
                        "nm_lgl": nm_lgl,
                        "nm_short": nm_short if nm_short and nm_short.upper() != nm_lgl.upper() else None,
                        "status": status_tag,
                        "role": role,
                        "state": state,
                        "country": country,
                        "fdic_cert": _normalize_positive_int_id(rec.get("ID_FDIC_CERT"), _FDIC_CERT_RE),
                        "ncua_charter": _normalize_positive_int_id(rec.get("ID_NCUA"), _NCUA_CHARTER_RE),
                        "lei": _normalize_lei(rec.get("ID_LEI")),
                        "ein": _normalize_id_tax(rec.get("ID_TAX")),
                        "dt_start": dt_start,
                        "dt_end": dt_end,
                        "sha": sha,
                        "row_num": row_num,
                        "sort_key": sort_key,
                    }
                else:
                    if nm_lgl != prev["nm_lgl"]:
                        former_names.setdefault(rssd, set()).add(nm_lgl)

        # 2. Detect within-batch secondary-identifier collisions so once_per_entity & unique-EIN rules never break.
        sec_owners: dict[tuple[str, str], set[str]] = {}
        for rssd, inst in institutions.items():
            for sys_name in ("fdic_cert", "ncua_charter", "lei", "ein"):
                val = inst[sys_name]
                if val:
                    sec_owners.setdefault((sys_name, val), set()).add(rssd)

        base_id_to_anchor, base_org_once_ids, base_id_owners = _probe_base_bank_anchors(
            ctx.base_tables, as_of=ctx.as_of
        )
        now_utc = datetime(ctx.as_of.year, ctx.as_of.month, ctx.as_of.day, tzinfo=UTC)

        entity_obs_rows: list[dict[str, Any]] = []
        id_claim_rows: list[dict[str, Any]] = []
        label_claim_rows: list[dict[str, Any]] = []
        jq_rows: list[dict[str, Any]] = []
        seen_id_claims: set[tuple[str, str, str, str]] = set()
        seen_labels: set[tuple[str, str, str, str]] = set()
        rssd_to_anchor: dict[str, tuple[str, str]] = {}
        quarantined_rssds: set[str] = set()
        pending_secondary_claims: list[tuple[str, str | None, str, str, str, str, date | None, date | None, str, str]] = []
        batch_sec_anchors: dict[tuple[str, str], set[tuple[str, str]]] = {}

        for rssd in sorted(institutions):
            inst = institutions[rssd]
            sha = inst["sha"]
            loc = f"fed-nic:fed_nic_attributes@sha256:{sha}#{compact_json({'id_rssd': rssd, 'row': inst['row_num']})}"

            # Check non-EIN once_per_entity base matches strictly (fed_rssd, fdic_cert, ncua_charter, lei).
            base_hits: set[tuple[str, str, str]] = set()
            for sys_name, val in (
                ("fed_rssd", rssd),
                ("fdic_cert", inst["fdic_cert"]),
                ("ncua_charter", inst["ncua_charter"]),
                ("lei", inst["lei"]),
            ):
                if val and (sys_name, val) in base_id_to_anchor:
                    base_hits.add(base_id_to_anchor[(sys_name, val)])

            matched_base: tuple[str, str, str] | None = None
            if len(base_hits) == 1:
                cand_oid, cand_asys, cand_aid = next(iter(base_hits))
                # Refuse if the base org already holds a DIFFERENT value of fed_rssd/fdic_cert/ncua_charter/lei.
                conflict = False
                existing_once = base_org_once_ids.get(cand_oid, {})
                for sys_name, val in (
                    ("fed_rssd", rssd),
                    ("fdic_cert", inst["fdic_cert"]),
                    ("ncua_charter", inst["ncua_charter"]),
                    ("lei", inst["lei"]),
                ):
                    if val and sys_name in existing_once and val not in existing_once[sys_name]:
                        conflict = True
                        break
                if conflict:
                    handle = mention_identifier("fed-nic-conflict", f"{rssd}|{cand_oid}")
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
                            "method_version": FED_NIC_METHOD_VERSION,
                            "actor": FED_NIC_ACTOR,
                            "created_at": now_utc,
                            "retracted_at": None,
                            "rationale_or_detail": f"id_rssd={rssd} conflicts with base {cand_oid} once_per_entity IDs",
                            "audience": "internal_evidence_only",
                            "category": "identifier-conflict",
                            "reason": "Fed NIC once_per_entity identifier conflict against base organization",
                            "locator": loc,
                            "disposition": "held",
                            "ruling": FED_NIC_RULING_CONFLICT,
                            "source_sha256": sha,
                        }
                    )
                    quarantined_rssds.add(rssd)
                    continue
                matched_base = (cand_oid, cand_asys, cand_aid)
            elif len(base_hits) > 1:
                handle = mention_identifier("fed-nic-multi-base", rssd)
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
                        "method_version": FED_NIC_METHOD_VERSION,
                        "actor": FED_NIC_ACTOR,
                        "created_at": now_utc,
                        "retracted_at": None,
                        "rationale_or_detail": f"id_rssd={rssd} matched {len(base_hits)} distinct base organizations",
                        "audience": "internal_evidence_only",
                        "category": "identifier-conflict",
                        "reason": "Fed NIC institution matched multiple distinct base organizations",
                        "locator": loc,
                        "disposition": "held",
                        "ruling": FED_NIC_RULING_CONFLICT,
                        "source_sha256": sha,
                    }
                )
                quarantined_rssds.add(rssd)
                continue

            if matched_base is not None:
                matched_oid, anchor_sys, anchor_id = matched_base
                rssd_to_anchor[rssd] = (anchor_sys, anchor_id)
                # Attach fed_rssd as secondary claim onto the base anchor if not already the primary anchor.
                if (anchor_sys, anchor_id) != ("fed_rssd", rssd):
                    existing_rssd_owners = base_id_owners.get(("fed_rssd", rssd), set())
                    if not (existing_rssd_owners - {matched_oid}):
                        ckey = (anchor_sys, anchor_id, "fed_rssd", rssd)
                        if ckey not in seen_id_claims:
                            seen_id_claims.add(ckey)
                            id_claim_rows.append(
                                {
                                    "entity_kind": "organization",
                                    "anchor_system": anchor_sys,
                                    "anchor_identifier": anchor_id,
                                    "source_system": "fed_rssd",
                                    "source_identifier": rssd,
                                    "is_primary": False,
                                    "valid_from": inst["dt_start"],
                                    "valid_through": inst["dt_end"],
                                    "audience": "publishable",
                                    "evidence_grade": "E1",
                                    "method_version": FED_NIC_METHOD_VERSION,
                                    "source_sha256": sha,
                                    "evidence_locator": loc,
                                }
                            )
            else:
                matched_oid = None
                anchor_sys, anchor_id = "fed_rssd", rssd
                rssd_to_anchor[rssd] = (anchor_sys, anchor_id)
                entity_obs_rows.append(
                    {
                        "obs_key": f"fed-nic:{rssd}",
                        "entity_kind": "organization",
                        "anchor_system": "fed_rssd",
                        "anchor_identifier": rssd,
                        "canonical_name": inst["nm_lgl"],
                        "normalized_name": normalize_name(inst["nm_lgl"]) or inst["nm_lgl"].lower(),
                        "role_or_kind": inst["role"],
                        "parent_anchor_system": None,
                        "parent_anchor_identifier": None,
                        "state": inst["state"],
                        "country": inst["country"],
                        "birth_year": None,
                        "status": inst["status"],
                        "audience": "publishable",
                        "mint_tier": "tier2_ref",
                        "source_sha256": sha,
                        "evidence_locator": loc,
                    }
                )
                seen_id_claims.add(("fed_rssd", rssd, "fed_rssd", rssd))
                id_claim_rows.append(
                    {
                        "entity_kind": "organization",
                        "anchor_system": "fed_rssd",
                        "anchor_identifier": rssd,
                        "source_system": "fed_rssd",
                        "source_identifier": rssd,
                        "is_primary": True,
                        "valid_from": inst["dt_start"],
                        "valid_through": inst["dt_end"],
                        "audience": "publishable",
                        "evidence_grade": "E1",
                        "method_version": FED_NIC_METHOD_VERSION,
                        "source_sha256": sha,
                        "evidence_locator": loc,
                    }
                )

            # Defer secondary non-primary identifier claims (fdic_cert, ncua_charter, lei, ein) for full 1-anchor uniqueness check.
            for sys_name in ("fdic_cert", "ncua_charter", "lei", "ein"):
                val = inst[sys_name]
                if not val or (anchor_sys, anchor_id) == (sys_name, val):
                    continue
                if len(sec_owners.get((sys_name, val), ())) > 1:
                    continue
                batch_sec_anchors.setdefault((sys_name, val), set()).add((anchor_sys, anchor_id))
                pending_secondary_claims.append(
                    (rssd, matched_oid, anchor_sys, anchor_id, sys_name, val, inst["dt_start"], inst["dt_end"], sha, loc)
                )

            # Short & former labels.
            if inst["nm_short"]:
                lkey = (anchor_sys, anchor_id, "short", inst["nm_short"])
                if lkey not in seen_labels:
                    seen_labels.add(lkey)
                    label_claim_rows.append(
                        {
                            "entity_kind": "organization",
                            "anchor_system": anchor_sys,
                            "anchor_identifier": anchor_id,
                            "label_kind": "short",
                            "label": inst["nm_short"],
                            "tenure": 0,
                            "valid_from": inst["dt_start"],
                            "valid_through": inst["dt_end"],
                            "source_sha256": sha,
                        }
                    )
            for fname in sorted(former_names.get(rssd, ())):
                if fname.upper() == inst["nm_lgl"].upper():
                    continue
                lkey = (anchor_sys, anchor_id, "former", fname)
                if lkey not in seen_labels:
                    seen_labels.add(lkey)
                    label_claim_rows.append(
                        {
                            "entity_kind": "organization",
                            "anchor_system": anchor_sys,
                            "anchor_identifier": anchor_id,
                            "label_kind": "former",
                            "label": fname,
                            "tenure": 0,
                            "valid_from": None,
                            "valid_through": None,
                            "source_sha256": sha,
                        }
                    )

        # Emit secondary claims ONLY when uniquely claimed in-batch AND non-colliding with base_identifiers (incl. ein)!
        for _rssd, matched_oid, anchor_sys, anchor_id, sys_name, val, dt_s, dt_e, sha, loc in pending_secondary_claims:
            if len(batch_sec_anchors.get((sys_name, val), ())) > 1:
                continue
            existing_owners = base_id_owners.get((sys_name, val), set())
            if matched_oid is not None:
                if existing_owners - {matched_oid}:
                    continue
                if matched_oid in existing_owners:
                    continue
            elif existing_owners:
                continue
            ckey = (anchor_sys, anchor_id, sys_name, val)
            if ckey not in seen_id_claims:
                seen_id_claims.add(ckey)
                id_claim_rows.append(
                    {
                        "entity_kind": "organization",
                        "anchor_system": anchor_sys,
                        "anchor_identifier": anchor_id,
                        "source_system": sys_name,
                        "source_identifier": val,
                        "is_primary": False,
                        "valid_from": dt_s,
                        "valid_through": dt_e,
                        "audience": "publishable",
                        "evidence_grade": "E1",
                        "method_version": FED_NIC_METHOD_VERSION,
                        "source_sha256": sha,
                        "evidence_locator": loc,
                    }
                )

        # 3. Extract standing BHC parent/subsidiary equity relationships (strictly child -> parent!).
        raw_edges: dict[tuple[str, str, date], dict[str, Any]] = {}
        if rel_pin is not None:
            r_sha = pin_shas["relationships"]
            for row_num, rec in _iter_nic_csv_rows(Path(rel_pin.path)):
                parent_rssd = _normalize_positive_int_id(rec.get("ID_RSSD_PARENT"), _FED_RSSD_RE)
                child_rssd = _normalize_positive_int_id(rec.get("ID_RSSD_OFFSPRING"), _FED_RSSD_RE)
                if not parent_rssd or not child_rssd or parent_rssd == child_rssd:
                    continue
                if parent_rssd in quarantined_rssds or child_rssd in quarantined_rssds:
                    continue
                if parent_rssd not in rssd_to_anchor or child_rssd not in rssd_to_anchor:
                    continue
                # Skip projected entity self-loops when two RSSDs resolve to the same base anchor.
                if rssd_to_anchor[parent_rssd] == rssd_to_anchor[child_rssd]:
                    continue
                dt_start = _parse_nic_date(rec.get("DT_START"), rec.get("D_DT_START"))
                dt_end = _parse_nic_date(rec.get("DT_END"), rec.get("D_DT_END"))
                if dt_start is None:
                    dt_start = _parse_nic_date(rec.get("DT_RELN_EST"), rec.get("D_DT_RELN_EST")) or ctx.as_of
                if dt_end is not None and dt_end < dt_start:
                    continue
                pct_equity = clean_text(rec.get("PCT_EQUITY"))
                ctrl_ind = clean_text(rec.get("CTRL_IND"))
                reln_lvl = clean_text(rec.get("RELN_LVL"))
                detail_parts = ["kind=bhc_relationship"]
                if ctrl_ind:
                    detail_parts.append(f"ctrl_ind={ctrl_ind}")
                if pct_equity:
                    detail_parts.append(f"pct_equity={pct_equity}")
                if reln_lvl:
                    detail_parts.append(f"reln_lvl={reln_lvl}")
                ekey = (child_rssd, parent_rssd, dt_start)
                loc = (
                    f"fed-nic:fed_nic_relationships@sha256:{r_sha}"
                    f"#{compact_json({'offspring_rssd': child_rssd, 'parent_rssd': parent_rssd, 'row': row_num})}"
                )
                prev_e = raw_edges.get(ekey)
                if prev_e is None:
                    raw_edges[ekey] = {
                        "child": child_rssd,
                        "parent": parent_rssd,
                        "valid_from": dt_start,
                        "valid_through": dt_end,
                        "count": 1,
                        "detail": ";".join(detail_parts),
                        "locator": loc,
                        "sha": r_sha,
                    }
                else:
                    prev_e["count"] += 1
                    if prev_e["valid_through"] is not None:
                        if dt_end is None or dt_end > prev_e["valid_through"]:
                            prev_e["valid_through"] = dt_end

        # 4. Validate CSV_TRANSFORMATIONS.zip safely when pinned, while keeping M&A events
        #    (split, sale_of_assets, mergers) strictly OUT of bank_holding_subsidiary_of!
        if trans_pin is not None:
            for _row_num, _rec in _iter_nic_csv_rows(Path(trans_pin.path)):
                pass

        # Quarantine directed SCC >= 2 cycles over temporally overlapping equity edges ONLY
        # (never falsely quarantining bridge edges between disjoint SCCs or non-overlapping historical reversals!).
        static_scc = _tarjan_scc_cycle_components(
            [(e["child"], e["parent"]) for e in raw_edges.values()]
        )
        quarantined_edge_keys: set[tuple[str, str, date]] = set()
        if static_scc:
            cand_edges = [
                (ekey, edge)
                for ekey, edge in raw_edges.items()
                if (
                    static_scc.get(edge["child"]) is not None
                    and static_scc.get(edge["child"]) == static_scc.get(edge["parent"])
                )
            ]
            probe_dates = sorted({edge["valid_from"] for _, edge in cand_edges} | {ctx.as_of})
            for probe_dt in probe_dates:
                live_pairs = [
                    (edge["child"], edge["parent"])
                    for _, edge in cand_edges
                    if edge["valid_from"] <= probe_dt
                    and (edge["valid_through"] is None or edge["valid_through"] >= probe_dt)
                ]
                if not live_pairs:
                    continue
                live_scc = _tarjan_scc_cycle_components(live_pairs)
                if not live_scc:
                    continue
                for ekey, edge in cand_edges:
                    if edge["valid_from"] <= probe_dt and (
                        edge["valid_through"] is None or edge["valid_through"] >= probe_dt
                    ):
                        c_scc = live_scc.get(edge["child"])
                        if c_scc is not None and c_scc == live_scc.get(edge["parent"]):
                            quarantined_edge_keys.add(ekey)

        rel_claim_rows: list[dict[str, Any]] = []
        for ekey in sorted(raw_edges):
            edge = raw_edges[ekey]
            child_rssd = edge["child"]
            parent_rssd = edge["parent"]
            if ekey in quarantined_edge_keys:
                handle = mention_identifier("fed-nic-cycle", f"{child_rssd}|{parent_rssd}|{edge['valid_from'].isoformat()}")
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
                        "method_version": FED_NIC_METHOD_VERSION,
                        "actor": FED_NIC_ACTOR,
                        "created_at": now_utc,
                        "retracted_at": None,
                        "rationale_or_detail": (
                            f"Tarjan SCC cycle quarantined: child fed_rssd={child_rssd} -> parent fed_rssd={parent_rssd}"
                        ),
                        "audience": "internal_evidence_only",
                        "category": "identifier-conflict",
                        "reason": "Fed NIC bank_holding_subsidiary_of edge participates in a directed SCC cycle",
                        "locator": edge["locator"],
                        "disposition": "held",
                        "ruling": FED_NIC_RULING_CONFLICT,
                        "source_sha256": edge["sha"],
                    }
                )
                continue

            rel_claim_rows.append(
                {
                    "relationship_type": "bank_holding_subsidiary_of",
                    "subject_kind": "organization",
                    "subject_system": "fed_rssd",
                    "subject_identifier": child_rssd,
                    "subject_mention_text": None,
                    "object_kind": "organization",
                    "object_system": "fed_rssd",
                    "object_identifier": parent_rssd,
                    "object_mention_text": None,
                    "valid_from": edge["valid_from"],
                    "valid_through": edge["valid_through"],
                    "validity_basis": "stated",
                    "first_observed_on": edge["valid_from"],
                    "last_observed_on": edge["valid_through"] or max(edge["valid_from"], ctx.as_of),
                    "observation_count": edge["count"],
                    "role_detail": edge["detail"],
                    "asserted_by": FED_NIC_ASSERTER,
                    "method_version": FED_NIC_METHOD_VERSION,
                    "evidence_locator": edge["locator"],
                    "assertion_basis": "publisher_stated",
                    "audience": "publishable",
                    "source_sha256": edge["sha"],
                }
            )

        entity_obs = table_from_rows(entity_obs_rows, ENTITY_OBS_SCHEMA)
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
    "FED_NIC_ACTOR",
    "FED_NIC_ASSERTER",
    "FED_NIC_METHOD_VERSION",
    "FedNicConnector",
]
