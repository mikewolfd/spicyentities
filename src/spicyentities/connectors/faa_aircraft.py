"""Declarative Wave 3B connector for FAA ReleasableAircraft Registry (``MASTER.txt``).

Reads ``MASTER.txt`` ONLY from the official FAA Civil Aviation Registry
``ReleasableAircraft.zip`` archive (or a standalone ``MASTER.txt`` file),
enforcing strict privacy and non-merge-key invariants:

1. **Strict corporate/government registrant allowlist:** admits ONLY rows with
   ``TRIM("TYPE REGISTRANT") IN ('3', '5', '7', '8')`` (Corporation,
   Government, LLC, Non-Citizen Corporation). Explicitly drops ``'1'``
   (Individual), ``'2'`` (Partnership), ``'4'`` (Co-Owned), ``'9'``
   (Non-Citizen Co-Owned), blank ``''``, and any unknown code.
2. **Fail-closed refusal of non-public/uncategorized FAA files:** explicitly
   refuses ``DEREG.txt``, ``RESERVED.txt``, and ``DEALER.txt`` on input pin
   keys, paths, or direct helper calls.
3. **Strict PII column stripping:** ``STREET``, ``STREET2``, and
   ``OTHER NAMES(1..5)`` are never read or emitted into any public or
   review-queue output.
4. **Hard non-merge-key asset attribute:** ``faa_n_number`` is emitted strictly
   as a secondary ``id_claim`` (``is_primary=False``) attached to corroborated
   active publishable organizations (``sec``, ``sam``, ``lei``, ``state_charter``,
   ``federal_agencies``); zero individuals or aircraft are minted into
   ``entity_obs``.
"""

from __future__ import annotations

import csv
import io
import re
import sys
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
    load_federal_agency_index,
    resolve_federal_agency_anchor,
)
from spicyentities.connectors._io import (
    clean_text,
    compact_json,
    open_bounded_duckdb,
    parse_iso_date,
    register_parquet_view,
    table_from_rows,
)
from spicyentities.connectors._wave3b_zip import (
    open_zip_member_bounded_text,
    validate_local_path,
    validate_zip_archive,
)
from spicyentities.names import normalize_name
from spicyentities.relationships import mention_identifier

FAA_AIRCRAFT_METHOD_VERSION = "faa-aircraft-connector@1.0"
FAA_AIRCRAFT_ACTOR = "connector:faa-aircraft"
FAA_RULING_UNCORROBORATED = "e3-s13-held"

ALLOWED_TYPE_REGISTRANTS: frozenset[str] = frozenset({"3", "5", "7", "8"})
DROPPED_TYPE_REGISTRANTS: frozenset[str] = frozenset({"1", "2", "4", "9", ""})
TYPE_REGISTRANT_LABELS: Mapping[str, str] = {
    "3": "corporation",
    "5": "government",
    "7": "llc",
    "8": "non_citizen_corporation",
}

REFUSED_FAA_FILES: frozenset[str] = frozenset(
    {"dereg.txt", "reserved.txt", "dealer.txt"}
)
STRIPPED_FAA_PII_COLUMNS: frozenset[str] = frozenset(
    {
        "STREET",
        "STREET2",
        "OTHER NAMES(1)",
        "OTHER NAMES(2)",
        "OTHER NAMES(3)",
        "OTHER NAMES(4)",
        "OTHER NAMES(5)",
    }
)
ALLOWED_FAA_MASTER_COLUMNS: tuple[str, ...] = (
    "N-NUMBER",
    "MFR MDL CODE",
    "YEAR MFR",
    "TYPE REGISTRANT",
    "NAME",
    "CITY",
    "STATE",
    "COUNTRY",
    "LAST ACTION DATE",
    "CERT ISSUE DATE",
    "EXPIRATION DATE",
    "STATUS CODE",
    "UNIQUE ID",
)

FAA_N_NUMBER_RE = re.compile(
    r"^N?[1-9](?:[0-9]{0,4}|[0-9]{0,3}[A-HJ-NP-Z]|[0-9]{0,2}[A-HJ-NP-Z]{2})$"
)
_STATE_2_RE = re.compile(r"^[A-Z]{2}$")
_MIN_FAA_DATE = date(1903, 1, 1)
_MAX_FAA_DATE = date(2100, 12, 31)
_CSV_FIELD_SIZE_LIMIT = min(sys.maxsize, 10 * 1024 * 1024)


def _ensure_csv_field_size_limit() -> None:
    if csv.field_size_limit() < _CSV_FIELD_SIZE_LIMIT:
        csv.field_size_limit(_CSV_FIELD_SIZE_LIMIT)


_ensure_csv_field_size_limit()


def _assert_not_refused_faa_source(name_or_path: str, *, label: str, basename_only: bool = True) -> None:
    """Refuse DEREG/RESERVED/DEALER strictly on pin keys, filenames, or archive member names."""
    target = Path(name_or_path.strip()).name.lower() if basename_only else name_or_path.strip().lower()
    if target in REFUSED_FAA_FILES:
        raise ValueError(
            f"FaaAircraftConnector refuses {target!r} ({label}): "
            "DEREG.txt, RESERVED.txt, and DEALER.txt are permanently excluded from public entity ingestion"
        )
    for stem in ("dereg", "reserved", "dealer"):
        if re.search(rf"(?:^|[/_.-]){stem}(?:\.txt)?(?:$|[/_.-])", target):
            raise ValueError(
                f"FaaAircraftConnector refuses forbidden FAA dataset {name_or_path!r} ({label}): "
                "only MASTER.txt from ReleasableAircraft.zip is permitted"
            )


def normalize_faa_n_number(raw: object) -> str | None:
    """Normalize an FAA civil aircraft N-number (canonical ``N`` prefix) and validate RefSpec grammar."""
    text = clean_text(raw).upper().replace(" ", "")
    if not text:
        return None
    if not text.startswith("N"):
        text = f"N{text}"
    if not FAA_N_NUMBER_RE.fullmatch(text):
        return None
    return text


def _parse_faa_yyyymmdd(raw: object) -> date | None:
    return parse_iso_date(
        raw,
        allow_compact_yyyymmdd=True,
        min_date=_MIN_FAA_DATE,
        max_date=_MAX_FAA_DATE,
    )


def _iter_master_csv_rows(
    stream: io.TextIOBase,
    stats: dict[str, int],
) -> Iterator[dict[str, str]]:
    """Yield allowlisted, PII-stripped corporate/government rows from an FAA ``MASTER.txt`` stream."""
    _ensure_csv_field_size_limit()
    reader = csv.reader(stream)
    raw_header = next(reader, None)
    if not raw_header:
        return
    header = [clean_text(col).upper() for col in raw_header]
    col_idx = {name: idx for idx, name in enumerate(header) if name}

    # Fail-closed check: DEREG.txt lacks TYPE REGISTRANT altogether.
    if "TYPE REGISTRANT" not in col_idx or "N-NUMBER" not in col_idx or "NAME" not in col_idx:
        raise ValueError(
            "FAA input is missing required MASTER.txt columns ('N-NUMBER', 'TYPE REGISTRANT', 'NAME'); "
            "refusing uncategorized or non-MASTER file fail-closed"
        )

    # Bind ONLY allowlisted column indices; STREET, STREET2, OTHER NAMES(1..5) are never indexed.
    allowed_indices: list[tuple[str, int]] = [
        (col, col_idx[col])
        for col in ALLOWED_FAA_MASTER_COLUMNS
        if col in col_idx and col not in STRIPPED_FAA_PII_COLUMNS
    ]
    tr_pos = col_idx["TYPE REGISTRANT"]

    for row in reader:
        stats["total_rows"] = stats.get("total_rows", 0) + 1
        if len(row) <= tr_pos:
            stats["dropped_blank"] = stats.get("dropped_blank", 0) + 1
            continue
        tr = clean_text(row[tr_pos])
        if tr not in ALLOWED_TYPE_REGISTRANTS:
            stats["dropped_non_corporate"] = stats.get("dropped_non_corporate", 0) + 1
            if tr == "1":
                stats["dropped_individual"] = stats.get("dropped_individual", 0) + 1
            elif tr == "2":
                stats["dropped_partnership"] = stats.get("dropped_partnership", 0) + 1
            elif tr == "4":
                stats["dropped_co_owned"] = stats.get("dropped_co_owned", 0) + 1
            elif tr == "9":
                stats["dropped_non_citizen_co_owned"] = (
                    stats.get("dropped_non_citizen_co_owned", 0) + 1
                )
            else:
                stats["dropped_blank"] = stats.get("dropped_blank", 0) + 1
            continue

        record: dict[str, str] = {}
        for col_name, idx in allowed_indices:
            record[col_name] = clean_text(row[idx]) if idx < len(row) else ""
        stats["admitted_rows"] = stats.get("admitted_rows", 0) + 1
        yield record


def iter_faa_master_records(
    source_path: Path | str,
    *,
    stats: dict[str, int] | None = None,
) -> Iterator[dict[str, str]]:
    """Read allowlisted corporate/government records from ``ReleasableAircraft.zip``, a directory, or ``MASTER.txt``.

    Refuses ``DEREG.txt``, ``RESERVED.txt``, ``DEALER.txt``, symlinks, remote URIs, and ZIP bombs fail-closed.
    """
    path = validate_local_path(source_path, label="faa_aircraft")
    _assert_not_refused_faa_source(path.name, label="source_path", basename_only=True)
    sink = stats if stats is not None else {}

    if path.is_dir():
        master_file = next(
            (
                child
                for child in sorted(path.iterdir())
                if child.name.lower() == "master.txt"
            ),
            None,
        )
        if master_file is None:
            raise FileNotFoundError(f"MASTER.txt not found inside directory: {path}")
        if master_file.is_symlink() or not master_file.is_file():
            raise ValueError(f"Refusing symlink or non-file MASTER.txt: {master_file}")
        with master_file.open("r", encoding="utf-8-sig", errors="replace", newline="") as handle:
            yield from _iter_master_csv_rows(handle, sink)
        return

    if not path.is_file():
        raise FileNotFoundError(f"FAA input file missing: {path}")

    if zipfile.is_zipfile(path):
        with zipfile.ZipFile(path, "r") as zf:
            infos = validate_zip_archive(zf, label=f"faa_aircraft:{path.name}")
            master_info = next(
                (
                    info
                    for info in infos
                    if not info.is_dir() and Path(info.filename).name.lower() == "master.txt"
                ),
                None,
            )
            if master_info is None:
                raise ValueError(
                    f"ReleasableAircraft ZIP archive {path.name!r} does not contain MASTER.txt"
                )
            with open_zip_member_bounded_text(
                zf, master_info, label=f"faa_aircraft:{path.name}"
            ) as text_stream:
                yield from _iter_master_csv_rows(text_stream, sink)
        return

    with path.open("r", encoding="utf-8-sig", errors="replace", newline="") as handle:
        yield from _iter_master_csv_rows(handle, sink)


def _build_faa_label_probe_sql(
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
              AND {l_ckey_sql} IN (SELECT k FROM faa_ckeys)
        ),
        ids_resolved AS (
            SELECT {id_resolved_org} AS resolved_org_id,
                   i.source_system, i.source_identifier
            FROM b_ids AS i
            {id_redir_join}
            WHERE i.entity_kind = 'organization'
              AND i.is_primary = TRUE
              AND i.source_system IN ('sec', 'sam', 'lei', 'state_charter')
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


def _probe_base_orgs_for_faa(
    base_tables: Mapping[str, Path],
    *,
    as_of: date,
    cand_ckeys: set[str],
) -> tuple[
    dict[str, list[tuple[str, str, str, str]]],
    dict[tuple[str, str], list[tuple[str, str, str]]],
    set[tuple[str, str]],
    dict[tuple[str, str], str],
    dict[str, set[str]],
]:
    """Semi-join candidate FAA corporate/gov names against active publishable base organizations."""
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
        return {}, {}, set(), {}, {}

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

        base_n_num_owners: dict[str, set[str]] = {}
        for sid_raw, oid_raw in con.execute(
            f"""
            SELECT DISTINCT i.source_identifier, {resolved_org} AS org_id
            FROM b_ids AS i
            {redir_join}
            WHERE i.entity_kind = 'organization'
              AND i.source_system = 'faa_n_number'
              AND i.source_identifier IS NOT NULL
              AND i.org_id IS NOT NULL
            """
        ).fetchall():
            base_n_num_owners.setdefault(str(sid_raw), set()).add(str(oid_raw))

        fa_anchor_oids: dict[tuple[str, str], set[str]] = {}
        for oid_raw, sid_raw in con.execute(
            f"""
            SELECT DISTINCT o.org_id, i.source_identifier
            FROM b_ids AS i
            {redir_join}
            JOIN b_orgs AS o ON o.org_id = {resolved_org}
            WHERE i.entity_kind = 'organization'
              AND i.is_primary = TRUE
              AND i.source_system = 'federal_agencies'
              AND o.status IN ('active', 'inactive')
              AND o.audience = 'publishable'
              {aud_sql} {vf_sql} {vt_sql}
            """
        ).fetchall():
            if sid_raw:
                fa_anchor_oids.setdefault(("federal_agencies", str(sid_raw)), set()).add(
                    str(oid_raw)
                )

        base_fa_anchor_to_oid: dict[tuple[str, str], str] = {
            key: next(iter(oids))
            for key, oids in fa_anchor_oids.items()
            if len(oids) == 1
        }
        base_fa_anchors: set[tuple[str, str]] = set(base_fa_anchor_to_oid)

        if not cand_ckeys:
            return {}, {}, base_fa_anchors, base_fa_anchor_to_oid, base_n_num_owners

        con.register(
            "faa_ckeys",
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
              AND i.source_system IN ('sec', 'sam', 'lei', 'state_charter')
              {aud_sql} {vf_sql} {vt_sql}
              AND {o_ckey_sql} IN (SELECT k FROM faa_ckeys)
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
            label_sql = _build_faa_label_probe_sql(
                has_redirects=bool(redir_join),
                aud_sql=aud_sql,
                vf_sql=vf_sql,
                vt_sql=vt_sql,
            )
            for oid_raw, lbl, st_raw, ssys_raw, sid_raw in con.execute(label_sql).fetchall():
                _add(str(lbl or ""), str(oid_raw), str(ssys_raw), str(sid_raw), str(st_raw or ""))

        return by_ckey, by_ckey_state, base_fa_anchors, base_fa_anchor_to_oid, base_n_num_owners
    finally:
        con.close()


def _resolve_faa_org_anchor(
    name: str,
    state: str | None,
    type_registrant: str,
    *,
    by_ckey: Mapping[str, list[tuple[str, str, str, str]]],
    by_ckey_state: Mapping[tuple[str, str], list[tuple[str, str, str]]],
    base_fa_anchors: set[tuple[str, str]],
    base_fa_anchor_to_oid: Mapping[tuple[str, str], str],
    fa_index: Any,
) -> tuple[str, tuple[str, str], str] | None:
    """Resolve an admitted FAA corporate/government registrant strictly via corroborated non-merge-safe anchors."""
    if type_registrant == "5" and base_fa_anchors:
        fa_hit = resolve_federal_agency_anchor(
            [name],
            index=fa_index,
            base_anchors=base_fa_anchors,
            has_base=True,
            allow_oig_parent=False,
            allow_eop_suboffice_strip=False,
            allow_legislative_judicial=False,
        )
        if fa_hit is not None and fa_hit[0] == "federal_agencies":
            fa_oid = base_fa_anchor_to_oid.get(fa_hit)
            if fa_oid is not None:
                return fa_oid, fa_hit, "exact_federal_agency"

    ckey = corp_match_key(name)
    if not ckey:
        return None

    if state:
        st_hits = by_ckey_state.get((ckey, state), [])
        for tier_sys, mode in (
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

    if is_safe_corporate_match_name(name):
        all_hits = by_ckey.get(ckey, [])
        for tier_sys, mode in (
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
class FaaAircraftConnector:
    """Declarative Wave 3B connector for FAA ReleasableAircraft corporate/government registrations."""

    name: str = "faa_aircraft"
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
                "Reads FAA ReleasableAircraft MASTER.txt ONLY with strict allowlist "
                "TYPE REGISTRANT IN ('3','5','7','8'); drops Individuals/Partnerships/Co-Owned/Blank; "
                "refuses DEREG.txt/RESERVED.txt/DEALER.txt fail-closed; strips STREET, STREET2, and "
                "OTHER NAMES(1..5); emits faa_n_number strictly as a non-primary NON_MERGE_KEY_SYSTEMS attribute."
            ),
        )
    )
    raw_visual_review_ref: RawVisualReviewRef = field(
        default_factory=lambda: RawVisualReviewRef(
            ticket_id="ss-57ph",
            review_doc_path="artifacts/spicyentities-v73-visual-reviews/wave3b/01-faa-aircraft.md",
            original_path="artifacts/spicyentities-seed-v73-inputs/chrome_beta_20261224/ReleasableAircraft.zip",
            original_sha256="732c1af6c1c6415c826aba56d9b1182179e333da3ce2a01b7db32459fd83c8c3",
            locator_or_page="MASTER.txt#L1,L2,L3,L8,L15,L136,L296,L470,L1374,L25193",
            viewed_image_path="artifacts/spicyentities-v73-visual-reviews/wave3b/images/01_faa_aircraft.png",
            sample_limits=(
                "Verified all 320,193 MASTER.txt rows (159,826 admitted across TYPE '3','5','7','8' with 100% "
                "faa-n-number grammar pass; 160,367 dropped across '1','2','4','9',''); visually inspected all 9 "
                "TYPE REGISTRANT classes and refused DEREG.txt/RESERVED.txt/DEALER.txt."
            ),
            disposition="corrected",
        )
    )
    lineage_entry_ref: str = "evaluation/lineage.md#faa-releasable-aircraft"
    identifier_systems: tuple[str, ...] = (
        "faa_n_number",
        "sam",
        "sec",
        "lei",
        "state_charter",
        "federal_agencies",
    )
    relationship_types: tuple[str, ...] = ()
    asserters: tuple[str, ...] = ()

    def extract(self, ctx: ConnectorContext) -> ConnectorOutput:
        """Extract corroborated ``faa_n_number`` secondary ``id_claim`` rows with zero PII leaks."""
        for pin_key, pin_obj in ctx.input_pins.items():
            _assert_not_refused_faa_source(pin_key, label="input_pins key", basename_only=False)
            _assert_not_refused_faa_source(
                Path(str(pin_obj.path)).name,
                label=f"input_pins[{pin_key!r}].path",
                basename_only=True,
            )

        pin: ConnectorInputPin | None = (
            ctx.input_pins.get("faa_releasable_aircraft")
            or ctx.input_pins.get("faa_aircraft_master")
        )
        if pin is None:
            raise ValueError(
                "FaaAircraftConnector requires pinned input 'faa_releasable_aircraft' "
                "(or 'faa_aircraft_master') in ctx.input_pins"
            )

        local_path = validate_local_path(pin.path, label="faa_aircraft")
        pin_sha, _ = verify_input_pin(pin)
        now_utc = datetime(ctx.as_of.year, ctx.as_of.month, ctx.as_of.day, tzinfo=UTC)

        stats: dict[str, int] = {}
        admitted_rows: list[dict[str, str]] = []
        cand_ckeys: set[str] = set()
        for rec in iter_faa_master_records(local_path, stats=stats):
            n_num = normalize_faa_n_number(rec.get("N-NUMBER"))
            name = clean_text(rec.get("NAME"))
            if not n_num or not name:
                continue
            rec["_n_number"] = n_num
            rec["_name"] = name
            admitted_rows.append(rec)
            ckey = corp_match_key(name)
            if ckey:
                cand_ckeys.add(ckey)

        by_ckey, by_ckey_state, base_fa_anchors, base_fa_anchor_to_oid, base_n_num_owners = (
            _probe_base_orgs_for_faa(
                ctx.base_tables, as_of=ctx.as_of, cand_ckeys=cand_ckeys
            )
        )
        fa_index = load_federal_agency_index(ctx.base_tables)

        id_claim_rows: list[dict[str, Any]] = []
        seen_claims: set[str] = set()
        pending_id_claims: list[tuple[str, str, str, str, date | None, date | None, str, str]] = []
        batch_n_oids: dict[str, set[str]] = {}
        jq_rows: list[dict[str, Any]] = []
        queued_mentions: set[str] = set()

        for rec in admitted_rows:
            n_num = rec["_n_number"]
            name = rec["_name"]
            tr = rec.get("TYPE REGISTRANT", "")
            st_raw = clean_text(rec.get("STATE")).upper()
            state = st_raw if _STATE_2_RE.fullmatch(st_raw) else None
            uid = clean_text(rec.get("UNIQUE ID"))
            cert_date = _parse_faa_yyyymmdd(rec.get("CERT ISSUE DATE"))
            exp_date = _parse_faa_yyyymmdd(rec.get("EXPIRATION DATE"))
            if cert_date is not None and exp_date is not None and exp_date < cert_date:
                exp_date = None

            resolved = _resolve_faa_org_anchor(
                name,
                state,
                tr,
                by_ckey=by_ckey,
                by_ckey_state=by_ckey_state,
                base_fa_anchors=base_fa_anchors,
                base_fa_anchor_to_oid=base_fa_anchor_to_oid,
                fa_index=fa_index,
            )
            loc_meta: dict[str, Any] = {
                "n_number": n_num,
                "type_registrant": tr,
                "registrant_class": TYPE_REGISTRANT_LABELS[tr],
            }
            if uid:
                loc_meta["unique_id"] = uid
            if state:
                loc_meta["state"] = state

            if resolved is not None:
                oid, (anc_sys, anc_id), mode = resolved
                loc_meta["corroboration"] = mode
                ev_loc = (
                    f"faa:releasable_aircraft_master@sha256:{pin_sha}"
                    f"#{compact_json(loc_meta)}"
                )
                grade = "E2" if mode == "exact_federal_agency" else "E3"
                batch_n_oids.setdefault(n_num, set()).add(oid)
                pending_id_claims.append(
                    (oid, anc_sys, anc_id, n_num, cert_date, exp_date, grade, ev_loc)
                )
            else:
                norm = normalize_name(name)
                if not norm:
                    continue
                mention_id = mention_identifier("faa-registrant", f"{norm}|{state or ''}")
                if mention_id not in queued_mentions:
                    queued_mentions.add(mention_id)
                    jq_rows.append(
                        {
                            "record_kind": "review_queue",
                            "entity_kind": "organization",
                            "left_source_system": "org_mention",
                            "left_source_identifier": mention_id,
                            "right_source_system": None,
                            "right_source_identifier": None,
                            "verdict_or_proposed": "held",
                            "evidence_grade": None,
                            "method_version": FAA_AIRCRAFT_METHOD_VERSION,
                            "actor": FAA_AIRCRAFT_ACTOR,
                            "created_at": now_utc,
                            "retracted_at": None,
                            "rationale_or_detail": (
                                f"Admitted FAA corporate/gov registrant={name!r} "
                                f"(type={tr}, state={state or ''}, sample_n={n_num}) lacks "
                                "corroborated base org match; held without minting"
                            ),
                            "audience": "internal_evidence_only",
                            "category": "faa-aircraft-registrant-uncorroborated",
                            "reason": "admitted FAA corporate/gov registrant lacks corroborated base organization anchor",
                            "locator": (
                                f"faa:releasable_aircraft_master@sha256:{pin_sha}"
                                f"#{compact_json(loc_meta)}"
                            ),
                            "disposition": "held",
                            "ruling": FAA_RULING_UNCORROBORATED,
                            "source_sha256": pin_sha,
                        }
                    )

        # Emit secondary faa_n_number id_claims ONLY when 1-entity unique in-batch AND absent from base_identifiers!
        # Sort by (n_num, grade, anchor_sys, anchor_id, ev_loc) so E2 exact_federal_agency is preferred deterministically.
        for _oid, anc_sys, anc_id, n_num, c_dt, e_dt, grade, ev_loc in sorted(
            pending_id_claims, key=lambda item: (item[3], item[6], item[1], item[2], item[7])
        ):
            if len(batch_n_oids.get(n_num, ())) > 1:
                continue
            if base_n_num_owners.get(n_num):
                continue
            if n_num in seen_claims:
                continue
            seen_claims.add(n_num)
            id_claim_rows.append(
                {
                    "entity_kind": "organization",
                    "anchor_system": anc_sys,
                    "anchor_identifier": anc_id,
                    "source_system": "faa_n_number",
                    "source_identifier": n_num,
                    "is_primary": False,
                    "valid_from": c_dt,
                    "valid_through": e_dt,
                    "audience": "publishable",
                    "evidence_grade": grade,
                    "method_version": FAA_AIRCRAFT_METHOD_VERSION,
                    "source_sha256": pin_sha,
                    "evidence_locator": ev_loc,
                }
            )

        id_claim_rows.sort(
            key=lambda r: (r["anchor_system"], r["anchor_identifier"], r["source_identifier"])
        )
        jq_rows.sort(key=lambda r: (r["left_source_identifier"], r["locator"]))

        out = ConnectorOutput(
            entity_obs=ENTITY_OBS_SCHEMA.empty_table(),
            id_claim=table_from_rows(id_claim_rows, ID_CLAIM_SCHEMA),
            rel_claim=REL_CLAIM_SCHEMA.empty_table(),
            label_claim=LABEL_CLAIM_SCHEMA.empty_table(),
            judgement_or_queue=table_from_rows(jq_rows, JUDGEMENT_OR_QUEUE_SCHEMA),
            source_pins=(pin,),
        )
        validate_arrow_table_schema(out.entity_obs, ENTITY_OBS_SCHEMA, label="faa_aircraft.entity_obs")
        validate_arrow_table_schema(out.id_claim, ID_CLAIM_SCHEMA, label="faa_aircraft.id_claim")
        validate_arrow_table_schema(out.rel_claim, REL_CLAIM_SCHEMA, label="faa_aircraft.rel_claim")
        validate_arrow_table_schema(out.label_claim, LABEL_CLAIM_SCHEMA, label="faa_aircraft.label_claim")
        validate_arrow_table_schema(
            out.judgement_or_queue,
            JUDGEMENT_OR_QUEUE_SCHEMA,
            label="faa_aircraft.judgement_or_queue",
        )
        return out


__all__ = [
    "ALLOWED_FAA_MASTER_COLUMNS",
    "ALLOWED_TYPE_REGISTRANTS",
    "DROPPED_TYPE_REGISTRANTS",
    "FAA_AIRCRAFT_METHOD_VERSION",
    "FAA_N_NUMBER_RE",
    "REFUSED_FAA_FILES",
    "STRIPPED_FAA_PII_COLUMNS",
    "FaaAircraftConnector",
    "iter_faa_master_records",
    "normalize_faa_n_number",
]
