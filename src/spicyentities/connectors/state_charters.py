"""Declarative Wave 4A connectors for U.S. State Business Charters (Tier-2 ref_org) & optional Enclave.

Hard invariants:
1. **100% Tier-2 Reference Identity (ZERO Tier-1 Ledger Bloat):**
   Every uncorroborated state charter emits ``entity_obs`` with ``mint_tier = 'tier2_ref'``,
   ``entity_kind = 'organization'``, ``anchor_system = 'state_charter'``,
   ``role_or_kind = 'state_registered_entity'``, deterministically addressed as
   ``ref_org:<16-hex>`` via ``ledger.mint_reference_id('organization', 'state_charter', ...)``.
2. **Strict Natural-Person Privacy Wall (``guard:state-charter-no-private-individuals``):**
   ZERO natural-person LLC members, officers, directors, or organizers ever enter
   ``entity_obs``, ``id_claim``, ``rel_claim``, or ``judgement_or_queue``.
3. **Statutory-Agent & Mail-Drop Hard Wall (``guard:no-registered-agent-merge``):**
   NEVER merges or links charters on registered agent name or shared commercial/mail-drop
   address. Loads pinned ``state_statutory_agent_stoplist.parquet`` (or mines dynamic ``>20``
   fanout in DuckDB directly over the input charters) via ``statutory_agent_stoplist``.
4. **Corporate-Only Manager Edges with Tarjan SCC Cycle Protection:**
   Emits ``state_corporate_manager_of`` (``state_charter -> state_charter``,
   ``asserted_by = 'state-charter:corporate-officers'``) ONLY when:
   (a) manager passes the corporate-entity allowlist AND ``spicy_docs_persons`` does NOT
       classify it as a natural person,
   (b) manager is NOT on ``statutory_agent_stoplist``,
   (c) manager resolves uniquely to an active ``state_charter`` in the declared jurisdiction,
   (d) edge does NOT participate in a directed Tarjan SCC cycle (cyclic edges are quarantined
       to ``review_queue`` while acyclic inter-SCC bridges are preserved!).
5. **Strict Spine Corroboration via GLEIF State RA Code Only:**
   Corroborates onto Tier-1 spine orgs ONLY via exact ``gleif_ra_entity`` matching the state
   Secretary of State RA code (e.g. ``RA000600`` CT, ``RA000599`` CO, ``RA000603`` FL,
   ``RA000628`` NY, etc.) + matching normalized legal name + active charter status into
   ``judgement_or_queue`` (never bare name, never registered agent, never shared address!).
6. **Optional Enclave Isolation:**
   ``OpenDataFoundationEnclaveConnector`` carries ``export_tier = 'enclave_only'`` and is
   refused fail-closed unless ``EngineOptions.include_enclave_sources = True``.
"""

from __future__ import annotations

import json
import os
import re
import tempfile
from collections.abc import Mapping
from dataclasses import dataclass, field
from datetime import UTC, date, datetime
from hashlib import sha256
from pathlib import Path
from typing import Any, ClassVar
from uuid import uuid4

import duckdb
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq
import spicy_docs_persons as sdp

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
    stream_file_sha256_and_size,
    validate_arrow_table_schema,
    verify_input_pin,
)
from spicyentities.connectors._io import (
    clean_text as _clean_text,
)
from spicyentities.connectors._io import (
    compact_json as _compact_json,
)
from spicyentities.connectors._io import (
    open_bounded_duckdb as _open_duckdb,
)
from spicyentities.connectors._io import (
    parse_iso_date,
    register_parquet_view,
)
from spicyentities.connectors._io import (
    table_from_rows as _table_from_rows,
)
from spicyentities.connectors.ror_rels import tarjan_scc_cycle_map
from spicyentities.names import normalize_name, normalized_sql, registered_key
from spicyentities.relationships import mention_identifier
from spicyentities.statutory_agent_stoplist import (
    FANOUT_THRESHOLD,
    StoplistLookup,
    load_stoplist_parquet,
    normalize_agent_name,
)

STATE_CHARTERS_METHOD_VERSION = "state-charters-connector@1.0"
STATE_CHARTERS_ACTOR = "connector:state-charters"
STATE_CHARTERS_ASSERTER = "state-charter:corporate-officers"
STATE_CHARTERS_MERGERS_ASSERTER = "state-charter:mergers"
STATE_CHARTERS_ENCLAVE_METHOD_VERSION = "odf-state-charters-enclave@1.0"

RULING_AGENT_COLLISION = "state-charter-agent-collision-held"
RULING_MANAGER_AMBIGUOUS = "state-charter-manager-ambiguous-held"
RULING_MANAGER_CYCLE = "state-charter-manager-cycle-held"
RULING_MERGER_CYCLE = "state-charter-merger-cycle-held"

STATE_CHARTER_ID_RE = re.compile(r"^US-[A-Z]{2}\|[A-Za-z0-9._-]{1,64}$")
FLOAT_COERCED_CHARTER_RE = re.compile(r"^US-[A-Z]{2}\|[0-9]+\.0+$")
_BIDI_AND_WS_RE = re.compile(r"[\u200e\u200f\u202a-\u202e\u2066-\u2069\ufeff\s]+")
_REMOTE_URI_RE = re.compile(r"(?i)^\s*(?:[a-z][a-z0-9+.-]+://|(?:md|motherduck):)")
_SYSTEM_SYMLINK_ROOTS: frozenset[Path] = frozenset({Path("/var"), Path("/tmp"), Path("/etc")})

RING2_STATE_CHARTERS_REF_FILENAME = "state-charters-ref.parquet"
RING2_STATE_CHARTERS_MANIFEST_FILENAME = "ring2-manifest.json"
RING2_STATE_CHARTERS_STATS_FILENAME = "state_charters_ring2_stats.json"
RING2_STATE_CHARTERS_MANIFEST_SCHEMA_VERSION = "spicyentities.ring2_state_charters_ref.v1"

# External Ring-2 reference Parquet schema (matching irs-exempt-organizations-ref pattern:
# zero org_id / person_id / Tier-1 or Tier-2 entity IDs, zero statutory-agent merge flags,
# full native charter identifiers + normalized_name + reopenable source_locator + source_sha256).
RING2_STATE_CHARTERS_REF_SCHEMA: pa.Schema = pa.schema(
    [
        pa.field("state_charter_id", pa.string(), nullable=False),
        pa.field("jurisdiction", pa.string(), nullable=False),
        pa.field("charter_number_raw", pa.string(), nullable=False),
        pa.field("charter_number_match", pa.string(), nullable=False),
        pa.field("legal_name", pa.string(), nullable=False),
        pa.field("normalized_name", pa.string(), nullable=False),
        pa.field("status_norm", pa.string(), nullable=False),
        pa.field("status_raw", pa.string(), nullable=True),
        pa.field("state", pa.string(), nullable=True),
        pa.field("country", pa.string(), nullable=False),
        pa.field("formation_date", pa.date32(), nullable=True),
        pa.field("dissolution_date", pa.date32(), nullable=True),
        pa.field("release_date", pa.date32(), nullable=True),
        pa.field("source_locator", pa.string(), nullable=False),
        pa.field("source_sha256", pa.string(), nullable=False),
    ]
)


def _validate_ring2_export_dir(raw_dir: object) -> Path:
    """Validate ``ring2_export_dir`` fail-closed: local Path/str, no remote URI, no symlinks."""
    if not isinstance(raw_dir, (Path, str)):
        raise ValueError(
            f"ring2_export_dir must be a Path or str, got {type(raw_dir).__name__}"
        )
    raw_str = str(raw_dir)
    if not raw_str.strip():
        raise ValueError("ring2_export_dir must be a non-empty local directory path")
    if _REMOTE_URI_RE.match(raw_str):
        raise ValueError(f"Refusing remote URI for ring2_export_dir: {raw_str!r}")
    target = Path(raw_str)
    if target.is_symlink():
        raise ValueError(f"Refusing symlink for ring2_export_dir: {target}")
    probe = target
    chain: list[Path] = []
    while True:
        chain.append(probe)
        parent = probe.parent
        if parent == probe:
            break
        probe = parent
    for candidate in reversed(chain):
        if candidate in _SYSTEM_SYMLINK_ROOTS:
            continue
        if candidate.is_symlink():
            raise ValueError(
                f"Refusing symlink ancestor component at {candidate} for ring2_export_dir: {target}"
            )
    if target.exists() and not target.is_dir():
        raise ValueError(
            f"ring2_export_dir exists and is not a directory: {target}"
        )
    return target


def _fsync_file(path: Path) -> None:
    """Flush file descriptors to stable storage before atomic ``os.replace``."""
    fd = os.open(path, os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def _write_ring2_state_charters_export(
    con: duckdb.DuckDBPyConnection,
    *,
    export_dir: Path,
    as_of: date,
    used_pins: list[ConnectorInputPin],
    total_dedup_charters: int,
    ring1_existing_in_base: int,
    ring1_corroborated_gleif: int,
    ring1_existing_cross_registry: int,
    ring1_standing_edge_participants: int,
    ring1_base_judged: int,
    ring1_preserved_total: int,
    ring1_entity_obs_emitted: int,
) -> dict[str, Any]:
    """Stream unlinked Ring-2 charters from DuckDB into ``export_dir`` (PID/UUID-scoped atomic writes, symlink-refused)."""
    validated_dir = _validate_ring2_export_dir(export_dir)
    validated_dir.mkdir(parents=True, exist_ok=True)
    # Re-verify directory itself was not swapped for a symlink.
    if validated_dir.is_symlink():
        raise ValueError(f"Refusing symlink for ring2_export_dir: {validated_dir}")

    nonce = f"{os.getpid()}.{uuid4().hex[:12]}"
    out_parquet = validated_dir / RING2_STATE_CHARTERS_REF_FILENAME
    tmp_parquet = validated_dir / f".{RING2_STATE_CHARTERS_REF_FILENAME}.{nonce}.tmp"
    out_manifest = validated_dir / RING2_STATE_CHARTERS_MANIFEST_FILENAME
    tmp_manifest = validated_dir / f".{RING2_STATE_CHARTERS_MANIFEST_FILENAME}.{nonce}.tmp"
    for p in (out_parquet, tmp_parquet, out_manifest, tmp_manifest):
        if p.is_symlink():
            raise ValueError(f"Refusing symlink inside ring2_export_dir: {p}")

    ring2_query = """
        SELECT
            dc.state_charter_id,
            dc.jurisdiction,
            dc.charter_number_raw,
            dc.charter_number_match,
            dc.legal_name,
            COALESCE(NULLIF(dc.norm_name, ''), lower(dc.legal_name)) AS normalized_name,
            dc.status_norm,
            dc.status_raw,
            CASE
                WHEN dc.jurisdiction LIKE 'US-%' AND length(dc.jurisdiction) = 5
                    THEN substr(dc.jurisdiction, 4, 2)
                ELSE NULL::VARCHAR
            END AS state,
            'US'::VARCHAR AS country,
            dc.formation_date,
            dc.dissolution_date,
            dc.release_date,
            concat(
                'spicy-regs:state_business_charters@sha256:',
                dc._pin_sha256,
                '#',
                CAST(json_object(
                    'jurisdiction', dc.jurisdiction,
                    'state_charter_id', dc.state_charter_id,
                    'status_norm', dc.status_norm
                ) AS VARCHAR)
            ) AS source_locator,
            dc._pin_sha256 AS source_sha256
        FROM dedup_charters AS dc
        ANTI JOIN ring1_kept_cids AS r1 ON r1.cid = dc.state_charter_id
        ORDER BY dc.state_charter_id ASC
    """

    ring2_exported_rows = 0
    try:
        reader = con.execute(ring2_query).to_arrow_reader(batch_size=100_000)
        with pq.ParquetWriter(
            tmp_parquet,
            RING2_STATE_CHARTERS_REF_SCHEMA,
            compression="zstd",
        ) as writer:
            for batch in reader:
                if batch.num_rows == 0:
                    continue
                tbl = pa.Table.from_batches([batch]).cast(
                    RING2_STATE_CHARTERS_REF_SCHEMA
                )
                writer.write_table(tbl)
                ring2_exported_rows += tbl.num_rows
            if ring2_exported_rows == 0:
                writer.write_table(RING2_STATE_CHARTERS_REF_SCHEMA.empty_table())
        _fsync_file(tmp_parquet)

        jur_counts = {
            str(jur): int(cnt)
            for jur, cnt in con.execute(
                """
                SELECT dc.jurisdiction, COUNT(*) AS cnt
                FROM dedup_charters AS dc
                ANTI JOIN ring1_kept_cids AS r1 ON r1.cid = dc.state_charter_id
                GROUP BY 1
                ORDER BY 1 ASC
                """
            ).fetchall()
        }
        pq_sha, pq_bytes = stream_file_sha256_and_size(tmp_parquet)
        manifest: dict[str, Any] = {
            "schema_version": RING2_STATE_CHARTERS_MANIFEST_SCHEMA_VERSION,
            "connector": "state_charters",
            "method_version": STATE_CHARTERS_METHOD_VERSION,
            "as_of": as_of.isoformat(),
            "linked_only_ring1": True,
            "ring2_export_skipped": False,
            "parquet_file": RING2_STATE_CHARTERS_REF_FILENAME,
            "parquet_sha256": pq_sha,
            "parquet_bytes": pq_bytes,
            "total_dedup_charters": total_dedup_charters,
            "ring1_preserved_total": ring1_preserved_total,
            "ring1_existing_in_base": ring1_existing_in_base,
            "ring1_corroborated_gleif": ring1_corroborated_gleif,
            "ring1_existing_cross_registry": ring1_existing_cross_registry,
            "ring1_standing_edge_participants": ring1_standing_edge_participants,
            "ring1_base_judged": ring1_base_judged,
            "ring1_entity_obs_emitted": ring1_entity_obs_emitted,
            "ring2_unlinked_exported": ring2_exported_rows,
            "jurisdiction_counts": jur_counts,
            "source_pins": [
                {
                    "system": p.system,
                    "scope": p.scope,
                    "sha256": p.sha256,
                    "observed_at": p.observed_at,
                }
                for p in used_pins
            ],
        }
        manifest_bytes = (
            json.dumps(manifest, indent=2, sort_keys=True) + "\n"
        ).encode("utf-8")
        with tmp_manifest.open("wb") as fh:
            fh.write(manifest_bytes)
            fh.flush()
            os.fsync(fh.fileno())

        # Re-verify neither target became a symlink before committing both temp files back-to-back.
        for p in (out_parquet, out_manifest):
            if p.is_symlink():
                raise ValueError(f"Refusing symlink inside ring2_export_dir: {p}")
        os.replace(tmp_parquet, out_parquet)
        os.replace(tmp_manifest, out_manifest)
    except BaseException:
        tmp_parquet.unlink(missing_ok=True)
        tmp_manifest.unlink(missing_ok=True)
        raise
    return manifest

# Official GLEIF Registration Authority codes for covered U.S. State Secretaries of State.
# Only exact <ra_code>|<jurisdiction>|<charter_number> matches in base entity_identifiers
# may corroborate a state charter onto an existing spine org (zero bare-number merges!).
# Verified against live GLEIF Level-1 lei_entities.parquet:
#   US-CO=RA000599, US-CT=RA000600, US-DE=RA000602, US-FL=RA000603, US-NY=RA000628,
#   US-OR=RA000631, US-PA=RA000632, US-TX=RA000637, US-VA=RA000639, US-WA=RA000641.
GLEIF_STATE_SOS_RA_CODES: Mapping[str, frozenset[str]] = {
    "US-CO": frozenset({"RA000599"}),
    "US-CT": frozenset({"RA000600"}),
    "US-DE": frozenset({"RA000602"}),
    "US-FL": frozenset({"RA000603"}),
    "US-IL": frozenset({"RA000608"}),
    "US-IN": frozenset({"RA000609"}),
    "US-NC": frozenset({"RA000621"}),
    "US-NY": frozenset({"RA000628"}),
    "US-OR": frozenset({"RA000631"}),
    "US-PA": frozenset({"RA000632"}),
    "US-TX": frozenset({"RA000637"}),
    "US-VA": frozenset({"RA000639"}),
    "US-WA": frozenset({"RA000641"}),
    "US-WI": frozenset({"RA000642"}),
}


def normalize_charter_number_for_gleif_match(jurisdiction: str, raw_id: object) -> str:
    """Normalize a state charter number solely for exact GLEIF state-SOS RA matching.

    Preserves raw charter IDs everywhere on output; normalizes Unicode bidi control chars
    (e.g. ``\\u202d``/``\\u202c`` in TX GLEIF records), Oregon hyphens (``000004-14`` ->
    ``00000414``), and pure-digit leading zero padding (e.g. TX 41-zero left-padding).
    """
    jur = _clean_text(jurisdiction).upper()
    cleaned = _BIDI_AND_WS_RE.sub("", _clean_text(raw_id)).upper()
    if not cleaned:
        return ""
    if jur == "US-OR":
        cleaned = cleaned.replace("-", "")
    if cleaned.isdigit():
        cleaned = cleaned.lstrip("0") or "0"
    return cleaned


def _sql_normalize_charter_match(jur_expr: str, raw_expr: str) -> str:
    """Exact DuckDB SQL twin of ``normalize_charter_number_for_gleif_match``."""
    bidi_chars = "\u200e\u200f\u202a-\u202e\u2066-\u2069\ufeff"
    stripped = (
        f"UPPER(regexp_replace(COALESCE(CAST({raw_expr} AS VARCHAR), ''), "
        f"'[{bidi_chars}\\s]+', '', 'g'))"
    )
    or_fixed = f"CASE WHEN {jur_expr} = 'US-OR' THEN replace({stripped}, '-', '') ELSE {stripped} END"
    return (
        f"CASE WHEN regexp_full_match({or_fixed}, '^[0-9]+$') "
        f"THEN COALESCE(NULLIF(ltrim({or_fixed}, '0'), ''), '0') "
        f"ELSE {or_fixed} END"
    )

# Strict unambiguous legal-entity designators ONLY (never broad commercial nouns that can appear
# in personal titles/surnames such as "Holdings, John", "Dr. Sarah Services", "Robert Services Jr.").
_UNAMBIGUOUS_CORP_DESIGNATORS: frozenset[str] = frozenset(
    {
        "LLC",
        "PLLC",
        "INC",
        "INCORPORATED",
        "CORP",
        "CORPORATION",
        "LP",
        "LLP",
        "LLLP",
        "LTD",
        "LIMITED",
        "PLC",
        "GMBH",
        "SARL",
        "BANCORP",
    }
)
_CONTEXTUAL_CORP_DESIGNATORS: frozenset[str] = frozenset(
    {
        "HOLDINGS",
        "HOLDING",
        "PARTNERS",
        "PARTNERSHIP",
        "ASSOCIATION",
        "ASSOCIATES",
        "VENTURES",
        "PROPERTIES",
        "ENTERPRISES",
        "INVESTMENTS",
        "INVESTMENT",
        "MANAGEMENT",
        "ADVISORS",
        "ADVISERS",
        "FOUNDATION",
        "INSTITUTE",
        "SOCIETY",
        "UNIVERSITY",
        "COOPERATIVE",
        "SYNDICATE",
        "SERVICES",
        "SOLUTIONS",
        "SYSTEMS",
        "TECHNOLOGIES",
        "INDUSTRIES",
        "INDUSTRIAL",
        "DEVELOPMENT",
        "REALTY",
        "FINANCIAL",
        "INSURANCE",
        "TRUST",
        "COMPANY",
        "CO",
        "GROUP",
        "CAPITAL",
        "FUND",
        "FUNDS",
        "BANK",
        "EQUITY",
        "OFFICE",
        "AGENCY",
    }
)
_INSTITUTIONAL_CONNECTORS: frozenset[str] = frozenset(
    {"OF", "NATIONAL", "FEDERAL", "STATE", "UNITED"}
)
_PERSONAL_SUFFIXES: frozenset[str] = frozenset(
    {
        "MR",
        "MRS",
        "MS",
        "MISS",
        "DR",
        "PROF",
        "REV",
        "HON",
        "JR",
        "SR",
        "II",
        "III",
        "IV",
        "ESQ",
        "MD",
        "PHD",
    }
)
_COMMA_PERSON_RE = re.compile(r"^[A-Z][A-Za-z'-]{1,30},\s+[A-Z][A-Za-z'. -]{1,40}$")
_MIN_PLAUSIBLE_CHARTER_DATE = date(1700, 1, 1)


def _register_parquet_literal(
    con: duckdb.DuckDBPyConnection, view_name: str, parquet_path: Path
) -> None:
    register_parquet_view(
        con, view_name, parquet_path, allow_dir=True, hive_partitioning=False
    )


def _parse_date(raw: object) -> date | None:
    return parse_iso_date(raw, min_date=_MIN_PLAUSIBLE_CHARTER_DATE)


def is_strictly_corporate_manager(raw_name: object) -> bool:
    """Return True strictly when ``raw_name`` passes corporate designator allowlist AND is NOT a natural person.

    Combines a strict legal-entity designator allowlist with ``spicy_docs_persons``
    natural-person checks so zero private LLC individual members/officers/organizers pass.
    """
    text = _clean_text(raw_name)
    if not text:
        return False

    collapsed = re.sub(
        r"\b(?:[A-Za-z]\.){2,}", lambda m: m.group(0).replace(".", ""), text.upper()
    )
    tokens = re.sub(r"[^A-Z0-9 ]+", " ", collapsed).split()
    if not tokens:
        return False
    token_set = set(tokens)

    # Strict unambiguous legal-entity designators ONLY (LLC, INC, CORP, LP, LLP, LTD, PLC, GMBH, SARL, BANCORP).
    if token_set & _UNAMBIGUOUS_CORP_DESIGNATORS:
        return True

    # Reject comma-formatted "LAST, FIRST" and personal titles/suffixes BEFORE broad commercial nouns!
    if _COMMA_PERSON_RE.match(text) or (token_set & _PERSONAL_SUFFIXES):
        return False

    # Contextual/commercial nouns require >= 3 tokens, zero single-letter middle initials,
    # spicy_docs_persons non-person confirmation (using real NormalizedPersonName fields),
    # AND either >= 2 distinct corporate nouns or an explicit institutional connector ("OF"/"&"/"NATIONAL"/...).
    matched_contextual = token_set & _CONTEXTUAL_CORP_DESIGNATORS
    if matched_contextual:
        if len(tokens) < 3 or any(len(tok) == 1 and tok.isalpha() for tok in tokens):
            return False
        parsed = sdp.normalize_person_name(text)
        if not parsed.is_non_person and (parsed.first or parsed.last):
            return False
        if not sdp.is_non_person_or_error_name(text):
            return False
        if len(matched_contextual) >= 2:
            return True
        if "&" in text or bool(token_set & _INSTITUTIONAL_CONNECTORS):
            return True

    return False


def _probe_base_gleif_ra_matches(
    base_tables: Mapping[str, Path],
    *,
    as_of: date,
    scratch_dir: Path | None = None,
) -> tuple[
    set[str],
    dict[tuple[str, str], list[dict[str, Any]]],
]:
    """Load active GLEIF-RA orgs keyed by ``(jurisdiction, charter_number_match)`` via ``gleif_ra_entity``.

    Restricts ALL base-table queries via ``SEMI JOIN ra_orgs`` (the ~320K orgs carrying
    ``gleif_ra_entity``) and configures a spill ``temp_directory`` so 10M-22M base catalogs
    never OOM. Existing ``state_charter`` anti-joins execute directly inside the disk-backed
    ``state_charters.duckdb`` connection.

    Returns ``(ra_orgs_with_state_charter, (jurisdiction, match_charter_num) -> [spine_org_record])``.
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
        return set(), {}

    if scratch_dir is not None:
        Path(scratch_dir).mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(
        dir=scratch_dir, prefix="state_charters_ra_probe_"
    ) as tmp_dir_str:
        con = _open_duckdb(temp_dir=Path(tmp_dir_str) / "spill")
        try:
            _register_parquet_literal(con, "b_orgs", Path(orgs_path))
            _register_parquet_literal(con, "b_ids", Path(ids_path))
            if redir_path and Path(redir_path).is_file():
                _register_parquet_literal(con, "b_redir", Path(redir_path))
                redir_join = "LEFT JOIN b_redir AS r ON r.superseded_id = i.org_id"
                resolved_org = "COALESCE(r.current_id, i.org_id)"
            else:
                redir_join = ""
                resolved_org = "i.org_id"

            # Restrict all downstream joins strictly to active publishable orgs holding in-period gleif_ra_entity!
            con.execute(
                f"""
                CREATE TEMP TABLE ra_orgs AS
                SELECT DISTINCT {resolved_org} AS resolved_id
                FROM b_ids AS i
                {redir_join}
                JOIN b_orgs AS o ON o.org_id = {resolved_org}
                WHERE i.entity_kind = 'organization'
                  AND i.source_system = 'gleif_ra_entity'
                  AND i.audience = 'publishable'
                  AND (i.valid_from IS NULL OR i.valid_from <= ?)
                  AND (i.valid_through IS NULL OR i.valid_through >= ?)
                  AND o.status = 'active'
                  AND o.audience = 'publishable'
                """,
                [as_of, as_of],
            )
            if int(con.execute("SELECT COUNT(*) FROM ra_orgs").fetchone()[0]) == 0:
                return set(), {}

            orgs_with_state_charter: set[str] = {
                str(oid)
                for (oid,) in con.execute(
                    f"""
                    SELECT DISTINCT {resolved_org} AS resolved_id
                    FROM b_ids AS i
                    {redir_join}
                    SEMI JOIN ra_orgs AS ro ON ro.resolved_id = {resolved_org}
                    WHERE i.entity_kind = 'organization'
                      AND i.source_system = 'state_charter'
                      AND i.org_id IS NOT NULL
                    """
                ).fetchall()
                if oid
            }

            # Resolve primary anchor ONLY for active publishable GLEIF-RA orgs (never scanning all 22M orgs!).
            prim_by_org: dict[str, tuple[str, str]] = {}
            for oid, ssys, sid in con.execute(
                f"""
                SELECT {resolved_org} AS resolved_id, i.source_system, i.source_identifier
                FROM b_ids AS i
                {redir_join}
                SEMI JOIN ra_orgs AS ro ON ro.resolved_id = {resolved_org}
                WHERE i.entity_kind = 'organization'
                  AND i.is_primary = TRUE
                ORDER BY CASE WHEN {resolved_org} LIKE 'org:%' THEN 0 ELSE 1 END,
                         resolved_id,
                         i.source_system,
                         i.source_identifier
                """
            ).fetchall():
                prim_by_org.setdefault(str(oid), (str(ssys), str(sid)))

            gleif_matches: dict[tuple[str, str], list[dict[str, Any]]] = {}
            seen_org_match: set[tuple[str, str, str]] = set()
            for oid, cname, ra_entity in con.execute(
                f"""
                SELECT {resolved_org} AS resolved_id, o.canonical_name, i.source_identifier
                FROM b_ids AS i
                {redir_join}
                JOIN b_orgs AS o ON o.org_id = {resolved_org}
                SEMI JOIN ra_orgs AS ro ON ro.resolved_id = {resolved_org}
                WHERE i.entity_kind = 'organization'
                  AND i.source_system = 'gleif_ra_entity'
                  AND i.audience = 'publishable'
                  AND (i.valid_from IS NULL OR i.valid_from <= ?)
                  AND (i.valid_through IS NULL OR i.valid_through >= ?)
                ORDER BY CASE WHEN o.org_id LIKE 'org:%' THEN 0 ELSE 1 END,
                         resolved_id,
                         i.source_identifier
                """,
                [as_of, as_of],
            ).fetchall():
                parts = str(ra_entity or "").split("|")
                if len(parts) != 3:
                    continue
                ra_code = _clean_text(parts[0]).upper()
                jur = _clean_text(parts[1]).upper()
                norm_native_id = normalize_charter_number_for_gleif_match(jur, parts[2])
                if not norm_native_id:
                    continue
                allowed_ras = GLEIF_STATE_SOS_RA_CODES.get(jur)
                if not allowed_ras or ra_code not in allowed_ras:
                    continue
                prim = prim_by_org.get(str(oid))
                if prim is None:
                    continue
                dedup_key = (jur, norm_native_id, str(oid))
                if dedup_key in seen_org_match:
                    continue
                seen_org_match.add(dedup_key)
                norm_cname = normalize_name(str(cname or ""))
                gleif_matches.setdefault((jur, norm_native_id), []).append(
                    {
                        "org_id": str(oid),
                        "is_tier1": str(oid).startswith("org:"),
                        "primary_system": prim[0],
                        "primary_identifier": prim[1],
                        "canonical_name": str(cname or ""),
                        "norm_name": norm_cname,
                        "reg_key": registered_key(norm_cname) if norm_cname else "",
                        "gleif_ra_entity": str(ra_entity),
                        "ra_code": ra_code,
                    }
                )
            return orgs_with_state_charter, gleif_matches
        finally:
            con.close()


def _assert_charters_privacy_and_tier2_invariants(output: ConnectorOutput) -> None:
    """Fail-closed vectorized self-check enforcing Tier-2-only minting, zero private individuals, and valid charter IDs."""
    obs = output.entity_obs
    if obs.num_rows > 0:
        ek = obs["entity_kind"]
        if ek.null_count > 0 or pc.any(pc.fill_null(pc.not_equal(ek, "organization"), True)).as_py():
            raise ValueError(
                "guard:state-charter-no-private-individuals violated in entity_obs"
            )
        mt = obs["mint_tier"]
        if mt.null_count > 0 or pc.any(pc.fill_null(pc.not_equal(mt, "tier2_ref"), True)).as_py():
            raise ValueError(
                "StateChartersConnector MUST emit 100% tier2_ref entity_obs"
            )
        cids = obs["anchor_identifier"]
        if cids.null_count > 0:
            raise ValueError("Null state_charter_id in entity_obs")
        valid_id = pc.fill_null(pc.match_substring_regex(cids, STATE_CHARTER_ID_RE.pattern), False)
        float_id = pc.fill_null(pc.match_substring_regex(cids, FLOAT_COERCED_CHARTER_RE.pattern), True)
        bad_mask = pc.or_kleene(pc.invert(valid_id), float_id)
        if pc.any(bad_mask).as_py():
            bad_val = pc.filter(cids, bad_mask)[0].as_py()
            raise ValueError(f"Invalid state_charter_id in entity_obs: {bad_val!r}")

    rel = output.rel_claim
    if rel.num_rows > 0:
        sk, ok = rel["subject_kind"], rel["object_kind"]
        if (
            sk.null_count > 0
            or ok.null_count > 0
            or pc.any(pc.fill_null(pc.not_equal(sk, "organization"), True)).as_py()
            or pc.any(pc.fill_null(pc.not_equal(ok, "organization"), True)).as_py()
        ):
            raise ValueError(
                "guard:state-charter-no-private-individuals violated in rel_claim"
            )
        ss, os_col = rel["subject_system"], rel["object_system"]
        if (
            ss.null_count > 0
            or os_col.null_count > 0
            or pc.any(pc.fill_null(pc.not_equal(ss, "state_charter"), True)).as_py()
            or pc.any(pc.fill_null(pc.not_equal(os_col, "state_charter"), True)).as_py()
        ):
            raise ValueError(
                "state_charters rel_claim MUST connect state_charter -> state_charter"
            )

    jq = output.judgement_or_queue
    if jq.num_rows > 0:
        jq_ek = jq["entity_kind"]
        if jq_ek.null_count > 0 or pc.any(pc.fill_null(pc.not_equal(jq_ek, "organization"), True)).as_py():
            raise ValueError(
                "guard:state-charter-no-private-individuals violated in judgement_or_queue"
            )


def _collect_optional_pins(
    input_pins: Mapping[str, ConnectorInputPin], base_key: str
) -> list[tuple[ConnectorInputPin, str]]:
    """Collect and digest-verify optional multi-part pins matching ``base_key`` or ``base_key:*``."""
    matched_keys = sorted(
        k
        for k in input_pins
        if k == base_key or k.startswith((f"{base_key}:", f"{base_key}/"))
    )
    verified: list[tuple[ConnectorInputPin, str]] = []
    for k in matched_keys:
        pin = input_pins[k]
        actual_sha, _ = verify_input_pin(pin)
        verified.append((pin, actual_sha))
    return verified


def _collect_charter_pins(
    input_pins: Mapping[str, ConnectorInputPin],
) -> list[tuple[ConnectorInputPin, str]]:
    """Collect and digest-verify concrete Parquet charter pins ('state_business_charters' or 'state_business_charters:*')."""
    matched_keys = sorted(
        k
        for k in input_pins
        if k == "state_business_charters"
        or k.startswith(("state_business_charters:", "state_business_charters/"))
    )
    if not matched_keys:
        raise ValueError(
            "StateChartersConnector requires pinned input 'state_business_charters' in ctx.input_pins"
        )
    verified: list[tuple[ConnectorInputPin, str]] = []
    for k in matched_keys:
        pin = input_pins[k]
        actual_sha, _ = verify_input_pin(pin)
        verified.append((pin, actual_sha))
    return verified


def _sql_clean_text(expr: str) -> str:
    return (
        f"TRIM(regexp_replace("
        f"regexp_replace(replace(COALESCE(CAST({expr} AS VARCHAR), ''), chr(160), ' '), '[[:cntrl:]]+', ' ', 'g'), "
        f"'\\s+', ' ', 'g'))"
    )


def _sql_safe_date(expr: str) -> str:
    parsed = f"TRY_CAST(SUBSTR(NULLIF(TRIM(CAST({expr} AS VARCHAR)), ''), 1, 10) AS DATE)"
    return f"CASE WHEN {parsed} < DATE '1700-01-01' THEN NULL::DATE ELSE {parsed} END"


@dataclass(frozen=True, slots=True)
class StateChartersConnector:
    """Declarative Wave 4A connector for U.S. State Business Charters (Tier-2 ref_org + corporate managers)."""

    name: str = "state_charters"
    version: str = "4a.1.0"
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
                "Reads public state Secretary of State corporate charters (CT canary + 10 free bulk states); "
                "strips 100% of natural-person LLC members/officers/organizers; anchors all uncorroborated "
                "charters strictly in Tier-2 ref_org (0 Tier-1 ledger bloat); forbids registered-agent and "
                "commercial mail-drop merges via deterministic + dynamic >20-fanout stoplist."
            ),
        )
    )
    raw_visual_review_ref: RawVisualReviewRef = field(
        default_factory=lambda: RawVisualReviewRef(
            ticket_id="ss-wave4a-state-charters",
            review_doc_path="evaluation/visual-reviews/state-charters-ct-canary.md",
            original_path="raw/state-charters/us-ct-n7gp-d28j.csv",
            original_sha256="c" * 64,
            locator_or_page="data.ct.gov/n7gp-d28j#rows:1-50",
            viewed_image_path="evaluation/visual-reviews/state-charters-ct-sample.png",
            sample_limits=(
                "Phase A fixture-verified contract; full live CT Socrata raw visual review "
                "(leading zeros, formation dates, statutory-agent rows, natural-person exclusion) "
                "pinned prior to 4-INT live cutover."
            ),
            disposition="unresolved_gap",
        )
    )
    lineage_entry_ref: str = "evaluation/lineage.md#state-business-charters"
    identifier_systems: tuple[str, ...] = ("state_charter", "gleif_ra_entity")
    relationship_types: tuple[str, ...] = (
        "state_corporate_manager_of",
        "state_charter_merged_into",
    )
    asserters: tuple[str, ...] = (
        STATE_CHARTERS_ASSERTER,
        STATE_CHARTERS_MERGERS_ASSERTER,
    )
    CACHE_KEY_EXCLUDED_CONFIG_FIELDS: ClassVar[tuple[str, ...]] = ("ring2_export_dir",)

    linked_only_ring1: bool = False
    ring2_export_dir: Path | None = None

    def __post_init__(self) -> None:
        if not isinstance(self.linked_only_ring1, bool):
            raise ValueError(
                f"linked_only_ring1 must be a bool, got {self.linked_only_ring1!r}"
            )
        if self.ring2_export_dir is not None and not self.linked_only_ring1:
            raise ValueError("ring2_export_dir requires linked_only_ring1=True")
        if self.ring2_export_dir is not None:
            validated = _validate_ring2_export_dir(self.ring2_export_dir)
            object.__setattr__(self, "ring2_export_dir", validated)

    def external_sidecar_targets(self) -> tuple[Path, ...]:
        """Declare verified external Ring-2 sidecar files for ``connector_engine`` phase-cache checks."""
        if not self.linked_only_ring1 or self.ring2_export_dir is None:
            return ()
        return (
            self.ring2_export_dir / RING2_STATE_CHARTERS_REF_FILENAME,
            self.ring2_export_dir / RING2_STATE_CHARTERS_MANIFEST_FILENAME,
        )

    def extract(self, ctx: ConnectorContext) -> ConnectorOutput:
        """Extract Tier-2 ``ref_org`` charters, corporate-only manager edges, mergers, name history, and GLEIF RA spine corroborations.

        When ``linked_only_ring1=True``, isolated unlinked charters (0 cross-registry links
        and 0 standing edges, and not already residing in base Ring-1 tables) are excluded from
        Ring-1 ``entity_obs`` / ``label_claim`` tables while 100% of GLEIF RA corroborations,
        existing Ring-1 base charters, cross-registry links, base judgements, and standing-edge
        participants remain preserved in Ring-1:
        - If ``ring2_export_dir`` is provided, unlinked charters are streamed atomically to
          ``ring2_export_dir / 'state-charters-ref.parquet'`` plus ``'ring2-manifest.json'``.
        - If ``ring2_export_dir`` is ``None``, Ring-2 Parquet export is explicitly skipped
          (never written into ephemeral ``ctx.scratch_dir``) and ``ring2_export_skipped=True``
          is recorded in ``ctx.scratch_dir / 'state_charters_ring2_stats.json'``.
        """
        if not isinstance(self.linked_only_ring1, bool):
            raise ValueError(
                f"linked_only_ring1 must be a bool, got {self.linked_only_ring1!r}"
            )
        if self.ring2_export_dir is not None and not self.linked_only_ring1:
            raise ValueError("ring2_export_dir requires linked_only_ring1=True")
        target_ring2_dir: Path | None = (
            _validate_ring2_export_dir(self.ring2_export_dir)
            if self.ring2_export_dir is not None
            else None
        )

        charter_pins = _collect_charter_pins(ctx.input_pins)
        used_pins: list[ConnectorInputPin] = [p for p, _ in charter_pins]

        manager_pins = _collect_optional_pins(
            ctx.input_pins, "state_corporate_managers"
        )
        used_pins.extend(p for p, _ in manager_pins)

        name_history_pins = _collect_optional_pins(
            ctx.input_pins, "state_charter_name_history"
        )
        used_pins.extend(p for p, _ in name_history_pins)

        merger_pins = _collect_optional_pins(ctx.input_pins, "state_charter_mergers")
        used_pins.extend(p for p, _ in merger_pins)

        stoplist_pin = ctx.input_pins.get(
            "state_statutory_agent_stoplist"
        ) or ctx.input_pins.get("statutory_agent_stoplist")
        if stoplist_pin is not None:
            verify_input_pin(stoplist_pin)
            used_pins.append(stoplist_pin)

        now_utc = datetime(ctx.as_of.year, ctx.as_of.month, ctx.as_of.day, tzinfo=UTC)
        ctx.scratch_dir.mkdir(parents=True, exist_ok=True)
        orgs_with_state_charter, gleif_matches = _probe_base_gleif_ra_matches(
            ctx.base_tables, as_of=ctx.as_of, scratch_dir=ctx.scratch_dir
        )
        id_claim_rows: list[dict[str, Any]] = []
        jq_rows: list[dict[str, Any]] = []
        rel_claim_rows: list[dict[str, Any]] = []
        label_claim_tbl = LABEL_CLAIM_SCHEMA.empty_table()
        with tempfile.TemporaryDirectory(
            dir=ctx.scratch_dir, prefix="state_charters_duck_"
        ) as duck_dir_str:
            duck_dir = Path(duck_dir_str)
            tmp_db = duck_dir / "state_charters.duckdb"
            tmp_spill = duck_dir / "duckdb_spill"
            con = _open_duckdb(temp_dir=tmp_spill, db_path=tmp_db)
            try:
                # Register one or more concrete Parquet charter pins with strict VARCHAR charter_number_raw guard.
                part_selects: list[str] = []
                for idx, (cpin, csha) in enumerate(charter_pins):
                    sub_view = f"__in_charters_{idx}"
                    _register_parquet_literal(con, sub_view, Path(cpin.path))
                    desc = con.execute(f"DESCRIBE {sub_view}").fetchall()
                    cols = {str(r[0]).lower(): str(r[0]) for r in desc}
                    col_types = {str(r[0]).lower(): str(r[1]).upper() for r in desc}
                    for req in (
                        "state_charter_id",
                        "jurisdiction",
                        "charter_number_raw",
                        "legal_name",
                    ):
                        if req not in cols:
                            raise ValueError(
                                f"state_business_charters missing required column {req!r}"
                            )
                    if col_types.get("charter_number_raw") != "VARCHAR":
                        raise ValueError(
                            f"state_business_charters.charter_number_raw MUST be VARCHAR, got {col_types.get('charter_number_raw')}"
                        )

                    def _col_ref(name: str, default_sql: str = "NULL::VARCHAR") -> str:
                        if name in cols:
                            q = '"' + cols[name].replace('"', '""') + '"'
                            return q
                        return default_sql

                    sha_lit = csha.replace("'", "''")
                    part_selects.append(
                        f"""
                        SELECT
                            {_sql_clean_text(_col_ref('state_charter_id'))} AS state_charter_id,
                            UPPER({_sql_clean_text(_col_ref('jurisdiction'))}) AS jurisdiction,
                            {_sql_clean_text(_col_ref('charter_number_raw'))} AS charter_number_raw,
                            {_sql_clean_text(_col_ref('legal_name'))} AS legal_name,
                            COALESCE(NULLIF(LOWER({_sql_clean_text(_col_ref('status_norm'))}), ''), 'unknown') AS status_norm,
                            NULLIF({_sql_clean_text(_col_ref('status_raw'))}, '') AS status_raw,
                            {_sql_safe_date(_col_ref('formation_date', 'NULL::DATE'))} AS formation_date,
                            {_sql_safe_date(_col_ref('dissolution_date', 'NULL::DATE'))} AS dissolution_date,
                            {_sql_safe_date(_col_ref('release_date', 'NULL::DATE'))} AS release_date,
                            NULLIF({_sql_clean_text(_col_ref('registered_agent_name_raw'))}, '') AS registered_agent_name_raw,
                            NULLIF({_sql_clean_text(_col_ref('registered_agent_name_norm'))}, '') AS registered_agent_name_norm,
                            COALESCE(NULLIF({_sql_clean_text(_col_ref('source_locator_json'))}, ''), '{{}}') AS source_locator_json,
                            '{sha_lit}'::VARCHAR AS _pin_sha256
                        FROM {sub_view}
                        """
                    )

                con.execute(
                    "CREATE TEMP VIEW raw_charters AS " + " UNION ALL ".join(part_selects)
                )

                # Fail-closed validation of every non-blank charter ID before deduplication.
                bad_cid_row = con.execute(
                    r"""
                    SELECT state_charter_id
                    FROM raw_charters
                    WHERE state_charter_id <> ''
                      AND legal_name <> ''
                      AND (
                        NOT regexp_full_match(state_charter_id, '^US-[A-Z]{2}\|[A-Za-z0-9._-]{1,64}$')
                        OR regexp_full_match(state_charter_id, '^US-[A-Z]{2}\|[0-9]+\.0+$')
                      )
                    LIMIT 1
                    """
                ).fetchone()
                if bad_cid_row is not None:
                    raise ValueError(
                        f"Invalid or float-coerced state_charter_id: {bad_cid_row[0]!r}"
                    )

                # Spillable hash-aggregate deduplication via MIN(struct_pack(...)) so 22M+ charters
                # never OOM on window-sort QUALIFY ROW_NUMBER(). Also treat Oregon's active-only
                # export rows (jurisdiction='US-OR' AND status_norm='unknown' AND status_raw IS NULL)
                # as effectively active so 17.4K+ OR corporate managers & OR GLEIF matches recover.
                norm_expr = normalized_sql("w.legal_name")
                match_num_expr = _sql_normalize_charter_match(
                    "w.jurisdiction", "w.charter_number_raw"
                )
                con.execute(
                    f"""
                    CREATE TABLE dedup_charters AS
                    WITH winners AS (
                        SELECT
                            state_charter_id,
                            MIN(struct_pack(
                                legal_name := COALESCE(legal_name, ''),
                                source_locator_json := COALESCE(source_locator_json, '{{}}'),
                                _pin_sha256 := COALESCE(_pin_sha256, ''),
                                jurisdiction := jurisdiction,
                                charter_number_raw := charter_number_raw,
                                status_norm := status_norm,
                                status_raw := status_raw,
                                formation_date := formation_date,
                                dissolution_date := dissolution_date,
                                release_date := release_date,
                                registered_agent_name_raw := registered_agent_name_raw,
                                registered_agent_name_norm := registered_agent_name_norm
                            )) AS w
                        FROM raw_charters
                        WHERE state_charter_id <> '' AND legal_name <> ''
                        GROUP BY state_charter_id
                    )
                    SELECT
                        state_charter_id,
                        w.jurisdiction AS jurisdiction,
                        w.charter_number_raw AS charter_number_raw,
                        {match_num_expr} AS charter_number_match,
                        w.legal_name AS legal_name,
                        {norm_expr} AS norm_name,
                        w.status_norm AS status_norm,
                        w.status_raw AS status_raw,
                        (
                            w.status_norm = 'active'
                            OR (w.jurisdiction = 'US-OR' AND w.status_norm = 'unknown' AND w.status_raw IS NULL)
                        ) AS is_effectively_active,
                        w.formation_date AS formation_date,
                        w.dissolution_date AS dissolution_date,
                        w.release_date AS release_date,
                        w.registered_agent_name_raw AS registered_agent_name_raw,
                        w.registered_agent_name_norm AS registered_agent_name_norm,
                        w._pin_sha256 AS _pin_sha256
                    FROM winners
                    """
                )

                # Build / load combined statutory-agent stoplist without loading millions of Python dicts:
                # aggregate distinct registered_agent_name_raw counts in DuckDB (~1-2s) and merge with pinned stoplist!
                agent_norm_counts: dict[str, int] = {}
                for raw_agent, cnt in con.execute(
                    """
                    SELECT COALESCE(registered_agent_name_raw, registered_agent_name_norm) AS raw_agent,
                           COUNT(*) AS cnt
                    FROM dedup_charters
                    WHERE COALESCE(registered_agent_name_raw, registered_agent_name_norm) IS NOT NULL
                    GROUP BY 1
                    """
                ).fetchall():
                    anorm = normalize_agent_name(str(raw_agent), strip_legal_suffixes=True)
                    if anorm:
                        agent_norm_counts[anorm] = agent_norm_counts.get(anorm, 0) + int(cnt)
                dyn_agent_names = frozenset(
                    k for k, v in agent_norm_counts.items() if v > FANOUT_THRESHOLD
                )
                mined_stoplist = StoplistLookup(
                    dynamic_agent_names=dyn_agent_names,
                    dynamic_addresses=frozenset(),
                    entries=(),
                    fanout_threshold=FANOUT_THRESHOLD,
                )
                if stoplist_pin is not None:
                    stoplist = load_stoplist_parquet(Path(stoplist_pin.path)).merge_with(
                        mined_stoplist
                    )
                else:
                    stoplist = mined_stoplist

                # Build b_existing_charters (and base cross-registry / edge / judgement Ring-1
                # sets when linked_only_ring1=True) directly inside disk-backed state_charters.duckdb
                # (zero Python dict materialization over 10M-22M base state_charter rows!).
                base_ids_path = ctx.base_tables.get("linked/entity-identifiers")
                base_redir_path = ctx.base_tables.get("linked/entity-redirects")
                if base_ids_path is not None and Path(base_ids_path).is_file():
                    _register_parquet_literal(con, "__base_ids", Path(base_ids_path))
                    con.execute(
                        """
                        CREATE TEMP TABLE b_existing_charters AS
                        SELECT DISTINCT source_identifier AS cid
                        FROM __base_ids
                        WHERE entity_kind = 'organization'
                          AND source_system = 'state_charter'
                          AND org_id IS NOT NULL
                          AND source_identifier IS NOT NULL
                        """
                    )
                    if self.linked_only_ring1:
                        if base_redir_path is not None and Path(base_redir_path).is_file():
                            _register_parquet_literal(
                                con, "__base_redir", Path(base_redir_path)
                            )
                            _b_red_j = "LEFT JOIN __base_redir AS r ON r.superseded_id = i.org_id"
                            _b_res_o = "COALESCE(r.current_id, i.org_id)"
                        else:
                            _b_red_j = ""
                            _b_res_o = "i.org_id"
                        con.execute(
                            f"""
                            CREATE TEMP TABLE b_cross_registry_charters AS
                            WITH sc AS (
                                SELECT DISTINCT
                                    i.source_identifier AS cid,
                                    {_b_res_o} AS resolved_org_id
                                FROM __base_ids AS i
                                {_b_red_j}
                                WHERE i.entity_kind = 'organization'
                                  AND i.source_system = 'state_charter'
                                  AND i.org_id IS NOT NULL
                                  AND i.source_identifier IS NOT NULL
                            ),
                            other_sys_orgs AS (
                                SELECT DISTINCT {_b_res_o} AS resolved_org_id
                                FROM __base_ids AS i
                                {_b_red_j}
                                WHERE i.entity_kind = 'organization'
                                  AND i.source_system <> 'state_charter'
                                  AND i.org_id IS NOT NULL
                            )
                            SELECT DISTINCT sc.cid
                            FROM sc
                            SEMI JOIN other_sys_orgs AS o
                              ON o.resolved_org_id = sc.resolved_org_id
                            """
                        )
                    else:
                        con.execute(
                            "CREATE TEMP TABLE b_cross_registry_charters (cid VARCHAR)"
                        )
                else:
                    con.execute("CREATE TEMP TABLE b_existing_charters (cid VARCHAR)")
                    con.execute(
                        "CREATE TEMP TABLE b_cross_registry_charters (cid VARCHAR)"
                    )

                if self.linked_only_ring1:
                    base_rels_path = ctx.base_tables.get("linked/entity-relationships")
                    if base_rels_path is not None and Path(base_rels_path).is_file():
                        _register_parquet_literal(
                            con, "__base_rels", Path(base_rels_path)
                        )
                        con.execute(
                            """
                            CREATE TEMP TABLE b_base_edge_charters AS
                            SELECT DISTINCT subject_identifier AS cid
                            FROM __base_rels
                            WHERE subject_system = 'state_charter'
                              AND subject_identifier IS NOT NULL
                            UNION
                            SELECT DISTINCT object_identifier AS cid
                            FROM __base_rels
                            WHERE object_system = 'state_charter'
                              AND object_identifier IS NOT NULL
                            """
                        )
                    else:
                        con.execute(
                            "CREATE TEMP TABLE b_base_edge_charters (cid VARCHAR)"
                        )

                    base_jdg_path = ctx.base_tables.get("linked/entity-judgements")
                    if base_jdg_path is not None and Path(base_jdg_path).is_file():
                        _register_parquet_literal(
                            con, "__base_judgements", Path(base_jdg_path)
                        )
                        con.execute(
                            """
                            CREATE TEMP TABLE b_base_judged_charters AS
                            SELECT DISTINCT left_source_identifier AS cid
                            FROM __base_judgements
                            WHERE entity_kind = 'organization'
                              AND left_source_system = 'state_charter'
                              AND judgement = 'positive'
                              AND retracted_at IS NULL
                              AND left_source_identifier IS NOT NULL
                            UNION
                            SELECT DISTINCT right_source_identifier AS cid
                            FROM __base_judgements
                            WHERE entity_kind = 'organization'
                              AND right_source_system = 'state_charter'
                              AND judgement = 'positive'
                              AND retracted_at IS NULL
                              AND right_source_identifier IS NOT NULL
                            """
                        )
                    else:
                        con.execute(
                            "CREATE TEMP TABLE b_base_judged_charters (cid VARCHAR)"
                        )
                else:
                    con.execute("CREATE TEMP TABLE b_base_edge_charters (cid VARCHAR)")
                    con.execute(
                        "CREATE TEMP TABLE b_base_judged_charters (cid VARCHAR)"
                    )
                con.register(
                    "b_orgs_with_sc",
                    pa.table(
                        {
                            "org_id": pa.array(
                                sorted(orgs_with_state_charter), type=pa.string()
                            )
                        }
                    ),
                )
                gm_rows: list[dict[str, str]] = []
                for (jur, norm_native_id), cands in gleif_matches.items():
                    for c in cands:
                        gm_rows.append(
                            {
                                "jur": jur,
                                "native_id_match": norm_native_id,
                                "org_id": c["org_id"],
                                "primary_system": c["primary_system"],
                                "primary_identifier": c["primary_identifier"],
                                "norm_name": c["norm_name"],
                                "gleif_ra_entity": c["gleif_ra_entity"],
                            }
                        )
                gm_schema = pa.schema(
                    [
                        pa.field("jur", pa.string()),
                        pa.field("native_id_match", pa.string()),
                        pa.field("org_id", pa.string()),
                        pa.field("primary_system", pa.string()),
                        pa.field("primary_identifier", pa.string()),
                        pa.field("norm_name", pa.string()),
                        pa.field("gleif_ra_entity", pa.string()),
                    ]
                )
                con.register(
                    "b_gleif_matches",
                    pa.Table.from_pylist(gm_rows, schema=gm_schema)
                    if gm_rows
                    else gm_schema.empty_table(),
                )

                # Strict spine corroboration ONLY via exact GLEIF state-SOS RA code + normalized
                # charter number (bidi/OR-hyphen/TX-leading-zero normalized) + exact legal name + active status.
                con.execute(
                    """
                    CREATE TEMP TABLE gleif_candidate_charters AS
                    SELECT DISTINCT
                        dc.state_charter_id,
                        dc.jurisdiction,
                        dc.charter_number_raw,
                        dc.charter_number_match,
                        dc.legal_name,
                        dc.norm_name,
                        dc.status_norm,
                        dc.formation_date,
                        dc.dissolution_date,
                        dc._pin_sha256
                    FROM dedup_charters AS dc
                    JOIN b_gleif_matches AS gm
                      ON gm.jur = dc.jurisdiction
                     AND gm.native_id_match = dc.charter_number_match
                    WHERE dc.is_effectively_active
                      AND dc.state_charter_id NOT IN (SELECT cid FROM b_existing_charters)
                    """
                )
                gleif_cand_rows = con.execute(
                    """
                    SELECT state_charter_id, jurisdiction, charter_number_raw, charter_number_match,
                           legal_name, norm_name, status_norm, formation_date, dissolution_date, _pin_sha256
                    FROM gleif_candidate_charters
                    ORDER BY state_charter_id ASC
                    """
                ).fetchall()

                def _gleif_name_matches(cand: Mapping[str, Any], norm_name: str, reg_key: str) -> bool:
                    c_norm = cand["norm_name"]
                    c_reg = cand["reg_key"]
                    if not norm_name or not c_norm:
                        return False
                    return c_norm == norm_name or (bool(reg_key) and c_reg == reg_key)

                # Pre-count unique GLEIF target org hits so two distinct charters never collide on one spine org.
                gleif_org_hit_counts: dict[str, int] = {}
                for row in gleif_cand_rows:
                    jur, match_num, norm_name = row[1], row[3], row[5]
                    reg_key = registered_key(norm_name) if norm_name else ""
                    cands = gleif_matches.get((jur, match_num), [])
                    matched = [c for c in cands if _gleif_name_matches(c, norm_name, reg_key)]
                    if len(matched) == 1:
                        oid = matched[0]["org_id"]
                        gleif_org_hit_counts[oid] = gleif_org_hit_counts.get(oid, 0) + 1

                corroborated_targets: dict[str, tuple[str, str]] = {}
                for (
                    cid,
                    jur,
                    _raw_num,
                    match_num,
                    legal_name,
                    norm_name,
                    status_norm,
                    form_dt,
                    diss_dt,
                    pin_sha,
                ) in gleif_cand_rows:
                    loc_meta = {
                        "jurisdiction": jur,
                        "state_charter_id": cid,
                        "status_norm": status_norm,
                    }
                    locator = (
                        f"spicy-regs:state_business_charters@sha256:{pin_sha}"
                        f"#{_compact_json(loc_meta)}"
                    )
                    reg_key = registered_key(norm_name) if norm_name else ""
                    candidates = gleif_matches.get((jur, match_num), [])
                    matching_candidates = [
                        c for c in candidates if _gleif_name_matches(c, norm_name, reg_key)
                    ]
                    if (
                        len(matching_candidates) == 1
                        and matching_candidates[0]["org_id"] not in orgs_with_state_charter
                        and gleif_org_hit_counts.get(matching_candidates[0]["org_id"], 0) == 1
                    ):
                        target = matching_candidates[0]
                        corroborated_targets[cid] = (
                            str(target["primary_system"]),
                            str(target["primary_identifier"]),
                        )
                        claim_valid_from = form_dt
                        claim_valid_through = diss_dt
                        if (
                            claim_valid_from is not None
                            and claim_valid_through is not None
                            and claim_valid_through < claim_valid_from
                        ):
                            claim_valid_through = None
                        id_claim_rows.append(
                            {
                                "entity_kind": "organization",
                                "anchor_system": target["primary_system"],
                                "anchor_identifier": target["primary_identifier"],
                                "source_system": "state_charter",
                                "source_identifier": cid,
                                "is_primary": False,
                                "valid_from": claim_valid_from,
                                "valid_through": claim_valid_through,
                                "audience": "publishable",
                                "evidence_grade": "E2",
                                "method_version": STATE_CHARTERS_METHOD_VERSION,
                                "source_sha256": pin_sha,
                                "evidence_locator": locator,
                            }
                        )
                        jq_rows.append(
                            {
                                "record_kind": "judgement",
                                "entity_kind": "organization",
                                "left_source_system": "state_charter",
                                "left_source_identifier": cid,
                                "right_source_system": target["primary_system"],
                                "right_source_identifier": target["primary_identifier"],
                                "verdict_or_proposed": "positive",
                                "evidence_grade": "E2",
                                "method_version": STATE_CHARTERS_METHOD_VERSION,
                                "actor": STATE_CHARTERS_ACTOR,
                                "created_at": now_utc,
                                "retracted_at": None,
                                "rationale_or_detail": (
                                    f"Exact GLEIF state-SOS RA corroboration ({target['gleif_ra_entity']}) + "
                                    f"normalized legal name match + active status; "
                                    f"locators=[{locator},gleif_ra_entity:{target['gleif_ra_entity']}]"
                                ),
                                "audience": "publishable",
                                "category": None,
                                "reason": None,
                                "locator": locator,
                                "disposition": None,
                                "ruling": None,
                                "source_sha256": pin_sha,
                            }
                        )
                    elif candidates:
                        handle = mention_identifier("state-charter-gleif-cand", cid)
                        cand_ids = ",".join(c["gleif_ra_entity"] for c in candidates[:5])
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
                                "method_version": STATE_CHARTERS_METHOD_VERSION,
                                "actor": STATE_CHARTERS_ACTOR,
                                "created_at": now_utc,
                                "retracted_at": None,
                                "rationale_or_detail": (
                                    f"state_charter_id={cid}; name={legal_name}; gleif_candidates={cand_ids}"
                                ),
                                "audience": "internal_evidence_only",
                                "category": "state-charter-agent-collision",
                                "reason": "GLEIF state-SOS RA match lacked unique exact normalized legal name agreement",
                                "locator": locator,
                                "disposition": "held",
                                "ruling": RULING_AGENT_COLLISION,
                                "source_sha256": pin_sha,
                            }
                        )

                corr_sorted = sorted(corroborated_targets.items())
                con.register(
                    "corroborated_cids",
                    pa.table(
                        {
                            "cid": pa.array([k for k, _ in corr_sorted], type=pa.string()),
                            "anchor_system": pa.array(
                                [v[0] for _, v in corr_sorted], type=pa.string()
                            ),
                            "anchor_identifier": pa.array(
                                [v[1] for _, v in corr_sorted], type=pa.string()
                            ),
                        }
                    ),
                )

                # Candidate admitted universe for resolving corporate managers & mergers across all
                # charters in this run (before Ring-1 vs Ring-2 partitioning when linked_only_ring1=True).
                if ctx.allow_tier2_mint:
                    con.execute(
                        """
                        CREATE TEMP VIEW admitted_cids AS
                        SELECT state_charter_id AS cid FROM dedup_charters
                        UNION
                        SELECT cid FROM b_existing_charters
                        """
                    )
                else:
                    con.execute(
                        """
                        CREATE TEMP VIEW admitted_cids AS
                        SELECT cid FROM b_existing_charters
                        UNION
                        SELECT cid FROM corroborated_cids
                        """
                    )

                # Optional state_charter_mergers pins (e.g. VA/PA/NY/FL merger lineage -> state_charter_merged_into).
                if merger_pins:
                    mg_selects: list[str] = []
                    for idx_mg, (mg_pin, mg_sha) in enumerate(merger_pins):
                        mg_view = f"__in_mergers_{idx_mg}"
                        _register_parquet_literal(con, mg_view, Path(mg_pin.path))
                        mg_cols = {
                            str(r[0]).lower(): str(r[0])
                            for r in con.execute(f"DESCRIBE {mg_view}").fetchall()
                        }

                        def _mg_col(
                            candidates: tuple[str, ...],
                            default_sql: str = "NULL::VARCHAR",
                        ) -> str:
                            for cname in candidates:
                                if cname in mg_cols:
                                    return '"' + mg_cols[cname].replace('"', '""') + '"'
                            return default_sql

                        pred_col = _mg_col(
                            (
                                "entity_charter_id",
                                "merged_charter_id",
                                "predecessor_charter_id",
                                "source_charter_id",
                                "from_charter_id",
                            )
                        )
                        succ_col = _mg_col(
                            (
                                "survivor_charter_id",
                                "successor_charter_id",
                                "target_charter_id",
                                "to_charter_id",
                            )
                        )
                        dt_col = _mg_col(
                            ("merger_date", "effective_date", "filing_date"), "NULL::DATE"
                        )
                        kind_col = _mg_col(
                            ("merger_type", "lineage_type", "role_detail")
                        )
                        mg_sha_lit = mg_sha.replace("'", "''")
                        mg_selects.append(
                            f"""
                            SELECT
                                {_sql_clean_text(pred_col)} AS pred_cid,
                                {_sql_clean_text(succ_col)} AS succ_cid,
                                {_sql_safe_date(dt_col)} AS merger_date,
                                COALESCE(NULLIF({_sql_clean_text(kind_col)}, ''), 'merged_into') AS role_detail,
                                '{mg_sha_lit}'::VARCHAR AS source_sha256
                            FROM {mg_view}
                            """
                        )
                    con.execute(
                        "CREATE TEMP VIEW raw_mergers AS " + " UNION ALL ".join(mg_selects)
                    )
                    merger_rows = con.execute(
                        """
                        SELECT
                            rm.pred_cid,
                            rm.succ_cid,
                            MIN(rm.merger_date) AS merger_date,
                            MIN(rm.role_detail) AS role_detail,
                            MIN(rm.source_sha256) AS source_sha256
                        FROM raw_mergers AS rm
                        JOIN admitted_cids AS ac_p ON ac_p.cid = rm.pred_cid
                        JOIN admitted_cids AS ac_s ON ac_s.cid = rm.succ_cid
                        WHERE rm.pred_cid <> ''
                          AND rm.succ_cid <> ''
                          AND rm.pred_cid <> rm.succ_cid
                        GROUP BY rm.pred_cid, rm.succ_cid
                        ORDER BY rm.pred_cid ASC, rm.succ_cid ASC
                        """
                    ).fetchall()
                    merger_scc = tarjan_scc_cycle_map(
                        [(str(r[0]), str(r[1])) for r in merger_rows]
                    )
                    for pred_cid, succ_cid, merger_dt, role_detail, mg_sha in merger_rows:
                        pred_s, succ_s = str(pred_cid), str(succ_cid)
                        mg_loc = (
                            f"spicy-regs:state_charter_mergers@sha256:{mg_sha}"
                            f"#{_compact_json({'merged': pred_s, 'survivor': succ_s, 'type': str(role_detail)})}"
                        )
                        in_cycle = (
                            pred_s in merger_scc
                            and succ_s in merger_scc
                            and merger_scc[pred_s] == merger_scc[succ_s]
                        )
                        if in_cycle:
                            handle = mention_identifier(
                                "state-merger-cycle", f"{pred_s}->{succ_s}"
                            )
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
                                    "method_version": STATE_CHARTERS_METHOD_VERSION,
                                    "actor": STATE_CHARTERS_ACTOR,
                                    "created_at": now_utc,
                                    "retracted_at": None,
                                    "rationale_or_detail": (
                                        f"Tarjan SCC cycle quarantined: state_charter_merged_into {pred_s} -> {succ_s} "
                                        f"(scc={merger_scc[pred_s]})"
                                    ),
                                    "audience": "internal_evidence_only",
                                    "category": "state-charter-merger-cycle",
                                    "reason": "state charter merger lineage edge participates in a directed SCC cycle",
                                    "locator": mg_loc,
                                    "disposition": "held",
                                    "ruling": RULING_MERGER_CYCLE,
                                    "source_sha256": str(mg_sha),
                                }
                            )
                            continue

                        obs_dt = merger_dt or ctx.as_of
                        rel_claim_rows.append(
                            {
                                "relationship_type": "state_charter_merged_into",
                                "subject_kind": "organization",
                                "subject_system": "state_charter",
                                "subject_identifier": pred_s,
                                "subject_mention_text": None,
                                "object_kind": "organization",
                                "object_system": "state_charter",
                                "object_identifier": succ_s,
                                "object_mention_text": None,
                                "valid_from": obs_dt,
                                "valid_through": None,
                                "validity_basis": "stated"
                                if merger_dt is not None
                                else "snapshot",
                                "first_observed_on": obs_dt,
                                "last_observed_on": obs_dt,
                                "observation_count": 1,
                                "role_detail": str(role_detail),
                                "asserted_by": STATE_CHARTERS_MERGERS_ASSERTER,
                                "method_version": STATE_CHARTERS_METHOD_VERSION,
                                "evidence_locator": mg_loc,
                                "assertion_basis": "publisher_stated",
                                "audience": "publishable",
                                "source_sha256": str(mg_sha),
                            }
                        )

                # Corporate-only managers -> candidate state_corporate_manager_of edges via DuckDB joins + Tarjan SCC.
                if manager_pins:
                    mgr_selects: list[str] = []
                    for idx_mp, (mpin, msha) in enumerate(manager_pins):
                        mp_view = f"__in_managers_{idx_mp}"
                        _register_parquet_literal(con, mp_view, Path(mpin.path))
                        msha_lit = msha.replace("'", "''")
                        mgr_selects.append(
                            f"""
                            SELECT
                                charter_id,
                                manager_name_raw,
                                manager_role_raw,
                                manager_charter_id_optional,
                                source_locator_json,
                                '{msha_lit}'::VARCHAR AS _mgr_pin_sha256
                            FROM {mp_view}
                            """
                        )
                    con.execute(
                        "CREATE TEMP VIEW in_managers AS " + " UNION ALL ".join(mgr_selects)
                    )
                    mgr_filtered: list[dict[str, Any]] = []
                    for idx_m, (cid, mname, mrole, mcid, _mloc, msha) in enumerate(
                        con.execute(
                            """
                            SELECT charter_id, manager_name_raw, manager_role_raw,
                                   manager_charter_id_optional, source_locator_json,
                                   _mgr_pin_sha256
                            FROM in_managers
                            ORDER BY charter_id ASC,
                                     manager_name_raw ASC,
                                     manager_role_raw ASC,
                                     COALESCE(manager_charter_id_optional, '') ASC,
                                     COALESCE(source_locator_json, '') ASC,
                                     _mgr_pin_sha256 ASC
                            """
                        ).fetchall()
                    ):
                        mname_clean = _clean_text(mname)
                        if not mname_clean:
                            continue
                        # Wall 1: strict corporate designator allowlist + NOT natural person
                        if not is_strictly_corporate_manager(mname_clean):
                            continue
                        # Wall 2: NOT on statutory-agent stoplist (seed OR dynamic >20 fanout)
                        if stoplist.is_statutory_agent_name(mname_clean):
                            continue
                        mgr_filtered.append(
                            {
                                "row_ord": idx_m,
                                "managed_cid": _clean_text(cid),
                                "manager_name_raw": mname_clean,
                                "manager_norm": normalize_name(mname_clean),
                                "manager_role_raw": _clean_text(mrole) or "MANAGER",
                                "explicit_mcid": _clean_text(mcid) or None,
                                "mgr_pin_sha256": str(msha),
                            }
                        )

                    if mgr_filtered:
                        mgr_schema = pa.schema(
                            [
                                pa.field("row_ord", pa.int64()),
                                pa.field("managed_cid", pa.string()),
                                pa.field("manager_name_raw", pa.string()),
                                pa.field("manager_norm", pa.string()),
                                pa.field("manager_role_raw", pa.string()),
                                pa.field("explicit_mcid", pa.string()),
                                pa.field("mgr_pin_sha256", pa.string()),
                            ]
                        )
                        con.register(
                            "filt_managers",
                            pa.Table.from_pylist(mgr_filtered, schema=mgr_schema),
                        )
                        # LEFT JOIN admitted_cids so hit_cnt > 1 ambiguity quarantine STILL fires
                        # when allow_tier2_mint=False (blind-review fix #1).
                        # SEMI JOIN to only (jurisdiction, manager_norm) keys actually needed by
                        # filt_managers so 16M+ charters never build a 12M-group LIST() aggregate!
                        con.execute(
                            """
                            CREATE TEMP TABLE active_by_jur_name AS
                            WITH needed_keys AS (
                                SELECT DISTINCT mc.jurisdiction, m.manager_norm AS norm_name
                                FROM filt_managers AS m
                                JOIN dedup_charters AS mc ON mc.state_charter_id = m.managed_cid
                                WHERE m.explicit_mcid IS NULL AND m.manager_norm <> ''
                            ),
                            scoped_dc AS (
                                SELECT dc.jurisdiction, dc.norm_name, dc.state_charter_id
                                FROM dedup_charters AS dc
                                SEMI JOIN needed_keys AS nk
                                  ON nk.jurisdiction = dc.jurisdiction
                                 AND nk.norm_name = dc.norm_name
                                WHERE dc.is_effectively_active AND dc.norm_name <> ''
                            )
                            SELECT
                                dc.jurisdiction,
                                dc.norm_name,
                                COUNT(*) AS hit_cnt,
                                MIN(dc.state_charter_id) AS single_cid,
                                BOOL_AND(ac.cid IS NOT NULL) AS single_admitted,
                                LIST(dc.state_charter_id ORDER BY dc.state_charter_id)[:5] AS sample_cids
                            FROM scoped_dc AS dc
                            LEFT JOIN admitted_cids AS ac ON ac.cid = dc.state_charter_id
                            GROUP BY dc.jurisdiction, dc.norm_name
                            """
                        )
                        resolved_rows = con.execute(
                            """
                            SELECT
                                m.row_ord,
                                m.managed_cid,
                                m.manager_name_raw,
                                m.manager_norm,
                                m.manager_role_raw,
                                m.explicit_mcid,
                                m.mgr_pin_sha256,
                                mc.formation_date,
                                mc.dissolution_date,
                                mc.release_date,
                                exp_c.state_charter_id AS exp_resolved_cid,
                                ajn.hit_cnt,
                                ajn.single_cid,
                                ajn.single_admitted,
                                ajn.sample_cids
                            FROM filt_managers AS m
                            JOIN dedup_charters AS mc ON mc.state_charter_id = m.managed_cid
                            JOIN admitted_cids AS mac ON mac.cid = m.managed_cid
                            LEFT JOIN (
                                SELECT dc.state_charter_id
                                FROM dedup_charters AS dc
                                JOIN admitted_cids AS ac ON ac.cid = dc.state_charter_id
                                WHERE dc.is_effectively_active
                            ) AS exp_c ON exp_c.state_charter_id = m.explicit_mcid
                            LEFT JOIN active_by_jur_name AS ajn
                              ON m.explicit_mcid IS NULL
                             AND ajn.jurisdiction = mc.jurisdiction
                             AND ajn.norm_name = m.manager_norm
                            ORDER BY m.row_ord ASC
                            """
                        ).fetchall()

                        candidate_edges: list[dict[str, Any]] = []
                        seen_edge_pairs: set[tuple[str, str]] = set()
                        for (
                            _ord,
                            managed_cid,
                            mname,
                            mnorm,
                            mrole,
                            explicit_mcid,
                            mgr_pin_sha,
                            form_dt,
                            diss_dt,
                            rel_dt,
                            exp_resolved_cid,
                            hit_cnt,
                            single_cid,
                            single_admitted,
                            sample_cids,
                        ) in resolved_rows:
                            mloc = (
                                f"spicy-regs:state_corporate_managers@sha256:{mgr_pin_sha}"
                                f"#{_compact_json({'managed': managed_cid, 'manager': mname, 'role': mrole})}"
                            )
                            resolved_mgr_cid: str | None = None
                            if explicit_mcid:
                                if exp_resolved_cid:
                                    resolved_mgr_cid = str(exp_resolved_cid)
                            else:
                                if hit_cnt == 1 and single_cid and single_admitted:
                                    resolved_mgr_cid = str(single_cid)
                                elif hit_cnt and hit_cnt > 1:
                                    handle = mention_identifier(
                                        "state-mgr-ambig", f"{managed_cid}|{mnorm}"
                                    )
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
                                            "method_version": STATE_CHARTERS_METHOD_VERSION,
                                            "actor": STATE_CHARTERS_ACTOR,
                                            "created_at": now_utc,
                                            "retracted_at": None,
                                            "rationale_or_detail": (
                                                f"managed={managed_cid}; manager_name={mname}; "
                                                f"ambiguous_matches={','.join(str(x) for x in (sample_cids or ()))}"
                                            ),
                                            "audience": "internal_evidence_only",
                                            "category": "state-charter-manager-ambiguous",
                                            "reason": "corporate manager matched multiple active charters in jurisdiction",
                                            "locator": mloc,
                                            "disposition": "held",
                                            "ruling": RULING_MANAGER_AMBIGUOUS,
                                            "source_sha256": str(mgr_pin_sha),
                                        }
                                    )
                                    continue
                                else:
                                    continue

                            if not resolved_mgr_cid or resolved_mgr_cid == managed_cid:
                                continue
                            pair = (resolved_mgr_cid, managed_cid)
                            if pair in seen_edge_pairs:
                                continue
                            seen_edge_pairs.add(pair)

                            valid_from = form_dt or rel_dt or ctx.as_of
                            valid_through = diss_dt
                            if valid_through is not None and valid_through < valid_from:
                                valid_from = valid_through
                            obs_date = rel_dt or ctx.as_of
                            candidate_edges.append(
                                {
                                    "subject_cid": resolved_mgr_cid,
                                    "object_cid": managed_cid,
                                    "valid_from": valid_from,
                                    "valid_through": valid_through,
                                    "obs_date": obs_date,
                                    "role_detail": mrole,
                                    "locator": mloc,
                                    "source_sha256": str(mgr_pin_sha),
                                }
                            )

                        # Tarjan SCC cycle protection: quarantine intra-SCC cyclic edges while preserving acyclic inter-SCC bridges!
                        scc_map = tarjan_scc_cycle_map(
                            [(e["subject_cid"], e["object_cid"]) for e in candidate_edges]
                        )
                        for edge in candidate_edges:
                            subj = edge["subject_cid"]
                            obj = edge["object_cid"]
                            in_cycle = (
                                subj in scc_map
                                and obj in scc_map
                                and scc_map[subj] == scc_map[obj]
                            )
                            if in_cycle:
                                handle = mention_identifier(
                                    "state-mgr-cycle", f"{subj}->{obj}"
                                )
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
                                        "method_version": STATE_CHARTERS_METHOD_VERSION,
                                        "actor": STATE_CHARTERS_ACTOR,
                                        "created_at": now_utc,
                                        "retracted_at": None,
                                        "rationale_or_detail": (
                                            f"Tarjan SCC cycle quarantined: state_corporate_manager_of {subj} -> {obj} "
                                            f"(scc={scc_map[subj]})"
                                        ),
                                        "audience": "internal_evidence_only",
                                        "category": "state-charter-manager-cycle",
                                        "reason": "corporate manager edge participates in a directed SCC cycle",
                                        "locator": edge["locator"],
                                        "disposition": "held",
                                        "ruling": RULING_MANAGER_CYCLE,
                                        "source_sha256": edge["source_sha256"],
                                    }
                                )
                                continue

                            rel_claim_rows.append(
                                {
                                    "relationship_type": "state_corporate_manager_of",
                                    "subject_kind": "organization",
                                    "subject_system": "state_charter",
                                    "subject_identifier": subj,
                                    "subject_mention_text": None,
                                    "object_kind": "organization",
                                    "object_system": "state_charter",
                                    "object_identifier": obj,
                                    "object_mention_text": None,
                                    "valid_from": edge["valid_from"],
                                    "valid_through": edge["valid_through"],
                                    "validity_basis": "stated"
                                    if edge["valid_through"] is not None
                                    else "snapshot",
                                    "first_observed_on": edge["obs_date"],
                                    "last_observed_on": edge["obs_date"],
                                    "observation_count": 1,
                                    "role_detail": edge["role_detail"],
                                    "asserted_by": STATE_CHARTERS_ASSERTER,
                                    "method_version": STATE_CHARTERS_METHOD_VERSION,
                                    "evidence_locator": edge["locator"],
                                    "assertion_basis": "publisher_stated",
                                    "audience": "publishable",
                                    "source_sha256": edge["source_sha256"],
                                }
                            )

                # Partition Ring-1 vs external Ring-2 AFTER resolving all mergers & corporate managers
                # so every standing-edge participant, GLEIF RA match, existing Ring-1 base charter,
                # base judgement, and cross-registry charter is 100% preserved in Ring-1 while
                # unlinked charters route cleanly to ring2_export_dir with strict Ring-1/Ring-2
                # disjointness (and exact admitted_cids intersection when allow_tier2_mint=False).
                if self.linked_only_ring1:
                    current_edge_cids: set[str] = set()
                    for rel_row in rel_claim_rows:
                        if rel_row["subject_system"] == "state_charter":
                            current_edge_cids.add(str(rel_row["subject_identifier"]))
                        if rel_row["object_system"] == "state_charter":
                            current_edge_cids.add(str(rel_row["object_identifier"]))
                    con.register(
                        "current_edge_cids",
                        pa.table(
                            {
                                "cid": pa.array(
                                    sorted(current_edge_cids), type=pa.string()
                                )
                            }
                        ),
                    )
                    con.execute(
                        """
                        CREATE TEMP TABLE ring1_kept_cids AS
                        WITH candidates AS (
                            SELECT cid FROM corroborated_cids
                            UNION
                            SELECT cid FROM b_existing_charters
                            UNION
                            SELECT cid FROM b_cross_registry_charters
                            UNION
                            SELECT cid FROM b_base_edge_charters
                            UNION
                            SELECT cid FROM b_base_judged_charters
                            UNION
                            SELECT cid FROM current_edge_cids
                        )
                        SELECT c.cid
                        FROM candidates AS c
                        SEMI JOIN admitted_cids AS ac ON ac.cid = c.cid
                        """
                    )
                    con.execute(
                        """
                        CREATE TEMP VIEW ring1_admitted_cids AS
                        SELECT cid FROM ring1_kept_cids
                        """
                    )
                    obs_ring1_filter = "SEMI JOIN ring1_kept_cids AS r1 ON r1.cid = dc.state_charter_id"
                    label_admitted_view = "ring1_admitted_cids"
                else:
                    obs_ring1_filter = ""
                    label_admitted_view = "admitted_cids"

                # Emit 100% Tier-2 ref_org entity_obs directly via DuckDB -> Arrow (ZERO Python per-row loop!).
                if ctx.allow_tier2_mint:
                    entity_obs_tbl = (
                        con.execute(
                            f"""
                            SELECT
                                concat('state-charter:', dc.state_charter_id) AS obs_key,
                                'organization'::VARCHAR AS entity_kind,
                                'state_charter'::VARCHAR AS anchor_system,
                                dc.state_charter_id AS anchor_identifier,
                                dc.legal_name AS canonical_name,
                                COALESCE(NULLIF(dc.norm_name, ''), lower(dc.legal_name)) AS normalized_name,
                                'state_registered_entity'::VARCHAR AS role_or_kind,
                                NULL::VARCHAR AS parent_anchor_system,
                                NULL::VARCHAR AS parent_anchor_identifier,
                                CASE
                                    WHEN dc.jurisdiction LIKE 'US-%' AND length(dc.jurisdiction) = 5
                                        THEN substr(dc.jurisdiction, 4, 2)
                                    ELSE NULL::VARCHAR
                                END AS state,
                                'US'::VARCHAR AS country,
                                NULL::BIGINT AS birth_year,
                                CASE
                                    WHEN dc.status_norm IN ('dissolved', 'forfeited', 'merged', 'withdrawn')
                                        THEN 'inactive'
                                    ELSE 'active'
                                END AS status,
                                'publishable'::VARCHAR AS audience,
                                'tier2_ref'::VARCHAR AS mint_tier,
                                dc._pin_sha256 AS source_sha256,
                                concat(
                                    'spicy-regs:state_business_charters@sha256:',
                                    dc._pin_sha256,
                                    '#',
                                    CAST(json_object(
                                        'jurisdiction', dc.jurisdiction,
                                        'state_charter_id', dc.state_charter_id,
                                        'status_norm', dc.status_norm
                                    ) AS VARCHAR)
                                ) AS evidence_locator
                            FROM dedup_charters AS dc
                            {obs_ring1_filter}
                            ANTI JOIN b_existing_charters AS ex ON ex.cid = dc.state_charter_id
                            ANTI JOIN corroborated_cids AS cc ON cc.cid = dc.state_charter_id
                            ORDER BY dc.state_charter_id ASC
                            """
                        )
                        .to_arrow_table()
                        .cast(ENTITY_OBS_SCHEMA)
                    )
                else:
                    entity_obs_tbl = ENTITY_OBS_SCHEMA.empty_table()

                # Optional state_charter_name_history pins (e.g. NY/PA/FL/VA former/DBA names -> org-only label_claim).
                if name_history_pins:
                    nh_selects: list[str] = []
                    for idx_nh, (nh_pin, nh_sha) in enumerate(name_history_pins):
                        nh_view = f"__in_name_hist_{idx_nh}"
                        _register_parquet_literal(con, nh_view, Path(nh_pin.path))
                        nh_cols = {
                            str(r[0]).lower(): str(r[0])
                            for r in con.execute(f"DESCRIBE {nh_view}").fetchall()
                        }

                        def _nh_col(
                            candidates: tuple[str, ...],
                            default_sql: str = "NULL::VARCHAR",
                        ) -> str:
                            for cname in candidates:
                                if cname in nh_cols:
                                    return '"' + nh_cols[cname].replace('"', '""') + '"'
                            return default_sql

                        cid_col = _nh_col(("state_charter_id", "charter_id"))
                        name_col = _nh_col(
                            (
                                "historical_name",
                                "name_raw",
                                "former_name",
                                "alias_name",
                                "name",
                                "legal_name",
                            )
                        )
                        kind_col = _nh_col(("name_type", "name_kind", "label_kind"))
                        vf_col = _nh_col(
                            ("valid_from", "effective_date", "start_date"), "NULL::DATE"
                        )
                        vt_col = _nh_col(
                            ("valid_through", "end_date", "expiry_date"), "NULL::DATE"
                        )
                        nh_sha_lit = nh_sha.replace("'", "''")
                        nh_selects.append(
                            f"""
                            SELECT
                                {_sql_clean_text(cid_col)} AS state_charter_id,
                                {_sql_clean_text(name_col)} AS label_raw,
                                CASE
                                    WHEN LOWER({_sql_clean_text(kind_col)}) IN ('dba', 'assumed', 'fictitious', 'trade') THEN 'dba'
                                    WHEN LOWER({_sql_clean_text(kind_col)}) IN ('alias', 'alternate') THEN 'alias'
                                    ELSE 'former'
                                END AS label_kind,
                                {_sql_safe_date(vf_col)} AS valid_from,
                                {_sql_safe_date(vt_col)} AS valid_through,
                                '{nh_sha_lit}'::VARCHAR AS source_sha256
                            FROM {nh_view}
                            """
                        )
                    con.execute(
                        "CREATE TEMP VIEW raw_name_history AS " + " UNION ALL ".join(nh_selects)
                    )
                    nh_norm = normalized_sql("nh.label_raw")
                    label_claim_tbl = (
                        con.execute(
                            f"""
                            WITH filtered AS (
                                SELECT
                                    COALESCE(cc.anchor_system, 'state_charter')::VARCHAR AS anchor_system,
                                    COALESCE(cc.anchor_identifier, nh.state_charter_id)::VARCHAR AS anchor_identifier,
                                    nh.label_kind,
                                    nh.label_raw AS label,
                                    {nh_norm} AS norm_lbl,
                                    nh.valid_from,
                                    CASE
                                        WHEN nh.valid_from IS NOT NULL
                                         AND nh.valid_through IS NOT NULL
                                         AND nh.valid_through < nh.valid_from
                                            THEN NULL::DATE
                                        ELSE nh.valid_through
                                    END AS valid_through,
                                    nh.source_sha256
                                FROM raw_name_history AS nh
                                JOIN {label_admitted_view} AS ac ON ac.cid = nh.state_charter_id
                                LEFT JOIN corroborated_cids AS cc ON cc.cid = nh.state_charter_id
                                LEFT JOIN dedup_charters AS dc ON dc.state_charter_id = nh.state_charter_id
                                WHERE nh.state_charter_id <> ''
                                  AND nh.label_raw <> ''
                                  AND {nh_norm} <> ''
                                  AND (dc.norm_name IS NULL OR {nh_norm} <> dc.norm_name)
                            ),
                            deduped AS (
                                SELECT
                                    anchor_system,
                                    anchor_identifier,
                                    label_kind,
                                    norm_lbl,
                                    MIN(label) AS label,
                                    MIN(valid_from) AS valid_from,
                                    MAX(valid_through) AS valid_through,
                                    MIN(source_sha256) AS source_sha256
                                FROM filtered
                                GROUP BY anchor_system, anchor_identifier, label_kind, norm_lbl
                            )
                            SELECT
                                'organization'::VARCHAR AS entity_kind,
                                anchor_system,
                                anchor_identifier,
                                label_kind,
                                label,
                                CAST(0 AS BIGINT) AS tenure,
                                valid_from,
                                CASE
                                    WHEN valid_from IS NOT NULL
                                     AND valid_through IS NOT NULL
                                     AND valid_through < valid_from
                                        THEN NULL::DATE
                                    ELSE valid_through
                                END AS valid_through,
                                source_sha256
                            FROM deduped
                            ORDER BY anchor_system ASC, anchor_identifier ASC, label_kind ASC, label ASC, tenure ASC
                            """
                        )
                        .to_arrow_table()
                        .cast(LABEL_CLAIM_SCHEMA)
                    )

                if self.linked_only_ring1:
                    total_dedup = int(
                        con.execute("SELECT COUNT(*) FROM dedup_charters").fetchone()[0]
                    )
                    ring1_kept_in_input = int(
                        con.execute(
                            """
                            SELECT COUNT(*)
                            FROM dedup_charters AS dc
                            SEMI JOIN ring1_kept_cids AS r1 ON r1.cid = dc.state_charter_id
                            """
                        ).fetchone()[0]
                    )
                    ring1_existing_in_base = int(
                        con.execute(
                            """
                            SELECT COUNT(*)
                            FROM dedup_charters AS dc
                            SEMI JOIN b_existing_charters AS be ON be.cid = dc.state_charter_id
                            SEMI JOIN ring1_kept_cids AS r1 ON r1.cid = dc.state_charter_id
                            """
                        ).fetchone()[0]
                    )
                    ring1_base_xref = int(
                        con.execute(
                            """
                            SELECT COUNT(*)
                            FROM dedup_charters AS dc
                            SEMI JOIN b_cross_registry_charters AS bx ON bx.cid = dc.state_charter_id
                            SEMI JOIN ring1_kept_cids AS r1 ON r1.cid = dc.state_charter_id
                            """
                        ).fetchone()[0]
                    )
                    ring1_edge_cnt = int(
                        con.execute(
                            """
                            SELECT COUNT(*)
                            FROM dedup_charters AS dc
                            SEMI JOIN ring1_kept_cids AS r1 ON r1.cid = dc.state_charter_id
                            WHERE dc.state_charter_id IN (SELECT cid FROM current_edge_cids)
                               OR dc.state_charter_id IN (SELECT cid FROM b_base_edge_charters)
                            """
                        ).fetchone()[0]
                    )
                    ring1_judged_cnt = int(
                        con.execute(
                            """
                            SELECT COUNT(*)
                            FROM dedup_charters AS dc
                            SEMI JOIN b_base_judged_charters AS bj ON bj.cid = dc.state_charter_id
                            SEMI JOIN ring1_kept_cids AS r1 ON r1.cid = dc.state_charter_id
                            """
                        ).fetchone()[0]
                    )
                    ring2_unlinked_cnt = total_dedup - ring1_kept_in_input
                    if target_ring2_dir is not None:
                        ring2_stats = _write_ring2_state_charters_export(
                            con,
                            export_dir=target_ring2_dir,
                            as_of=ctx.as_of,
                            used_pins=used_pins,
                            total_dedup_charters=total_dedup,
                            ring1_existing_in_base=ring1_existing_in_base,
                            ring1_corroborated_gleif=len(corroborated_targets),
                            ring1_existing_cross_registry=ring1_base_xref,
                            ring1_standing_edge_participants=ring1_edge_cnt,
                            ring1_base_judged=ring1_judged_cnt,
                            ring1_preserved_total=ring1_kept_in_input,
                            ring1_entity_obs_emitted=int(entity_obs_tbl.num_rows),
                        )
                    else:
                        ring2_stats = {
                            "schema_version": RING2_STATE_CHARTERS_MANIFEST_SCHEMA_VERSION,
                            "connector": "state_charters",
                            "method_version": STATE_CHARTERS_METHOD_VERSION,
                            "as_of": ctx.as_of.isoformat(),
                            "linked_only_ring1": True,
                            "ring2_export_skipped": True,
                            "total_dedup_charters": total_dedup,
                            "ring1_preserved_total": ring1_kept_in_input,
                            "ring1_existing_in_base": ring1_existing_in_base,
                            "ring1_corroborated_gleif": len(corroborated_targets),
                            "ring1_existing_cross_registry": ring1_base_xref,
                            "ring1_standing_edge_participants": ring1_edge_cnt,
                            "ring1_base_judged": ring1_judged_cnt,
                            "ring1_entity_obs_emitted": int(entity_obs_tbl.num_rows),
                            "ring2_unlinked_skipped": ring2_unlinked_cnt,
                        }
                    (ctx.scratch_dir / RING2_STATE_CHARTERS_STATS_FILENAME).write_text(
                        json.dumps(ring2_stats, indent=2, sort_keys=True) + "\n",
                        encoding="utf-8",
                    )
            finally:
                con.close()

        output = ConnectorOutput(
            entity_obs=entity_obs_tbl,
            id_claim=_table_from_rows(id_claim_rows, ID_CLAIM_SCHEMA),
            rel_claim=_table_from_rows(rel_claim_rows, REL_CLAIM_SCHEMA),
            label_claim=label_claim_tbl,
            judgement_or_queue=_table_from_rows(jq_rows, JUDGEMENT_OR_QUEUE_SCHEMA),
            source_pins=tuple(used_pins),
        )
        _assert_charters_privacy_and_tier2_invariants(output)
        for label, tbl, schema in (
            ("entity_obs", output.entity_obs, ENTITY_OBS_SCHEMA),
            ("id_claim", output.id_claim, ID_CLAIM_SCHEMA),
            ("rel_claim", output.rel_claim, REL_CLAIM_SCHEMA),
            ("label_claim", output.label_claim, LABEL_CLAIM_SCHEMA),
            (
                "judgement_or_queue",
                output.judgement_or_queue,
                JUDGEMENT_OR_QUEUE_SCHEMA,
            ),
        ):
            validate_arrow_table_schema(tbl, schema, label=f"{self.name}.{label}")
        return output


@dataclass(frozen=True, slots=True)
class OpenDataFoundationEnclaveConnector:
    """Optional research enclave connector for OpenDataFoundation state charters (CDLA-Permissive-2.0).

    Strictly ``export_tier = 'enclave_only'``: refused fail-closed by ``validate_connector_registration``
    and ``extract()`` unless ``include_enclave_sources = True``. NEVER exported to ``public_clean`` R2!
    """

    name: str = "odf_state_charters_enclave"
    version: str = "4a.1.0"
    export_tier: ExportTier = "enclave_only"
    mint_tier: MintTier = "tier2_ref"
    statutory_wall_attestation: StatutoryWallAttestation = field(
        default_factory=lambda: StatutoryWallAttestation(
            excludes_52_usc_30111_a_4=True,
            excludes_5_usc_13107=True,
            excludes_daniel_anderl_pii=True,
            ein_never_merge_key=True,
            private_individuals_internal=True,
            notes=(
                "Local research enclave connector for OpenDataFoundation (CDLA-Permissive-2.0) state "
                "charter snapshots; strictly enclave_only (refused unless include_enclave_sources=True), "
                "Tier-2 ref_org only, zero natural persons, zero public_clean R2 export."
            ),
        )
    )
    raw_visual_review_ref: RawVisualReviewRef = field(
        default_factory=lambda: RawVisualReviewRef(
            ticket_id="ss-wave4a-odf-enclave",
            review_doc_path="evaluation/visual-reviews/odf-state-charters-enclave.md",
            original_path="raw/odf-state-charters/sample.parquet",
            original_sha256="d" * 64,
            locator_or_page="odf-enclave#sample:1-25",
            viewed_image_path="evaluation/visual-reviews/odf-enclave-sample.png",
            sample_limits="Optional local enclave only; never exported to public_clean.",
            disposition="unresolved_gap",
        )
    )
    lineage_entry_ref: str = "evaluation/lineage.md#odf-state-charters-enclave"
    identifier_systems: tuple[str, ...] = ("state_charter",)
    relationship_types: tuple[str, ...] = ()
    asserters: tuple[str, ...] = ()

    def extract(self, ctx: ConnectorContext) -> ConnectorOutput:
        """Emit ``internal_evidence_only`` Tier-2 ``ref_org`` charters strictly when ``ctx.include_enclave_sources=True``."""
        if not ctx.include_enclave_sources:
            raise PermissionError(
                "OpenDataFoundationEnclaveConnector has export_tier='enclave_only' and is refused "
                "unless EngineOptions.include_enclave_sources=True"
            )
        pin = ctx.input_pins.get("odf_state_charters")
        if pin is None:
            raise ValueError(
                "OpenDataFoundationEnclaveConnector requires pinned input 'odf_state_charters'"
            )
        verify_input_pin(pin)

        con = _open_duckdb()
        entity_obs_rows: list[dict[str, Any]] = []
        seen: set[str] = set()
        try:
            _register_parquet_literal(con, "odf_in", Path(pin.path))
            for cid, jur, legal_name, status_norm in con.execute(
                """
                SELECT CAST(state_charter_id AS VARCHAR),
                       UPPER(TRIM(CAST(jurisdiction AS VARCHAR))),
                       CAST(legal_name AS VARCHAR),
                       LOWER(COALESCE(CAST(status_norm AS VARCHAR), 'unknown'))
                FROM odf_in
                ORDER BY 1 ASC
                """
            ).fetchall():
                cid_s = _clean_text(cid)
                name_s = _clean_text(legal_name)
                if not cid_s or not name_s or cid_s in seen:
                    continue
                if not STATE_CHARTER_ID_RE.fullmatch(
                    cid_s
                ) or FLOAT_COERCED_CHARTER_RE.fullmatch(cid_s):
                    raise ValueError(
                        f"Invalid state_charter_id in ODF enclave input: {cid_s!r}"
                    )
                seen.add(cid_s)
                if not ctx.allow_tier2_mint:
                    continue
                jur_s = _clean_text(jur).upper()
                st2 = jur_s[3:] if jur_s.startswith("US-") and len(jur_s) == 5 else None
                obs_status = (
                    "inactive"
                    if status_norm in {"dissolved", "forfeited", "merged", "withdrawn"}
                    else "active"
                )
                loc = f"odf-enclave:state_charters@sha256:{pin.sha256}#{_compact_json({'id': cid_s, 'tier': 'enclave_only'})}"
                entity_obs_rows.append(
                    {
                        "obs_key": f"odf-enclave:{cid_s}",
                        "entity_kind": "organization",
                        "anchor_system": "state_charter",
                        "anchor_identifier": cid_s,
                        "canonical_name": name_s,
                        "normalized_name": normalize_name(name_s) or name_s.lower(),
                        "role_or_kind": "state_registered_entity",
                        "parent_anchor_system": None,
                        "parent_anchor_identifier": None,
                        "state": st2,
                        "country": "US",
                        "birth_year": None,
                        "status": obs_status,
                        "audience": "internal_evidence_only",
                        "mint_tier": "tier2_ref",
                        "source_sha256": pin.sha256,
                        "evidence_locator": loc,
                    }
                )
        finally:
            con.close()

        output = ConnectorOutput(
            entity_obs=_table_from_rows(entity_obs_rows, ENTITY_OBS_SCHEMA),
            id_claim=ID_CLAIM_SCHEMA.empty_table(),
            rel_claim=REL_CLAIM_SCHEMA.empty_table(),
            label_claim=LABEL_CLAIM_SCHEMA.empty_table(),
            judgement_or_queue=JUDGEMENT_OR_QUEUE_SCHEMA.empty_table(),
            source_pins=(pin,),
        )
        _assert_charters_privacy_and_tier2_invariants(output)
        for label, tbl, schema in (
            ("entity_obs", output.entity_obs, ENTITY_OBS_SCHEMA),
            ("id_claim", output.id_claim, ID_CLAIM_SCHEMA),
            ("rel_claim", output.rel_claim, REL_CLAIM_SCHEMA),
            ("label_claim", output.label_claim, LABEL_CLAIM_SCHEMA),
            (
                "judgement_or_queue",
                output.judgement_or_queue,
                JUDGEMENT_OR_QUEUE_SCHEMA,
            ),
        ):
            validate_arrow_table_schema(tbl, schema, label=f"{self.name}.{label}")
        return output


def _digest_short(value: str) -> str:
    return sha256(value.encode("utf-8")).hexdigest()[:16]


__all__ = [
    "FLOAT_COERCED_CHARTER_RE",
    "GLEIF_STATE_SOS_RA_CODES",
    "RING2_STATE_CHARTERS_MANIFEST_FILENAME",
    "RING2_STATE_CHARTERS_MANIFEST_SCHEMA_VERSION",
    "RING2_STATE_CHARTERS_REF_FILENAME",
    "RING2_STATE_CHARTERS_REF_SCHEMA",
    "RING2_STATE_CHARTERS_STATS_FILENAME",
    "RULING_AGENT_COLLISION",
    "RULING_MANAGER_AMBIGUOUS",
    "RULING_MANAGER_CYCLE",
    "RULING_MERGER_CYCLE",
    "STATE_CHARTERS_ACTOR",
    "STATE_CHARTERS_ASSERTER",
    "STATE_CHARTERS_ENCLAVE_METHOD_VERSION",
    "STATE_CHARTERS_MERGERS_ASSERTER",
    "STATE_CHARTERS_METHOD_VERSION",
    "STATE_CHARTER_ID_RE",
    "OpenDataFoundationEnclaveConnector",
    "StateChartersConnector",
    "is_strictly_corporate_manager",
    "normalize_charter_number_for_gleif_match",
]
