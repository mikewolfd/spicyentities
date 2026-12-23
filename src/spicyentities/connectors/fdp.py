"""Federal Demonstration Partnership (FDP) Clearinghouse university UEI bridge connector (`ss-4gai`).

Ingests the retained FDP Clearinghouse active university/research UEI roster
(376 active university/research UEIs):

- Emits ``common_name`` and ``legal_name`` ``label_claim`` aliases onto matched
  higher-education/research organizations.
- Attaches missing verified UEIs (including SUNY's missing UEI onto the active
  SUNY system/university entity) via ``id_claim`` (``source_system="sam"``,
  ``is_primary=False``) or proposes corroborated ``sam <-> ipeds_unitid/ipeds_system/ror``
  reconciliations via ``judgement_or_queue`` (``evidence_grade="E3"``,
  ``method_version="fdp-university-uei@v1"``).
- **Strict Foundation Isolation Guard:** NEVER propagates campus UEIs, campus
  grants, or campus labels onto separate university foundations, research
  foundations, endowments, alumni associations, or auxiliary organizations
  (e.g., ``State University of New York`` vs ``Research Foundation for the
  State University of New York``). Any campus↔foundation mismatch is strictly
  held in ``review_queue`` (``ruling="fdp-foundation-held"``, ``disposition="held"``).
- **Zero Bare Name-Only Merges:** Requires normalized institution name + US
  state + independent corroboration (web domain, OPEID, explicit IPEDS/ROR ID,
  or verified SUNY system alignment).
"""

from __future__ import annotations

import json
import re
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import Any
from urllib.parse import urlparse

import duckdb
import pyarrow as pa
import pyarrow.csv as pv
import pyarrow.dataset as ds
from refspec.spicyentities.keys import KeyErrorDiagnostic, UeiKey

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
from spicyentities.nonprofit_review import _BRIDGE_MACROS, bridge_key

FDP_METHOD_VERSION = "fdp-university-uei@v1"
FDP_ACTOR = "connector:fdp-clearinghouse@1.0.0"
FDP_QUEUE_RULING = "fdp-foundation-held"

# Strict separate-entity foundation/auxiliary detector: campus UEIs and grants must NEVER
# propagate across the campus <-> separate university foundation boundary!
FOUNDATION_ENTITY_RE = re.compile(
    r"(?i)\b("
    r"research\s+foundation|"
    r"university\s+foundation|"
    r"college\s+foundation|"
    r"development\s+foundation|"
    r"athletic\s+association|"
    r"alumni\s+association|"
    r"auxiliary\s+(?:services|corporation|enterprises)|"
    r"endowment(?:\s+fund)?|"
    r"foundation\s+(?:for|of)\s+the|"
    r"foundation\b"
    r")"
)

_SUNY_CANONICAL_KEYS: frozenset[str] = frozenset({
    "state university of new york",
    "suny",
    "state university of new york system",
    "the state university of new york",
})

_DEFAULT_VISUAL_REVIEW = RawVisualReviewRef(
    ticket_id="ss-4gai",
    review_doc_path="evaluation/visual-reviews/fdp-clearinghouse-ueis.md",
    original_path="raw/fdp/fdp_clearinghouse_organizations.parquet",
    original_sha256="0" * 64,
    locator_or_page="fdp_clearinghouse_organizations.parquet#uei",
    viewed_image_path="evaluation/visual-reviews/fdp-clearinghouse-sample.png",
    sample_limits=(
        "Pending 2-INT attachment of pinned FDP Clearinghouse SHA-256 and rendered visual review "
        "(376 active university UEIs, SUNY UEI, and strict campus vs separate foundation separation)."
    ),
    disposition="unresolved_gap",
)


def _connect_duckdb(scratch_dir: Path | None = None) -> duckdb.DuckDBPyConnection:
    con = duckdb.connect(":memory:")
    con.execute("SET memory_limit = '2GB'")
    con.execute("SET threads = 3")
    con.execute("SET preserve_insertion_order = false")
    con.execute("SET TimeZone = 'UTC'")
    if scratch_dir is not None:
        scratch_dir.mkdir(parents=True, exist_ok=True)
        quoted = str(scratch_dir).replace("'", "''")
        con.execute(f"SET temp_directory = '{quoted}'")
    return con


def _register_parquet_glob_safe(
    con: duckdb.DuckDBPyConnection, view_name: str, path: Path
) -> None:
    raw = str(path)
    if any(ch in raw for ch in "*?[]"):
        con.register(view_name, ds.dataset(path, format="parquet"))
    else:
        con.register(view_name, con.read_parquet(raw))


def is_separate_foundation(name: str | None) -> bool:
    """Return True iff ``name`` identifies a separate university/research foundation or auxiliary."""
    return bool(name and FOUNDATION_ENTITY_RE.search(name))


def normalize_domain(raw: str | None) -> str:
    """Extract normalized root web domain (lowercase, stripping scheme/www/path)."""
    text = (raw or "").strip().lower()
    if not text:
        return ""
    if "://" not in text:
        text = "https://" + text
    host = (urlparse(text).hostname or "").strip().lower()
    if host.startswith("www."):
        host = host[4:]
    return host


def _is_valid_uei(raw: str | None) -> bool:
    cleaned = (raw or "").strip().upper()
    if not cleaned:
        return False
    try:
        return UeiKey.parse(cleaned).canonical_id == cleaned
    except KeyErrorDiagnostic:
        return False


def _load_fdp_table(con: duckdb.DuckDBPyConnection, pin: ConnectorInputPin) -> None:
    suffix = pin.path.suffix.lower()
    if suffix == ".parquet":
        _register_parquet_glob_safe(con, "raw_fdp", pin.path)
    elif suffix in (".csv", ".tsv"):
        raw_str = str(pin.path)
        delim = "\t" if suffix == ".tsv" else ","
        if any(ch in raw_str for ch in "*?[]"):
            tbl = pv.read_csv(
                pin.path,
                parse_options=pv.ParseOptions(delimiter=delim),
                convert_options=pv.ConvertOptions(
                    auto_dict_encode=False,
                    strings_can_be_null=True,
                ),
            )
            con.register("raw_fdp", tbl)
        else:
            csv_sql = raw_str.replace("'", "''")
            con.execute(
                f"CREATE TEMP VIEW raw_fdp AS SELECT * FROM read_csv('{csv_sql}', "
                f"header=true, all_varchar=true, delim='{delim}')"
            )
    else:
        raise ValueError(f"Unsupported FDP input format {pin.path.suffix!r}; expected .parquet or .csv")


@dataclass
class FdpClearinghouseConnector:
    """Declarative connector for FDP Clearinghouse university/research UEIs and label aliases."""

    roster_pin: ConnectorInputPin | None = None
    name: str = "fdp-clearinghouse"
    version: str = "1.0.0"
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
                "Public institutional FDP Expanded Clearinghouse university/research UEI profiles "
                "only; zero individual PII, zero bare name-only merges, and strict refusal of "
                "campus-to-foundation propagation."
            ),
        )
    )
    raw_visual_review_ref: RawVisualReviewRef = field(default_factory=lambda: _DEFAULT_VISUAL_REVIEW)
    lineage_entry_ref: str = "evaluation/lineage.md#fdp-clearinghouse"
    identifier_systems: tuple[str, ...] = ("sam", "ipeds_unitid", "ipeds_system", "ror", "opeid")
    relationship_types: tuple[str, ...] = ()
    asserters: tuple[str, ...] = ()

    def _resolve_pin(self, ctx: ConnectorContext) -> ConnectorInputPin:
        pin = self.roster_pin or ctx.input_pins.get("fdp_roster")
        if pin is None:
            raise ValueError("FdpClearinghouseConnector requires 'fdp_roster' ConnectorInputPin")
        return pin

    def extract(self, ctx: ConnectorContext) -> ConnectorOutput:
        pin = self._resolve_pin(ctx)
        actual_sha, _ = verify_input_pin(pin)

        orgs_path = ctx.base_tables.get("linked/organizations")
        ids_path = ctx.base_tables.get("linked/entity-identifiers")
        if orgs_path is None or ids_path is None:
            raise ValueError(
                "FdpClearinghouseConnector requires base_tables['linked/organizations'] "
                "and base_tables['linked/entity-identifiers']"
            )
        labels_path = ctx.base_tables.get("linked/entity-labels")
        created_at = datetime(ctx.as_of.year, ctx.as_of.month, ctx.as_of.day, tzinfo=UTC)

        con = _connect_duckdb(ctx.scratch_dir / "duckdb-tmp")
        try:
            con.execute(_BRIDGE_MACROS)
            _register_parquet_glob_safe(con, "base_orgs", orgs_path)
            _register_parquet_glob_safe(con, "base_ids", ids_path)
            if labels_path is not None and labels_path.exists():
                _register_parquet_glob_safe(con, "base_labels", labels_path)
            else:
                con.execute(
                    "CREATE TEMP VIEW base_labels AS "
                    "SELECT NULL::VARCHAR AS entity_kind, NULL::VARCHAR AS entity_id, "
                    "NULL::VARCHAR AS label_kind, NULL::VARCHAR AS label WHERE FALSE"
                )
            _load_fdp_table(con, pin)

            fdp_cols = {row[0] for row in con.execute("DESCRIBE raw_fdp").fetchall()}
            if "uei" not in fdp_cols or not ({"legal_name", "common_name"} & fdp_cols):
                raise ValueError(
                    f"FDP roster missing required columns ('uei' and 'legal_name'/'common_name'): {sorted(fdp_cols)}"
                )

            def _opt_col(col_name: str, default_sql: str = "''") -> str:
                return f"coalesce(trim({col_name}::VARCHAR), '')" if col_name in fdp_cols else default_sql

            status_col = _opt_col("status", "'active'")
            legal_col = _opt_col("legal_name", "''")
            common_col = _opt_col("common_name", "''")
            state_col = _opt_col("state", "''")
            domain_col = _opt_col("domain", _opt_col("website", "''"))
            opeid_col = _opt_col("opeid", "''")
            ipeds_col = _opt_col("ipeds_unitid", "''")
            ror_col = _opt_col("ror_id", _opt_col("ror", "''"))
            entity_type_col = _opt_col("organization_type", _opt_col("entity_type", "''"))
            fdp_id_col = _opt_col("fdp_id", "upper(trim(uei::VARCHAR))")

            fdp_rows = con.execute(
                f"""
                SELECT
                    upper(trim(uei::VARCHAR)) AS uei,
                    {fdp_id_col} AS fdp_id,
                    {legal_col} AS legal_name,
                    {common_col} AS common_name,
                    upper({state_col}) AS state,
                    {domain_col} AS domain_raw,
                    {opeid_col} AS opeid,
                    {ipeds_col} AS ipeds_unitid,
                    {ror_col} AS ror_id,
                    lower({status_col}) AS status,
                    lower({entity_type_col}) AS entity_type
                FROM raw_fdp
                ORDER BY upper(trim(uei::VARCHAR)), {fdp_id_col}
                """
            ).fetchall()

            # Load active publishable higher-ed / research / SAM catalog targets cleanly via DuckDB.
            org_cols = {row[0] for row in con.execute("DESCRIBE base_orgs").fetchall()}
            org_domain_sql = (
                "coalesce(trim(o.website::VARCHAR), '')"
                if "website" in org_cols
                else ("coalesce(trim(o.domain::VARCHAR), '')" if "domain" in org_cols else "''")
            )
            base_org_rows = con.execute(
                f"""
                WITH primary_ids AS (
                    SELECT org_id, source_system, source_identifier
                    FROM base_ids
                    WHERE entity_kind = 'organization' AND is_primary = TRUE AND valid_through IS NULL
                    QUALIFY COUNT(*) OVER (PARTITION BY org_id) = 1
                ),
                all_ids AS (
                    SELECT
                        org_id,
                        list(DISTINCT source_identifier) FILTER (WHERE source_system = 'sam') AS sam_ueis,
                        list(DISTINCT source_identifier) FILTER (WHERE source_system = 'ipeds_unitid') AS ipeds_ids,
                        list(DISTINCT source_identifier) FILTER (WHERE source_system = 'ipeds_system') AS ipeds_sys_ids,
                        list(DISTINCT source_identifier) FILTER (WHERE source_system = 'ror') AS ror_ids,
                        list(DISTINCT source_identifier) FILTER (WHERE source_system = 'opeid') AS opeids
                    FROM base_ids
                    WHERE entity_kind = 'organization' AND valid_through IS NULL
                    GROUP BY org_id
                ),
                all_labels AS (
                    SELECT entity_id AS org_id, list(DISTINCT label) AS labels
                    FROM base_labels
                    WHERE entity_kind = 'organization'
                    GROUP BY entity_id
                )
                SELECT
                    o.org_id,
                    o.canonical_name,
                    o.org_kind,
                    upper(trim(coalesce(o.state, ''))) AS state,
                    {org_domain_sql} AS domain_raw,
                    p.source_system AS anchor_system,
                    p.source_identifier AS anchor_identifier,
                    coalesce(a.sam_ueis, []::VARCHAR[]) AS sam_ueis,
                    coalesce(a.ipeds_ids, []::VARCHAR[]) AS ipeds_ids,
                    coalesce(a.ipeds_sys_ids, []::VARCHAR[]) AS ipeds_sys_ids,
                    coalesce(a.ror_ids, []::VARCHAR[]) AS ror_ids,
                    coalesce(a.opeids, []::VARCHAR[]) AS opeids,
                    coalesce(l.labels, []::VARCHAR[]) AS labels
                FROM base_orgs AS o
                JOIN primary_ids AS p ON p.org_id = o.org_id
                LEFT JOIN all_ids AS a ON a.org_id = o.org_id
                LEFT JOIN all_labels AS l ON l.org_id = o.org_id
                WHERE o.status = 'active' AND o.audience = 'publishable'
                """
            ).fetchall()
        finally:
            con.close()

        # Index active publishable catalog orgs for deterministic O(1) lookup.
        orgs_by_id: dict[str, dict[str, Any]] = {}
        orgs_by_sam: dict[str, list[str]] = {}
        orgs_by_ipeds: dict[str, list[str]] = {}
        orgs_by_ror: dict[str, list[str]] = {}
        orgs_by_opeid: dict[str, list[str]] = {}
        orgs_by_domain: dict[str, list[str]] = {}
        orgs_by_name_state: dict[tuple[str, str], list[str]] = {}

        for (
            org_id,
            canonical_name,
            org_kind,
            state,
            domain_raw,
            anchor_system,
            anchor_identifier,
            sam_ueis,
            ipeds_ids,
            ipeds_sys_ids,
            ror_ids,
            opeids,
            labels,
        ) in base_org_rows:
            all_names = [canonical_name, *labels]
            raw_name_keys = {bridge_key(n) for n in all_names if bridge_key(n)}
            name_keys = raw_name_keys | {
                k.removeprefix("the ") for k in raw_name_keys if k.startswith("the ")
            }
            norm_dom = normalize_domain(domain_raw)
            info = {
                "org_id": org_id,
                "canonical_name": canonical_name,
                "canonical_key": bridge_key(canonical_name),
                "name_keys": name_keys,
                "existing_labels_lower": {n.strip().lower() for n in all_names if n and n.strip()},
                "org_kind": org_kind,
                "state": state,
                "domain": norm_dom,
                "anchor_system": anchor_system,
                "anchor_identifier": anchor_identifier,
                "sam_ueis": set(sam_ueis),
                "ipeds_ids": set(ipeds_ids),
                "ipeds_sys_ids": set(ipeds_sys_ids),
                "ror_ids": set(ror_ids),
                "opeids": set(opeids),
                "is_foundation": is_separate_foundation(canonical_name),
            }
            orgs_by_id[org_id] = info
            for u in sam_ueis:
                orgs_by_sam.setdefault(u.upper(), []).append(org_id)
            for u in ipeds_ids:
                orgs_by_ipeds.setdefault(u, []).append(org_id)
            for r in ror_ids:
                orgs_by_ror.setdefault(r, []).append(org_id)
            for op in opeids:
                orgs_by_opeid.setdefault(op, []).append(org_id)
            if norm_dom:
                orgs_by_domain.setdefault(norm_dom, []).append(org_id)
            for nk in name_keys:
                if state:
                    orgs_by_name_state.setdefault((nk, state), []).append(org_id)

        id_claims: list[dict[str, Any]] = []
        label_claims: list[dict[str, Any]] = []
        jq_rows: list[dict[str, Any]] = []
        seen_id_claims: set[tuple[str, str, str]] = set()
        seen_labels: set[tuple[str, str, str, str]] = set()
        seen_judgements: set[tuple[str, str, str, str]] = set()

        for (
            uei,
            fdp_id,
            legal_name,
            common_name,
            state,
            domain_raw,
            opeid,
            ipeds_unitid,
            ror_id,
            status,
            entity_type,
        ) in fdp_rows:
            if status and status not in ("active", "current", "open", "true", "t", "1"):
                continue
            locator = (
                f"fdp:clearinghouse@sha256:{actual_sha}#"
                + json.dumps({"fdp_id": fdp_id, "uei": uei}, sort_keys=True, separators=(",", ":"))
            )
            if not _is_valid_uei(uei):
                jq_rows.append({
                    "record_kind": "review_queue",
                    "entity_kind": "organization",
                    "left_source_system": "sam",
                    "left_source_identifier": uei or fdp_id or "invalid",
                    "right_source_system": None,
                    "right_source_identifier": None,
                    "verdict_or_proposed": "hold",
                    "evidence_grade": None,
                    "method_version": FDP_METHOD_VERSION,
                    "actor": FDP_ACTOR,
                    "created_at": created_at,
                    "retracted_at": None,
                    "rationale_or_detail": f"Invalid FDP UEI grammar for {legal_name or common_name!r}",
                    "audience": "internal_evidence_only",
                    "category": "fdp-invalid-uei-held",
                    "reason": "FDP row UEI failed RefSpec UeiKey grammar",
                    "locator": locator,
                    "disposition": "held",
                    "ruling": FDP_QUEUE_RULING,
                    "source_sha256": actual_sha,
                })
                continue

            fdp_domain = normalize_domain(domain_raw)
            fdp_legal_key = bridge_key(legal_name)
            fdp_common_key = bridge_key(common_name)
            raw_fdp_keys = {k for k in (fdp_legal_key, fdp_common_key) if k}
            fdp_keys = raw_fdp_keys | {
                k.removeprefix("the ") for k in raw_fdp_keys if k.startswith("the ")
            }
            fdp_is_foundation = (
                is_separate_foundation(legal_name)
                or is_separate_foundation(common_name)
                or "foundation" in entity_type
            )
            fdp_is_suny = bool(fdp_keys & _SUNY_CANONICAL_KEYS) and state == "NY" and not fdp_is_foundation

            # Candidate higher-ed/research targets (ipeds_unitid, ipeds_system, ror) in base catalog.
            candidate_ids: set[str] = set()
            if ipeds_unitid and ipeds_unitid in orgs_by_ipeds:
                candidate_ids.update(orgs_by_ipeds[ipeds_unitid])
            if ror_id and ror_id in orgs_by_ror:
                candidate_ids.update(orgs_by_ror[ror_id])
            if opeid and opeid in orgs_by_opeid:
                candidate_ids.update(orgs_by_opeid[opeid])
            if fdp_domain and fdp_domain in orgs_by_domain:
                candidate_ids.update(orgs_by_domain[fdp_domain])
            for nk in fdp_keys:
                if state:
                    candidate_ids.update(orgs_by_name_state.get((nk, state), ()))

            # Separate higher-ed/research anchors from existing SAM-only org holding this UEI.
            sam_holder_ids = orgs_by_sam.get(uei, [])
            sam_holder = orgs_by_id[sam_holder_ids[0]] if len(sam_holder_ids) == 1 else None

            # Screen candidates for foundation boundary violations BEFORE selecting a corroborated target.
            corroborated_targets: list[tuple[dict[str, Any], list[str]]] = []
            foundation_blocked: list[dict[str, Any]] = []
            uncorroborated_name_only: list[dict[str, Any]] = []

            for cid in sorted(candidate_ids):
                cand = orgs_by_id[cid]
                if cand["anchor_system"] not in ("ipeds_unitid", "ipeds_system", "ror"):
                    continue
                # CRITICAL FOUNDATION ISOLATION GUARD:
                # Never propagate campus UEIs/grants onto separate university foundations (or vice versa)!
                if fdp_is_foundation != cand["is_foundation"]:
                    foundation_blocked.append(cand)
                    continue
                if fdp_is_foundation and cand["is_foundation"]:
                    # Even if both are foundations, require exact normalized name + state match!
                    if not (fdp_keys & cand["name_keys"]) or (state and cand["state"] and cand["state"] != state):
                        foundation_blocked.append(cand)
                        continue

                # Require exact normalized name + state match.
                name_ok = bool(fdp_keys & cand["name_keys"]) or (
                    fdp_is_suny and bool(cand["name_keys"] & _SUNY_CANONICAL_KEYS)
                )
                state_ok = bool(state) and cand["state"] == state
                if not (name_ok and state_ok):
                    continue

                # Independent non-name corroboration gate (zero bare name-only merges!).
                corroborators: list[str] = []
                if ipeds_unitid and ipeds_unitid in cand["ipeds_ids"]:
                    corroborators.append(f"ipeds_unitid:{ipeds_unitid}")
                if ror_id and ror_id in cand["ror_ids"]:
                    corroborators.append(f"ror:{ror_id}")
                if opeid and opeid in cand["opeids"]:
                    corroborators.append(f"opeid:{opeid}")
                if fdp_domain and cand["domain"] and fdp_domain == cand["domain"]:
                    corroborators.append(f"domain:{fdp_domain}")
                if fdp_is_suny and cand["anchor_system"] == "ipeds_system" and cand["state"] == "NY":
                    corroborators.append("suny_system_corroborated")

                if corroborators:
                    corroborated_targets.append((cand, corroborators))
                else:
                    uncorroborated_name_only.append(cand)

            # Also check if an existing SAM holder is a separate foundation vs campus FDP record!
            if sam_holder is not None and fdp_is_foundation != sam_holder["is_foundation"]:
                foundation_blocked.append(sam_holder)

            if foundation_blocked and not corroborated_targets:
                blocked_target = foundation_blocked[0]
                blocked_campus_ref = f"{blocked_target['anchor_system']}:{blocked_target['anchor_identifier']}"
                jq_rows.append({
                    "record_kind": "review_queue",
                    "entity_kind": "organization",
                    "left_source_system": "sam",
                    "left_source_identifier": uei,
                    "right_source_system": None,
                    "right_source_identifier": None,
                    "verdict_or_proposed": "hold",
                    "evidence_grade": None,
                    "method_version": FDP_METHOD_VERSION,
                    "actor": FDP_ACTOR,
                    "created_at": created_at,
                    "retracted_at": None,
                    "rationale_or_detail": (
                        f"Foundation isolation guard blocked FDP {legal_name or common_name!r} "
                        f"(is_foundation={fdp_is_foundation}) vs catalog {blocked_target['canonical_name']!r} "
                        f"[{blocked_campus_ref}] (is_foundation={blocked_target['is_foundation']})"
                    ),
                    "audience": "internal_evidence_only",
                    "category": "fdp-foundation-blocked",
                    "reason": "Campus UEIs and grants must never propagate to separate university foundations",
                    "locator": f"{locator}&blocked_target={blocked_campus_ref}",
                    "disposition": "held",
                    "ruling": FDP_QUEUE_RULING,
                    "source_sha256": actual_sha,
                })
                continue

            if len(corroborated_targets) > 1:
                jq_rows.append({
                    "record_kind": "review_queue",
                    "entity_kind": "organization",
                    "left_source_system": "sam",
                    "left_source_identifier": uei,
                    "right_source_system": corroborated_targets[0][0]["anchor_system"],
                    "right_source_identifier": corroborated_targets[0][0]["anchor_identifier"],
                    "verdict_or_proposed": "unsure",
                    "evidence_grade": None,
                    "method_version": FDP_METHOD_VERSION,
                    "actor": FDP_ACTOR,
                    "created_at": created_at,
                    "retracted_at": None,
                    "rationale_or_detail": (
                        f"Ambiguous FDP match ({len(corroborated_targets)} targets) for UEI {uei} "
                        f"({legal_name or common_name!r})"
                    ),
                    "audience": "internal_evidence_only",
                    "category": "fdp-ambiguous-target-held",
                    "reason": "Multiple active university entities matched FDP record",
                    "locator": locator,
                    "disposition": "held",
                    "ruling": FDP_QUEUE_RULING,
                    "source_sha256": actual_sha,
                })
                continue

            target_org: dict[str, Any] | None = None
            target_corroborators: list[str] = []

            if len(corroborated_targets) == 1:
                target_org, target_corroborators = corroborated_targets[0]
                # Double-check foundation isolation against any SAM holder too.
                if sam_holder is not None and sam_holder["is_foundation"] != target_org["is_foundation"]:
                    blocked_campus_ref = f"{target_org['anchor_system']}:{target_org['anchor_identifier']}"
                    jq_rows.append({
                        "record_kind": "review_queue",
                        "entity_kind": "organization",
                        "left_source_system": "sam",
                        "left_source_identifier": uei,
                        "right_source_system": None,
                        "right_source_identifier": None,
                        "verdict_or_proposed": "hold",
                        "evidence_grade": None,
                        "method_version": FDP_METHOD_VERSION,
                        "actor": FDP_ACTOR,
                        "created_at": created_at,
                        "retracted_at": None,
                        "rationale_or_detail": (
                            f"SAM holder {sam_holder['canonical_name']!r} (foundation={sam_holder['is_foundation']}) "
                            f"conflicts with campus target {target_org['canonical_name']!r} [{blocked_campus_ref}]"
                        ),
                        "audience": "internal_evidence_only",
                        "category": "fdp-foundation-blocked",
                        "reason": "SAM UEI belongs to a separate university foundation; campus merge forbidden",
                        "locator": f"{locator}&blocked_target={blocked_campus_ref}",
                        "disposition": "held",
                        "ruling": FDP_QUEUE_RULING,
                        "source_sha256": actual_sha,
                    })
                    continue

                conflicting_existing_ueis = sorted(target_org["sam_ueis"] - {uei})
                if conflicting_existing_ueis:
                    jq_rows.append({
                        "record_kind": "review_queue",
                        "entity_kind": "organization",
                        "left_source_system": "sam",
                        "left_source_identifier": uei,
                        "right_source_system": target_org["anchor_system"],
                        "right_source_identifier": target_org["anchor_identifier"],
                        "verdict_or_proposed": "hold",
                        "evidence_grade": None,
                        "method_version": FDP_METHOD_VERSION,
                        "actor": FDP_ACTOR,
                        "created_at": created_at,
                        "retracted_at": None,
                        "rationale_or_detail": (
                            f"Target {target_org['canonical_name']!r} already holds different SAM UEI(s): "
                            f"{conflicting_existing_ueis}; refusing conflicting UEI {uei}"
                        ),
                        "audience": "internal_evidence_only",
                        "category": "fdp-conflicting-uei-held",
                        "reason": "Target university already holds a different SAM UEI (once_per_entity conflict)",
                        "locator": locator,
                        "disposition": "held",
                        "ruling": FDP_QUEUE_RULING,
                        "source_sha256": actual_sha,
                    })
                    continue

                if sam_holder is not None and sam_holder["org_id"] != target_org["org_id"]:
                    # Both SAM entity and IPEDS/ROR university entity exist separately -> propose positive judgement!
                    jkey = ("sam", uei, target_org["anchor_system"], target_org["anchor_identifier"])
                    if jkey not in seen_judgements:
                        seen_judgements.add(jkey)
                        jq_rows.append({
                            "record_kind": "judgement",
                            "entity_kind": "organization",
                            "left_source_system": "sam",
                            "left_source_identifier": uei,
                            "right_source_system": target_org["anchor_system"],
                            "right_source_identifier": target_org["anchor_identifier"],
                            "verdict_or_proposed": "positive",
                            "evidence_grade": "E3",
                            "method_version": FDP_METHOD_VERSION,
                            "actor": FDP_ACTOR,
                            "created_at": created_at,
                            "retracted_at": None,
                            "rationale_or_detail": (
                                f"FDP Clearinghouse corroborated university link ({state}, "
                                f"corroborators={','.join(target_corroborators)})"
                            ),
                            "audience": "publishable",
                            "category": None,
                            "reason": None,
                            "locator": locator,
                            "disposition": None,
                            "ruling": None,
                            "source_sha256": actual_sha,
                        })
                elif uei not in target_org["sam_ueis"] and len(sam_holder_ids) == 0:
                    # Missing UEI on active university/system (e.g., SUNY missing UEI!) -> attach via id_claim!
                    ikey = (target_org["anchor_system"], target_org["anchor_identifier"], uei)
                    if ikey not in seen_id_claims:
                        seen_id_claims.add(ikey)
                        id_claims.append({
                            "entity_kind": "organization",
                            "anchor_system": target_org["anchor_system"],
                            "anchor_identifier": target_org["anchor_identifier"],
                            "source_system": "sam",
                            "source_identifier": uei,
                            "is_primary": False,
                            "valid_from": None,
                            "valid_through": None,
                            "audience": "publishable",
                            "evidence_grade": "E3",
                            "method_version": FDP_METHOD_VERSION,
                            "source_sha256": actual_sha,
                            "evidence_locator": locator,
                        })
            elif sam_holder is not None and not (fdp_is_foundation != sam_holder["is_foundation"]):
                # Already anchored on SAM -> still emit corroborated common_name/legal_name aliases!
                if fdp_keys & sam_holder["name_keys"] or (
                    fdp_domain and sam_holder["domain"] and fdp_domain == sam_holder["domain"]
                ):
                    target_org = sam_holder
            elif uncorroborated_name_only:
                cand = uncorroborated_name_only[0]
                jq_rows.append({
                    "record_kind": "review_queue",
                    "entity_kind": "organization",
                    "left_source_system": "sam",
                    "left_source_identifier": uei,
                    "right_source_system": cand["anchor_system"],
                    "right_source_identifier": cand["anchor_identifier"],
                    "verdict_or_proposed": "unsure",
                    "evidence_grade": None,
                    "method_version": FDP_METHOD_VERSION,
                    "actor": FDP_ACTOR,
                    "created_at": created_at,
                    "retracted_at": None,
                    "rationale_or_detail": (
                        f"Name+state hit without domain/OPEID/IPEDS/ROR corroboration for "
                        f"{legal_name or common_name!r} ({state})"
                    ),
                    "audience": "internal_evidence_only",
                    "category": "fdp-uncorroborated-name-held",
                    "reason": "Bare name-only university merges are forbidden; requires domain/OPEID/IPEDS/ROR corroboration",
                    "locator": locator,
                    "disposition": "held",
                    "ruling": FDP_QUEUE_RULING,
                    "source_sha256": actual_sha,
                })
                continue

            # Emit common_name and legal_name label_claim aliases onto the verified target entity
            # (never emitting a foundation label onto a campus entity!).
            if target_org is not None:
                for label_text, label_kind in (
                    (common_name, "alias"),
                    (legal_name, "alias"),
                ):
                    cleaned = label_text.strip()
                    if not cleaned:
                        continue
                    if is_separate_foundation(cleaned) != target_org["is_foundation"]:
                        continue
                    if cleaned.lower() in target_org["existing_labels_lower"]:
                        continue
                    lkey = (
                        target_org["anchor_system"],
                        target_org["anchor_identifier"],
                        label_kind,
                        cleaned.lower(),
                    )
                    if lkey in seen_labels:
                        continue
                    seen_labels.add(lkey)
                    label_claims.append({
                        "entity_kind": "organization",
                        "anchor_system": target_org["anchor_system"],
                        "anchor_identifier": target_org["anchor_identifier"],
                        "label_kind": label_kind,
                        "label": cleaned,
                        "tenure": 0,
                        "valid_from": None,
                        "valid_through": None,
                        "source_sha256": actual_sha,
                    })

        id_claim = (
            pa.Table.from_pylist(id_claims, schema=ID_CLAIM_SCHEMA)
            if id_claims
            else ID_CLAIM_SCHEMA.empty_table()
        )
        label_claim = (
            pa.Table.from_pylist(label_claims, schema=LABEL_CLAIM_SCHEMA)
            if label_claims
            else LABEL_CLAIM_SCHEMA.empty_table()
        )
        judgement_or_queue = (
            pa.Table.from_pylist(jq_rows, schema=JUDGEMENT_OR_QUEUE_SCHEMA)
            if jq_rows
            else JUDGEMENT_OR_QUEUE_SCHEMA.empty_table()
        )
        output = ConnectorOutput(
            entity_obs=ENTITY_OBS_SCHEMA.empty_table(),
            id_claim=id_claim,
            rel_claim=REL_CLAIM_SCHEMA.empty_table(),
            label_claim=label_claim,
            judgement_or_queue=judgement_or_queue,
            source_pins=(pin,),
        )
        validate_arrow_table_schema(output.entity_obs, ENTITY_OBS_SCHEMA, label=f"{self.name}.entity_obs")
        validate_arrow_table_schema(output.id_claim, ID_CLAIM_SCHEMA, label=f"{self.name}.id_claim")
        validate_arrow_table_schema(output.rel_claim, REL_CLAIM_SCHEMA, label=f"{self.name}.rel_claim")
        validate_arrow_table_schema(output.label_claim, LABEL_CLAIM_SCHEMA, label=f"{self.name}.label_claim")
        validate_arrow_table_schema(
            output.judgement_or_queue, JUDGEMENT_OR_QUEUE_SCHEMA, label=f"{self.name}.judgement_or_queue"
        )
        return output


__all__ = [
    "FDP_ACTOR",
    "FDP_METHOD_VERSION",
    "FDP_QUEUE_RULING",
    "FOUNDATION_ENTITY_RE",
    "FdpClearinghouseConnector",
    "is_separate_foundation",
    "normalize_domain",
]
