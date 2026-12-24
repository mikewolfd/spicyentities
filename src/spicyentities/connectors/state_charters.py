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
import re
from collections.abc import Mapping
from dataclasses import dataclass, field
from datetime import UTC, date, datetime
from hashlib import sha256
from pathlib import Path
from typing import Any

import duckdb
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.dataset as ds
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
    validate_arrow_table_schema,
    verify_input_pin,
)
from spicyentities.connectors.ror_rels import tarjan_scc_cycle_map
from spicyentities.names import normalize_name, normalized_sql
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
STATE_CHARTERS_ENCLAVE_METHOD_VERSION = "odf-state-charters-enclave@1.0"

RULING_AGENT_COLLISION = "state-charter-agent-collision-held"
RULING_MANAGER_AMBIGUOUS = "state-charter-manager-ambiguous-held"
RULING_MANAGER_CYCLE = "state-charter-manager-cycle-held"

STATE_CHARTER_ID_RE = re.compile(r"^US-[A-Z]{2}\|[A-Za-z0-9._-]{1,64}$")
FLOAT_COERCED_CHARTER_RE = re.compile(r"^US-[A-Z]{2}\|[0-9]+\.0+$")

# Official GLEIF Registration Authority codes for covered U.S. State Secretaries of State.
# Only exact <ra_code>|<jurisdiction>|<charter_number> matches in base entity_identifiers
# may corroborate a state charter onto an existing Tier-1 spine org (zero bare-number merges!).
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
    "US-WA": frozenset({"RA000641"}),
    "US-WI": frozenset({"RA000642"}),
}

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
_CTRL_RE = re.compile(r"[\x00-\x1f\x7f]+")
_WS_RE = re.compile(r"\s+")


def _clean_text(value: object) -> str:
    if value is None:
        return ""
    return _WS_RE.sub(" ", _CTRL_RE.sub(" ", str(value).replace("\xa0", " "))).strip()


def _compact_json(payload: Mapping[str, Any]) -> str:
    return json.dumps(payload, separators=(",", ":"), sort_keys=True, ensure_ascii=True)


def _open_duckdb() -> duckdb.DuckDBPyConnection:
    con = duckdb.connect(":memory:")
    con.execute("SET memory_limit = '2GB'")
    con.execute("SET threads = 3")
    con.execute("SET preserve_insertion_order = false")
    con.execute("SET TimeZone = 'UTC'")
    return con


def _register_parquet_literal(
    con: duckdb.DuckDBPyConnection, view_name: str, parquet_path: Path
) -> None:
    raw = str(parquet_path)
    if parquet_path.is_dir():
        con.register(
            view_name, ds.dataset(parquet_path, format="parquet", partitioning=None)
        )
    elif any(ch in raw for ch in "*?[]"):
        con.register(
            view_name, ds.dataset(parquet_path, format="parquet", partitioning=None)
        )
    else:
        con.register(view_name, con.read_parquet(raw, hive_partitioning=False))


_MIN_PLAUSIBLE_CHARTER_DATE = date(1700, 1, 1)


def _parse_date(raw: object) -> date | None:
    if raw is None:
        return None
    parsed: date | None = None
    if isinstance(raw, datetime):
        parsed = raw.date()
    elif isinstance(raw, date):
        parsed = raw
    else:
        text = _clean_text(raw)
        if not text:
            return None
        try:
            parsed = date.fromisoformat(text[:10])
        except ValueError:
            return None
    if parsed < _MIN_PLAUSIBLE_CHARTER_DATE:
        return None
    return parsed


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
) -> tuple[
    dict[str, str],
    set[str],
    dict[tuple[str, str], list[dict[str, Any]]],
]:
    """Load existing ``state_charter`` owners and active Tier-1 orgs keyed by ``(jurisdiction, charter_number_raw)`` via ``gleif_ra_entity``.

    Returns ``(existing_state_charter_to_org, orgs_with_state_charter, (jurisdiction, raw_charter_num) -> [spine_org_record])``.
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
        return {}, set(), {}

    con = _open_duckdb()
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

        existing_charters: dict[str, str] = {}
        orgs_with_state_charter: set[str] = set()
        for cid, oid in con.execute(
            f"""
            SELECT i.source_identifier, {resolved_org}
            FROM b_ids AS i
            {redir_join}
            WHERE i.entity_kind = 'organization'
              AND i.source_system = 'state_charter'
              AND i.org_id IS NOT NULL
            """
        ).fetchall():
            if cid and oid:
                existing_charters[str(cid)] = str(oid)
                orgs_with_state_charter.add(str(oid))

        # Resolve primary anchor (lei / sam / sec / ...) for each active publishable Tier-1 org holding a gleif_ra_entity.
        prim_by_org: dict[str, tuple[str, str]] = {}
        for oid, ssys, sid in con.execute(
            f"""
            SELECT {resolved_org} AS resolved_id, i.source_system, i.source_identifier
            FROM b_ids AS i
            {redir_join}
            JOIN b_orgs AS o ON o.org_id = {resolved_org}
            WHERE i.entity_kind = 'organization'
              AND i.is_primary = TRUE
              AND o.status = 'active'
              AND o.audience = 'publishable'
              AND o.org_id LIKE 'org:%'
            ORDER BY resolved_id, i.source_system, i.source_identifier
            """
        ).fetchall():
            prim_by_org.setdefault(str(oid), (str(ssys), str(sid)))

        gleif_matches: dict[tuple[str, str], list[dict[str, Any]]] = {}
        for oid, cname, ra_entity in con.execute(
            f"""
            SELECT {resolved_org} AS resolved_id, o.canonical_name, i.source_identifier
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
              AND o.org_id LIKE 'org:%'
            ORDER BY resolved_id, i.source_identifier
            """,
            [as_of, as_of],
        ).fetchall():
            parts = str(ra_entity or "").split("|")
            if len(parts) != 3:
                continue
            ra_code, jur, native_id = (
                parts[0].upper(),
                parts[1].upper(),
                parts[2].strip(),
            )
            allowed_ras = GLEIF_STATE_SOS_RA_CODES.get(jur)
            if not allowed_ras or ra_code not in allowed_ras:
                continue
            prim = prim_by_org.get(str(oid))
            if prim is None:
                continue
            gleif_matches.setdefault((jur, native_id), []).append(
                {
                    "org_id": str(oid),
                    "primary_system": prim[0],
                    "primary_identifier": prim[1],
                    "canonical_name": str(cname or ""),
                    "norm_name": normalize_name(str(cname or "")),
                    "gleif_ra_entity": str(ra_entity),
                    "ra_code": ra_code,
                }
            )
        return existing_charters, orgs_with_state_charter, gleif_matches
    finally:
        con.close()


def _table_from_rows(rows: list[dict[str, Any]], schema: pa.Schema) -> pa.Table:
    if not rows:
        return schema.empty_table()
    return pa.Table.from_pylist(rows, schema=schema)


def _assert_charters_privacy_and_tier2_invariants(output: ConnectorOutput) -> None:
    """Fail-closed vectorized self-check enforcing Tier-2-only minting, zero private individuals, and valid charter IDs."""
    obs = output.entity_obs
    if obs.num_rows > 0:
        if obs["entity_kind"].null_count > 0 or pc.any(pc.not_equal(obs["entity_kind"], "organization")).as_py():
            raise ValueError(
                "guard:state-charter-no-private-individuals violated in entity_obs"
            )
        if obs["mint_tier"].null_count > 0 or pc.any(pc.not_equal(obs["mint_tier"], "tier2_ref")).as_py():
            raise ValueError(
                "StateChartersConnector MUST emit 100% tier2_ref entity_obs"
            )
        cids = obs["anchor_identifier"]
        if cids.null_count > 0:
            raise ValueError("Invalid NULL state_charter_id in entity_obs")
        valid_id = pc.fill_null(pc.match_substring_regex(cids, STATE_CHARTER_ID_RE.pattern), False)
        float_id = pc.fill_null(pc.match_substring_regex(cids, FLOAT_COERCED_CHARTER_RE.pattern), True)
        bad_mask = pc.or_kleene(pc.invert(valid_id), float_id)
        if pc.any(bad_mask).as_py():
            bad_val = pc.filter(cids, bad_mask)[0].as_py()
            raise ValueError(f"Invalid state_charter_id in entity_obs: {bad_val!r}")

    rel = output.rel_claim
    if rel.num_rows > 0:
        if (
            rel["subject_kind"].null_count > 0
            or rel["object_kind"].null_count > 0
            or pc.any(pc.not_equal(rel["subject_kind"], "organization")).as_py()
            or pc.any(pc.not_equal(rel["object_kind"], "organization")).as_py()
        ):
            raise ValueError(
                "guard:state-charter-no-private-individuals violated in rel_claim"
            )
        if (
            rel["subject_system"].null_count > 0
            or rel["object_system"].null_count > 0
            or pc.any(pc.not_equal(rel["subject_system"], "state_charter")).as_py()
            or pc.any(pc.not_equal(rel["object_system"], "state_charter")).as_py()
        ):
            raise ValueError(
                "state_corporate_manager_of MUST connect state_charter -> state_charter"
            )

    jq = output.judgement_or_queue
    if jq.num_rows > 0:
        if jq["entity_kind"].null_count > 0 or pc.any(pc.not_equal(jq["entity_kind"], "organization")).as_py():
            raise ValueError(
                "guard:state-charter-no-private-individuals violated in judgement_or_queue"
            )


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
    relationship_types: tuple[str, ...] = ("state_corporate_manager_of",)
    asserters: tuple[str, ...] = (STATE_CHARTERS_ASSERTER,)

    def extract(self, ctx: ConnectorContext) -> ConnectorOutput:
        """Extract Tier-2 ``ref_org`` charters, corporate-only manager edges, and GLEIF RA spine corroborations."""
        charter_pins = _collect_charter_pins(ctx.input_pins)
        used_pins: list[ConnectorInputPin] = [p for p, _ in charter_pins]

        managers_pin = ctx.input_pins.get("state_corporate_managers")
        if managers_pin is not None:
            verify_input_pin(managers_pin)
            used_pins.append(managers_pin)

        stoplist_pin = ctx.input_pins.get(
            "state_statutory_agent_stoplist"
        ) or ctx.input_pins.get("statutory_agent_stoplist")
        if stoplist_pin is not None:
            verify_input_pin(stoplist_pin)
            used_pins.append(stoplist_pin)

        now_utc = datetime(ctx.as_of.year, ctx.as_of.month, ctx.as_of.day, tzinfo=UTC)
        existing_charters, orgs_with_state_charter, gleif_matches = (
            _probe_base_gleif_ra_matches(ctx.base_tables, as_of=ctx.as_of)
        )

        ctx.scratch_dir.mkdir(parents=True, exist_ok=True)
        tmp_db = ctx.scratch_dir / "state_charters.duckdb"
        tmp_db.unlink(missing_ok=True)
        Path(f"{tmp_db}.wal").unlink(missing_ok=True)
        tmp_spill = ctx.scratch_dir / "duckdb_spill"
        tmp_spill.mkdir(parents=True, exist_ok=True)
        con = duckdb.connect(str(tmp_db))
        id_claim_rows: list[dict[str, Any]] = []
        jq_rows: list[dict[str, Any]] = []
        rel_claim_rows: list[dict[str, Any]] = []
        try:
            con.execute("SET memory_limit = '2GB'")
            con.execute("SET threads = 3")
            con.execute("SET preserve_insertion_order = false")
            con.execute("SET TimeZone = 'UTC'")
            con.execute(
                f"SET temp_directory = '{str(tmp_spill).replace(chr(39), chr(39)*2)}'"
            )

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

            # Deduplicate deterministically by state_charter_id using spillable MIN(struct_pack(...))
            # (avoiding DuckDB window-buffer OOM on 10M+ charters) and compute exact normalized_sql(legal_name).
            norm_expr = normalized_sql("legal_name")
            con.execute(
                f"""
                CREATE TABLE dedup_charters AS
                WITH winners AS (
                    SELECT
                        state_charter_id,
                        MIN(struct_pack(
                            k_name := legal_name,
                            k_loc := source_locator_json,
                            k_sha := _pin_sha256,
                            jurisdiction := jurisdiction,
                            charter_number_raw := charter_number_raw,
                            status_norm := status_norm,
                            formation_date := formation_date,
                            dissolution_date := dissolution_date,
                            release_date := release_date,
                            registered_agent_name_raw := registered_agent_name_raw,
                            registered_agent_name_norm := registered_agent_name_norm
                        )) AS w
                    FROM raw_charters
                    WHERE state_charter_id <> '' AND legal_name <> ''
                    GROUP BY state_charter_id
                ),
                flat AS (
                    SELECT
                        state_charter_id,
                        w.jurisdiction AS jurisdiction,
                        w.charter_number_raw AS charter_number_raw,
                        w.k_name AS legal_name,
                        w.status_norm AS status_norm,
                        w.formation_date AS formation_date,
                        w.dissolution_date AS dissolution_date,
                        w.release_date AS release_date,
                        w.registered_agent_name_raw AS registered_agent_name_raw,
                        w.registered_agent_name_norm AS registered_agent_name_norm,
                        w.k_sha AS _pin_sha256
                    FROM winners
                )
                SELECT
                    state_charter_id,
                    jurisdiction,
                    charter_number_raw,
                    legal_name,
                    {norm_expr} AS norm_name,
                    status_norm,
                    formation_date,
                    dissolution_date,
                    release_date,
                    registered_agent_name_raw,
                    registered_agent_name_norm,
                    _pin_sha256
                FROM flat
                """
            )

            # Build / load combined statutory-agent stoplist without loading 8.62M Python dicts:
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

            # Register base state tables (existing_charters, orgs_with_state_charter, gleif_matches).
            con.register(
                "b_existing_charters",
                pa.table(
                    {"cid": pa.array(sorted(existing_charters), type=pa.string())}
                ),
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
            for (jur, native_id), cands in gleif_matches.items():
                for c in cands:
                    gm_rows.append(
                        {
                            "jur": jur,
                            "native_id": native_id,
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
                    pa.field("native_id", pa.string()),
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

            # Strict Tier-1 spine corroboration ONLY via exact GLEIF state-SOS RA code + normalized name + active status.
            con.execute(
                """
                CREATE TEMP TABLE gleif_candidate_charters AS
                SELECT DISTINCT
                    dc.state_charter_id,
                    dc.jurisdiction,
                    dc.charter_number_raw,
                    dc.legal_name,
                    dc.norm_name,
                    dc.status_norm,
                    dc.formation_date,
                    dc.dissolution_date,
                    dc._pin_sha256
                FROM dedup_charters AS dc
                JOIN b_gleif_matches AS gm
                  ON gm.jur = dc.jurisdiction
                 AND gm.native_id = dc.charter_number_raw
                WHERE dc.status_norm = 'active'
                  AND dc.state_charter_id NOT IN (SELECT cid FROM b_existing_charters)
                """
            )
            gleif_cand_rows = con.execute(
                """
                SELECT state_charter_id, jurisdiction, charter_number_raw, legal_name,
                       norm_name, status_norm, formation_date, dissolution_date, _pin_sha256
                FROM gleif_candidate_charters
                ORDER BY state_charter_id ASC
                """
            ).fetchall()

            # Pre-count unique GLEIF target org hits so two distinct charters never collide on one Tier-1 org.
            gleif_org_hit_counts: dict[str, int] = {}
            for row in gleif_cand_rows:
                jur, raw_num, norm_name = row[1], row[2], row[4]
                cands = gleif_matches.get((jur, raw_num), [])
                matched = [c for c in cands if c["norm_name"] and c["norm_name"] == norm_name]
                if len(matched) == 1:
                    oid = matched[0]["org_id"]
                    gleif_org_hit_counts[oid] = gleif_org_hit_counts.get(oid, 0) + 1

            corroborated_cids: set[str] = set()
            for (
                cid,
                jur,
                raw_num,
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
                candidates = gleif_matches.get((jur, raw_num), [])
                matching_candidates = [
                    c for c in candidates if c["norm_name"] and c["norm_name"] == norm_name
                ]
                if (
                    len(matching_candidates) == 1
                    and matching_candidates[0]["org_id"] not in orgs_with_state_charter
                    and gleif_org_hit_counts.get(matching_candidates[0]["org_id"], 0) == 1
                ):
                    target = matching_candidates[0]
                    corroborated_cids.add(cid)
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

            con.register(
                "corroborated_cids",
                pa.table({"cid": pa.array(sorted(corroborated_cids), type=pa.string())}),
            )

            # Emit 100% Tier-2 ref_org entity_obs directly via DuckDB -> Arrow (ZERO Python per-row loop!).
            if ctx.allow_tier2_mint:
                entity_obs_tbl = (
                    con.execute(
                        """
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
                        ANTI JOIN b_existing_charters AS ex ON ex.cid = dc.state_charter_id
                        ANTI JOIN corroborated_cids AS cc ON cc.cid = dc.state_charter_id
                        ORDER BY dc.state_charter_id ASC
                        """
                    )
                    .to_arrow_table()
                    .cast(ENTITY_OBS_SCHEMA)
                )
                con.execute(
                    """
                    CREATE TEMP VIEW admitted_cids AS
                    SELECT state_charter_id AS cid FROM dedup_charters
                    UNION
                    SELECT cid FROM b_existing_charters
                    """
                )
            else:
                entity_obs_tbl = ENTITY_OBS_SCHEMA.empty_table()
                con.execute(
                    """
                    CREATE TEMP VIEW admitted_cids AS
                    SELECT cid FROM b_existing_charters
                    UNION
                    SELECT cid FROM corroborated_cids
                    """
                )

            # Corporate-only managers -> candidate state_corporate_manager_of edges via DuckDB joins + Tarjan SCC.
            if managers_pin is not None:
                _register_parquet_literal(con, "in_managers", Path(managers_pin.path))
                mgr_filtered: list[dict[str, Any]] = []
                for idx_m, (cid, mname, mrole, mcid, _mloc) in enumerate(
                    con.execute(
                        """
                        SELECT charter_id, manager_name_raw, manager_role_raw,
                               manager_charter_id_optional, source_locator_json
                        FROM in_managers
                        ORDER BY charter_id ASC,
                                 manager_name_raw ASC,
                                 manager_role_raw ASC,
                                 COALESCE(manager_charter_id_optional, '') ASC,
                                 COALESCE(source_locator_json, '') ASC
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
                        ]
                    )
                    con.register(
                        "filt_managers",
                        pa.Table.from_pylist(mgr_filtered, schema=mgr_schema),
                    )
                    con.execute(
                        """
                        CREATE TEMP TABLE active_by_jur_name AS
                        SELECT
                            dc.jurisdiction,
                            dc.norm_name,
                            COUNT(*) AS hit_cnt,
                            MIN(dc.state_charter_id) AS single_cid,
                            BOOL_AND(ac.cid IS NOT NULL) AS single_admitted,
                            LIST(dc.state_charter_id ORDER BY dc.state_charter_id)[:5] AS sample_cids
                        FROM dedup_charters AS dc
                        LEFT JOIN admitted_cids AS ac ON ac.cid = dc.state_charter_id
                        WHERE dc.status_norm = 'active' AND dc.norm_name <> ''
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
                            WHERE dc.status_norm = 'active'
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
                            f"spicy-regs:state_corporate_managers@sha256:{managers_pin.sha256}"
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
                                        "source_sha256": managers_pin.sha256,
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
                                "source_sha256": managers_pin.sha256,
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
        finally:
            con.close()
            tmp_db.unlink(missing_ok=True)
            Path(f"{tmp_db}.wal").unlink(missing_ok=True)

        output = ConnectorOutput(
            entity_obs=entity_obs_tbl,
            id_claim=_table_from_rows(id_claim_rows, ID_CLAIM_SCHEMA),
            rel_claim=_table_from_rows(rel_claim_rows, REL_CLAIM_SCHEMA),
            label_claim=LABEL_CLAIM_SCHEMA.empty_table(),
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
    "RULING_AGENT_COLLISION",
    "RULING_MANAGER_AMBIGUOUS",
    "RULING_MANAGER_CYCLE",
    "STATE_CHARTERS_ACTOR",
    "STATE_CHARTERS_ASSERTER",
    "STATE_CHARTERS_ENCLAVE_METHOD_VERSION",
    "STATE_CHARTERS_METHOD_VERSION",
    "STATE_CHARTER_ID_RE",
    "OpenDataFoundationEnclaveConnector",
    "StateChartersConnector",
    "is_strictly_corporate_manager",
]
