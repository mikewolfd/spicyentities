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
from spicyentities.names import normalize_name
from spicyentities.relationships import mention_identifier
from spicyentities.statutory_agent_stoplist import (
    FANOUT_THRESHOLD,
    load_stoplist_parquet,
    mine_statutory_agent_stoplist_duckdb,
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
    """Fail-closed self-check enforcing Tier-2-only minting, zero private individuals, and valid charter IDs."""
    for row in output.entity_obs.to_pylist():
        if row["entity_kind"] != "organization":
            raise ValueError(
                f"guard:state-charter-no-private-individuals violated in entity_obs: {row['entity_kind']!r}"
            )
        if row["mint_tier"] != "tier2_ref":
            raise ValueError(
                f"StateChartersConnector MUST emit 100% tier2_ref entity_obs, got {row['mint_tier']!r}"
            )
        cid = row["anchor_identifier"]
        if not STATE_CHARTER_ID_RE.fullmatch(cid) or FLOAT_COERCED_CHARTER_RE.fullmatch(
            cid
        ):
            raise ValueError(f"Invalid state_charter_id in entity_obs: {cid!r}")

    for row in output.rel_claim.to_pylist():
        if (
            row["subject_kind"] != "organization"
            or row["object_kind"] != "organization"
        ):
            raise ValueError(
                "guard:state-charter-no-private-individuals violated in rel_claim"
            )
        if (
            row["subject_system"] != "state_charter"
            or row["object_system"] != "state_charter"
        ):
            raise ValueError(
                "state_corporate_manager_of MUST connect state_charter -> state_charter"
            )

    for row in output.judgement_or_queue.to_pylist():
        if row["entity_kind"] != "organization":
            raise ValueError(
                "guard:state-charter-no-private-individuals violated in judgement_or_queue"
            )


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
        charters_pin = ctx.input_pins.get("state_business_charters")
        if charters_pin is None:
            raise ValueError(
                "StateChartersConnector requires pinned input 'state_business_charters' in ctx.input_pins"
            )
        verify_input_pin(charters_pin)
        used_pins: list[ConnectorInputPin] = [charters_pin]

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

        # Load state charters via DuckDB (glob-safe; enforces leading-zero VARCHAR schema).
        con = _open_duckdb()
        charter_rows: list[dict[str, Any]] = []
        manager_rows: list[dict[str, Any]] = []
        try:
            _register_parquet_literal(con, "in_charters", Path(charters_pin.path))
            cols = {
                str(r[0]).lower(): str(r[0])
                for r in con.execute("DESCRIBE in_charters").fetchall()
            }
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
            col_types = {
                str(r[0]).lower(): str(r[1]).upper()
                for r in con.execute("DESCRIBE in_charters").fetchall()
            }
            if col_types.get("charter_number_raw") != "VARCHAR":
                raise ValueError(
                    f"state_business_charters.charter_number_raw MUST be VARCHAR, got {col_types.get('charter_number_raw')}"
                )

            def _opt(name: str, default_sql: str = "NULL::VARCHAR") -> str:
                return cols[name] if name in cols else default_sql

            for tup in con.execute(
                f"""
                SELECT
                    {cols['state_charter_id']},
                    {cols['jurisdiction']},
                    {cols['charter_number_raw']},
                    {cols['legal_name']},
                    {_opt('status_norm')},
                    {_opt('formation_date', 'NULL::DATE')},
                    {_opt('dissolution_date', 'NULL::DATE')},
                    {_opt('principal_address_norm')},
                    {_opt('registered_agent_name_raw')},
                    {_opt('registered_agent_name_norm')},
                    {_opt('registered_agent_address_norm')},
                    {_opt('is_statutory_agent_name', 'FALSE')},
                    {_opt('is_statutory_agent_address', 'FALSE')},
                    {_opt('release_date', 'NULL::DATE')},
                    {_opt('source_locator_json')}
                FROM in_charters
                ORDER BY {cols['state_charter_id']} ASC, {cols['legal_name']} ASC, {_opt('source_locator_json')} ASC
                """
            ).fetchall():
                cid = _clean_text(tup[0])
                jur = _clean_text(tup[1]).upper()
                raw_num = _clean_text(tup[2])
                legal_name = _clean_text(tup[3])
                if not cid or not legal_name:
                    continue
                if not STATE_CHARTER_ID_RE.fullmatch(
                    cid
                ) or FLOAT_COERCED_CHARTER_RE.fullmatch(cid):
                    raise ValueError(
                        f"Invalid or float-coerced state_charter_id: {cid!r}"
                    )
                charter_rows.append(
                    {
                        "state_charter_id": cid,
                        "jurisdiction": jur,
                        "charter_number_raw": raw_num,
                        "legal_name": legal_name,
                        "norm_name": normalize_name(legal_name),
                        "status_norm": _clean_text(tup[4]).lower() or "unknown",
                        "formation_date": _parse_date(tup[5]),
                        "dissolution_date": _parse_date(tup[6]),
                        "principal_address_norm": _clean_text(tup[7]) or None,
                        "registered_agent_name_raw": _clean_text(tup[8]) or None,
                        "registered_agent_name_norm": _clean_text(tup[9]) or None,
                        "registered_agent_address_norm": _clean_text(tup[10]) or None,
                        "is_statutory_agent_name": bool(tup[11]),
                        "is_statutory_agent_address": bool(tup[12]),
                        "release_date": _parse_date(tup[13]),
                        "source_locator_json": _clean_text(tup[14]) or "{}",
                    }
                )

            if managers_pin is not None:
                _register_parquet_literal(con, "in_managers", Path(managers_pin.path))
                for cid, mname, mrole, mcid, mloc in con.execute(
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
                ).fetchall():
                    manager_rows.append(
                        {
                            "charter_id": _clean_text(cid),
                            "manager_name_raw": _clean_text(mname),
                            "manager_role_raw": _clean_text(mrole) or "MANAGER",
                            "manager_charter_id_optional": _clean_text(mcid) or None,
                            "source_locator_json": _clean_text(mloc) or "{}",
                        }
                    )
        finally:
            con.close()

        # Build / load combined stoplist (pinned stoplist Parquet merged with dynamic DuckDB >20 brake on input rows).
        mined_stoplist = mine_statutory_agent_stoplist_duckdb(
            charter_rows,
            fanout_threshold=FANOUT_THRESHOLD,
            include_unobserved_seeds=True,
        )
        if stoplist_pin is not None:
            stoplist = load_stoplist_parquet(Path(stoplist_pin.path)).merge_with(
                mined_stoplist
            )
        else:
            stoplist = mined_stoplist

        entity_obs_rows: list[dict[str, Any]] = []
        id_claim_rows: list[dict[str, Any]] = []
        jq_rows: list[dict[str, Any]] = []
        charter_by_id: dict[str, dict[str, Any]] = {}
        active_by_jur_name: dict[tuple[str, str], list[str]] = {}
        admitted_charter_ids: set[str] = set(existing_charters)

        # Pre-count unique GLEIF target org hits across the batch so two distinct charters never
        # collide on one Tier-1 org (state_charter is once_per_entity).
        dedup_charters: list[dict[str, Any]] = []
        seen_cids_pre: set[str] = set()
        gleif_org_hit_counts: dict[str, int] = {}
        for rec in charter_rows:
            cid = rec["state_charter_id"]
            if cid in seen_cids_pre:
                continue
            seen_cids_pre.add(cid)
            dedup_charters.append(rec)
            if rec["status_norm"] == "active" and cid not in existing_charters:
                cands = gleif_matches.get(
                    (rec["jurisdiction"], rec["charter_number_raw"]), []
                )
                matched = [
                    c
                    for c in cands
                    if c["norm_name"] and c["norm_name"] == rec["norm_name"]
                ]
                if len(matched) == 1:
                    oid = matched[0]["org_id"]
                    gleif_org_hit_counts[oid] = gleif_org_hit_counts.get(oid, 0) + 1

        for rec in dedup_charters:
            cid = rec["state_charter_id"]
            charter_by_id[cid] = rec
            jur = rec["jurisdiction"]
            state_2 = jur[3:] if jur.startswith("US-") and len(jur) == 5 else None
            status_norm = rec["status_norm"]
            # Map publisher status cleanly into SpicyEntities CURRENT_STATUSES ('active' | 'inactive'):
            # active -> 'active'; dissolved/forfeited/merged/withdrawn -> 'inactive'; unknown -> 'active'
            # while preserving verbatim status_norm in evidence_locator!
            obs_status = (
                "inactive"
                if status_norm in {"dissolved", "forfeited", "merged", "withdrawn"}
                else "active"
            )
            # Compact primary locator (never embeds statutory-agent flag text so benign locators cannot
            # collide with guard:no-registered-agent-merge!).
            loc_meta = {
                "state_charter_id": cid,
                "jurisdiction": jur,
                "status_norm": status_norm,
            }
            locator = (
                f"spicy-regs:state_business_charters@sha256:{charters_pin.sha256}"
                f"#{_compact_json(loc_meta)}"
            )
            rec["locator"] = locator

            if status_norm == "active" and rec["norm_name"]:
                active_by_jur_name.setdefault((jur, rec["norm_name"]), []).append(cid)

            # Strict Tier-1 spine corroboration ONLY via exact GLEIF state-SOS RA code + normalized name + active status.
            # NEVER merge on registered agent or shared address!
            corroborated_to_tier1 = False
            if status_norm == "active" and cid not in existing_charters:
                candidates = gleif_matches.get((jur, rec["charter_number_raw"]), [])
                matching_candidates = [
                    c
                    for c in candidates
                    if c["norm_name"] and c["norm_name"] == rec["norm_name"]
                ]
                if (
                    len(matching_candidates) == 1
                    and matching_candidates[0]["org_id"] not in orgs_with_state_charter
                    and gleif_org_hit_counts.get(matching_candidates[0]["org_id"], 0)
                    == 1
                ):
                    target = matching_candidates[0]
                    corroborated_to_tier1 = True
                    admitted_charter_ids.add(cid)
                    claim_valid_from = rec["formation_date"]
                    claim_valid_through = rec["dissolution_date"]
                    if (
                        claim_valid_from is not None
                        and claim_valid_through is not None
                        and claim_valid_through < claim_valid_from
                    ):
                        claim_valid_through = None
                    # Attach state_charter directly onto the corroborated Tier-1 org via id_claim
                    # (NO duplicate Tier-2 ref_org entity_obs row!) + E2 positive judgement!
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
                            "source_sha256": charters_pin.sha256,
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
                            "source_sha256": charters_pin.sha256,
                        }
                    )
                elif candidates:
                    # Ambiguous, name-mismatched, or already-claimed GLEIF RA code -> hold on org_mention!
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
                                f"state_charter_id={cid}; name={rec['legal_name']}; gleif_candidates={cand_ids}"
                            ),
                            "audience": "internal_evidence_only",
                            "category": "state-charter-agent-collision",
                            "reason": "GLEIF state-SOS RA match lacked unique exact normalized legal name agreement",
                            "locator": locator,
                            "disposition": "held",
                            "ruling": RULING_AGENT_COLLISION,
                            "source_sha256": charters_pin.sha256,
                        }
                    )

            # Emit 100% Tier-2 ref_org (ZERO Tier-1 ledger rows!) only when not already in base and not attached via id_claim.
            if (
                not corroborated_to_tier1
                and ctx.allow_tier2_mint
                and cid not in existing_charters
            ):
                admitted_charter_ids.add(cid)
                entity_obs_rows.append(
                    {
                        "obs_key": f"state-charter:{cid}",
                        "entity_kind": "organization",
                        "anchor_system": "state_charter",
                        "anchor_identifier": cid,
                        "canonical_name": rec["legal_name"],
                        "normalized_name": rec["norm_name"]
                        or rec["legal_name"].lower(),
                        "role_or_kind": "state_registered_entity",
                        "parent_anchor_system": None,
                        "parent_anchor_identifier": None,
                        "state": state_2,
                        "country": "US",
                        "birth_year": None,
                        "status": obs_status,
                        "audience": "publishable",
                        "mint_tier": "tier2_ref",
                        "source_sha256": charters_pin.sha256,
                        "evidence_locator": locator,
                    }
                )

        # Corporate-only managers -> candidate state_corporate_manager_of edges (subject=manager -> object=managed).
        candidate_edges: list[dict[str, Any]] = []
        seen_edge_pairs: set[tuple[str, str]] = set()
        if managers_pin is not None:
            for mrec in manager_rows:
                managed_cid = mrec["charter_id"]
                managed_rec = charter_by_id.get(managed_cid)
                if managed_rec is None or managed_cid not in admitted_charter_ids:
                    continue
                mname = mrec["manager_name_raw"]
                # Wall 1: strict corporate designator allowlist + NOT natural person
                if not is_strictly_corporate_manager(mname):
                    continue
                # Wall 2: NOT on statutory-agent stoplist (seed OR dynamic >20 fanout)
                if stoplist.is_statutory_agent_name(mname):
                    continue

                mloc = (
                    f"spicy-regs:state_corporate_managers@sha256:{managers_pin.sha256}"
                    f"#{_compact_json({'managed': managed_cid, 'manager': mname, 'role': mrec['manager_role_raw']})}"
                )

                # Wall 3: resolve uniquely to an active admitted state_charter in the declared jurisdiction
                resolved_mgr_cid: str | None = None
                explicit_mcid = mrec["manager_charter_id_optional"]
                if explicit_mcid and explicit_mcid in charter_by_id:
                    if (
                        charter_by_id[explicit_mcid]["status_norm"] == "active"
                        and explicit_mcid in admitted_charter_ids
                    ):
                        resolved_mgr_cid = explicit_mcid
                else:
                    mnorm = normalize_name(mname)
                    jur = managed_rec["jurisdiction"]
                    hits = active_by_jur_name.get((jur, mnorm), [])
                    if len(hits) == 1:
                        if hits[0] in admitted_charter_ids:
                            resolved_mgr_cid = hits[0]
                    elif len(hits) > 1:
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
                                    f"managed={managed_cid}; manager_name={mname}; ambiguous_matches={','.join(hits[:5])}"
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
                    # Drop self-loops cleanly
                    continue

                pair = (resolved_mgr_cid, managed_cid)
                if pair in seen_edge_pairs:
                    continue
                seen_edge_pairs.add(pair)

                valid_from = (
                    managed_rec["formation_date"]
                    or managed_rec["release_date"]
                    or ctx.as_of
                )
                valid_through = managed_rec["dissolution_date"]
                if valid_through is not None and valid_through < valid_from:
                    valid_from = valid_through
                obs_date = managed_rec["release_date"] or ctx.as_of
                candidate_edges.append(
                    {
                        "subject_cid": resolved_mgr_cid,
                        "object_cid": managed_cid,
                        "valid_from": valid_from,
                        "valid_through": valid_through,
                        "obs_date": obs_date,
                        "role_detail": mrec["manager_role_raw"],
                        "locator": mloc,
                        "source_sha256": managers_pin.sha256,
                    }
                )

        # Tarjan SCC cycle protection: quarantine intra-SCC cyclic edges while preserving acyclic inter-SCC bridges!
        scc_map = tarjan_scc_cycle_map(
            [(e["subject_cid"], e["object_cid"]) for e in candidate_edges]
        )
        rel_claim_rows: list[dict[str, Any]] = []
        for edge in candidate_edges:
            subj = edge["subject_cid"]
            obj = edge["object_cid"]
            in_cycle = (
                subj in scc_map and obj in scc_map and scc_map[subj] == scc_map[obj]
            )
            if in_cycle:
                handle = mention_identifier("state-mgr-cycle", f"{subj}->{obj}")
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

        output = ConnectorOutput(
            entity_obs=_table_from_rows(entity_obs_rows, ENTITY_OBS_SCHEMA),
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
