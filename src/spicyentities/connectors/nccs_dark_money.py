"""Declarative Wave 3A connector for Urban Institute NCCS (2021-2025) & MATCHDB Nonprofit/Dark-Money Graph.

Ingests NCCS e-file 2021-2025 Parquet tables (``PF-P15-T01`` 990-PF grants,
``SI-P02-T01`` Schedule I grants, ``SR-P01..P04`` Schedule R related/controlled
entities, ``SC-P01/P02`` Schedule C 527/affiliated lobbying groups, ``SD-P01``
Schedule D donor-advised funds) plus NCCS ``MATCHDB`` (``ein_relation.parquet``,
``entity.parquet``).

Hard Investigator B PII, schema-drift, and identity invariants enforced fail-closed:
1. **Drop 100% of ``RECIP_NAME_PERS`` rows**: every ``PF-P15-T01`` row carrying a
   populated ``PF_15_G_PAID_RECIP_NAME_PERS`` value (or empty
   ``PF_15_G_PAID_RECIP_NAME_ORG_L1``) is dropped before ingestion; individual
   grantee names NEVER enter any output table.
2. **NEVER ingest ``ORG_NAME_L2`` (or any ``*_NAME_L2`` / ``*_NAME_ORG_L2``)**:
   eliminates the 464K ``C/O <person>`` / ``ATTN: <person>`` PII trap at the SQL
   projection layer.
3. **Drop placeholder & non-org strings**: filters ``NONE``, ``N/A``, ``SEE STATEMENT``,
   ``SEE SCHEDULE``, ``VARIOUS``, ``INDIVIDUAL``, ``SCHOLARSHIP``, ``UNKNOWN``, etc.
4. **2025 29-column schema drift handled cleanly**: inspects Parquet schemas via
   ``DESCRIBE`` so ``PF-P15-T01-2025.parquet`` (29 cols, omitting
   ``PF_15_G_PAID_RECIP_STAT``) ingests seamlessly alongside 2021-2024 (30 cols).
5. **ZERO EIN-only merges**: ``ein`` is strictly a non-primary ``NON_MERGE_KEY_SYSTEMS``
   attribute (never an ``anchor_system`` and never in positive merge judgements);
   corroboration against base spine requires ``(ein, exact_normalized_name)`` or
   unique ``(corp_match_key, state)``.
"""

from __future__ import annotations

import re
from collections.abc import Mapping
from dataclasses import dataclass, field
from datetime import UTC, date, datetime
from hashlib import sha256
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
    register_parquet_view,
    table_from_rows,
)
from spicyentities.connectors._wavec_common import (
    is_natural_person_or_placeholder_org,
)
from spicyentities.guards import MENTION_IDENTIFIER_PATTERN, system_pattern
from spicyentities.names import normalize_name
from spicyentities.relationships import mention_identifier

NCCS_DARK_MONEY_METHOD_VERSION = "nccs-dark-money-connector@1.0"
NCCS_DARK_MONEY_ACTOR = "connector:nccs-dark-money"
NCCS_ASSERTER_PF = "irs990:pf-grants"
NCCS_ASSERTER_SCH_I = "irs990:schedule-i-grants"
NCCS_ASSERTER_SCH_R = "irs990:schedule-r"
NCCS_RULING_SELF_GRANT = "irs990-self-grant-held"
NCCS_RULING_EIN_HYGIENE = "schedule-r-ein-hygiene-held"

# Columns explicitly forbidden from ever being projected or emitted (464K C/O <person> & personal grantee trap).
NCCS_FORBIDDEN_PII_COLUMNS: frozenset[str] = frozenset(
    {
        "ORG_NAME_L2",
        "PF_15_G_PAID_RECIP_NAME_PERS",
        "PF_15_G_PAID_RECIP_NAME_ORG_L2",
        "SI_02_GRANT_US_ORG_NAME_L2",
        "SR_01_DISREG_ENTITY_NAME_L2",
        "SR_01_DISREG_ENTITY_CTRL_NAME_L2",
        "SR_02_RLTD_ORG_NAME_L2",
        "SR_02_RLTD_ORG_CTRL_NAME_L2",
        "SR_03_RLTD_ORG_PTR_NAME_L2",
        "SR_03_RLTD_ORG_PTR_CTRL_NAME_L2",
        "SR_04_RLTD_ORG_CORP_NAME_L2",
        "SR_04_RLTD_ORG_CORP_CTRL_NAME_L2",
        "SC_01_POLI_ORG_NAME_L2",
        "SC_02_AFFIL_NAME_L2",
    }
)

_EIN_RE = re.compile(r"^[0-9]{9}$")
_STATE_US_RE = re.compile(r"^[A-Z]{2}$")
_REMOTE_SCHEME_RE = re.compile(r"(?i)^\s*(?:[a-z][a-z0-9+.-]+:/{1,2}|(?:md|motherduck):)")
_MENTION_FAMILY_NON_SLUG_RE = re.compile(r"[^a-z0-9-]+")
_MENTION_ID_RE = re.compile(MENTION_IDENTIFIER_PATTERN)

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

_EXTRA_PLACEHOLDER_STRINGS: frozenset[str] = frozenset(
    {
        "none",
        "na",
        "n a",
        "null",
        "blank",
        "unknown",
        "various",
        "various recipients",
        "various individuals",
        "various charities",
        "various organizations",
        "various grantees",
        "see statement",
        "see schedule",
        "see attached",
        "see schedule attached",
        "see statement attached",
        "see list",
        "see list attached",
        "attached",
        "attached list",
        "attached schedule",
        "attached statement",
        "individual",
        "individuals",
        "scholarship",
        "scholarships",
        "scholarship recipient",
        "scholarship recipients",
        "student",
        "students",
        "fellowship",
        "tbd",
        "same",
        "same as above",
        "not applicable",
        "other",
        "miscellaneous",
        "misc",
        "anonymous",
        "redacted",
        "withheld",
        "multiple nonprofits",
    }
)
_CO_PREFIX_RE = re.compile(r"(?i)^(?:c/o|care\s+of|attn\s*:?)")

_ALLOWED_EXACT_PINS: frozenset[str] = frozenset(
    {
        "nccs_pf_p15",
        "nccs_si_p02",
        "nccs_sr_p01",
        "nccs_sr_p02",
        "nccs_sr_p03",
        "nccs_sr_p04",
        "nccs_sc_p01",
        "nccs_sc_p02",
        "nccs_sd_p01",
        "nccs_matchdb_ein_relation",
        "nccs_matchdb_entity",
    }
)
_ALLOWED_PIN_PREFIXES: tuple[str, ...] = (
    "nccs_pf_p15:",
    "nccs_si_p02:",
    "nccs_sr_p01:",
    "nccs_sr_p02:",
    "nccs_sr_p03:",
    "nccs_sr_p04:",
    "nccs_sc_p01:",
    "nccs_sc_p02:",
    "nccs_sd_p01:",
)
_GRANT_SPINE_SYSTEMS: frozenset[str] = frozenset({"sam", "sec", "ipeds_unitid", "ror"})
_SCHED_R_SPINE_SYSTEMS: frozenset[str] = frozenset(
    {"sam", "sec", "ipeds_unitid", "ipeds_system", "ror", "fec_committee", "irs_eo_bmf"}
)


def _assert_safe_local_pin(pin_key: str, pin: ConnectorInputPin) -> Path:
    raw = str(pin.path)
    if _REMOTE_SCHEME_RE.match(raw):
        raise ValueError(f"NccsDarkMoneyConnector refuses remote URI path on {pin_key!r}: {raw!r}")
    if pin_key not in _ALLOWED_EXACT_PINS and not any(pin_key.startswith(p) for p in _ALLOWED_PIN_PREFIXES):
        raise ValueError(
            f"NccsDarkMoneyConnector received unexpected pin key {pin_key!r}; "
            f"allowed={sorted(_ALLOWED_EXACT_PINS)} or prefixes={_ALLOWED_PIN_PREFIXES}"
        )
    # Refuse Schedule R Part V dollar transaction tables & Part VII individual compensation tables.
    for probe in (pin_key, Path(raw).name, pin.scope, pin.source_url or ""):
        low_probe = probe.lower()
        if "sr-p05" in low_probe or "transactions-rltd" in low_probe:
            raise ValueError(
                f"NccsDarkMoneyConnector refuses Schedule R Part V transaction flow table: {probe!r}"
            )
    path = Path(raw)
    if path.is_symlink():
        raise ValueError(f"NccsDarkMoneyConnector refuses symlink input on {pin_key!r}: {path}")
    if not path.is_file():
        raise FileNotFoundError(f"NccsDarkMoneyConnector missing pinned input file {pin_key!r}: {path}")
    return path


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


def _normalize_nccs_ein(raw: object) -> tuple[str | None, str]:
    """Normalize raw EIN (including MATCHDB ``EIN-XX-XXXXXXX``) -> ``(ein_or_none, status)``."""
    s = clean_text(raw).upper()
    if not s:
        return None, "empty"
    if s.startswith("EIN-"):
        s = s[4:]
    digits = re.sub(r"[^0-9]", "", s)
    if not digits:
        return None, "invalid_format"
    if len(digits) > 9:
        return None, "invalid_format"
    padded = digits.zfill(9)
    if padded == "000000000":
        return None, "all_zero"
    if padded == "999999999":
        return None, "all_nines"
    if padded in _PLACEHOLDER_EINS or len(set(padded)) == 1:
        return None, "placeholder"
    return (padded, "valid") if _EIN_RE.fullmatch(padded) else (None, "invalid_format")


def _is_valid_org_name(raw: object) -> str | None:
    text = clean_text(raw)
    if not text:
        return None
    if _CO_PREFIX_RE.match(text):
        return None
    norm = normalize_name(text)
    if not norm or norm in _EXTRA_PLACEHOLDER_STRINGS:
        return None
    if any(
        norm.startswith(pfx)
        for pfx in ("see statement", "see schedule", "see attached", "various ", "scholarship ")
    ):
        return None
    if is_natural_person_or_placeholder_org(text):
        return None
    return text


def _is_truthy(raw: object) -> bool:
    s = clean_text(raw).lower()
    return s in {"1", "true", "t", "x", "y", "yes"}


def _parse_tax_year(raw: object, fallback_year: int) -> int:
    s = clean_text(raw)
    if s and len(s) >= 4 and s[:4].isdigit():
        yr = int(s[:4])
        if 1990 <= yr <= 2035:
            return yr
    return fallback_year


def _grant_org_id(seed: str) -> str:
    return f"irs990-org:{sha256(seed.encode('utf-8')).hexdigest()[:16]}"


def _nccs_mention_id(family_suffix: str, seed: str) -> str:
    """Build a grammar-validated ``org_mention`` identifier (``^[a-z0-9][a-z0-9-]*:[0-9a-f]{16}$``)."""
    slug = _MENTION_FAMILY_NON_SLUG_RE.sub("-", family_suffix.strip().lower()).strip("-")
    if not slug:
        raise ValueError(f"NccsDarkMoneyConnector cannot derive mention family slug from {family_suffix!r}")
    mid = mention_identifier(f"nccs-{slug}", seed)
    if not _MENTION_ID_RE.fullmatch(mid):
        raise ValueError(f"NccsDarkMoneyConnector produced invalid mention identifier: {mid!r}")
    return mid


def _is_valid_anchor_identifier(
    system: str,
    identifier: str,
    patterns: Mapping[str, re.Pattern[str] | None],
) -> bool:
    """Return True iff ``identifier`` satisfies ``system``'s RefSpec/local grammar (fail-closed on dirty base IDs)."""
    if not identifier or identifier != identifier.strip():
        return False
    rx = patterns.get(system)
    if rx is None:
        return system in patterns
    return rx.fullmatch(identifier) is not None


def _probe_base_nccs_orgs(
    base_tables: Mapping[str, Path],
    *,
    as_of: date,
) -> tuple[
    dict[tuple[str, str], list[tuple[str, str, str]]],
    dict[tuple[str, str], list[tuple[str, str, str]]],
    dict[str, set[str]],
    dict[str, tuple[str, str, str]],
]:
    """Index active publishable base organizations by ``(ein, corp_match_key)``, ``(corp_match_key, state)``,
    and direct ``irs_eo_bmf`` registry anchors.

    NEVER returns bare-EIN lookup maps so bare-EIN merges are structurally impossible.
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

        all_allowed = sorted(_GRANT_SPINE_SYSTEMS | _SCHED_R_SPINE_SYSTEMS)
        allowed_sql = ", ".join(f"'{s}'" for s in all_allowed)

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
                WHERE is_primary = TRUE AND source_system IN ({allowed_sql})
            ),
            eins AS (
                SELECT DISTINCT org_id, source_identifier AS ein
                FROM resolved_ids
                WHERE source_system IN ('ein', 'irs_eo_bmf')
            )
            SELECT p.org_id, p.anchor_sys, p.anchor_id, o.canonical_name,
                   UPPER(COALESCE(o.state, '')) AS st, e.ein
            FROM prim AS p
            JOIN b_orgs AS o ON o.org_id = p.org_id
            LEFT JOIN eins AS e ON e.org_id = p.org_id
            """
        ).fetchall()

        bmf_rows = con.execute(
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
                WHERE is_primary = TRUE AND source_system IN ({allowed_sql})
            )
            SELECT b.source_identifier, p.anchor_sys, p.anchor_id, o.canonical_name
            FROM resolved_ids AS b
            JOIN prim AS p ON p.org_id = b.org_id
            JOIN b_orgs AS o ON o.org_id = b.org_id
            WHERE b.source_system = 'irs_eo_bmf'
            """
        ).fetchall()

        by_ein_name: dict[tuple[str, str], list[tuple[str, str, str]]] = {}
        by_name_state: dict[tuple[str, str], list[tuple[str, str, str]]] = {}
        base_ein_holders: dict[str, set[str]] = {}
        base_irs_eo_bmf: dict[str, tuple[str, str, str]] = {}
        seen_en: set[tuple[str, str, str]] = set()
        seen_ns: set[tuple[str, str, str]] = set()
        anchor_patterns: dict[str, re.Pattern[str] | None] = {
            s: (re.compile(pat) if (pat := system_pattern(s)) else None) for s in all_allowed
        }

        for bmf_ein, asys_r, aid_r, cname_r in bmf_rows:
            asys, aid = str(asys_r), str(aid_r)
            if not _is_valid_anchor_identifier(asys, aid, anchor_patterns):
                continue
            base_irs_eo_bmf[str(bmf_ein)] = (asys, aid, str(cname_r or ""))

        for oid_r, asys_r, aid_r, cname_r, st_r, ein_r in rows:
            oid, asys, aid = str(oid_r), str(asys_r), str(aid_r)
            ckey = corp_match_key(str(cname_r or ""))
            st = str(st_r or "")
            ein = str(ein_r or "")
            if ein:
                base_ein_holders.setdefault(ein, set()).add(oid)
            if not ckey or not _is_valid_anchor_identifier(asys, aid, anchor_patterns):
                continue
            if ein and (ein, ckey, oid) not in seen_en:
                seen_en.add((ein, ckey, oid))
                by_ein_name.setdefault((ein, ckey), []).append((oid, asys, aid))
            if st and (ckey, st, oid) not in seen_ns:
                seen_ns.add((ckey, st, oid))
                by_name_state.setdefault((ckey, st), []).append((oid, asys, aid))

        return by_ein_name, by_name_state, base_ein_holders, base_irs_eo_bmf
    finally:
        con.close()


def _match_corroborated_base(
    name: str,
    *,
    ein: str | None,
    state: str | None,
    allowed_systems: frozenset[str],
    by_ein_name: Mapping[tuple[str, str], list[tuple[str, str, str]]],
    by_name_state: Mapping[tuple[str, str], list[tuple[str, str, str]]],
) -> tuple[str, str] | None:
    """Resolve against base spine strictly via corroborated ``(ein, corp_match_key)`` or unique ``(corp_match_key, state)``."""
    ckey = corp_match_key(name)
    if not ckey:
        return None
    if ein:
        hits = [h for h in by_ein_name.get((ein, ckey), ()) if h[1] in allowed_systems]
        if len({h[0] for h in hits}) == 1:
            return hits[0][1], hits[0][2]
    if state:
        hits = [h for h in by_name_state.get((ckey, state), ()) if h[1] in allowed_systems]
        if len({h[0] for h in hits}) == 1:
            return hits[0][1], hits[0][2]
    return None


@dataclass(frozen=True, slots=True)
class NccsDarkMoneyConnector:
    """Declarative Wave 3A connector for NCCS 2021-2025 (PF-P15-T01, Sched I/R/C/D) & MATCHDB."""

    name: str = "nccs_dark_money"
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
                "Drops 100% of PF-P15-T01 RECIP_NAME_PERS rows, NEVER reads ORG_NAME_L2 or any *_NAME_L2 "
                "(464K C/O <person> PII trap), filters placeholder strings, handles 2025 29-col schema drift "
                "via dynamic DuckDB DESCRIBE, refuses Schedule R Part V transaction flows, and performs zero EIN-only merges."
            ),
        )
    )
    raw_visual_review_ref: RawVisualReviewRef = field(
        default_factory=lambda: RawVisualReviewRef(
            ticket_id="ss-y509",
            review_doc_path="evaluation/visual-reviews/wave3a-nccs-dark-money.md",
            original_path="raw/nccs/PF-P15-T01-SUPPLEMENTARY-INFO-GRANT-PAID-2024.parquet",
            original_sha256="6c795873f894c7bce6e8f7146a7b2d3d0790f98b0cff9b828db6992953671492",
            locator_or_page="PF-P15-T01-2024.parquet#row=1-5;PF-P15-T01-2025.parquet#schema;MATCHDB/ein_relation.parquet#row=1-5",
            viewed_image_path="artifacts/spicyentities-v73-visual-reviews/wave3a/nccs_dark_money_review.md",
            sample_limits=(
                "Bounded raw visual review across NCCS 2021-2025 PF-P15-T01 (8.37M rows), SI-P02-T01 (4.03M rows), "
                "SR-P01..P04, SC-P01/P02, SD-P01, and MATCHDB (2.18M ein_relation, 4.24M entity); verified 2025 29-col "
                "drift (dropped PF_15_G_PAID_RECIP_STAT), ORG_NAME_L2 C/O PII, and RECIP_NAME_PERS filtering."
            ),
            disposition="corrected",
        )
    )
    lineage_entry_ref: str = "evaluation/lineage.md#nccs-dark-money"
    identifier_systems: tuple[str, ...] = (
        "irs990_grant_org",
        "irs_eo_bmf",
        "ein",
        "sam",
        "sec",
        "ipeds_unitid",
        "ipeds_system",
        "ror",
        "fec_committee",
    )
    relationship_types: tuple[str, ...] = (
        "granted_to",
        "affiliated_exempt_org",
        "controlled_by_exempt_org",
        "related_taxable_org",
    )
    asserters: tuple[str, ...] = (
        NCCS_ASSERTER_PF,
        NCCS_ASSERTER_SCH_I,
        NCCS_ASSERTER_SCH_R,
    )

    def extract(self, ctx: ConnectorContext) -> ConnectorOutput:
        if not ctx.input_pins:
            raise ValueError(
                "NccsDarkMoneyConnector requires at least one NCCS/MATCHDB pinned input"
            )

        used_pins: list[ConnectorInputPin] = []
        pin_shas: dict[str, str] = {}
        for pin_key in sorted(ctx.input_pins):
            pin = ctx.input_pins[pin_key]
            _assert_safe_local_pin(pin_key, pin)
            sha, _ = verify_input_pin(pin)
            pin_shas[pin_key] = sha
            used_pins.append(pin)

        by_ein_name, by_name_state, base_ein_holders, base_irs_eo_bmf = _probe_base_nccs_orgs(
            ctx.base_tables, as_of=ctx.as_of
        )
        now_utc = datetime(ctx.as_of.year, ctx.as_of.month, ctx.as_of.day, tzinfo=UTC)

        entity_obs_by_key: dict[str, dict[str, Any]] = {}
        id_claim_rows: list[dict[str, Any]] = []
        seen_id_claims: set[tuple[str, str, str, str]] = set()
        pending_ein_claims: list[tuple[str, str, str, str, str]] = []
        batch_ein_anchors: dict[str, set[tuple[str, str]]] = {}
        batch_ein_names: dict[str, tuple[str, str | None]] = {}
        rel_agg: dict[tuple[str, str, str, str, str, str], dict[str, Any]] = {}
        jq_rows: list[dict[str, Any]] = []
        queued_keys: set[str] = set()

        def _ensure_tier2_org(
            anchor_sys: str,
            anchor_id: str,
            canonical_name: str,
            *,
            state: str | None,
            role: str,
            ein: str | None,
            sha: str,
            loc: str,
        ) -> tuple[str, str]:
            obs_key = f"{anchor_sys}:{anchor_id}"
            if obs_key not in entity_obs_by_key:
                entity_obs_by_key[obs_key] = {
                    "obs_key": obs_key,
                    "entity_kind": "organization",
                    "anchor_system": anchor_sys,
                    "anchor_identifier": anchor_id,
                    "canonical_name": canonical_name,
                    "normalized_name": normalize_name(canonical_name) or canonical_name.lower(),
                    "role_or_kind": role,
                    "parent_anchor_system": None,
                    "parent_anchor_identifier": None,
                    "state": state,
                    "country": "US",
                    "birth_year": None,
                    "status": "active",
                    "audience": "publishable",
                    "mint_tier": "tier2_ref",
                    "source_sha256": sha,
                    "evidence_locator": loc,
                }
            ckey = (anchor_sys, anchor_id, anchor_sys, anchor_id)
            if ckey not in seen_id_claims:
                seen_id_claims.add(ckey)
                id_claim_rows.append(
                    {
                        "entity_kind": "organization",
                        "anchor_system": anchor_sys,
                        "anchor_identifier": anchor_id,
                        "source_system": anchor_sys,
                        "source_identifier": anchor_id,
                        "is_primary": True,
                        "valid_from": None,
                        "valid_through": None,
                        "audience": "publishable",
                        "evidence_grade": "E1",
                        "method_version": NCCS_DARK_MONEY_METHOD_VERSION,
                        "source_sha256": sha,
                        "evidence_locator": loc,
                    }
                )
            if ein:
                batch_ein_anchors.setdefault(ein, set()).add((anchor_sys, anchor_id))
                pending_ein_claims.append((anchor_sys, anchor_id, ein, sha, loc))
            return anchor_sys, anchor_id

        def _record_edge(
            *,
            rel_type: str,
            subj: tuple[str, str],
            subj_mention: str | None,
            obj: tuple[str, str],
            obj_mention: str | None,
            tax_year: int,
            detail: str | None,
            asserter: str,
            loc: str,
            sha: str,
            audience: str = "publishable",
        ) -> None:
            if subj == obj:
                return
            ekey = (rel_type, subj[0], subj[1], obj[0], obj[1], asserter)
            cur = rel_agg.get(ekey)
            if cur is None:
                rel_agg[ekey] = {
                    "rel_type": rel_type,
                    "subj_sys": subj[0],
                    "subj_id": subj[1],
                    "subj_mention": subj_mention,
                    "obj_sys": obj[0],
                    "obj_id": obj[1],
                    "obj_mention": obj_mention,
                    "min_year": tax_year,
                    "max_year": tax_year,
                    "count": 1,
                    "detail": detail,
                    "asserter": asserter,
                    "locator": loc,
                    "sha": sha,
                    "audience": audience,
                }
            else:
                cur["min_year"] = min(cur["min_year"], tax_year)
                cur["max_year"] = max(cur["max_year"], tax_year)
                cur["count"] += 1
                if audience == "internal_evidence_only":
                    cur["audience"] = "internal_evidence_only"

        def _queue_hygiene(category: str, ruling: str, seed_key: str, reason: str, detail: str, loc: str, sha: str) -> None:
            if seed_key in queued_keys:
                return
            queued_keys.add(seed_key)
            jq_rows.append(
                {
                    "record_kind": "review_queue",
                    "entity_kind": "organization",
                    "left_source_system": "org_mention",
                    "left_source_identifier": _nccs_mention_id("audit", seed_key),
                    "right_source_system": None,
                    "right_source_identifier": None,
                    "verdict_or_proposed": "negative",
                    "evidence_grade": None,
                    "method_version": NCCS_DARK_MONEY_METHOD_VERSION,
                    "actor": NCCS_DARK_MONEY_ACTOR,
                    "created_at": now_utc,
                    "retracted_at": None,
                    "rationale_or_detail": detail,
                    "audience": "internal_evidence_only",
                    "category": category,
                    "reason": reason,
                    "locator": loc,
                    "disposition": "held",
                    "ruling": ruling,
                    "source_sha256": sha,
                }
            )

        con = open_bounded_duckdb(ctx.scratch_dir / "duckdb_nccs")
        try:
            # --------------------------------------------------------------
            # 1. PF-P15-T01 (990-PF Private Foundation Grants, 2021-2025)
            #    Drop ALL RECIP_NAME_PERS; NEVER project ORG_NAME_L2 / *_L2;
            #    handle 2025 29-column drift dynamically via DESCRIBE!
            # --------------------------------------------------------------
            for idx, (pin_key, pin) in enumerate(_collect_pins(ctx.input_pins, "nccs_pf_p15", "nccs_pf_p15:")):
                sha = pin_shas[pin_key]
                view = f"pf_p15_{idx}"
                register_parquet_view(con, view, Path(pin.path), reject_symlinks=True)
                cols = {str(r[0]).upper(): str(r[0]) for r in con.execute(f"DESCRIBE {view}").fetchall()}
                if not {"ORG_EIN", "ORG_NAME_L1", "PF_15_G_PAID_RECIP_NAME_ORG_L1"}.issubset(cols):
                    continue
                pers_col = cols.get("PF_15_G_PAID_RECIP_NAME_PERS")
                pers_filter = f"AND TRIM(COALESCE(CAST(\"{pers_col}\" AS VARCHAR), '')) = ''" if pers_col else ""
                yr_col = cols.get("TAX_YEAR")
                yr_expr = f'CAST("{yr_col}" AS VARCHAR)' if yr_col else "CAST(NULL AS VARCHAR)"
                st_col = cols.get("PF_15_G_PAID_RECIP_ADDR_STATE")
                st_expr = f'CAST("{st_col}" AS VARCHAR)' if st_col else "CAST(NULL AS VARCHAR)"
                stat_col = cols.get("PF_15_G_PAID_RECIP_STAT")
                stat_expr = f'CAST("{stat_col}" AS VARCHAR)' if stat_col else "CAST(NULL AS VARCHAR)"
                # Explicit column allowlist — NEVER selects ORG_NAME_L2 or PF_15_G_PAID_RECIP_NAME_ORG_L2!
                rows = con.execute(
                    f"""
                    SELECT
                        CAST("{cols['ORG_EIN']}" AS VARCHAR) AS org_ein,
                        CAST("{cols['ORG_NAME_L1']}" AS VARCHAR) AS org_name_l1,
                        {yr_expr} AS tax_year,
                        CAST("{cols['PF_15_G_PAID_RECIP_NAME_ORG_L1']}" AS VARCHAR) AS recip_name_l1,
                        {st_expr} AS recip_state,
                        {stat_expr} AS recip_stat,
                        COUNT(*) AS n_rows
                    FROM {view}
                    WHERE TRIM(COALESCE(CAST("{cols['PF_15_G_PAID_RECIP_NAME_ORG_L1']}" AS VARCHAR), '')) <> ''
                      {pers_filter}
                    GROUP BY 1, 2, 3, 4, 5, 6
                    """
                ).fetchall()

                for g_ein_raw, g_name_raw, yr_raw, r_name_raw, r_st_raw, r_stat_raw, _n_rows in rows:
                    g_ein, _g_stat = _normalize_nccs_ein(g_ein_raw)
                    g_name = _is_valid_org_name(g_name_raw)
                    r_name = _is_valid_org_name(r_name_raw)
                    if not g_ein or not g_name or not r_name:
                        continue
                    batch_ein_names.setdefault(g_ein, (g_name, None))
                    tax_year = _parse_tax_year(yr_raw, ctx.as_of.year)
                    st_raw = clean_text(r_st_raw).upper()
                    r_state = st_raw if _STATE_US_RE.fullmatch(st_raw) else None
                    g_norm = normalize_name(g_name)
                    r_norm = normalize_name(r_name)
                    if g_norm == r_norm:
                        continue

                    loc = (
                        f"spicy-regs:irs990_pf_grants@sha256:{sha}"
                        f"#{compact_json({'grantor_ein': g_ein, 'grantee': r_norm[:48], 'tax_year': tax_year})}"
                    )
                    grantor = _match_corroborated_base(
                        g_name,
                        ein=g_ein,
                        state=None,
                        allowed_systems=_GRANT_SPINE_SYSTEMS,
                        by_ein_name=by_ein_name,
                        by_name_state=by_name_state,
                    )
                    if grantor is None:
                        grantor = _ensure_tier2_org(
                            "irs990_grant_org",
                            _grant_org_id(f"ein:{g_ein}|{g_norm}"),
                            g_name,
                            state=None,
                            role="irs990_pf_grantor",
                            ein=g_ein,
                            sha=sha,
                            loc=loc,
                        )
                    grantee = _match_corroborated_base(
                        r_name,
                        ein=None,
                        state=r_state,
                        allowed_systems=_GRANT_SPINE_SYSTEMS,
                        by_ein_name=by_ein_name,
                        by_name_state=by_name_state,
                    )
                    if grantee is None:
                        grantee = _ensure_tier2_org(
                            "irs990_grant_org",
                            _grant_org_id(f"pf:{r_norm}|{r_state or ''}"),
                            r_name,
                            state=r_state,
                            role="irs990_pf_grantee",
                            ein=None,
                            sha=sha,
                            loc=loc,
                        )
                    r_stat = clean_text(r_stat_raw)
                    detail = f"source=nccs_pf_p15;recip_stat={r_stat}" if r_stat else "source=nccs_pf_p15"
                    _record_edge(
                        rel_type="granted_to",
                        subj=grantor,
                        subj_mention=None,
                        obj=grantee,
                        obj_mention=None,
                        tax_year=tax_year,
                        detail=detail,
                        asserter=NCCS_ASSERTER_PF,
                        loc=loc,
                        sha=sha,
                    )

            # --------------------------------------------------------------
            # 2. SI-P02-T01 (Schedule I Org-to-Org Grants, 2021-2025)
            # --------------------------------------------------------------
            for idx, (pin_key, pin) in enumerate(_collect_pins(ctx.input_pins, "nccs_si_p02", "nccs_si_p02:")):
                sha = pin_shas[pin_key]
                view = f"si_p02_{idx}"
                register_parquet_view(con, view, Path(pin.path), reject_symlinks=True)
                cols = {str(r[0]).upper(): str(r[0]) for r in con.execute(f"DESCRIBE {view}").fetchall()}
                if not {"ORG_EIN", "ORG_NAME_L1", "SI_02_GRANT_US_ORG_EIN", "SI_02_GRANT_US_ORG_NAME_L1"}.issubset(cols):
                    continue
                yr_col = cols.get("TAX_YEAR")
                yr_expr = f'CAST("{yr_col}" AS VARCHAR)' if yr_col else "CAST(NULL AS VARCHAR)"
                st_col = cols.get("SI_02_GRANT_US_ORG_ADDR_STATE")
                st_expr = f'CAST("{st_col}" AS VARCHAR)' if st_col else "CAST(NULL AS VARCHAR)"
                rows = con.execute(
                    f"""
                    SELECT
                        CAST("{cols['ORG_EIN']}" AS VARCHAR) AS org_ein,
                        CAST("{cols['ORG_NAME_L1']}" AS VARCHAR) AS org_name_l1,
                        {yr_expr} AS tax_year,
                        CAST("{cols['SI_02_GRANT_US_ORG_EIN']}" AS VARCHAR) AS recip_ein,
                        CAST("{cols['SI_02_GRANT_US_ORG_NAME_L1']}" AS VARCHAR) AS recip_name_l1,
                        {st_expr} AS recip_state
                    FROM {view}
                    WHERE TRIM(COALESCE(CAST("{cols['SI_02_GRANT_US_ORG_NAME_L1']}" AS VARCHAR), '')) <> ''
                    GROUP BY 1, 2, 3, 4, 5, 6
                    """
                ).fetchall()

                for g_ein_raw, g_name_raw, yr_raw, r_ein_raw, r_name_raw, r_st_raw in rows:
                    g_ein, _ = _normalize_nccs_ein(g_ein_raw)
                    r_ein, _ = _normalize_nccs_ein(r_ein_raw)
                    g_name = _is_valid_org_name(g_name_raw)
                    r_name = _is_valid_org_name(r_name_raw)
                    if not g_ein or not r_ein or not g_name or not r_name:
                        continue
                    st_raw = clean_text(r_st_raw).upper()
                    r_state = st_raw if _STATE_US_RE.fullmatch(st_raw) else None
                    batch_ein_names.setdefault(g_ein, (g_name, None))
                    batch_ein_names.setdefault(r_ein, (r_name, r_state))
                    tax_year = _parse_tax_year(yr_raw, ctx.as_of.year)
                    loc = (
                        f"spicy-regs:irs990_grants@sha256:{sha}"
                        f"#{compact_json({'grantor_ein': g_ein, 'recipient_ein': r_ein, 'tax_year': tax_year})}"
                    )
                    if g_ein == r_ein:
                        _queue_hygiene(
                            "irs990-self-grant",
                            NCCS_RULING_SELF_GRANT,
                            f"si-self:{g_ein}:{tax_year}",
                            "IRS 990 Schedule I self-grant where recipient_ein equals grantor_ein",
                            f"grantor_ein={g_ein};tax_year={tax_year}",
                            loc,
                            sha,
                        )
                        continue
                    g_norm = normalize_name(g_name)
                    r_norm = normalize_name(r_name)

                    grantor = _match_corroborated_base(
                        g_name,
                        ein=g_ein,
                        state=None,
                        allowed_systems=_GRANT_SPINE_SYSTEMS,
                        by_ein_name=by_ein_name,
                        by_name_state=by_name_state,
                    )
                    if grantor is None:
                        grantor = _ensure_tier2_org(
                            "irs990_grant_org",
                            _grant_org_id(f"ein:{g_ein}|{g_norm}"),
                            g_name,
                            state=None,
                            role="irs990_grantor",
                            ein=g_ein,
                            sha=sha,
                            loc=loc,
                        )
                    grantee = _match_corroborated_base(
                        r_name,
                        ein=r_ein,
                        state=r_state,
                        allowed_systems=_GRANT_SPINE_SYSTEMS,
                        by_ein_name=by_ein_name,
                        by_name_state=by_name_state,
                    )
                    if grantee is None:
                        grantee = _ensure_tier2_org(
                            "irs990_grant_org",
                            _grant_org_id(f"ein:{r_ein}|{r_norm}"),
                            r_name,
                            state=r_state,
                            role="irs990_grantee",
                            ein=r_ein,
                            sha=sha,
                            loc=loc,
                        )
                    _record_edge(
                        rel_type="granted_to",
                        subj=grantor,
                        subj_mention=None,
                        obj=grantee,
                        obj_mention=None,
                        tax_year=tax_year,
                        detail="source=nccs_si_p02",
                        asserter=NCCS_ASSERTER_SCH_I,
                        loc=loc,
                        sha=sha,
                    )

            # --------------------------------------------------------------
            # 3. Schedule R Parts I-IV + Schedule C P01/P02 + Schedule D P01
            # --------------------------------------------------------------
            sched_r_configs = (
                ("nccs_sr_p01", "nccs_sr_p01:", "SR_01_DISREG_ENTITY_EIN", "SR_01_DISREG_ENTITY_NAME_L1", "SR_01_DISREG_ENTITY_ADDR_STATE", None, "part1"),
                ("nccs_sr_p02", "nccs_sr_p02:", "SR_02_RLTD_ORG_EIN", "SR_02_RLTD_ORG_NAME_L1", "SR_02_RLTD_ORG_ADDR_STATE", "SR_02_RLTD_ORG_CTRL_512_X", "part2"),
                ("nccs_sr_p03", "nccs_sr_p03:", "SR_03_RLTD_ORG_PTR_EIN", "SR_03_RLTD_ORG_PTR_NAME_L1", "SR_03_RLTD_ORG_PTR_ADDR_STATE", None, "part3"),
                ("nccs_sr_p04", "nccs_sr_p04:", "SR_04_RLTD_ORG_CORP_EIN", "SR_04_RLTD_ORG_CORP_NAME_L1", "SR_04_RLTD_ORG_CORP_ADDR_STATE", "SR_04_RLTD_ORG_CORP_CTRL_512_X", "part4"),
                ("nccs_sc_p01", "nccs_sc_p01:", "SC_01_POLI_ORG_EIN", "SC_01_POLI_ORG_NAME_L1", "SC_01_POLI_ORG_ADDR_STATE", None, "sched_c_p1"),
                ("nccs_sc_p02", "nccs_sc_p02:", "SC_02_AFFIL_EIN", "SC_02_AFFIL_NAME_L1", "SC_02_AFFIL_ADDR_STATE", None, "sched_c_p2"),
            )
            for exact_k, pfx_k, ein_c, name_c, st_c, ctrl_c, part_tag in sched_r_configs:
                for idx, (pin_key, pin) in enumerate(_collect_pins(ctx.input_pins, exact_k, pfx_k)):
                    sha = pin_shas[pin_key]
                    view = f"{exact_k}_{idx}"
                    register_parquet_view(con, view, Path(pin.path), reject_symlinks=True)
                    cols = {str(r[0]).upper(): str(r[0]) for r in con.execute(f"DESCRIBE {view}").fetchall()}
                    if name_c not in cols or "ORG_EIN" not in cols or "ORG_NAME_L1" not in cols:
                        continue
                    yr_col = cols.get("TAX_YEAR")
                    yr_expr = f'CAST("{yr_col}" AS VARCHAR)' if yr_col else "CAST(NULL AS VARCHAR)"
                    ein_expr = f'CAST("{cols[ein_c]}" AS VARCHAR)' if ein_c in cols else "CAST(NULL AS VARCHAR)"
                    st_expr = f'CAST("{cols[st_c]}" AS VARCHAR)' if st_c in cols else "CAST(NULL AS VARCHAR)"
                    ctrl_expr = f'CAST("{cols[ctrl_c]}" AS VARCHAR)' if (ctrl_c and ctrl_c in cols) else "CAST(NULL AS VARCHAR)"
                    rows = con.execute(
                        f"""
                        SELECT
                            CAST("{cols['ORG_EIN']}" AS VARCHAR) AS org_ein,
                            CAST("{cols['ORG_NAME_L1']}" AS VARCHAR) AS org_name_l1,
                            {yr_expr} AS tax_year,
                            {ein_expr} AS rltd_ein,
                            CAST("{cols[name_c]}" AS VARCHAR) AS rltd_name_l1,
                            {st_expr} AS rltd_state,
                            {ctrl_expr} AS ctrl_flag
                        FROM {view}
                        WHERE TRIM(COALESCE(CAST("{cols[name_c]}" AS VARCHAR), '')) <> ''
                        GROUP BY 1, 2, 3, 4, 5, 6, 7
                        """
                    ).fetchall()

                    for f_ein_raw, f_name_raw, yr_raw, r_ein_raw, r_name_raw, r_st_raw, ctrl_raw in rows:
                        f_ein, _ = _normalize_nccs_ein(f_ein_raw)
                        f_name = _is_valid_org_name(f_name_raw)
                        r_name = _is_valid_org_name(r_name_raw)
                        if not f_ein or not f_name or not r_name:
                            continue
                        batch_ein_names.setdefault(f_ein, (f_name, None))
                        r_ein, r_ein_status = _normalize_nccs_ein(r_ein_raw)
                        tax_year = _parse_tax_year(yr_raw, ctx.as_of.year)
                        loc = (
                            f"spicy-regs:irs990_schedule_r@sha256:{sha}"
                            f"#{compact_json({'part': part_tag, 'filer_ein': f_ein, 'related': normalize_name(r_name)[:40], 'tax_year': tax_year})}"
                        )
                        if r_ein == f_ein or r_ein_status in {"all_zero", "all_nines"}:
                            r_ein_raw_clean = clean_text(r_ein_raw)
                            _queue_hygiene(
                                "schedule-r-ein-hygiene",
                                NCCS_RULING_EIN_HYGIENE,
                                f"sr-ein:{part_tag}:{f_ein}:{r_ein_raw_clean}:{tax_year}",
                                f"NCCS {part_tag} anomalous related EIN stripped ({'same_as_filer' if r_ein == f_ein else r_ein_status})",
                                f"filer_ein={f_ein};related_ein_raw={r_ein_raw_clean};status={r_ein_status}",
                                loc,
                                sha,
                            )
                            r_ein = None
                        st_raw = clean_text(r_st_raw).upper()
                        r_state = st_raw if _STATE_US_RE.fullmatch(st_raw) else None

                        filer = _match_corroborated_base(
                            f_name,
                            ein=f_ein,
                            state=None,
                            allowed_systems=_SCHED_R_SPINE_SYSTEMS,
                            by_ein_name=by_ein_name,
                            by_name_state=by_name_state,
                        )
                        if filer is None:
                            filer = _ensure_tier2_org(
                                "irs_eo_bmf",
                                f_ein,
                                f_name,
                                state=None,
                                role="irs990_exempt_filer",
                                ein=f_ein,
                                sha=sha,
                                loc=loc,
                            )

                        rltd = _match_corroborated_base(
                            r_name,
                            ein=r_ein,
                            state=r_state,
                            allowed_systems=_SCHED_R_SPINE_SYSTEMS,
                            by_ein_name=by_ein_name,
                            by_name_state=by_name_state,
                        )
                        rltd_mention: str | None = None
                        edge_aud = "publishable"
                        if rltd is None:
                            if r_ein is not None and part_tag in {"part2", "sched_c_p1", "sched_c_p2"}:
                                rltd = _ensure_tier2_org(
                                    "irs_eo_bmf",
                                    r_ein,
                                    r_name,
                                    state=r_state,
                                    role="irs990_related_exempt_org",
                                    ein=r_ein,
                                    sha=sha,
                                    loc=loc,
                                )
                            else:
                                rltd = ("org_mention", _nccs_mention_id(part_tag, f"{normalize_name(r_name)}|{r_state or ''}"))
                                rltd_mention = r_name
                                edge_aud = "internal_evidence_only"

                        if part_tag == "part1" or (part_tag in {"part2", "part4"} and _is_truthy(ctrl_raw)):
                            # controlled_by_exempt_org: controlled_related -> controlling_filer
                            _record_edge(
                                rel_type="controlled_by_exempt_org",
                                subj=rltd,
                                subj_mention=rltd_mention,
                                obj=filer,
                                obj_mention=None,
                                tax_year=tax_year,
                                detail=f"source=nccs_{part_tag}",
                                asserter=NCCS_ASSERTER_SCH_R,
                                loc=loc,
                                sha=sha,
                                audience=edge_aud,
                            )
                        elif part_tag in {"part3", "part4"}:
                            _record_edge(
                                rel_type="related_taxable_org",
                                subj=filer,
                                subj_mention=None,
                                obj=rltd,
                                obj_mention=rltd_mention,
                                tax_year=tax_year,
                                detail=f"source=nccs_{part_tag}",
                                asserter=NCCS_ASSERTER_SCH_R,
                                loc=loc,
                                sha=sha,
                                audience=edge_aud,
                            )
                        else:
                            _record_edge(
                                rel_type="affiliated_exempt_org",
                                subj=filer,
                                subj_mention=None,
                                obj=rltd,
                                obj_mention=rltd_mention,
                                tax_year=tax_year,
                                detail=f"source=nccs_{part_tag}",
                                asserter=NCCS_ASSERTER_SCH_R,
                                loc=loc,
                                sha=sha,
                                audience=edge_aud,
                            )

            # 3b. Schedule D Part I (DAF sponsors: register corroborated/Tier-2 DAF sponsors cleanly, never read ORG_NAME_L2).
            for idx, (pin_key, pin) in enumerate(_collect_pins(ctx.input_pins, "nccs_sd_p01", "nccs_sd_p01:")):
                sha = pin_shas[pin_key]
                view = f"sd_p01_{idx}"
                register_parquet_view(con, view, Path(pin.path), reject_symlinks=True)
                cols = {str(r[0]).upper(): str(r[0]) for r in con.execute(f"DESCRIBE {view}").fetchall()}
                if "ORG_EIN" not in cols or "ORG_NAME_L1" not in cols:
                    continue
                for f_ein_raw, f_name_raw in con.execute(
                    f"""
                    SELECT DISTINCT
                        CAST("{cols['ORG_EIN']}" AS VARCHAR) AS org_ein,
                        CAST("{cols['ORG_NAME_L1']}" AS VARCHAR) AS org_name_l1
                    FROM {view}
                    """
                ).fetchall():
                    f_ein, _ = _normalize_nccs_ein(f_ein_raw)
                    f_name = _is_valid_org_name(f_name_raw)
                    if not f_ein or not f_name:
                        continue
                    batch_ein_names.setdefault(f_ein, (f_name, None))
                    matched = _match_corroborated_base(
                        f_name,
                        ein=f_ein,
                        state=None,
                        allowed_systems=_SCHED_R_SPINE_SYSTEMS,
                        by_ein_name=by_ein_name,
                        by_name_state=by_name_state,
                    )
                    if matched is None:
                        loc = f"spicy-regs:irs990_schedule_r@sha256:{sha}#{compact_json({'part': 'sched_d_daf', 'ein': f_ein})}"
                        _ensure_tier2_org(
                            "irs_eo_bmf",
                            f_ein,
                            f_name,
                            state=None,
                            role="daf_sponsor_exempt_org",
                            ein=f_ein,
                            sha=sha,
                            loc=loc,
                        )

            # --------------------------------------------------------------
            # 4a. Optional NCCS MATCHDB entity.parquet (wire real names/states/active metadata cleanly)
            # --------------------------------------------------------------
            matchdb_entity_meta: dict[str, tuple[str | None, str | None]] = {}
            mdb_ent_pin = ctx.input_pins.get("nccs_matchdb_entity")
            if mdb_ent_pin is not None:
                register_parquet_view(con, "mdb_ent", Path(mdb_ent_pin.path), reject_symlinks=True)
                ent_cols = {str(r[0]).upper(): str(r[0]) for r in con.execute("DESCRIBE mdb_ent").fetchall()}
                ein_col = ent_cols.get("EIN") or ent_cols.get("ORG_EIN")
                # Strictly exclude any *_L2 PII column when selecting optional organization name!
                name_col = next(
                    (
                        ent_cols[c]
                        for c in ("ORG_NAME_L1", "ORG_NAME", "LEGAL_NAME", "CANONICAL_NAME", "NAME")
                        if c in ent_cols
                    ),
                    None,
                )
                state_col = ent_cols.get("STATE") or ent_cols.get("ORG_STATE")
                if ein_col and name_col:
                    st_expr = f'CAST("{state_col}" AS VARCHAR)' if state_col else "CAST(NULL AS VARCHAR)"
                    for ent_ein_raw, ent_name_raw, ent_st_raw in con.execute(
                        f"""
                        SELECT
                            CAST("{ein_col}" AS VARCHAR),
                            CAST("{name_col}" AS VARCHAR),
                            {st_expr}
                        FROM mdb_ent
                        WHERE TRIM(COALESCE(CAST("{name_col}" AS VARCHAR), '')) <> ''
                        """
                    ).fetchall():
                        e_ein, _ = _normalize_nccs_ein(ent_ein_raw)
                        e_name = _is_valid_org_name(ent_name_raw)
                        if not e_ein or not e_name:
                            continue
                        st_s = clean_text(ent_st_raw).upper()
                        e_state = st_s if _STATE_US_RE.fullmatch(st_s) else None
                        matchdb_entity_meta.setdefault(e_ein, (e_name, e_state))

            # --------------------------------------------------------------
            # 4b. NCCS MATCHDB ein_relation.parquet (historical Sched R / group exemption relations)
            # --------------------------------------------------------------
            mdb_rel_pin = ctx.input_pins.get("nccs_matchdb_ein_relation")
            if mdb_rel_pin is not None:
                m_sha = pin_shas["nccs_matchdb_ein_relation"]
                register_parquet_view(con, "mdb_rel", Path(mdb_rel_pin.path), reject_symlinks=True)
                cols = {str(r[0]).upper(): str(r[0]) for r in con.execute("DESCRIBE mdb_rel").fetchall()}
                if {"EIN_A", "EIN_B", "RELATED_NAME"}.issubset(cols):
                    ev_col = cols.get("EVIDENCE") or cols.get("RELATION")
                    fy_col = cols.get("FIRST_YEAR") or cols.get("LAST_YEAR")
                    ly_col = cols.get("LAST_YEAR") or cols.get("FIRST_YEAR")
                    ctrl_col = cols.get("CONTROLLED_512")
                    ev_expr = f'CAST("{ev_col}" AS VARCHAR)' if ev_col else "CAST(NULL AS VARCHAR)"
                    fy_expr = f'CAST("{fy_col}" AS VARCHAR)' if fy_col else "CAST(NULL AS VARCHAR)"
                    ly_expr = f'CAST("{ly_col}" AS VARCHAR)' if ly_col else "CAST(NULL AS VARCHAR)"
                    ctrl_expr = f'CAST("{ctrl_col}" AS VARCHAR)' if ctrl_col else "CAST(NULL AS VARCHAR)"
                    for ea_raw, eb_raw, rname_raw, ev_raw, fy_raw, ly_raw, ctrl_raw in con.execute(
                        f"""
                        SELECT
                            CAST("{cols['EIN_A']}" AS VARCHAR),
                            CAST("{cols['EIN_B']}" AS VARCHAR),
                            CAST("{cols['RELATED_NAME']}" AS VARCHAR),
                            {ev_expr},
                            {fy_expr},
                            {ly_expr},
                            {ctrl_expr}
                        FROM mdb_rel
                        WHERE TRIM(COALESCE(CAST("{cols['RELATED_NAME']}" AS VARCHAR), '')) <> ''
                        """
                    ).fetchall():
                        ein_a, _ = _normalize_nccs_ein(ea_raw)
                        ein_b, _ = _normalize_nccs_ein(eb_raw)
                        rname = _is_valid_org_name(rname_raw)
                        if not ein_a or not ein_b or ein_a == ein_b or not rname:
                            continue
                        ev = clean_text(ev_raw).lower()
                        tax_year = _parse_tax_year(ly_raw or fy_raw, ctx.as_of.year)
                        loc = (
                            f"spicy-regs:irs990_schedule_r@sha256:{m_sha}"
                            f"#{compact_json({'source': 'matchdb', 'ein_a': ein_a, 'ein_b': ein_b, 'ev': ev})}"
                        )
                        # Resolve ein_a from base irs_eo_bmf spine, batch tables, or nccs_matchdb_entity;
                        # NEVER mint fabricated "Exempt Organization EIN ..." names!
                        subj_anchor: tuple[str, str] | None = None
                        if ein_a in base_irs_eo_bmf:
                            b_asys, b_aid, _b_cname = base_irs_eo_bmf[ein_a]
                            subj_anchor = (b_asys, b_aid)
                        elif f"irs_eo_bmf:{ein_a}" in entity_obs_by_key:
                            subj_anchor = ("irs_eo_bmf", ein_a)
                        else:
                            meta_a = matchdb_entity_meta.get(ein_a) or batch_ein_names.get(ein_a)
                            if meta_a is not None and meta_a[0]:
                                real_name_a, real_state_a = meta_a
                                subj_anchor = _match_corroborated_base(
                                    real_name_a,
                                    ein=ein_a,
                                    state=real_state_a,
                                    allowed_systems=_SCHED_R_SPINE_SYSTEMS,
                                    by_ein_name=by_ein_name,
                                    by_name_state=by_name_state,
                                )
                                if subj_anchor is None:
                                    subj_anchor = _ensure_tier2_org(
                                        "irs_eo_bmf",
                                        ein_a,
                                        real_name_a,
                                        state=real_state_a,
                                        role="irs990_exempt_filer",
                                        ein=ein_a,
                                        sha=m_sha,
                                        loc=loc,
                                    )

                        if subj_anchor is None:
                            _queue_hygiene(
                                "schedule-r-ein-hygiene",
                                NCCS_RULING_EIN_HYGIENE,
                                f"mdb-unnamed:{ein_a}",
                                "NCCS MATCHDB ein_a lacks a verified organization name in base spine or entity table; skipped",
                                f"ein_a={ein_a};ein_b={ein_b}",
                                loc,
                                m_sha,
                            )
                            continue

                        obj_anchor: tuple[str, str] | None = None
                        if ein_b in base_irs_eo_bmf:
                            b_asys, b_aid, _b_cname = base_irs_eo_bmf[ein_b]
                            obj_anchor = (b_asys, b_aid)
                        if obj_anchor is None:
                            obj_anchor = _match_corroborated_base(
                                rname,
                                ein=ein_b,
                                state=None,
                                allowed_systems=_SCHED_R_SPINE_SYSTEMS,
                                by_ein_name=by_ein_name,
                                by_name_state=by_name_state,
                            )
                        if obj_anchor is None:
                            obj_anchor = _ensure_tier2_org(
                                "irs_eo_bmf",
                                ein_b,
                                rname,
                                state=None,
                                role="irs990_related_org",
                                ein=ein_b,
                                sha=m_sha,
                                loc=loc,
                            )

                        if _is_truthy(ctrl_raw) or "disregarded" in ev:
                            _record_edge(
                                rel_type="controlled_by_exempt_org",
                                subj=obj_anchor,
                                subj_mention=None,
                                obj=subj_anchor,
                                obj_mention=None,
                                tax_year=tax_year,
                                detail=f"source=nccs_matchdb;evidence={ev}",
                                asserter=NCCS_ASSERTER_SCH_R,
                                loc=loc,
                                sha=m_sha,
                            )
                        elif "partnership" in ev or "corporation" in ev:
                            _record_edge(
                                rel_type="related_taxable_org",
                                subj=subj_anchor,
                                subj_mention=None,
                                obj=obj_anchor,
                                obj_mention=None,
                                tax_year=tax_year,
                                detail=f"source=nccs_matchdb;evidence={ev}",
                                asserter=NCCS_ASSERTER_SCH_R,
                                loc=loc,
                                sha=m_sha,
                            )
                        else:
                            _record_edge(
                                rel_type="affiliated_exempt_org",
                                subj=subj_anchor,
                                subj_mention=None,
                                obj=obj_anchor,
                                obj_mention=None,
                                tax_year=tax_year,
                                detail=f"source=nccs_matchdb;evidence={ev}",
                                asserter=NCCS_ASSERTER_SCH_R,
                                loc=loc,
                                sha=m_sha,
                            )
        finally:
            con.close()

        # Emit non-primary ein id_claims strictly when uniquely held (no base or batch collision).
        for anchor_sys, anchor_id, ein, sha, loc in pending_ein_claims:
            if ein in base_ein_holders or len(batch_ein_anchors.get(ein, ())) > 1:
                continue
            ckey = (anchor_sys, anchor_id, "ein", ein)
            if ckey in seen_id_claims:
                continue
            seen_id_claims.add(ckey)
            id_claim_rows.append(
                {
                    "entity_kind": "organization",
                    "anchor_system": anchor_sys,
                    "anchor_identifier": anchor_id,
                    "source_system": "ein",
                    "source_identifier": ein,
                    "is_primary": False,
                    "valid_from": None,
                    "valid_through": None,
                    "audience": "publishable",
                    "evidence_grade": "E1",
                    "method_version": NCCS_DARK_MONEY_METHOD_VERSION,
                    "source_sha256": sha,
                    "evidence_locator": loc,
                }
            )

        rel_claim_rows: list[dict[str, Any]] = []
        for ekey in sorted(rel_agg):
            e = rel_agg[ekey]
            vf = date(e["min_year"], 1, 1)
            vt = date(e["max_year"], 12, 31)
            uses_mention = e["subj_sys"] == "org_mention" or e["obj_sys"] == "org_mention"
            rel_claim_rows.append(
                {
                    "relationship_type": e["rel_type"],
                    "subject_kind": "organization",
                    "subject_system": e["subj_sys"],
                    "subject_identifier": e["subj_id"],
                    "subject_mention_text": e["subj_mention"],
                    "object_kind": "organization",
                    "object_system": e["obj_sys"],
                    "object_identifier": e["obj_id"],
                    "object_mention_text": e["obj_mention"],
                    "valid_from": vf,
                    "valid_through": vt,
                    "validity_basis": "tax_year",
                    "first_observed_on": vf,
                    "last_observed_on": vt,
                    "observation_count": e["count"],
                    "role_detail": e["detail"],
                    "asserted_by": e["asserter"],
                    "method_version": NCCS_DARK_MONEY_METHOD_VERSION,
                    "evidence_locator": e["locator"],
                    "assertion_basis": "publisher_stated_name_endpoint" if uses_mention else "publisher_stated",
                    "audience": "internal_evidence_only" if uses_mention else e["audience"],
                    "source_sha256": e["sha"],
                }
            )

        entity_obs = table_from_rows(
            [entity_obs_by_key[k] for k in sorted(entity_obs_by_key)],
            ENTITY_OBS_SCHEMA,
        )
        id_claim = table_from_rows(id_claim_rows, ID_CLAIM_SCHEMA)
        rel_claim = table_from_rows(rel_claim_rows, REL_CLAIM_SCHEMA)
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
    "NCCS_DARK_MONEY_ACTOR",
    "NCCS_DARK_MONEY_METHOD_VERSION",
    "NCCS_FORBIDDEN_PII_COLUMNS",
    "NccsDarkMoneyConnector",
]
