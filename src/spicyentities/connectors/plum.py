"""Declarative Wave 3D connector for OPM Plum Book political appointees.

Consumes pinned ``opm_plum_positions`` Parquet from ``spicy-regs`` (produced from
OPM Plum Reporting SPA CSV/JSON and/or official GovInfo ``GPO-PLUMBOOK-2024.pdf``).

Hard scope & privacy invariants:
1. Extracts ONLY occupied statutory political-appointee positions (``PAS``, ``PA``,
   ``NA``, ``SC``) — excludes career civil servants (``CA``) and vacant seats!
2. Mints confirmed senior appointees (``PAS``, ``PA``, ``NA``) as
   ``executive_official`` (``audience = 'publishable'``, ``tier1_minted``) +
   ``appointed_to`` (``federal_agencies`` / ``federal_hierarchy_org``).
3. Keeps uncorroborated junior ``SC`` (Schedule C) staff strictly in
   ``review_queue`` (``ruling = 'opm-plum-schedule-c-held'``,
   ``audience = 'internal_evidence_only'``, keyed on ``person_mention``) unless
   already an active publishable person in ``base``!
4. Enforces Daniel Anderl judicial exclusion (never cross-links to ``judge`` or
   ``non_article_iii_judge``) and ``ss-dr3d`` (CISA resolves to
   ``federal_hierarchy_org:500044551``, NEVER DHS FR agency ID ``227``).
"""

from __future__ import annotations

import hashlib
import json
from collections.abc import Mapping
from dataclasses import dataclass, field
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any

import spicy_docs_persons as sdp

from spicyentities.connector_spec import (
    ENTITY_OBS_SCHEMA,
    ID_CLAIM_SCHEMA,
    JUDGEMENT_OR_QUEUE_SCHEMA,
    LABEL_CLAIM_SCHEMA,
    REL_CLAIM_SCHEMA,
    ConnectorContext,
    ConnectorOutput,
    ExportTier,
    MintTier,
    RawVisualReviewRef,
    StatutoryWallAttestation,
    validate_arrow_table_schema,
    verify_input_pin,
)
from spicyentities.connectors._federal_agencies import (
    CURATED_FEDERAL_AGENCY_ALIASES,
    clean_agency_text,
    load_federal_agency_index,
    resolve_federal_agency_anchor,
)
from spicyentities.connectors._io import (
    compact_json as _compact_json,
)
from spicyentities.connectors._io import (
    open_bounded_duckdb as _open_duckdb,
)
from spicyentities.connectors._io import (
    parse_iso_date,
    table_from_rows,
)
from spicyentities.connectors._io import (
    register_parquet_view as _register_parquet_literal,
)
from spicyentities.names import normalize_name
from spicyentities.relationships import mention_identifier

OPM_PLUM_METHOD_VERSION = "opm-plum-connector@1.0"
OPM_PLUM_ACTOR = "connector:opm-plum"
OPM_RULING_SCHEDULE_C = "opm-plum-schedule-c-held"
OPM_RULING_AGENCY_UNMAPPED = "opm-plum-agency-unmapped-held"
OPM_RULING_CROSSLINK_REVIEW = "opm-plum-crosslink-review"

POLITICAL_APPOINTMENT_TYPES: frozenset[str] = frozenset({"PAS", "PA", "NA", "SC"})
SENIOR_PUBLISHABLE_TYPES: frozenset[str] = frozenset({"PAS", "PA", "NA"})
_VACANT_TOKENS = frozenset(
    {
        "",
        "vacant",
        "incumbent vacant",
        "position vacant",
        "none",
        "n/a",
        "tba",
        "to be announced",
    }
)
_ALLOWED_BASE_PERSON_SYSTEMS = (
    "senate_nomination",
    "bioguide",
    "lda_lobbyist",
    "ct_witness_appearance",
    "opm_plum_appointee",
)

# Curated federal agency name -> (anchor_system, anchor_identifier) crosswalk (ss-dr3d safe!).
# Backed by the shared authoritative federal agency alias map (including 2026 official renamings
# such as OFFICE OF THE SECRETARY OF WAR -> defense-department, EOP sub-offices, military depts,
# and independent agencies).
CURATED_PLUM_AGENCIES: Mapping[str, tuple[str, str]] = CURATED_FEDERAL_AGENCY_ALIASES

_MIN_PLAUSIBLE_PLUM_DATE = date(1700, 1, 1)


def _parse_iso_date(value: object) -> date | None:
    return parse_iso_date(
        value,
        extra_formats=("%m/%d/%Y",),
        split_extra_on_space=True,
        min_date=_MIN_PLAUSIBLE_PLUM_DATE,
    )


def _parse_source_locator(raw: object) -> Mapping[str, Any]:
    if raw is None:
        return {}
    if isinstance(raw, Mapping):
        return raw
    text = str(raw).strip()
    if not text:
        return {}
    try:
        parsed = json.loads(text)
    except ValueError:
        return {}
    return parsed if isinstance(parsed, Mapping) else {}


def _plum_person_anchor(
    pub_year: int, norm_name: str, agency_anchor: tuple[str, str]
) -> str:
    digest = hashlib.sha256(
        f"{pub_year}|{norm_name}|{agency_anchor[0]}:{agency_anchor[1]}".encode()
    ).hexdigest()[:16]
    return f"plum:{pub_year}:{digest}"


def _probe_base_context(
    base_tables: Mapping[str, Path],
) -> tuple[
    bool,
    set[tuple[str, str]],
    dict[tuple[str, str], str],
    dict[str, list[tuple[str, str, str, str]]],
    dict[str, set[str]],
]:
    """Return ``(has_base, base_org_anchors, anchor_to_org, base_people_by_norm_name, person_corroborated_org_ids)``.

    Redirect-aware and enforces full Daniel Anderl multi-ID judicial exclusion (excludes any person whose
    ``primary_role`` is judicial OR who holds ANY ``fjc`` / ``courtlistener_person`` / ``scdb_justice`` identifier).
    """
    ids_path = base_tables.get("linked/entity-identifiers")
    people_path = base_tables.get("linked/people")
    orgs_path = base_tables.get("linked/organizations")
    redir_path = base_tables.get("linked/entity-redirects")
    rels_path = base_tables.get("linked/entity-relationships")
    if not ids_path or not Path(ids_path).is_file():
        return False, set(), {}, {}, {}

    con = _open_duckdb()
    try:
        _register_parquet_literal(con, "b_ids", Path(ids_path))
        has_redir = bool(redir_path and Path(redir_path).is_file())
        if has_redir:
            _register_parquet_literal(con, "b_redir", Path(redir_path))
            org_redir_join = "LEFT JOIN b_redir AS r ON r.superseded_id = i.org_id"
            resolved_org = "COALESCE(r.current_id, i.org_id)"
            person_redir_join = (
                "LEFT JOIN b_redir AS r ON r.superseded_id = i.person_id"
            )
            resolved_person = "COALESCE(r.current_id, i.person_id)"
        else:
            org_redir_join = ""
            resolved_org = "i.org_id"
            person_redir_join = ""
            resolved_person = "i.person_id"

        org_anchors: set[tuple[str, str]] = set()
        anchor_to_org: dict[tuple[str, str], str] = {}
        if orgs_path and Path(orgs_path).is_file():
            _register_parquet_literal(con, "b_orgs", Path(orgs_path))
            for ssys, sid, roid in con.execute(
                f"""
                SELECT DISTINCT i.source_system, i.source_identifier, {resolved_org} AS resolved_org_id
                FROM b_ids AS i
                {org_redir_join}
                JOIN b_orgs AS o ON o.org_id = {resolved_org}
                WHERE i.entity_kind = 'organization'
                  AND o.status IN ('active', 'inactive')
                  AND o.audience = 'publishable'
                  AND i.source_system IN ('federal_agencies', 'federal_hierarchy_org')
                """
            ).fetchall():
                key = (str(ssys), str(sid))
                org_anchors.add(key)
                anchor_to_org[key] = str(roid)

        people_by_name: dict[str, list[tuple[str, str, str, str]]] = {}
        person_corroborated_orgs: dict[str, set[str]] = {}
        if people_path and Path(people_path).is_file():
            _register_parquet_literal(con, "b_people", Path(people_path))
            for pid, norm_name, prole, ssys, sid in con.execute(
                f"""
                WITH resolved_ids AS (
                    SELECT i.source_system, i.source_identifier, i.is_primary,
                           {resolved_person} AS resolved_person_id
                    FROM b_ids AS i
                    {person_redir_join}
                    WHERE i.entity_kind = 'person' AND i.person_id IS NOT NULL
                ),
                judicial_people AS (
                    SELECT person_id FROM b_people
                    WHERE primary_role IN ('judge', 'non_article_iii_judge')
                    UNION
                    SELECT resolved_person_id AS person_id FROM resolved_ids
                    WHERE source_system IN ('fjc', 'courtlistener_person', 'scdb_justice')
                )
                SELECT p.person_id, p.normalized_name, p.primary_role, ri.source_system, ri.source_identifier
                FROM b_people AS p
                JOIN resolved_ids AS ri ON ri.resolved_person_id = p.person_id AND ri.is_primary = TRUE
                WHERE p.status IN ('active', 'inactive')
                  AND p.audience = 'publishable'
                  AND p.person_id NOT IN (SELECT person_id FROM judicial_people)
                  AND ri.source_system IN ('senate_nomination', 'bioguide', 'lda_lobbyist', 'ct_witness_appearance', 'opm_plum_appointee')
                """
            ).fetchall():
                nname = str(norm_name or "").strip()
                if nname:
                    people_by_name.setdefault(nname, []).append(
                        (str(pid), str(prole), str(ssys), str(sid))
                    )

            # Collect agency corroboration evidence from existing base relationships (appointed_to / former_official_of / testified_representing).
            if rels_path and Path(rels_path).is_file():
                _register_parquet_literal(con, "b_rels", Path(rels_path))
                for rpid, roid, osys, oid_val in con.execute(
                    f"""
                    WITH resolved_person_ids AS (
                        SELECT i.source_system, i.source_identifier, {resolved_person} AS resolved_person_id
                        FROM b_ids AS i
                        {person_redir_join}
                        WHERE i.entity_kind = 'person' AND i.person_id IS NOT NULL
                    ),
                    resolved_org_ids AS (
                        SELECT i.source_system, i.source_identifier, {resolved_org} AS resolved_org_id
                        FROM b_ids AS i
                        {org_redir_join}
                        WHERE i.entity_kind = 'organization' AND i.org_id IS NOT NULL
                    )
                    SELECT DISTINCT rp.resolved_person_id, ro.resolved_org_id, rel.object_system, rel.object_identifier
                    FROM b_rels AS rel
                    JOIN resolved_person_ids AS rp
                      ON rp.source_system = rel.subject_system AND rp.source_identifier = rel.subject_identifier
                    LEFT JOIN resolved_org_ids AS ro
                      ON ro.source_system = rel.object_system AND ro.source_identifier = rel.object_identifier
                    WHERE rel.subject_kind = 'person'
                      AND rel.object_kind = 'organization'
                      AND rel.relationship_type IN ('appointed_to', 'former_official_of', 'testified_representing')
                    """
                ).fetchall():
                    bucket = person_corroborated_orgs.setdefault(str(rpid), set())
                    if roid is not None:
                        bucket.add(str(roid))
                    bucket.add(f"{osys}:{oid_val}")

        return (
            True,
            org_anchors,
            anchor_to_org,
            people_by_name,
            person_corroborated_orgs,
        )
    finally:
        con.close()


def _stored_plum_subjects(
    base_tables: Mapping[str, Path],
) -> dict[tuple[str, tuple[str, str], date], list[tuple[str, str, str]]]:
    """Return who already holds each Plum Book appointment in the base.

    Keyed by (normalized name, agency anchor, first day), each value lists ``(subject_system, subject_identifier,
    role_detail)``. An appointment keeps its subject when OPM lists it again, so its dates are updated in place
    and no second person is minted. Older extracts stored names with HTML codes (``O&amp;#039;Neill``).
    """
    paths = [base_tables.get(f"linked/{name}") for name in ("entity-relationships", "entity-identifiers", "people")]
    if not all(path and Path(path).is_file() for path in paths):
        return {}
    con = _open_duckdb()
    try:
        for view, path in zip(("b_rels", "b_ids", "b_people"), paths, strict=True):
            _register_parquet_literal(con, view, Path(str(path)))
        columns = {str(row[0]) for row in con.execute("DESCRIBE b_rels").fetchall()}
        if not {"asserted_by", "method_version", "valid_from", "role_detail"} <= columns:
            return {}
        redirects = base_tables.get("linked/entity-redirects")
        redirect_join, person_id = "", "i.person_id"
        if redirects and Path(redirects).is_file():
            _register_parquet_literal(con, "b_redir", Path(redirects))
            redirect_join = "LEFT JOIN b_redir AS r ON r.superseded_id = i.person_id"
            person_id = "COALESCE(r.current_id, i.person_id)"
        rows = con.execute(
            f"""
            SELECT DISTINCT p.canonical_name, rel.object_system, rel.object_identifier, rel.valid_from,
                   rel.subject_system, rel.subject_identifier, COALESCE(rel.role_detail, '')
            FROM b_rels AS rel
            JOIN b_ids AS i
              ON i.entity_kind = 'person'
             AND i.source_system = rel.subject_system AND i.source_identifier = rel.subject_identifier
            {redirect_join}
            JOIN b_people AS p ON p.person_id = {person_id}
            WHERE rel.asserted_by = 'opm:plum-book' AND rel.method_version = '{OPM_PLUM_METHOD_VERSION}'
              AND rel.relationship_type = 'appointed_to' AND rel.valid_from IS NOT NULL
            ORDER BY ALL
            """
        ).fetchall()
    finally:
        con.close()
    subjects: dict[tuple[str, tuple[str, str], date], list[tuple[str, str, str]]] = {}
    for name, osys, oid, start, ssys, sid, role in rows:
        key = (normalize_name(clean_agency_text(clean_agency_text(name))), (str(osys), str(oid)), start)
        subjects.setdefault(key, []).append((str(ssys), str(sid), str(role)))
    return subjects


@dataclass(frozen=True, slots=True)
class OpmPlumConnector:
    """Declarative Wave 3D connector for OPM Plum Book political appointees."""

    name: str = "plum"
    version: str = "3d.1.1"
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
                "Reads occupied statutory political-appointee positions (PAS/PA/NA/SC; excludes career CA "
                "and vacant seats) from OPM Plum Book; publishes confirmed PAS/PA/NA senior appointees as "
                "executive_official and keeps uncorroborated Schedule C (SC) staff strictly held/internal."
            ),
        )
    )
    raw_visual_review_ref: RawVisualReviewRef = field(
        default_factory=lambda: RawVisualReviewRef(
            ticket_id="ss-wave3d-opm-plumbook",
            review_doc_path="evaluation/visual-reviews/opm-plumbook-2024.md",
            original_path="raw/opm-plumbook/GPO-PLUMBOOK-2024.pdf",
            original_sha256="b" * 64,
            locator_or_page="GPO-PLUMBOOK-2024.pdf#page=1",
            viewed_image_path="evaluation/visual-reviews/opm-plumbook-2024-p1.png",
            sample_limits="Phase A fixture-verified contract; full live GPO-PLUMBOOK-2024.pdf visual review pinned prior to 3-INT Step 5.",
            disposition="unresolved_gap",
        )
    )
    lineage_entry_ref: str = "evaluation/lineage.md#opm-plumbook"
    identifier_systems: tuple[str, ...] = (
        "opm_plum_appointee",
        "bioguide",
        "senate_nomination",
        "lda_lobbyist",
        "ct_witness_appearance",
        "federal_agencies",
        "federal_hierarchy_org",
    )
    relationship_types: tuple[str, ...] = ("appointed_to",)
    asserters: tuple[str, ...] = ("opm:plum-book",)

    def extract(self, ctx: ConnectorContext) -> ConnectorOutput:
        if "opm_plum_positions" not in ctx.input_pins:
            raise ValueError(
                "OpmPlumConnector requires pinned input 'opm_plum_positions' in ctx.input_pins"
            )

        pin = ctx.input_pins["opm_plum_positions"]
        pin_sha, _ = verify_input_pin(pin)
        (
            has_base,
            base_org_anchors,
            anchor_to_org,
            base_people_by_name,
            person_corroborated_orgs,
        ) = _probe_base_context(ctx.base_tables)
        stored_subjects = _stored_plum_subjects(ctx.base_tables)
        fa_index = load_federal_agency_index(ctx.base_tables)
        now_utc = datetime(ctx.as_of.year, ctx.as_of.month, ctx.as_of.day, tzinfo=UTC)

        con = _open_duckdb()
        try:
            _register_parquet_literal(con, "plum_raw", Path(pin.path))
            plum_cols = {
                str(r[0]).lower(): str(r[0])
                for r in con.execute("DESCRIBE plum_raw").fetchall()
            }
            loc_col_sql = (
                plum_cols["source_locator_json"]
                if "source_locator_json" in plum_cols
                else "NULL::VARCHAR"
            )
            vacate_col_sql = (
                plum_cols["vacate_date"]
                if "vacate_date" in plum_cols
                else "NULL::VARCHAR"
            )
            pos_status_col_sql = (
                plum_cols["position_status"]
                if "position_status" in plum_cols
                else "NULL::VARCHAR"
            )
            rows = con.execute(
                f"""
                SELECT position_record_id, agency_name, organization_name, position_title,
                       incumbent_name, appointment_type, incumbent_start_date,
                       expiration_date, publication_date,
                       {loc_col_sql} AS source_locator_json,
                       {vacate_col_sql} AS vacate_date,
                       {pos_status_col_sql} AS position_status
                FROM plum_raw
                ORDER BY position_record_id ASC
                """
            ).fetchall()
            source_formats = (
                {str(r[0]) for r in con.execute(f"SELECT DISTINCT {plum_cols['source_format']} FROM plum_raw").fetchall()}
                if "source_format" in plum_cols
                else set()
            )
        finally:
            con.close()

        # OPM's export lists people who have left beside those who serve. Without its status an extract
        # shows every one of them as serving, so refuse it instead of publishing departed officials as current.
        if (
            "opm_spa_csv" in source_formats
            and "position_status" not in plum_cols
            and not any(
                {"position_status", "Position Status"} & _parse_source_locator(row[9]).keys() for row in rows
            )
        ):
            raise ValueError(
                "opm_plum_positions has no position_status, so departed appointees cannot be told from current ones; "
                "rebuild it with OPM's Position Status and Vacate Date"
            )

        entity_obs_by_anchor: dict[str, dict[str, Any]] = {}
        rel_claim_by_key: dict[
            tuple[str, str, str, str, date], tuple[bool, dict[str, Any]]
        ] = {}
        jq_rows: list[dict[str, Any]] = []

        for (
            rec_id,
            agency_raw,
            org_raw,
            title_raw,
            incumbent_raw,
            appt_raw,
            start_raw,
            exp_raw,
            pub_raw,
            loc_raw,
            vacate_raw,
            pos_status_raw,
        ) in rows:
            appt = str(appt_raw or "").strip().upper()
            if appt not in POLITICAL_APPOINTMENT_TYPES:
                continue  # Defense-in-depth exclusion of career CA / unknown codes.

            incumbent = clean_agency_text(incumbent_raw)
            incumbent_lower = incumbent.lower()
            if (
                incumbent_lower in _VACANT_TOKENS
                or incumbent_lower.startswith("vacant ")
                or sdp.non_person_reason(incumbent) in {"placeholder", "bare_title_or_role"}
            ):
                continue  # A filled position can still list a vacancy or a title instead of a name.

            # Unescape HTML entities (e.g. &#039;, &AMP;) BEFORE any ';' handling or agency lookup!
            agency_name = clean_agency_text(agency_raw)
            org_name = clean_agency_text(org_raw)
            title = clean_agency_text(title_raw)
            if not agency_name or not title:
                continue

            loc_meta = _parse_source_locator(loc_raw)
            pos_status = (
                str(
                    pos_status_raw
                    or loc_meta.get("position_status")
                    or loc_meta.get("Position Status")
                    or ""
                )
                .strip()
                .lower()
            )
            is_historical = pos_status == "historical"
            vacate_date = _parse_iso_date(vacate_raw) or _parse_iso_date(
                loc_meta.get("vacate_date") or loc_meta.get("Vacate Date")
            )

            pub_date = _parse_iso_date(pub_raw) or ctx.as_of
            start_date = _parse_iso_date(start_raw)
            exp_date = _parse_iso_date(exp_raw)
            # A term's expiration date is a plan, not a departure: holdover members serve past it and others leave
            # before it. It dates the end only for someone OPM says has left without giving the day.
            effective_end: date | None = vacate_date or (exp_date if is_historical else None)

            # Hard temporal guard: NEVER emit a departed Historical appointee as an open-ended current incumbent!
            if is_historical and effective_end is None:
                continue

            eff_from = start_date or (
                min(pub_date, effective_end) if effective_end is not None else pub_date
            )
            if effective_end is not None and effective_end < eff_from:
                if is_historical or vacate_date is not None:
                    eff_from = effective_end
                else:
                    effective_end = None

            loc = f"spicy-regs:opm_plum_positions@sha256:{pin_sha}#{_compact_json({'position_record_id': str(rec_id), 'appt': appt})}"

            # Resolve agency via authoritative federal-agencies.parquet + 2026 official aliases
            # (sub-agency organization checked first so CISA maps to FH 500044551, never DHS!).
            agency_anchor = resolve_federal_agency_anchor(
                [org_name, agency_name],
                index=fa_index,
                base_anchors=base_org_anchors,
                has_base=has_base,
                allow_oig_parent=True,
                allow_eop_suboffice_strip=True,
                allow_legislative_judicial=False,
            )
            if agency_anchor is None:
                handle = mention_identifier(
                    "opm-plum-agency", f"{rec_id}|{agency_name}"
                )
                jq_rows.append(
                    {
                        "record_kind": "review_queue",
                        "entity_kind": "organization",
                        "left_source_system": "org_mention",
                        "left_source_identifier": handle,
                        "right_source_system": None,
                        "right_source_identifier": None,
                        "verdict_or_proposed": "identifier",
                        "evidence_grade": None,
                        "method_version": OPM_PLUM_METHOD_VERSION,
                        "actor": OPM_PLUM_ACTOR,
                        "created_at": now_utc,
                        "retracted_at": None,
                        "rationale_or_detail": f"position_record_id={rec_id}; agency={agency_name}; org={org_name}",
                        "audience": "internal_evidence_only",
                        "category": "opm-plum-agency-unmapped",
                        "reason": "OPM Plum agency outside curated federal agency crosswalk or absent from base",
                        "locator": loc,
                        "disposition": "held",
                        "ruling": OPM_RULING_AGENCY_UNMAPPED,
                        "source_sha256": pin_sha,
                    }
                )
                continue

            norm_incumbent = normalize_name(incumbent)
            if not norm_incumbent:
                continue

            base_hits = base_people_by_name.get(norm_incumbent, [])
            agency_org_id = anchor_to_org.get(agency_anchor)
            agency_key_tokens = {f"{agency_anchor[0]}:{agency_anchor[1]}"}
            if agency_org_id:
                agency_key_tokens.add(agency_org_id)

            # Also check parent department anchor so appointees whose sub-agency now resolves more
            # specifically (e.g. DHS -> ICE/USCIS) reuse their existing opm_plum_appointee anchor
            # rather than minting a duplicate Tier-1 person!
            parent_agency_anchor = (
                resolve_federal_agency_anchor(
                    [agency_name],
                    index=fa_index,
                    base_anchors=base_org_anchors,
                    has_base=has_base,
                    allow_oig_parent=True,
                    allow_eop_suboffice_strip=True,
                    allow_legislative_judicial=False,
                )
                if agency_name
                else None
            )
            if parent_agency_anchor is not None and parent_agency_anchor != agency_anchor:
                agency_key_tokens.add(f"{parent_agency_anchor[0]}:{parent_agency_anchor[1]}")
                parent_org_id = anchor_to_org.get(parent_agency_anchor)
                if parent_org_id:
                    agency_key_tokens.add(parent_org_id)

            # NEVER bare-name merge! Require explicit agency corroboration tying the base person to this agency!
            # Schedule C (SC) rows may NEVER attach to an `opm_plum_appointee` anchor (guard:opm-plum-no-uncorroborated-sc-publish).
            corroborated_hits = [
                hit
                for hit in base_hits
                if hit[2] in _ALLOWED_BASE_PERSON_SYSTEMS
                and (appt != "SC" or hit[2] != "opm_plum_appointee")
                and bool(
                    person_corroborated_orgs.get(hit[0], set()) & agency_key_tokens
                )
            ]
            # Exact existing opm_plum_appointee identity reuse (exact agency or parent department anchor)
            # strictly restricted to senior PAS/PA/NA appointees!
            existing_plum_ids = {
                hit[3] for hit in base_hits if hit[2] == "opm_plum_appointee"
            }
            exact_plum_candidate = _plum_person_anchor(
                pub_date.year, norm_incumbent, agency_anchor
            )
            parent_plum_candidate = (
                _plum_person_anchor(pub_date.year, norm_incumbent, parent_agency_anchor)
                if parent_agency_anchor is not None
                else None
            )

            corroborated_people = {hit[0] for hit in corroborated_hits}

            # The base may hold this appointment already, sometimes under two records of one person, or under the
            # parent department, where an older extract filed it.
            # A Schedule C row reuses only a Schedule C subject, never a Plum Book identity (privacy gate below).
            stored = [
                (ssys, sid, anchor)
                for anchor in dict.fromkeys((agency_anchor, parent_agency_anchor or agency_anchor))
                for ssys, sid, role in stored_subjects.get((norm_incumbent, anchor, eff_from), ())
                if (ssys != "opm_plum_appointee" and role.endswith("[SC]") if appt == "SC" else not role.endswith("[SC]"))
            ]

            resolved_subject: tuple[str, str] | None = None
            if stored:
                resolved_subject = stored[0][:2]
            elif appt in SENIOR_PUBLISHABLE_TYPES and exact_plum_candidate in existing_plum_ids:
                resolved_subject = ("opm_plum_appointee", exact_plum_candidate)
            elif (
                appt in SENIOR_PUBLISHABLE_TYPES
                and parent_plum_candidate is not None
                and parent_plum_candidate in existing_plum_ids
            ):
                resolved_subject = ("opm_plum_appointee", parent_plum_candidate)
            elif len(corroborated_people) == 1 and (appt != "SC" or len(base_hits) == 1):
                # One namesake is tied to this agency. Others elsewhere do not make a senior appointee a new person.
                _bpid, _brole, bsys, bid = min(
                    corroborated_hits, key=lambda hit: (_ALLOWED_BASE_PERSON_SYSTEMS.index(hit[2]), hit[3])
                )
                resolved_subject = (bsys, bid)
            elif appt == "SC":
                # Hard Schedule C privacy gate: ANY SC staffer lacking unambiguous agency-corroborated proof
                # tying them to an already-publishable official stays strictly in review_queue (internal)!
                handle = mention_identifier("opm-plum-sc", f"{rec_id}|{norm_incumbent}")
                cand_note = (
                    f"; uncorroborated_name_hits={','.join(h[0] for h in base_hits[:5])}"
                    if base_hits
                    else ""
                )
                jq_rows.append(
                    {
                        "record_kind": "review_queue",
                        "entity_kind": "person",
                        "left_source_system": "person_mention",
                        "left_source_identifier": handle,
                        "right_source_system": None,
                        "right_source_identifier": None,
                        "verdict_or_proposed": "unsure",
                        "evidence_grade": None,
                        "method_version": OPM_PLUM_METHOD_VERSION,
                        "actor": OPM_PLUM_ACTOR,
                        "created_at": now_utc,
                        "retracted_at": None,
                        "rationale_or_detail": (
                            f"position_record_id={rec_id}; agency={agency_name}; title={title}; "
                            f"appointment_type=SC held out of public minting (lacks agency-corroborated publishable match){cand_note}"
                        ),
                        "audience": "internal_evidence_only",
                        "category": "opm-plum-schedule-c",
                        "reason": "uncorroborated Schedule C staff held internal per OPM Plum privacy policy",
                        "locator": loc,
                        "disposition": "held",
                        "ruling": OPM_RULING_SCHEDULE_C,
                        "source_sha256": pin_sha,
                    }
                )
                continue
            elif base_hits:
                # Senior PAS/PA/NA matching bare name without agency corroboration (or multi-target collision):
                # NEVER auto-merge on bare name! Queue candidate cross-link via person_mention handle for precision_gate,
                # and mint cleanly under deterministic opm_plum_appointee anchor!
                handle = mention_identifier(
                    "opm-plum-clash", f"{rec_id}|{norm_incumbent}"
                )
                jq_rows.append(
                    {
                        "record_kind": "review_queue",
                        "entity_kind": "person",
                        "left_source_system": "person_mention",
                        "left_source_identifier": handle,
                        "right_source_system": None,
                        "right_source_identifier": None,
                        "verdict_or_proposed": "positive",
                        "evidence_grade": None,
                        "method_version": OPM_PLUM_METHOD_VERSION,
                        "actor": OPM_PLUM_ACTOR,
                        "created_at": now_utc,
                        "retracted_at": None,
                        "rationale_or_detail": (
                            f"position_record_id={rec_id}; incumbent={incumbent}; appt={appt}; "
                            f"agency={agency_anchor[0]}:{agency_anchor[1]}; "
                            f"uncorroborated_or_ambiguous_base_hits={','.join(p[0] for p in base_hits[:5])}"
                        ),
                        "audience": "internal_evidence_only",
                        "category": "opm-plum-crosslink",
                        "reason": "OPM Plum incumbent name lacks agency corroboration or collided; held for precision_gate",
                        "locator": loc,
                        "disposition": "held",
                        "ruling": OPM_RULING_CROSSLINK_REVIEW,
                        "source_sha256": pin_sha,
                    }
                )

            # Confirmed senior appointees (PAS/PA/NA) without an unambiguously corroborated base match mint as executive_official.
            if resolved_subject is None and appt in SENIOR_PUBLISHABLE_TYPES:
                plum_id = _plum_person_anchor(
                    pub_date.year, norm_incumbent, agency_anchor
                )
                resolved_subject = ("opm_plum_appointee", plum_id)
                if plum_id not in entity_obs_by_anchor:
                    entity_obs_by_anchor[plum_id] = {
                        "obs_key": f"opm-plum:{plum_id}",
                        "entity_kind": "person",
                        "anchor_system": "opm_plum_appointee",
                        "anchor_identifier": plum_id,
                        "canonical_name": incumbent,
                        "normalized_name": norm_incumbent,
                        "role_or_kind": "executive_official",
                        "parent_anchor_system": None,
                        "parent_anchor_identifier": None,
                        "state": None,
                        "country": "US",
                        "birth_year": None,
                        "status": "active",
                        "audience": "publishable",
                        "mint_tier": "tier1_minted",
                        "source_sha256": pin_sha,
                        "evidence_locator": loc,
                    }

            if resolved_subject is None:
                continue

            for subj_sys, subj_id, (obj_sys, obj_id) in stored or [(*resolved_subject, agency_anchor)]:
                rkey = (subj_sys, subj_id, obj_sys, obj_id, eff_from)
                # Monotonic date invariant: handle incumbent_start_date > publication_date and vacated Historical rows safely!
                last_obs = (
                    max(eff_from, effective_end)
                    if effective_end is not None
                    else max(eff_from, pub_date)
                )
                candidate_rel = {
                    "relationship_type": "appointed_to",
                    "subject_kind": "person",
                    "subject_system": subj_sys,
                    "subject_identifier": subj_id,
                    "subject_mention_text": None,
                    "object_kind": "organization",
                    "object_system": obj_sys,
                    "object_identifier": obj_id,
                    "object_mention_text": None,
                    "valid_from": eff_from,
                    "valid_through": effective_end,
                    "validity_basis": "stated" if effective_end is not None else "snapshot",
                    "first_observed_on": eff_from,
                    "last_observed_on": last_obs,
                    "observation_count": 1,
                    "role_detail": f"{title} [{appt}]",
                    "asserted_by": "opm:plum-book",
                    "method_version": OPM_PLUM_METHOD_VERSION,
                    "evidence_locator": loc,
                    "assertion_basis": "publisher_stated",
                    "audience": "publishable",
                    "source_sha256": pin_sha,
                }
                cand_is_open = (not is_historical) and (effective_end is None)
                existing = rel_claim_by_key.get(rkey)
                if existing is None:
                    rel_claim_by_key[rkey] = (cand_is_open, candidate_rel)
                else:
                    prev_is_open, prev_rel = existing
                    if cand_is_open and not prev_is_open:
                        rel_claim_by_key[rkey] = (cand_is_open, candidate_rel)
                    elif (
                        not cand_is_open
                        and not prev_is_open
                        and effective_end is not None
                        and prev_rel["valid_through"] is not None
                        and effective_end > prev_rel["valid_through"]
                    ):
                        rel_claim_by_key[rkey] = (cand_is_open, candidate_rel)

        rel_claim_rows = [row for _, row in rel_claim_by_key.values()]

        entity_obs_list = [
            entity_obs_by_anchor[k] for k in sorted(entity_obs_by_anchor)
        ]
        entity_obs = table_from_rows(entity_obs_list, ENTITY_OBS_SCHEMA)
        id_claim = ID_CLAIM_SCHEMA.empty_table()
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
            source_pins=(pin,),
        )
