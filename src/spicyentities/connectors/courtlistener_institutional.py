"""Wave C connector for CourtListener Institutional Judicial & Corporate Litigation Links.

Consumes STRICTLY allowlisted CourtListener institutional tables from
``spicygov:courtlistener-reference`` and ``spicygov:courtlistener``:
- ``court_people_educations`` (12.8K rows) + ``court_people_schools`` (6.0K rows w/ EINs)
  -> ``educated_at`` (Judge ``courtlistener_person`` -> IPEDS/ROR/Tier-2 school)
- ``court_opinion_cluster_panels`` (835K rows)
  -> ``panel_colleague_of`` (co-panel judicial colleagues across shared opinion clusters)
- ``court_dockets`` (11.8K rows)
  -> ``litigated_in_court`` (corporate litigation parties -> ``courtlistener_court``)
  -> ``law_firm_appeared_in_court`` (corporate law firms -> ``courtlistener_court``)

HARD STATUTORY & PRIVACY WALLS (5 U.S.C. 13107 & Daniel Anderl Act — FAIL-CLOSED):
1. Explicitly REFUSES ALL ``court_financial_disclosure*`` tables, ``house_disclosures``,
   ``senate_disclosures``, ``executive_disclosures``, ``oge*``, AND ALL bankruptcy
   tables (``courtlistener_bankruptcy_dockets``, ``*bankruptcy*``, ``*debtor*``) with
   ``StatutoryWallViolationError``.
2. NEVER ingests individual consumer Chapter 7 / Chapter 13 bankruptcy debtors, criminal
   defendants, or individual attorneys (``attorneys`` column is NEVER read).
3. NEVER ingests or emits judicial home/residential addresses, personal phone/email,
   spousal/dependent data, or financial disclosure assets (Layer 1 column guard +
   Layer 2 output scan via ``assert_no_judicial_pii_in_rows``).
4. NEVER merges schools on bare EIN alone: corroborates ``court_people_schools``
   against base ``ipeds_unitid`` / ``ror`` via ``(ein, normalized_name)`` or exact
   normalized school name, else emits Tier-2 ``courtlistener_school`` with non-primary ``ein``.
"""

from __future__ import annotations

import re
from dataclasses import dataclass, field
from datetime import date
from pathlib import Path
from typing import Any

from spicyentities.connector_engine import StatutoryWallViolationError
from spicyentities.connector_spec import (
    ConnectorContext,
    ConnectorInputPin,
    ConnectorOutput,
    ExportTier,
    MintTier,
    RawVisualReviewRef,
    StatutoryWallAttestation,
    verify_input_pin,
)
from spicyentities.connectors._wavec_common import (
    assert_local_file_pin,
    assert_no_forbidden_columns,
    assert_no_judicial_pii_in_rows,
    assert_statutory_walls_on_pin,
    build_validated_output,
    clamp_date_range,
    clean_text,
    compact_json,
    has_corporate_or_institutional_marker,
    is_likely_law_firm,
    is_natural_person_or_placeholder_org,
    match_corroborated_org,
    normalize_ein,
    open_duckdb,
    parse_date,
    probe_base_orgs,
    register_parquet_literal,
)
from spicyentities.names import normalize_name
from spicyentities.relationships import mention_identifier

COURTLISTENER_INST_METHOD_VERSION = "courtlistener-institutional-connector@1.0"
COURTLISTENER_ASSERTER_EDUCATIONS = "courtlistener:educations"
COURTLISTENER_ASSERTER_PANELS = "courtlistener:panels"
COURTLISTENER_ASSERTER_DOCKETS = "courtlistener:dockets"

ALLOWED_COURTLISTENER_INST_PINS: frozenset[str] = frozenset({
    "court_people_educations",
    "court_people_schools",
    "court_opinion_cluster_panels",
    "court_dockets",
})

_CL_PERSON_ID_RE = re.compile(r"^[1-9][0-9]{0,11}$")
_CL_SCHOOL_ID_RE = re.compile(r"^[1-9][0-9]{0,11}$")
_CL_COURT_ID_RE = re.compile(r"^[a-z0-9][a-z0-9_-]{0,31}$")
_FORBIDDEN_BANKRUPTCY_AND_PII_COLS: frozenset[str] = frozenset({
    "debtor_name",
    "debtor_first_name",
    "debtor_last_name",
    "chapter",
    "bankruptcy_chapter",
    "chapter_7",
    "chapter_13",
    "home_address",
    "residential_address",
    "residence_street",
    "personal_email",
    "personal_phone",
    "spouse_name",
    "dependent_name",
    "investment_description",
    "gift_description",
    "reimbursement_source",
})
_EXCLUDED_CASE_TYPES: frozenset[str] = frozenset({"bk", "bankruptcy", "cr", "mj", "po"})
_BANKRUPTCY_NOS_RE = re.compile(r"\b(422|423|bankruptcy|chapter\s*7|chapter\s*13)\b", re.I)
_BANKRUPTCY_DOCKET_RE = re.compile(r"(?i)(?:-bk-|\bch\.?\s*(?:7|13)\b)")
_MAX_PANEL_SIZE = 15


def _resolve_school_alias(
    school_id: str, schools: dict[str, dict[str, Any]]
) -> dict[str, Any] | None:
    """Follow ``is_alias_of_id`` deterministically with cycle protection."""
    visited: set[str] = set()
    cur_id = school_id
    while cur_id and cur_id not in visited:
        visited.add(cur_id)
        rec = schools.get(cur_id)
        if rec is None:
            return None
        alias_id = rec.get("is_alias_of_id")
        if alias_id and alias_id in schools and alias_id not in visited:
            cur_id = alias_id
        else:
            return rec
    return schools.get(school_id)


@dataclass(frozen=True, slots=True)
class CourtListenerInstitutionalConnector:
    """Declarative Wave C connector for CourtListener judicial education, panels, and corporate litigation."""

    name: str = "courtlistener_institutional"
    version: str = "wavec.1.0"
    export_tier: ExportTier = "public_clean"
    mint_tier: MintTier = "tier2_ref"
    min_shared_clusters: int = 1
    statutory_wall_attestation: StatutoryWallAttestation = field(
        default_factory=lambda: StatutoryWallAttestation(
            excludes_52_usc_30111_a_4=True,
            excludes_5_usc_13107=True,
            excludes_daniel_anderl_pii=True,
            ein_never_merge_key=True,
            private_individuals_internal=True,
            notes=(
                "Hard 5 U.S.C. 13107 & Daniel Anderl Act wall: refuses ALL court_financial_disclosure_* "
                "tables and ALL consumer bankruptcy dockets/debtors fail-closed; excludes individual "
                "attorneys and personal litigants; never emits judicial residential/personal PII."
            ),
        )
    )
    raw_visual_review_ref: RawVisualReviewRef = field(
        default_factory=lambda: RawVisualReviewRef(
            ticket_id="ss-wavec-courtlistener-institutional",
            review_doc_path="evaluation/visual-reviews/wavec-courtlistener-institutional.md",
            original_path="raw/courtlistener-reference/court_people_educations.parquet",
            original_sha256="6" * 64,
            locator_or_page="court_people_educations.parquet#degree_level=jd",
            viewed_image_path="evaluation/visual-reviews/wavec-courtlistener-institutional-sample.png",
            sample_limits="Schema-verified against live data.spicygov.ai publication.v2.json (12.8K educations, 6K schools, 835K panel rows, 11.8K APA dockets).",
            disposition="unresolved_gap",
        )
    )
    lineage_entry_ref: str = "evaluation/lineage.md#wavec-courtlistener-institutional"
    identifier_systems: tuple[str, ...] = (
        "courtlistener_person",
        "courtlistener_court",
        "courtlistener_school",
        "ipeds_unitid",
        "ror",
        "ein",
        "sam",
        "sec",
    )
    relationship_types: tuple[str, ...] = (
        "educated_at",
        "panel_colleague_of",
        "litigated_in_court",
        "law_firm_appeared_in_court",
    )
    asserters: tuple[str, ...] = (
        COURTLISTENER_ASSERTER_EDUCATIONS,
        COURTLISTENER_ASSERTER_PANELS,
        COURTLISTENER_ASSERTER_DOCKETS,
    )

    def extract(self, ctx: ConnectorContext) -> ConnectorOutput:
        if not ctx.input_pins:
            raise ValueError(
                "CourtListenerInstitutionalConnector requires at least one allowlisted CourtListener pin"
            )

        # Hard 5 U.S.C. 13107 + Daniel Anderl Act + Consumer Bankruptcy Wall (Layer 1)
        for pin_key, pin in ctx.input_pins.items():
            assert_statutory_walls_on_pin(
                pin_key,
                pin,
                connector_name=self.name,
                allowed_pin_keys=ALLOWED_COURTLISTENER_INST_PINS,
                extra_forbidden_patterns=(
                    "*bankruptcy*",
                    "*debtor*",
                    "*financial*",
                    "*disclosure*",
                    "*gift*",
                    "*investment*",
                    "*reimbursement*",
                    "*spousal*",
                ),
            )

        edu_pin = ctx.input_pins.get("court_people_educations")
        sch_pin = ctx.input_pins.get("court_people_schools")
        pan_pin = ctx.input_pins.get("court_opinion_cluster_panels")
        dkt_pin = ctx.input_pins.get("court_dockets")

        if edu_pin is not None and sch_pin is None:
            raise ValueError(
                "CourtListenerInstitutionalConnector requires 'court_people_schools' alongside 'court_people_educations'"
            )

        used_pins: list[ConnectorInputPin] = []
        for pin in (edu_pin, sch_pin, pan_pin, dkt_pin):
            if pin is not None:
                assert_local_file_pin(pin, connector_name=self.name)
                verify_input_pin(pin)
                used_pins.append(pin)

        by_ein, by_name_state, by_name = probe_base_orgs(ctx.base_tables)
        entity_obs_by_school: dict[str, dict[str, Any]] = {}
        id_claims_seen: set[tuple[str, str, str]] = set()
        id_claim_rows: list[dict[str, Any]] = []
        rel_rows: list[dict[str, Any]] = []

        con = open_duckdb(ctx.scratch_dir)
        try:
            # 1. Judge Education -> educated_at (courtlistener_person -> IPEDS/ROR/Tier-2 school)
            if edu_pin is not None and sch_pin is not None:
                scols = register_parquet_literal(con, "cl_schools", Path(sch_pin.path))
                ecols = register_parquet_literal(con, "cl_edus", Path(edu_pin.path))
                assert_no_forbidden_columns(
                    scols,
                    connector_name=self.name,
                    view_name="cl_schools",
                    extra_forbidden_cols=_FORBIDDEN_BANKRUPTCY_AND_PII_COLS,
                )
                assert_no_forbidden_columns(
                    ecols,
                    connector_name=self.name,
                    view_name="cl_edus",
                    extra_forbidden_cols=_FORBIDDEN_BANKRUPTCY_AND_PII_COLS,
                )

                ein_expr = "ein" if "ein" in scols else "NULL"
                alias_expr = "is_alias_of_id" if "is_alias_of_id" in scols else "NULL"
                schools: dict[str, dict[str, Any]] = {}
                for sid_raw, nm_raw, ein_raw, alias_raw in con.execute(
                    f"SELECT school_id, name, {ein_expr}, {alias_expr} FROM cl_schools WHERE school_id IS NOT NULL"
                ).fetchall():
                    sid = clean_text(sid_raw)
                    if not _CL_SCHOOL_ID_RE.fullmatch(sid):
                        continue
                    schools[sid] = {
                        "school_id": sid,
                        "name": clean_text(nm_raw),
                        "ein": normalize_ein(ein_raw),
                        "is_alias_of_id": clean_text(alias_raw) or None,
                    }

                deg_lvl_expr = "degree_level" if "degree_level" in ecols else "NULL"
                deg_det_expr = "degree_detail" if "degree_detail" in ecols else "NULL"
                deg_yr_expr = "degree_year" if "degree_year" in ecols else "NULL"
                dump_expr = "dump_date" if "dump_date" in ecols else "NULL"

                edu_rows = con.execute(
                    f"""
                    SELECT education_id, person_id, school_id, {deg_lvl_expr},
                           {deg_det_expr}, {deg_yr_expr}, {dump_expr}
                    FROM cl_edus
                    WHERE person_id IS NOT NULL AND school_id IS NOT NULL
                    ORDER BY person_id ASC, school_id ASC, education_id ASC
                    """
                ).fetchall()

                edu_seen: set[tuple[str, str, str, int | None, str]] = set()
                for eid_raw, pid_raw, sid_raw, dlvl_raw, ddet_raw, dyr_raw, ddate_raw in edu_rows:
                    pid = clean_text(pid_raw)
                    sid = clean_text(sid_raw)
                    if not _CL_PERSON_ID_RE.fullmatch(pid) or not _CL_SCHOOL_ID_RE.fullmatch(sid):
                        continue
                    canon_school = _resolve_school_alias(sid, schools)
                    if canon_school is None or not canon_school["name"]:
                        continue

                    sch_id = canon_school["school_id"]
                    sch_name = canon_school["name"]
                    sch_ein = canon_school["ein"]
                    sch_norm = normalize_name(sch_name)
                    if not sch_norm or is_natural_person_or_placeholder_org(sch_name):
                        continue

                    # Resolve school strictly via corroborated (ein, name) or unique IPEDS/ROR name
                    # (NEVER merge on bare EIN alone!).
                    obj_sys: str
                    obj_id: str
                    matched_edu = match_corroborated_org(
                        sch_name,
                        ein=sch_ein,
                        by_ein=by_ein,
                        by_name_state=by_name_state,
                        by_name=by_name,
                    )
                    if matched_edu is not None and matched_edu[0] in ("ipeds_unitid", "ror"):
                        obj_sys, obj_id = matched_edu[0], matched_edu[1]
                    else:
                        obj_sys = "courtlistener_school"
                        obj_id = f"cl-school:{sch_id}"
                        sch_loc = (
                            f"spicy-regs:court_people_schools@sha256:{sch_pin.sha256}"
                            f"#{compact_json({'school_id': sch_id})}"
                        )
                        if sch_id not in entity_obs_by_school:
                            entity_obs_by_school[sch_id] = {
                                "obs_key": f"cl-school:{sch_id}",
                                "entity_kind": "organization",
                                "anchor_system": "courtlistener_school",
                                "anchor_identifier": obj_id,
                                "canonical_name": sch_name,
                                "normalized_name": sch_norm,
                                "role_or_kind": "educational_institution",
                                "parent_anchor_system": None,
                                "parent_anchor_identifier": None,
                                "state": None,
                                "country": None,
                                "birth_year": None,
                                "status": "active",
                                "audience": "publishable",
                                "mint_tier": "tier2_ref",
                                "source_sha256": sch_pin.sha256,
                                "evidence_locator": sch_loc,
                            }
                        if sch_ein:
                            ckey = (obj_id, "ein", sch_ein)
                            if ckey not in id_claims_seen:
                                id_claims_seen.add(ckey)
                                # EIN strictly non-primary NON_MERGE_KEY_SYSTEMS!
                                id_claim_rows.append({
                                    "entity_kind": "organization",
                                    "anchor_system": "courtlistener_school",
                                    "anchor_identifier": obj_id,
                                    "source_system": "ein",
                                    "source_identifier": sch_ein,
                                    "is_primary": False,
                                    "valid_from": None,
                                    "valid_through": None,
                                    "audience": "publishable",
                                    "evidence_grade": "E1",
                                    "method_version": COURTLISTENER_INST_METHOD_VERSION,
                                    "source_sha256": sch_pin.sha256,
                                    "evidence_locator": sch_loc,
                                })

                    dyr: int | None = None
                    if dyr_raw is not None:
                        try:
                            y = int(dyr_raw)
                            if 1750 <= y <= 2035:
                                dyr = y
                        except (TypeError, ValueError):
                            pass
                    dlvl = clean_text(dlvl_raw).lower()
                    ddet = clean_text(ddet_raw)
                    ekey = (pid, obj_sys, obj_id, dyr, dlvl)
                    if ekey in edu_seen:
                        continue
                    edu_seen.add(ekey)

                    if dyr is not None:
                        v_from = date(dyr, 1, 1)
                        v_through = date(dyr, 12, 31)
                        v_basis = "stated"
                    else:
                        dd = parse_date(ddate_raw) or ctx.as_of
                        v_from = dd
                        v_through = None
                        v_basis = "snapshot"

                    detail_parts: list[str] = []
                    if dlvl:
                        detail_parts.append(f"degree_level={dlvl}")
                    if ddet:
                        detail_parts.append(f"degree_detail={ddet[:80]}")
                    if dyr is not None:
                        detail_parts.append(f"degree_year={dyr}")
                    ev_loc = (
                        f"spicy-regs:court_people_educations@sha256:{edu_pin.sha256}"
                        f"#{compact_json({'education_id': clean_text(eid_raw), 'person_id': pid, 'school_id': sch_id})}"
                    )
                    rel_rows.append({
                        "relationship_type": "educated_at",
                        "subject_kind": "person",
                        "subject_system": "courtlistener_person",
                        "subject_identifier": pid,
                        "subject_mention_text": None,
                        "object_kind": "organization",
                        "object_system": obj_sys,
                        "object_identifier": obj_id,
                        "object_mention_text": None,
                        "valid_from": v_from,
                        "valid_through": v_through,
                        "validity_basis": v_basis,
                        "first_observed_on": v_from,
                        "last_observed_on": v_through or v_from,
                        "observation_count": 1,
                        "role_detail": ";".join(detail_parts) if detail_parts else None,
                        "asserted_by": COURTLISTENER_ASSERTER_EDUCATIONS,
                        "method_version": COURTLISTENER_INST_METHOD_VERSION,
                        "evidence_locator": ev_loc,
                        "assertion_basis": "publisher_stated",
                        "audience": "publishable",
                        "source_sha256": edu_pin.sha256,
                    })

            # 2. Judicial Opinion Cluster Panels -> panel_colleague_of
            if pan_pin is not None:
                pcols = register_parquet_literal(con, "cl_panels", Path(pan_pin.path))
                assert_no_forbidden_columns(
                    pcols,
                    connector_name=self.name,
                    view_name="cl_panels",
                    extra_forbidden_cols=_FORBIDDEN_BANKRUPTCY_AND_PII_COLS,
                )
                dump_expr = "MAX(dump_date)" if "dump_date" in pcols else "NULL"
                pair_rows = con.execute(
                    f"""
                    WITH clean AS (
                        SELECT DISTINCT TRIM(CAST(cluster_id AS VARCHAR)) AS cluster_id,
                               TRIM(CAST(person_id AS VARCHAR)) AS person_id,
                               {dump_expr} OVER () AS max_dump
                        FROM cl_panels
                        WHERE regexp_full_match(TRIM(CAST(COALESCE(person_id, '') AS VARCHAR)), '^[1-9][0-9]{{0,11}}$')
                          AND NULLIF(TRIM(CAST(cluster_id AS VARCHAR)), '') IS NOT NULL
                    ),
                    cluster_sizes AS (
                        SELECT cluster_id, COUNT(*) AS panel_sz
                        FROM clean
                        GROUP BY cluster_id
                        HAVING COUNT(*) BETWEEN 2 AND {_MAX_PANEL_SIZE}
                    ),
                    scoped AS (
                        SELECT c.cluster_id, c.person_id, c.max_dump
                        FROM clean AS c
                        JOIN cluster_sizes AS s ON s.cluster_id = c.cluster_id
                    )
                    SELECT a.person_id AS judge_a,
                           b.person_id AS judge_b,
                           COUNT(*) AS shared_clusters,
                           MIN(a.cluster_id) AS sample_cluster_id,
                           MAX(a.max_dump) AS dump_date
                    FROM scoped AS a
                    JOIN scoped AS b
                      ON a.cluster_id = b.cluster_id
                     AND a.person_id < b.person_id
                    GROUP BY a.person_id, b.person_id
                    HAVING COUNT(*) >= {int(self.min_shared_clusters)}
                    ORDER BY a.person_id ASC, b.person_id ASC
                    """
                ).fetchall()
                for judge_a, judge_b, shared_cnt, sample_cid, ddate_raw in pair_rows:
                    obs_date = parse_date(ddate_raw) or ctx.as_of
                    ev_loc = (
                        f"spicy-regs:court_opinion_cluster_panels@sha256:{pan_pin.sha256}"
                        f"#{compact_json({'judge_a': str(judge_a), 'judge_b': str(judge_b), 'sample_cluster_id': str(sample_cid), 'shared_clusters': int(shared_cnt)})}"
                    )
                    rel_rows.append({
                        "relationship_type": "panel_colleague_of",
                        "subject_kind": "person",
                        "subject_system": "courtlistener_person",
                        "subject_identifier": str(judge_a),
                        "subject_mention_text": None,
                        "object_kind": "person",
                        "object_system": "courtlistener_person",
                        "object_identifier": str(judge_b),
                        "object_mention_text": None,
                        "valid_from": obs_date,
                        "valid_through": obs_date,
                        "validity_basis": "observed_span",
                        "first_observed_on": obs_date,
                        "last_observed_on": obs_date,
                        "observation_count": int(shared_cnt),
                        "role_detail": f"shared_opinion_clusters={int(shared_cnt)}",
                        "asserted_by": COURTLISTENER_ASSERTER_PANELS,
                        "method_version": COURTLISTENER_INST_METHOD_VERSION,
                        "evidence_locator": ev_loc,
                        "assertion_basis": "derived",
                        "audience": "publishable",
                        "source_sha256": pan_pin.sha256,
                    })

            # 3. Corporate Litigation Parties & Law Firms -> litigated_in_court / law_firm_appeared_in_court
            if dkt_pin is not None:
                dcols = register_parquet_literal(con, "cl_dockets", Path(dkt_pin.path))
                assert_no_forbidden_columns(
                    dcols,
                    connector_name=self.name,
                    view_name="cl_dockets",
                    extra_forbidden_cols=_FORBIDDEN_BANKRUPTCY_AND_PII_COLS,
                )
                # NEVER select 'attorneys' (individual lawyers)!
                ct_expr = "case_type" if "case_type" in dcols else "''"
                blk_expr = "blocked" if "blocked" in dcols else "FALSE"
                nos_expr = "nature_of_suit" if "nature_of_suit" in dcols else "''"
                dnum_expr = "docket_number" if "docket_number" in dcols else "''"
                dfiled_expr = "date_filed" if "date_filed" in dcols else "NULL"
                dterm_expr = "date_terminated" if "date_terminated" in dcols else "NULL"
                parties_expr = "parties" if "parties" in dcols else "NULL"
                firms_expr = "firms" if "firms" in dcols else "NULL"

                dkt_rows = con.execute(
                    f"""
                    SELECT cl_docket_id, LOWER(TRIM(COALESCE(court_id, ''))) AS court_id,
                           {dnum_expr}, {nos_expr}, {ct_expr}, {blk_expr},
                           {dfiled_expr}, {dterm_expr}, {parties_expr}, {firms_expr}
                    FROM cl_dockets
                    WHERE COALESCE({blk_expr}, FALSE) IS FALSE
                    """
                ).fetchall()

                lit_agg: dict[tuple[str, str, str, str, int], dict[str, Any]] = {}
                for (
                    dkt_id_raw,
                    court_id,
                    dnum_raw,
                    nos_raw,
                    ctype_raw,
                    blocked_raw,
                    dfiled_raw,
                    dterm_raw,
                    parties_list,
                    firms_list,
                ) in dkt_rows:
                    if blocked_raw:
                        continue
                    if not _CL_COURT_ID_RE.fullmatch(court_id):
                        continue
                    ctype = clean_text(ctype_raw).lower()
                    dnum = clean_text(dnum_raw)
                    nos = clean_text(nos_raw)
                    # HARD EXCLUSION: consumer bankruptcy & criminal dockets
                    if (
                        ctype in _EXCLUDED_CASE_TYPES
                        or _BANKRUPTCY_NOS_RE.search(nos)
                        or _BANKRUPTCY_DOCKET_RE.search(dnum)
                    ):
                        continue

                    dkt_id = clean_text(dkt_id_raw)
                    if not dkt_id:
                        continue
                    d_filed = parse_date(dfiled_raw) or ctx.as_of
                    d_term = parse_date(dterm_raw)
                    d_filed, d_term = clamp_date_range(d_filed, d_term)
                    fyear = d_filed.year

                    for rel_type, items, require_firm in (
                        ("litigated_in_court", parties_list or (), False),
                        ("law_firm_appeared_in_court", firms_list or (), True),
                    ):
                        for raw_entity in items:
                            ent_clean = clean_text(raw_entity)
                            if not ent_clean or is_natural_person_or_placeholder_org(ent_clean):
                                continue
                            matched = match_corroborated_org(
                                ent_clean, by_ein=by_ein, by_name_state=by_name_state, by_name=by_name
                            )
                            if require_firm:
                                if matched is None and not is_likely_law_firm(ent_clean):
                                    continue
                            else:
                                if matched is None and not has_corporate_or_institutional_marker(ent_clean):
                                    continue
                            if matched is not None:
                                subj_sys, subj_id, subj_mention, basis = (
                                    matched[0], matched[1], None, "publisher_stated"
                                )
                            else:
                                prefix = "cl-law-firm" if require_firm else "cl-corp-party"
                                subj_sys = "org_mention"
                                subj_id = mention_identifier(prefix, normalize_name(ent_clean))
                                subj_mention = ent_clean
                                basis = "publisher_stated_name_endpoint"

                            lkey = (rel_type, subj_sys, subj_id, court_id, fyear)
                            cur = lit_agg.get(lkey)
                            if cur is None:
                                lit_agg[lkey] = {
                                    "subj_mention": subj_mention,
                                    "basis": basis,
                                    "min_date": d_filed,
                                    "max_date": d_term or d_filed,
                                    "count": 1,
                                    "primary_docket_id": dkt_id,
                                    "nos": nos,
                                }
                            else:
                                cur["count"] += 1
                                if d_filed < cur["min_date"]:
                                    cur["min_date"] = d_filed
                                end_c = d_term or d_filed
                                if end_c > cur["max_date"]:
                                    cur["max_date"] = end_c
                                if dkt_id < cur["primary_docket_id"]:
                                    cur["primary_docket_id"] = dkt_id

                for (rel_type, subj_sys, subj_id, court_id, fyear), rec in sorted(lit_agg.items()):
                    ev_loc = (
                        f"spicy-regs:court_dockets@sha256:{dkt_pin.sha256}"
                        f"#{compact_json({'cl_docket_id': rec['primary_docket_id'], 'court_id': court_id, 'docket_count': rec['count'], 'year': fyear})}"
                    )
                    detail = f"year={fyear};docket_count={rec['count']}" + (
                        f";nature_of_suit={rec['nos'][:60]}" if rec["nos"] else ""
                    )
                    rel_rows.append({
                        "relationship_type": rel_type,
                        "subject_kind": "organization",
                        "subject_system": subj_sys,
                        "subject_identifier": subj_id,
                        "subject_mention_text": rec["subj_mention"],
                        "object_kind": "organization",
                        "object_system": "courtlistener_court",
                        "object_identifier": court_id,
                        "object_mention_text": None,
                        "valid_from": rec["min_date"],
                        "valid_through": rec["max_date"],
                        "validity_basis": "observed_span",
                        "first_observed_on": rec["min_date"],
                        "last_observed_on": rec["max_date"],
                        "observation_count": rec["count"],
                        "role_detail": detail,
                        "asserted_by": COURTLISTENER_ASSERTER_DOCKETS,
                        "method_version": COURTLISTENER_INST_METHOD_VERSION,
                        "evidence_locator": ev_loc,
                        "assertion_basis": rec["basis"],
                        "audience": "publishable",
                        "source_sha256": dkt_pin.sha256,
                    })
        finally:
            con.close()

        # Daniel Anderl Act Layer 2 Output Guard: ZERO person_mention and ZERO judicial PII!
        for row in rel_rows:
            if row["subject_system"] == "person_mention" or row["object_system"] == "person_mention":
                raise StatutoryWallViolationError(
                    "CourtListenerInstitutionalConnector privacy wall violation: person_mention emitted"
                )
        entity_obs_rows = [entity_obs_by_school[k] for k in sorted(entity_obs_by_school)]
        assert_no_judicial_pii_in_rows(entity_obs_rows, connector_name=self.name)
        assert_no_judicial_pii_in_rows(rel_rows, connector_name=self.name)

        id_claim_rows.sort(key=lambda r: (r["anchor_identifier"], r["source_system"], r["source_identifier"]))
        rel_rows.sort(
            key=lambda r: (
                r["relationship_type"],
                r["subject_system"],
                r["subject_identifier"],
                r["object_system"],
                r["object_identifier"],
                r["valid_from"],
            )
        )
        return build_validated_output(
            connector_name=self.name,
            entity_obs_rows=entity_obs_rows,
            id_claim_rows=id_claim_rows,
            rel_claim_rows=rel_rows,
            source_pins=used_pins,
        )


__all__ = [
    "ALLOWED_COURTLISTENER_INST_PINS",
    "COURTLISTENER_ASSERTER_DOCKETS",
    "COURTLISTENER_ASSERTER_EDUCATIONS",
    "COURTLISTENER_ASSERTER_PANELS",
    "COURTLISTENER_INST_METHOD_VERSION",
    "CourtListenerInstitutionalConnector",
]
