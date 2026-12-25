"""Wave C STRICT ORG-ONLY connector for Regulations.gov Rulemaking Comments.

Consumes live DDK ``spicygov:comments`` (27.2M rows), optional
``spicygov:comment-attributes`` (27.2M rows), and optional ``spicygov:dockets``
(282K rows).

NON-NEGOTIABLE NATURAL-PERSON PRIVACY & SCALE INVARIANTS:
1. **VECTORIZED DUCKDB JOIN & AGGREGATION (P0-6):** Pushes ``LEFT JOIN`` across
   27.2M ``comments``, 27.2M ``comment_attributes``, and 282K ``dockets`` plus
   ``GROUP BY`` straight into DuckDB SQL so Python NEVER materializes millions
   of individual comment rows in memory.
2. **100% ORG-ONLY (P0-1):** Drops 100% of rows where ``organization`` is NULL,
   blank, email-like, personal title, married couple, last-first person name,
   citizen placeholder, or lacks unambiguous corporate/institutional markers.
   NEVER reads or emits ``first_name``, ``last_name``, ``address1``, ``address2``,
   ``zip``, ``submitter_rep_address``, or free-text comment bodies.
3. **LAW-FIRM REPRESENTATION ONLY:** Emits ``represented_commenter`` from
   ``comment_attributes.submitter_rep`` STRICTLY when ``submitter_rep`` passes
   ``is_likely_law_firm`` (or state-corroborated spine match within ``ALLOWED_COMMENT_SPINE_SYSTEMS``).
4. **STRICT SIGNATURE & CORROBORATION (P0-3 / P1-7):** Corroborates strictly within
   ``ALLOWED_COMMENT_SPINE_SYSTEMS`` on ``exact_name+state`` (zero bare-name merges),
   guards against self-loops, and enforces ``org_precision_gate()``.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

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
    assert_org_only_output,
    assert_statutory_walls_on_pin,
    build_validated_output,
    check_wavec_org_precision_gate,
    clamp_date_range,
    clean_text,
    compact_json,
    has_corporate_or_institutional_marker,
    is_likely_law_firm,
    is_natural_person_or_placeholder_org,
    iter_sequence,
    match_corroborated_org,
    open_duckdb,
    probe_agency_crosswalk,
    probe_base_orgs,
    register_parquet_literal,
    resolve_agency_target,
)
from spicyentities.names import normalized_sql
from spicyentities.relationships import mention_identifier

RULEMAKING_COMMENTS_METHOD_VERSION = "rulemaking-comments-connector@1.0"
RULEMAKING_COMMENTS_ACTOR = "connector:rulemaking-comments"
RULEMAKING_COMMENTS_ASSERTER = "regulations-gov:org-comments"
RULEMAKING_COMMENTS_RULING_UNMAPPED_AGENCY = "reg-comments-agency-unmapped-held"

ALLOWED_COMMENT_SPINE_SYSTEMS: frozenset[str] = frozenset({
    "sam",
    "sec",
    "ipeds_unitid",
    "ror",
    "fec_committee",
    "lda_client",
    "lda_registrant",
    "federal_agencies",
})
ALLOWED_RULEMAKING_COMMENTS_PINS: frozenset[str] = frozenset({
    "comments",
    "comment_attributes",
    "dockets",
})

_SQL_FAST_DROP_PLACEHOLDERS = (
    "('individual','self','myself','me','citizen','private citizen','concerned citizen',"
    "'none','n a','na','null','not applicable','unknown','no','same','anonymous','anon',"
    "'retired','student','personal','private','other','public','general public')"
)


@dataclass(frozen=True, slots=True)
class RulemakingCommentsConnector:
    """Declarative Wave C STRICT ORG-ONLY connector for corporate/trade-group rulemaking comments."""

    name: str = "rulemaking_comments"
    version: str = "wavec.1.0"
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
                "STRICT ORG-ONLY rulemaking comments extractor pushed down into DuckDB SQL: drops 100% "
                "of blank/citizen/individual rows; NEVER reads or emits first_name, last_name, street "
                "addresses, or free-text comment bodies; emits corporate commented_on_agency and "
                "law-firm represented_commenter edges only; gated by org_precision_gate()."
            ),
        )
    )
    raw_visual_review_ref: RawVisualReviewRef = field(
        default_factory=lambda: RawVisualReviewRef(
            ticket_id="ss-wavec-rulemaking-comments",
            review_doc_path="evaluation/visual-reviews/wavec-rulemaking-comments.md",
            original_path="raw/regulations-mirrulations/ACF-2026-0595-36558.json",
            original_sha256="babc0f388c2efe539deb285f9580c9dd31589e5f9c9f64639cea1a90c4165749",
            locator_or_page="data.attributes#organization;companions:ACF-2026-0595-37694,ODNI-2009-0003-0002,CFTC-2026-0595-0006",
            viewed_image_path="artifacts/spicyentities-wavec-visual-reviews-20261224/plates/wavec-rulemaking-comments-sample.png",
            sample_limits="Bounded visual sample of 6 retained Regulations.gov v4 / Mirrulations raw comment JSONs (3 corporate orgs + 3 blank-org/individual redacted controls); added ODNI agency crosswalk code.",
            disposition="corrected",
        )
    )
    lineage_entry_ref: str = "evaluation/lineage.md#wavec-rulemaking-comments"
    identifier_systems: tuple[str, ...] = (
        "federal_agencies",
        "sam",
        "sec",
        "ror",
        "ipeds_unitid",
        "lda_client",
        "lda_registrant",
    )
    relationship_types: tuple[str, ...] = (
        "commented_on_agency",
        "represented_commenter",
    )
    asserters: tuple[str, ...] = (RULEMAKING_COMMENTS_ASSERTER,)

    def extract(self, ctx: ConnectorContext) -> ConnectorOutput:
        for pin_key, pin in ctx.input_pins.items():
            assert_statutory_walls_on_pin(
                pin_key,
                pin,
                connector_name=self.name,
                allowed_pin_keys=ALLOWED_RULEMAKING_COMMENTS_PINS,
            )

        if "comments" not in ctx.input_pins:
            raise ValueError("RulemakingCommentsConnector requires pinned input 'comments'")

        comments_pin = ctx.input_pins["comments"]
        attrs_pin = ctx.input_pins.get("comment_attributes")
        dockets_pin = ctx.input_pins.get("dockets")

        used_pins: list[ConnectorInputPin] = []
        for pin in (comments_pin, attrs_pin, dockets_pin):
            if pin is not None:
                assert_local_file_pin(pin, connector_name=self.name)
                verify_input_pin(pin)
                used_pins.append(pin)

        by_ein, by_name_state, _ = probe_base_orgs(
            ctx.base_tables,
            allowed_systems=ALLOWED_COMMENT_SPINE_SYSTEMS,
            include_ein=False,
            scratch_dir=ctx.scratch_dir,
        )
        by_code, by_agency_name = probe_agency_crosswalk(ctx.base_tables)
        now_utc = datetime(ctx.as_of.year, ctx.as_of.month, ctx.as_of.day, tzinfo=UTC)

        rel_rows: list[dict[str, Any]] = []
        jq_rows: list[dict[str, Any]] = []
        seen_unmapped_agencies: set[str] = set()

        con = open_duckdb(ctx.scratch_dir)
        try:
            c_cols = register_parquet_literal(con, "reg_comments", Path(comments_pin.path))
            assert_no_forbidden_columns(c_cols, connector_name=self.name, view_name="reg_comments")

            if dockets_pin is not None:
                d_cols = register_parquet_literal(con, "reg_dockets", Path(dockets_pin.path))
                assert_no_forbidden_columns(d_cols, connector_name=self.name, view_name="reg_dockets")
                d_rin_e = "TRIM(COALESCE(CAST(rin AS VARCHAR), ''))" if "rin" in d_cols else "''"
                con.execute(
                    f"""
                    CREATE OR REPLACE TEMP VIEW dockets_clean AS
                    SELECT TRIM(CAST(docket_id AS VARCHAR)) AS docket_id,
                           MAX(TRIM(COALESCE(CAST(agency_code AS VARCHAR), ''))) AS agency_code,
                           MAX({d_rin_e}) AS rin
                    FROM reg_dockets
                    WHERE NULLIF(TRIM(CAST(docket_id AS VARCHAR)), '') IS NOT NULL
                    GROUP BY TRIM(CAST(docket_id AS VARCHAR))
                    """
                )
            else:
                con.execute(
                    "CREATE OR REPLACE TEMP VIEW dockets_clean AS "
                    "SELECT CAST(NULL AS VARCHAR) AS docket_id, CAST(NULL AS VARCHAR) AS agency_code, "
                    "CAST(NULL AS VARCHAR) AS rin WHERE FALSE"
                )

            # NEVER select address1, address2, zip, submitter_rep_address!
            if attrs_pin is not None:
                a_cols = register_parquet_literal(con, "reg_attrs", Path(attrs_pin.path))
                assert_no_forbidden_columns(a_cols, connector_name=self.name, view_name="reg_attrs")
                st_e = "UPPER(TRIM(COALESCE(CAST(state_province_region AS VARCHAR), '')))" if "state_province_region" in a_cols else "''"
                rep_e = "TRIM(COALESCE(CAST(submitter_rep AS VARCHAR), ''))" if "submitter_rep" in a_cols else "''"
                wd_e = "COALESCE(CAST(withdrawn AS BOOLEAN), FALSE)" if "withdrawn" in a_cols else "FALSE"
                con.execute(
                    f"""
                    CREATE OR REPLACE TEMP VIEW attrs_clean AS
                    SELECT TRIM(CAST(comment_id AS VARCHAR)) AS comment_id,
                           MAX(CASE WHEN LENGTH({st_e}) = 2 THEN {st_e} ELSE '' END) AS state_code,
                           MAX({rep_e}) AS submitter_rep,
                           BOOL_OR({wd_e}) AS withdrawn
                    FROM reg_attrs
                    WHERE NULLIF(TRIM(CAST(comment_id AS VARCHAR)), '') IS NOT NULL
                    GROUP BY TRIM(CAST(comment_id AS VARCHAR))
                    """
                )
            else:
                con.execute(
                    "CREATE OR REPLACE TEMP VIEW attrs_clean AS "
                    "SELECT CAST(NULL AS VARCHAR) AS comment_id, CAST('' AS VARCHAR) AS state_code, "
                    "CAST('' AS VARCHAR) AS submitter_rep, FALSE AS withdrawn WHERE FALSE"
                )

            # NEVER select first_name, last_name, comment, comment_text!
            did_e = "TRIM(COALESCE(CAST(c.docket_id AS VARCHAR), ''))" if "docket_id" in c_cols else "''"
            ac_e = "TRIM(COALESCE(CAST(c.agency_code AS VARCHAR), ''))" if "agency_code" in c_cols else "''"
            pd_e = "TRY_CAST(SUBSTRING(TRIM(CAST(c.posted_date AS VARCHAR)), 1, 10) AS DATE)" if "posted_date" in c_cols else "NULL"
            rd_e = "TRY_CAST(SUBSTRING(TRIM(CAST(c.receive_date AS VARCHAR)), 1, 10) AS DATE)" if "receive_date" in c_cols else "NULL"
            org_norm_sql = normalized_sql("c.organization")

            con.execute(
                f"""
                CREATE OR REPLACE TEMP VIEW joined_comments AS
                SELECT
                    TRIM(CAST(c.comment_id AS VARCHAR)) AS comment_id,
                    {did_e} AS docket_id,
                    COALESCE(NULLIF(d.agency_code, ''), NULLIF({ac_e}, ''), '') AS eff_agency_code,
                    COALESCE(d.rin, '') AS rin,
                    TRIM(CAST(c.organization AS VARCHAR)) AS organization,
                    {org_norm_sql} AS org_norm,
                    COALESCE(a.state_code, '') AS state_code,
                    COALESCE(a.submitter_rep, '') AS submitter_rep,
                    COALESCE({pd_e}, {rd_e}, DATE '{ctx.as_of.isoformat()}') AS obs_date,
                    EXTRACT(YEAR FROM COALESCE({pd_e}, {rd_e}, DATE '{ctx.as_of.isoformat()}'))::INTEGER AS obs_year
                FROM reg_comments AS c
                LEFT JOIN attrs_clean AS a
                  ON a.comment_id = TRIM(CAST(c.comment_id AS VARCHAR))
                LEFT JOIN dockets_clean AS d
                  ON d.docket_id = {did_e}
                WHERE NULLIF(TRIM(CAST(c.comment_id AS VARCHAR)), '') IS NOT NULL
                  AND NULLIF(TRIM(COALESCE(CAST(c.organization AS VARCHAR), '')), '') IS NOT NULL
                  AND COALESCE(a.withdrawn, FALSE) IS FALSE
                  AND LENGTH({org_norm_sql}) >= 2
                  AND {org_norm_sql} NOT IN {_SQL_FAST_DROP_PLACEHOLDERS}
                  AND NOT contains(CAST(c.organization AS VARCHAR), '@')
                """
            )

            # 1. Aggregated commented_on_agency groups from DuckDB (P0-6)
            comment_groups = con.execute(
                """
                SELECT
                    org_norm,
                    arg_min(organization, comment_id) AS rep_org,
                    state_code,
                    eff_agency_code,
                    obs_year,
                    MIN(obs_date) AS min_date,
                    MAX(obs_date) AS max_date,
                    COUNT(*) AS comment_count,
                    COUNT(DISTINCT NULLIF(docket_id, '')) AS docket_count,
                    MIN(comment_id) AS primary_comment_id,
                    arg_min(docket_id, comment_id) AS primary_docket_id,
                    LIST(DISTINCT NULLIF(rin, '')) AS rins
                FROM joined_comments
                GROUP BY org_norm, state_code, eff_agency_code, obs_year
                """
            ).fetchall()

            comment_agg: dict[tuple[str, str, str, int], dict[str, Any]] = {}
            resolved_org_cache: dict[tuple[str, str], tuple[str, str, str | None, str, str] | None] = {}

            def _resolve_commenter(org_clean: str, org_norm: str, st: str) -> tuple[str, str, str | None, str, str] | None:
                key = (org_norm, st)
                if key in resolved_org_cache:
                    return resolved_org_cache[key]
                if is_natural_person_or_placeholder_org(org_clean):
                    resolved_org_cache[key] = None
                    return None
                matched = match_corroborated_org(
                    org_clean,
                    allowed_systems=ALLOWED_COMMENT_SPINE_SYSTEMS,
                    state=st,
                    by_ein=by_ein,
                    by_name_state=by_name_state,
                )
                if matched is not None:
                    val = (matched[0], matched[1], None, matched[2], "publisher_stated")
                    resolved_org_cache[key] = val
                    return val
                if not has_corporate_or_institutional_marker(org_clean):
                    resolved_org_cache[key] = None
                    return None
                val = (
                    "org_mention",
                    mention_identifier("reg-commenter-org", org_norm),
                    org_clean,
                    "corporate_marker_org_mention",
                    "publisher_stated_name_endpoint",
                )
                resolved_org_cache[key] = val
                return val

            for (
                org_norm,
                rep_org_raw,
                st,
                eff_agency_code,
                obs_year,
                min_date,
                max_date,
                c_cnt,
                d_cnt,
                prim_cid,
                prim_did,
                rins_list,
            ) in comment_groups:
                org_clean = clean_text(rep_org_raw)
                resolved_org = _resolve_commenter(org_clean, str(org_norm), str(st))
                if resolved_org is None:
                    continue

                agency_target = resolve_agency_target(
                    eff_agency_code, by_code=by_code, by_name=by_agency_name
                )
                if agency_target is None:
                    code_key = clean_text(eff_agency_code).upper() or "BLANK"
                    if code_key not in seen_unmapped_agencies:
                        seen_unmapped_agencies.add(code_key)
                        handle = mention_identifier("reg-agency-code", code_key.lower())
                        loc = (
                            f"spicy-regs:comments@sha256:{comments_pin.sha256}"
                            f"#{compact_json({'agency_code': code_key, 'comment_id': str(prim_cid), 'docket_id': str(prim_did)})}"
                        )
                        jq_rows.append({
                            "record_kind": "review_queue",
                            "entity_kind": "organization",
                            "left_source_system": "org_mention",
                            "left_source_identifier": handle,
                            "right_source_system": None,
                            "right_source_identifier": None,
                            "verdict_or_proposed": "positive",
                            "evidence_grade": None,
                            "method_version": RULEMAKING_COMMENTS_METHOD_VERSION,
                            "actor": RULEMAKING_COMMENTS_ACTOR,
                            "created_at": now_utc,
                            "retracted_at": None,
                            "rationale_or_detail": f"Unmapped regulations.gov agency_code={code_key!r} docket_id={prim_did}",
                            "audience": "internal_evidence_only",
                            "category": "reg-comments-agency-unmapped",
                            "reason": "Regulations.gov agency_code outside curated federal_agencies crosswalk",
                            "locator": loc,
                            "disposition": "held",
                            "ruling": RULEMAKING_COMMENTS_RULING_UNMAPPED_AGENCY,
                            "source_sha256": comments_pin.sha256,
                        })
                    continue

                subj_sys, subj_id, subj_mention, corr_mode, assertion_basis = resolved_org
                obj_sys, obj_id = agency_target
                if (subj_sys, subj_id) == (obj_sys, obj_id):
                    continue  # P1-7 self-loop guard

                rins = {clean_text(r) for r in iter_sequence(rins_list) if clean_text(r)}
                ckey = (subj_sys, subj_id, obj_id, int(obs_year))
                cur = comment_agg.get(ckey)
                if cur is None:
                    comment_agg[ckey] = {
                        "obj_sys": obj_sys,
                        "subj_mention": subj_mention,
                        "assertion_basis": assertion_basis,
                        "corr_mode": corr_mode,
                        "min_date": min_date,
                        "max_date": max_date,
                        "comment_count": int(c_cnt),
                        "docket_count": int(d_cnt),
                        "rins": rins,
                        "primary_comment_id": str(prim_cid),
                        "primary_docket_id": str(prim_did),
                    }
                else:
                    cur["comment_count"] += int(c_cnt)
                    cur["docket_count"] += int(d_cnt)
                    cur["rins"].update(rins)
                    if min_date < cur["min_date"]:
                        cur["min_date"] = min_date
                    if max_date > cur["max_date"]:
                        cur["max_date"] = max_date
                    if str(prim_cid) < cur["primary_comment_id"]:
                        cur["primary_comment_id"] = str(prim_cid)
                        cur["primary_docket_id"] = str(prim_did)

            # 2. Aggregated law-firm representation groups from DuckDB (P0-6)
            rep_norm_sql = normalized_sql("submitter_rep")
            rep_groups = con.execute(
                f"""
                SELECT
                    {rep_norm_sql} AS rep_norm,
                    arg_min(submitter_rep, comment_id) AS rep_name,
                    org_norm,
                    arg_min(organization, comment_id) AS org_name,
                    state_code,
                    eff_agency_code,
                    obs_year,
                    MIN(obs_date) AS min_date,
                    MAX(obs_date) AS max_date,
                    COUNT(*) AS cnt,
                    MIN(comment_id) AS primary_comment_id,
                    arg_min(docket_id, comment_id) AS primary_docket_id
                FROM joined_comments
                WHERE NULLIF(submitter_rep, '') IS NOT NULL
                GROUP BY rep_norm, org_norm, state_code, eff_agency_code, obs_year
                """
            ).fetchall()

            rep_agg: dict[tuple[str, str, str, str, int], dict[str, Any]] = {}
            for (
                rep_norm,
                rep_name_raw,
                org_norm,
                org_name_raw,
                st,
                eff_agency_code,
                obs_year,
                min_date,
                max_date,
                cnt,
                prim_cid,
                prim_did,
            ) in rep_groups:
                rep_clean = clean_text(rep_name_raw)
                if not rep_clean or not rep_norm or str(rep_norm) == str(org_norm):
                    continue
                if not is_likely_law_firm(rep_clean):
                    continue  # Strict law-firm wall (rejects solo Esq., married couples, individuals!)

                resolved_org = _resolve_commenter(clean_text(org_name_raw), str(org_norm), str(st))
                if resolved_org is None:
                    continue
                agency_target = resolve_agency_target(
                    eff_agency_code, by_code=by_code, by_name=by_agency_name
                )
                if agency_target is None:
                    continue

                subj_sys, subj_id, subj_mention, _, _ = resolved_org
                matched_rep = match_corroborated_org(
                    rep_clean,
                    allowed_systems=ALLOWED_COMMENT_SPINE_SYSTEMS,
                    state=str(st),
                    by_ein=by_ein,
                    by_name_state=by_name_state,
                )
                if matched_rep is not None:
                    rep_sys, rep_id, rep_mention = matched_rep[0], matched_rep[1], None
                    rep_basis = (
                        "publisher_stated"
                        if subj_sys != "org_mention"
                        else "publisher_stated_name_endpoint"
                    )
                else:
                    rep_sys = "org_mention"
                    rep_id = mention_identifier("reg-submitter-rep", str(rep_norm))
                    rep_mention = rep_clean
                    rep_basis = "publisher_stated_name_endpoint"

                if (rep_sys, rep_id) == (subj_sys, subj_id):
                    continue

                rkey = (rep_sys, rep_id, subj_sys, subj_id, int(obs_year))
                rcur = rep_agg.get(rkey)
                if rcur is None:
                    rep_agg[rkey] = {
                        "rep_mention": rep_mention,
                        "subj_mention": subj_mention,
                        "assertion_basis": rep_basis,
                        "min_date": min_date,
                        "max_date": max_date,
                        "count": int(cnt),
                        "primary_comment_id": str(prim_cid),
                        "primary_docket_id": str(prim_did),
                        "agency_slug": agency_target[1],
                    }
                else:
                    rcur["count"] += int(cnt)
                    if min_date < rcur["min_date"]:
                        rcur["min_date"] = min_date
                    if max_date > rcur["max_date"]:
                        rcur["max_date"] = max_date
                    if str(prim_cid) < rcur["primary_comment_id"]:
                        rcur["primary_comment_id"] = str(prim_cid)
                        rcur["primary_docket_id"] = str(prim_did)

            for (subj_sys, subj_id, obj_id, obs_year), rec in sorted(comment_agg.items()):
                v_from, v_through = clamp_date_range(rec["min_date"], rec["max_date"])
                loc_payload: dict[str, Any] = {
                    "comment_id": rec["primary_comment_id"],
                    "comment_count": rec["comment_count"],
                    "year": obs_year,
                }
                if rec["primary_docket_id"]:
                    loc_payload["docket_id"] = rec["primary_docket_id"]
                ev_locator = (
                    f"spicy-regs:comments@sha256:{comments_pin.sha256}"
                    f"#{compact_json(loc_payload)}"
                )
                detail_parts = [
                    f"year={obs_year}",
                    f"comment_count={rec['comment_count']}",
                    f"docket_count={rec['docket_count']}",
                    f"match={rec['corr_mode']}",
                ]
                if rec["rins"]:
                    detail_parts.append(f"rins={','.join(sorted(rec['rins'])[:4])}")
                rel_rows.append({
                    "relationship_type": "commented_on_agency",
                    "subject_kind": "organization",
                    "subject_system": subj_sys,
                    "subject_identifier": subj_id,
                    "subject_mention_text": rec["subj_mention"],
                    "object_kind": "organization",
                    "object_system": rec["obj_sys"],
                    "object_identifier": obj_id,
                    "object_mention_text": None,
                    "valid_from": v_from,
                    "valid_through": v_through,
                    "validity_basis": "observed_span",
                    "first_observed_on": v_from,
                    "last_observed_on": v_through,
                    "observation_count": rec["comment_count"],
                    "role_detail": ";".join(detail_parts),
                    "asserted_by": RULEMAKING_COMMENTS_ASSERTER,
                    "method_version": RULEMAKING_COMMENTS_METHOD_VERSION,
                    "evidence_locator": ev_locator,
                    "assertion_basis": rec["assertion_basis"],
                    "audience": "publishable",
                    "source_sha256": comments_pin.sha256,
                })

            for (rep_sys, rep_id, subj_sys, subj_id, obs_year), rec in sorted(rep_agg.items()):
                v_from, v_through = clamp_date_range(rec["min_date"], rec["max_date"])
                ev_locator = (
                    f"spicy-regs:comments@sha256:{comments_pin.sha256}"
                    f"#{compact_json({'agency': rec['agency_slug'], 'comment_id': rec['primary_comment_id'], 'docket_id': rec['primary_docket_id'], 'year': obs_year})}"
                )
                rel_rows.append({
                    "relationship_type": "represented_commenter",
                    "subject_kind": "organization",
                    "subject_system": rep_sys,
                    "subject_identifier": rep_id,
                    "subject_mention_text": rec["rep_mention"],
                    "object_kind": "organization",
                    "object_system": subj_sys,
                    "object_identifier": subj_id,
                    "object_mention_text": rec["subj_mention"],
                    "valid_from": v_from,
                    "valid_through": v_through,
                    "validity_basis": "observed_span",
                    "first_observed_on": v_from,
                    "last_observed_on": v_through,
                    "observation_count": rec["count"],
                    "role_detail": f"agency={rec['agency_slug']};filings={rec['count']}",
                    "asserted_by": RULEMAKING_COMMENTS_ASSERTER,
                    "method_version": RULEMAKING_COMMENTS_METHOD_VERSION,
                    "evidence_locator": ev_locator,
                    "assertion_basis": rec["assertion_basis"],
                    "audience": "publishable",
                    "source_sha256": comments_pin.sha256,
                })
        finally:
            con.close()

        check_wavec_org_precision_gate(jq_rows)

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
        out = build_validated_output(
            connector_name=self.name,
            rel_claim_rows=rel_rows,
            judgement_or_queue_rows=jq_rows,
            source_pins=used_pins,
        )
        assert_org_only_output(out, connector_name=self.name)
        return out


__all__ = [
    "ALLOWED_COMMENT_SPINE_SYSTEMS",
    "ALLOWED_RULEMAKING_COMMENTS_PINS",
    "RULEMAKING_COMMENTS_ACTOR",
    "RULEMAKING_COMMENTS_ASSERTER",
    "RULEMAKING_COMMENTS_METHOD_VERSION",
    "RulemakingCommentsConnector",
]
