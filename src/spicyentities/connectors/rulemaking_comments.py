"""Wave C STRICT ORG-ONLY connector for Regulations.gov Rulemaking Comments.

Consumes live DDK ``spicygov:comments`` (27.2M rows), optional
``spicygov:comment-attributes`` (27.2M rows), and optional ``spicygov:dockets``
(282K rows).

NON-NEGOTIABLE NATURAL-PERSON PRIVACY WALL:
1. **100% ORG-ONLY:** Drops 100% of rows where ``organization`` is NULL, blank,
   numeric, email-like, matches personal-citizen patterns (``Individual``, ``Self``,
   ``Citizen``, ``Private Citizen``, ``None``, ``N/A``, ``Retired``, ``Student``,
   ``Anonymous``, etc.), or lacks corporate/institutional verification AND base
   corroboration.
2. **ZERO PII READ OR EMIT:** NEVER selects, hashes, logs, or emits ``first_name``,
   ``last_name``, ``address1``, ``address2``, ``zip``, ``submitter_rep_address``,
   or free-text ``comment`` / ``comment_text`` body content.
3. **LAW-FIRM REPRESENTATION ONLY:** Emits ``represented_commenter`` from
   ``comment_attributes.submitter_rep`` STRICTLY when ``submitter_rep`` passes
   corporate/law-firm validation (dropping 100% of individual representatives).
4. **CORROBORATION & ``org_precision_gate()``:** Corroborates commenter/law-firm
   names strictly against base publishable spine orgs (``exact_name+state`` or
   unique exact corporate name); uncorroborated corporate commenters emit as
   ``org_mention`` (never un-audited auto-merge judgements). Exposes
   ``org_precision_gate()`` enforcement whenever merge-bearing org judgements exist.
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
    clean_text,
    compact_json,
    has_corporate_or_institutional_marker,
    is_likely_law_firm,
    is_natural_person_or_placeholder_org,
    match_corroborated_org,
    open_duckdb,
    parse_date,
    probe_agency_crosswalk,
    probe_base_orgs,
    register_parquet_literal,
    resolve_agency_target,
)
from spicyentities.names import normalize_name
from spicyentities.relationships import mention_identifier

RULEMAKING_COMMENTS_METHOD_VERSION = "rulemaking-comments-connector@1.0"
RULEMAKING_COMMENTS_ACTOR = "connector:rulemaking-comments"
RULEMAKING_COMMENTS_ASSERTER = "regulations-gov:org-comments"
RULEMAKING_COMMENTS_RULING_UNMAPPED_AGENCY = "reg-comments-agency-unmapped-held"

ALLOWED_RULEMAKING_COMMENTS_PINS: frozenset[str] = frozenset({
    "comments",
    "comment_attributes",
    "dockets",
})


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
                "STRICT ORG-ONLY rulemaking comments extractor: drops 100% of blank/citizen/individual "
                "rows; NEVER reads or emits first_name, last_name, street addresses, or free-text comment "
                "bodies; emits corporate/trade-association commented_on_agency and law-firm "
                "represented_commenter edges only; gated by org_precision_gate()."
            ),
        )
    )
    raw_visual_review_ref: RawVisualReviewRef = field(
        default_factory=lambda: RawVisualReviewRef(
            ticket_id="ss-wavec-rulemaking-comments",
            review_doc_path="evaluation/visual-reviews/wavec-rulemaking-comments.md",
            original_path="raw/comments/comments.parquet",
            original_sha256="3" * 64,
            locator_or_page="comments.parquet#organization_not_null",
            viewed_image_path="evaluation/visual-reviews/wavec-rulemaking-comments-sample.png",
            sample_limits="Schema-verified against live data.spicygov.ai publication.v2.json (27.2M comments, 27.2M attributes, 282K dockets).",
            disposition="unresolved_gap",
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

        by_ein, by_name_state, by_name = probe_base_orgs(ctx.base_tables)
        by_code, by_agency_name = probe_agency_crosswalk(ctx.base_tables)
        now_utc = datetime(ctx.as_of.year, ctx.as_of.month, ctx.as_of.day, tzinfo=UTC)

        rel_rows: list[dict[str, Any]] = []
        jq_rows: list[dict[str, Any]] = []
        seen_unmapped_agencies: set[str] = set()

        con = open_duckdb(ctx.scratch_dir)
        try:
            c_cols = register_parquet_literal(con, "reg_comments", Path(comments_pin.path))
            assert_no_forbidden_columns(c_cols, connector_name=self.name, view_name="reg_comments")

            # Optional dockets map: docket_id -> (agency_code, rin)
            docket_agency: dict[str, tuple[str, str]] = {}
            if dockets_pin is not None:
                d_cols = register_parquet_literal(con, "reg_dockets", Path(dockets_pin.path))
                assert_no_forbidden_columns(d_cols, connector_name=self.name, view_name="reg_dockets")
                rin_expr = "rin" if "rin" in d_cols else "NULL"
                for did, acode, rin in con.execute(
                    f"SELECT docket_id, agency_code, {rin_expr} FROM reg_dockets WHERE docket_id IS NOT NULL"
                ).fetchall():
                    docket_agency[str(did)] = (clean_text(acode), clean_text(rin))

            # Optional comment_attributes map: STRICTLY non-PII columns ONLY
            # (NEVER select address1, address2, zip, submitter_rep_address!).
            attr_by_comment: dict[str, tuple[str, str, bool]] = {}
            if attrs_pin is not None:
                a_cols = register_parquet_literal(con, "reg_attrs", Path(attrs_pin.path))
                assert_no_forbidden_columns(a_cols, connector_name=self.name, view_name="reg_attrs")
                st_expr = "state_province_region" if "state_province_region" in a_cols else "NULL"
                rep_expr = "submitter_rep" if "submitter_rep" in a_cols else "NULL"
                wd_expr = "withdrawn" if "withdrawn" in a_cols else "FALSE"
                for cid, st_raw, rep_raw, wd_raw in con.execute(
                    f"SELECT comment_id, {st_expr}, {rep_expr}, {wd_expr} FROM reg_attrs WHERE comment_id IS NOT NULL"
                ).fetchall():
                    attr_by_comment[str(cid)] = (
                        clean_text(st_raw).upper(),
                        clean_text(rep_raw),
                        bool(wd_raw),
                    )

            # STRICTLY select non-PII columns from comments (NEVER first_name, last_name, comment, comment_text!).
            docket_expr = "docket_id" if "docket_id" in c_cols else "NULL"
            agency_expr = "agency_code" if "agency_code" in c_cols else "NULL"
            posted_expr = "posted_date" if "posted_date" in c_cols else "NULL"
            recv_expr = "receive_date" if "receive_date" in c_cols else "NULL"
            rows = con.execute(
                f"""
                SELECT comment_id, {docket_expr}, {agency_expr}, organization, {posted_expr}, {recv_expr}
                FROM reg_comments
                WHERE NULLIF(TRIM(COALESCE(organization, '')), '') IS NOT NULL
                """
            ).fetchall()

            comment_agg: dict[tuple[str, str, str, int], dict[str, Any]] = {}
            rep_agg: dict[tuple[str, str, str, str, int], dict[str, Any]] = {}

            for cid_raw, did_raw, acode_raw, org_raw, posted_raw, recv_raw in rows:
                cid = clean_text(cid_raw)
                org_clean = clean_text(org_raw)
                if not cid or not org_clean:
                    continue

                attr = attr_by_comment.get(cid)
                if attr is not None and attr[2]:
                    continue  # Drop withdrawn comments
                state_code = attr[0] if attr is not None and len(attr[0]) == 2 else ""
                submitter_rep = attr[1] if attr is not None else ""

                # HARD NATURAL-PERSON PRIVACY WALL: reject placeholders & non-institutional individuals.
                if is_natural_person_or_placeholder_org(org_clean):
                    continue

                matched_org = match_corroborated_org(
                    org_clean,
                    state=state_code,
                    by_ein=by_ein,
                    by_name_state=by_name_state,
                    by_name=by_name,
                )
                if matched_org is None and not has_corporate_or_institutional_marker(org_clean):
                    continue  # Drop uncorroborated strings lacking corporate/institutional evidence!

                did = clean_text(did_raw)
                dmeta = docket_agency.get(did)
                effective_agency_code = (dmeta[0] if dmeta and dmeta[0] else "") or clean_text(acode_raw)
                rin = dmeta[1] if dmeta else ""

                agency_target = resolve_agency_target(
                    effective_agency_code, by_code=by_code, by_name=by_agency_name
                )
                if agency_target is None:
                    code_key = effective_agency_code.upper() or "BLANK"
                    if code_key not in seen_unmapped_agencies:
                        seen_unmapped_agencies.add(code_key)
                        handle = mention_identifier("reg-agency-code", code_key.lower())
                        loc = (
                            f"spicy-regs:comments@sha256:{comments_pin.sha256}"
                            f"#{compact_json({'agency_code': code_key, 'comment_id': cid, 'docket_id': did})}"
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
                            "rationale_or_detail": f"Unmapped regulations.gov agency_code={code_key!r} docket_id={did}",
                            "audience": "internal_evidence_only",
                            "category": "reg-comments-agency-unmapped",
                            "reason": "Regulations.gov agency_code outside curated federal_agencies crosswalk",
                            "locator": loc,
                            "disposition": "held",
                            "ruling": RULEMAKING_COMMENTS_RULING_UNMAPPED_AGENCY,
                            "source_sha256": comments_pin.sha256,
                        })
                    continue

                obs_date = parse_date(posted_raw) or parse_date(recv_raw) or ctx.as_of
                obs_year = obs_date.year
                org_norm = normalize_name(org_clean)
                if matched_org is not None:
                    subj_sys, subj_id, corr_mode = matched_org
                    subj_mention: str | None = None
                    assertion_basis = "publisher_stated"
                else:
                    subj_sys = "org_mention"
                    subj_id = mention_identifier("reg-commenter-org", org_norm)
                    subj_mention = org_clean
                    corr_mode = "corporate_marker_org_mention"
                    assertion_basis = "publisher_stated_name_endpoint"

                obj_sys, obj_id = agency_target
                ckey = (subj_sys, subj_id, obj_id, obs_year)
                cur = comment_agg.get(ckey)
                if cur is None:
                    comment_agg[ckey] = {
                        "obj_sys": obj_sys,
                        "subj_mention": subj_mention,
                        "assertion_basis": assertion_basis,
                        "corr_mode": corr_mode,
                        "min_date": obs_date,
                        "max_date": obs_date,
                        "comment_count": 1,
                        "dockets": {did} if did else set(),
                        "rins": {rin} if rin else set(),
                        "primary_comment_id": cid,
                        "primary_docket_id": did,
                    }
                else:
                    cur["comment_count"] += 1
                    if did:
                        cur["dockets"].add(did)
                    if rin:
                        cur["rins"].add(rin)
                    if obs_date < cur["min_date"]:
                        cur["min_date"] = obs_date
                    if obs_date > cur["max_date"]:
                        cur["max_date"] = obs_date
                    if cid < cur["primary_comment_id"]:
                        cur["primary_comment_id"] = cid
                        cur["primary_docket_id"] = did

                # Optional law-firm representation: represented_commenter (STRICT LAW-FIRM / CORP ONLY)
                if submitter_rep and not is_natural_person_or_placeholder_org(submitter_rep):
                    rep_norm = normalize_name(submitter_rep)
                    if rep_norm and rep_norm != org_norm:
                        matched_rep = match_corroborated_org(
                            submitter_rep,
                            by_ein=by_ein,
                            by_name_state=by_name_state,
                            by_name=by_name,
                        )
                        if matched_rep is not None or is_likely_law_firm(submitter_rep):
                            if matched_rep is not None:
                                rep_sys, rep_id, _ = matched_rep
                                rep_mention: str | None = None
                                rep_basis = (
                                    "publisher_stated"
                                    if subj_sys != "org_mention"
                                    else "publisher_stated_name_endpoint"
                                )
                            else:
                                rep_sys = "org_mention"
                                rep_id = mention_identifier("reg-submitter-rep", rep_norm)
                                rep_mention = submitter_rep
                                rep_basis = "publisher_stated_name_endpoint"

                            rkey = (rep_sys, rep_id, subj_sys, subj_id, obs_year)
                            rcur = rep_agg.get(rkey)
                            if rcur is None:
                                rep_agg[rkey] = {
                                    "rep_mention": rep_mention,
                                    "subj_mention": subj_mention,
                                    "assertion_basis": rep_basis,
                                    "min_date": obs_date,
                                    "max_date": obs_date,
                                    "count": 1,
                                    "primary_comment_id": cid,
                                    "primary_docket_id": did,
                                    "agency_slug": obj_id,
                                }
                            else:
                                rcur["count"] += 1
                                if obs_date < rcur["min_date"]:
                                    rcur["min_date"] = obs_date
                                if obs_date > rcur["max_date"]:
                                    rcur["max_date"] = obs_date
                                if cid < rcur["primary_comment_id"]:
                                    rcur["primary_comment_id"] = cid
                                    rcur["primary_docket_id"] = did

            for (subj_sys, subj_id, obj_id, obs_year), rec in sorted(comment_agg.items()):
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
                    f"docket_count={len(rec['dockets'])}",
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
                    "valid_from": rec["min_date"],
                    "valid_through": rec["max_date"],
                    "validity_basis": "observed_span",
                    "first_observed_on": rec["min_date"],
                    "last_observed_on": rec["max_date"],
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
                    "valid_from": rec["min_date"],
                    "valid_through": rec["max_date"],
                    "validity_basis": "observed_span",
                    "first_observed_on": rec["min_date"],
                    "last_observed_on": rec["max_date"],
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

        # Verify org_precision_gate() whenever any merge-bearing org judgement is present.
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
    "ALLOWED_RULEMAKING_COMMENTS_PINS",
    "RULEMAKING_COMMENTS_ACTOR",
    "RULEMAKING_COMMENTS_ASSERTER",
    "RULEMAKING_COMMENTS_METHOD_VERSION",
    "RulemakingCommentsConnector",
]
