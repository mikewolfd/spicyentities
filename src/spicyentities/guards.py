"""Identity guards: closed value lists and ODCS SQL quality rules the seed build enforces.

The linked layer is supplied, not derived, so its rules ride as ODCS object
quality on recipe outputs that read it: `answers/entity-resolution` carries the
identity guards and each crosswalk carries the rule that its identifier
columns agree with `linked/entity-identifiers`. The seed build compiles them to
DocSpec zero-counters (`ddk.odcs_sql_counters`) and refuses to select a
release when any counter is not zero. Each rule reads the recipe's own input
tables by their SQL names.

Merge semantics follow the W4 verdict (nomenklatura Resolver ideas, our own
tables): merges come only from current positive judgements and redirects,
joined by a closure over entities; an `unsure` never connects; a current
negative whose two sides land in one closure component refuses the release, as
do two distinct values of a `once_per_entity` scheme in one component.
"""

from __future__ import annotations

import json
from collections.abc import Mapping, Sequence
from datetime import date
from typing import Any

from refspec.spicyentities.definitions import definition_path

from spicyentities.agencies import OPEN_SUCCESSIONS
from spicyentities.hearing_representation import HELD as REPRESENTATION_HOLDS
from spicyentities.rulings import (
    PUBLIC_FEDERAL_RECORDS,
    WITHDRAWN_QUEUE_ROWS,
    WITNESS_PUBLICATION,
    WITNESS_PUBLICATION_V3,
    WITNESS_WAVE2C_RATIFICATION,
)

ENTITY_KINDS = ("person", "organization")
# Closed vocabulary of civic person primary roles (ss-oiux): covers all live seed-v31 roles
# (`legislator`, `judge`, `hearing_witness`, `clinician`, `candidate`, `sec_insider`) plus
# Wave 2/3/4 civic person resolution roles (`non_article_iii_judge`, `executive_official`,
# `lobbyist`, `federal_candidate`, `witness`).
PERSON_PRIMARY_ROLES = (
    "legislator",
    "state_legislator",
    "judge",
    "non_article_iii_judge",
    "executive_official",
    "lobbyist",
    "federal_candidate",
    "candidate",
    "witness",
    "hearing_witness",
    "clinician",
    "sec_insider",
)
# "rekinded" (E3 section 8, owner contract change 2026-12-05): an entity minted under the wrong kind (an organization
# minted as a person) is retired and redirects, in one hop, to the entity of the other kind that replaces it.
STATUSES = ("active", "merged", "split", "duplicate", "withdrawn", "inactive", "rekinded")
CURRENT_STATUSES = ("active", "inactive")
# Neither a political committee nor an unreviewed election filer proves the
# identity of a similarly named organization. Keep both out of name matching.
FEC_NONCOMMITTEE_FILER = "fec_noncommittee_filer"
FEC_FILER_KINDS = ("political_committee", FEC_NONCOMMITTEE_FILER)
REDIRECT_REASONS = ("merged", "duplicate", "rekinded")
AUDIENCES = ("publishable", "internal_evidence_only")
JUDGEMENTS = ("positive", "negative", "unsure")
# RefSpec docs/decisions.md REF-035 evidence tiers, E1 (publisher owns both
# vocabularies) through E5 (graph closure). Lower rank = stronger evidence.
EVIDENCE_GRADES = ("E1", "E2", "E3", "E4", "E5")
EVIDENCE_GRADE_RANK: Mapping[str, int] = {grade: rank for rank, grade in enumerate(EVIDENCE_GRADES, start=1)}
# RefSpec docs/decisions.md REF-035 two-axis epistemic classification (ss-bx9u):
# standing governs warrant (whether the asserter owns endpoint vocabularies);
# recoverability governs default serving (whether an independent reader can
# re-derive the claim from bytes the operator did not author). E3 outranks E4
# on recoverability even though neither owns an endpoint vocabulary.
EVIDENCE_GRADE_STANDING: Mapping[str, str] = {
    "E1": "both_endpoints",
    "E2": "one_endpoint",
    "E3": "none",
    "E4": "operator_adjudication",
    "E5": "derived_closure",
}
EVIDENCE_GRADE_RECOVERABILITY: Mapping[str, str] = {
    "E1": "publisher_authoritative",
    "E2": "publisher_unilateral",
    "E3": "third_party_pinned",
    "E4": "operator_record_only",
    "E5": "derived_graph_only",
}
# DEPRECATED (BLOCKER-1 Phase 1, ss-bx9u): REF-035 evidence grades are two-axis
# epistemic classifications (standing x recoverability), not scalar probabilities.
# Retained temporarily for backward compatibility with existing linked/entity-matches
# consumers; prefer EVIDENCE_GRADE_STANDING, EVIDENCE_GRADE_RECOVERABILITY, and
# evidence_axes_for_grade().
EVIDENCE_GRADE_CONFIDENCE: Mapping[str, float] = {
    "E1": 1.0,
    "E2": 0.95,
    "E3": 0.85,
    "E4": 0.75,
    "E5": 0.60,
}
DIRECT_ANCHOR_EVIDENCE_GRADE = "E1"
DIRECT_ANCHOR_METHOD_VERSION = "anchor:direct@v1"
# RefSpec REF-035 grade for explicit publisher client_self_select + matching normalized name (ADJUDICATION D8).
SELF_FILER_EVIDENCE_GRADE = "E2"
# Bases that may never assign, accept, propose, or grade a lobbying client identity link (ADJUDICATION D9).
LOBBYING_DISALLOWED_MERGE_BASES = ("name", "state", "address", "network", "connected_component", "ein")
_VALID_SELF_FILER_DECISIONS = (
    "proposed",
    "rejected_prior_negative",
    "held_registrant_named_as_person",
    "held_source_version",
    "held_self_select_name_variant",
    "held_self_select_name_differs",
    "held_same_name_self_select_unstated",
    "held_same_name_not_self_select",
)
_VALID_EXISTING_ORG_DECISIONS = (
    "rejected_prior_negative",
    "rejected_not_current",
    "held_separate_kind",
    "review_name_state",
    "held_state_unconfirmed",
    "held_ambiguous_name",
    "held_noncurrent_label",
    "held_loose_name",
    "held_bridge_other_label",
    "held_ein_never_merge_key",
)
_VALID_ACCEPTED_ID_DECISIONS = ("accepted", "rejected_prior_negative", "rejected_not_current")


def validate_lobbying_link_grade(
    link_kind: str,
    decision: str,
    evidence_grade: str | None,
    *,
    basis: str | None = None,
) -> None:
    """Enforce RefSpec REF-035 grades and non-merge rules on lobbying client links."""
    if evidence_grade is not None and evidence_grade not in EVIDENCE_GRADES:
        raise ValueError(
            f"Unknown REF-035 evidence_grade {evidence_grade!r}; expected one of {', '.join(EVIDENCE_GRADES)}"
        )
    if basis is not None and basis in LOBBYING_DISALLOWED_MERGE_BASES:
        if decision in ("assigned", "accepted", "proposed") or evidence_grade is not None:
            raise ValueError(
                f"Disallowed lobbying merge basis {basis!r} cannot produce decision={decision!r} "
                f"with evidence_grade={evidence_grade!r}"
            )
    if link_kind == "self_filer":
        if decision not in _VALID_SELF_FILER_DECISIONS:
            raise ValueError(
                f"Invalid self_filer decision {decision!r}; expected one of {', '.join(_VALID_SELF_FILER_DECISIONS)}"
            )
        if decision == "proposed" and evidence_grade != SELF_FILER_EVIDENCE_GRADE:
            raise ValueError(
                f"Proposed self_filer link must carry {SELF_FILER_EVIDENCE_GRADE}, found {evidence_grade!r}"
            )
        if decision != "proposed" and evidence_grade is not None:
            raise ValueError(
                f"Non-proposed self_filer decision {decision!r} cannot carry evidence_grade={evidence_grade!r}"
            )
    elif link_kind == "existing_org":
        if decision not in _VALID_EXISTING_ORG_DECISIONS:
            raise ValueError(
                f"existing_org name/lead link cannot carry decision={decision!r}"
            )
        if evidence_grade is not None:
            raise ValueError(
                f"existing_org name/lead link cannot carry evidence_grade={evidence_grade!r}"
            )
    elif link_kind == "accepted_identifier":
        if decision not in _VALID_ACCEPTED_ID_DECISIONS:
            raise ValueError(
                f"Invalid accepted_identifier decision {decision!r}; "
                f"expected one of {', '.join(_VALID_ACCEPTED_ID_DECISIONS)}"
            )
        if decision == "accepted" and evidence_grade != DIRECT_ANCHOR_EVIDENCE_GRADE:
            raise ValueError(
                f"Accepted identifier link must carry {DIRECT_ANCHOR_EVIDENCE_GRADE}, found {evidence_grade!r}"
            )
        if decision != "accepted" and evidence_grade is not None:
            raise ValueError(
                f"Non-accepted identifier decision {decision!r} cannot carry evidence_grade={evidence_grade!r}"
            )
    else:
        raise ValueError(f"Unknown lobbying link_kind {link_kind!r}")


def evidence_axes_for_grade(evidence_grade: str) -> tuple[str, str]:
    """Return ``(standing, recoverability)`` for a RefSpec REF-035 evidence grade."""
    if evidence_grade not in EVIDENCE_GRADE_STANDING:
        raise ValueError(
            f"Unknown REF-035 evidence_grade {evidence_grade!r}; expected one of {', '.join(EVIDENCE_GRADES)}"
        )
    return (
        EVIDENCE_GRADE_STANDING[evidence_grade],
        EVIDENCE_GRADE_RECOVERABILITY[evidence_grade],
    )


def confidence_for_grade(evidence_grade: str) -> float:
    """Deprecated compatibility shim returning the legacy scalar proxy for a REF-035 evidence grade.

    Prefer ``evidence_axes_for_grade(evidence_grade)`` (``EVIDENCE_GRADE_STANDING`` and
    ``EVIDENCE_GRADE_RECOVERABILITY``); REF-035 grades are two-axis classifications, not probabilities.
    """
    if evidence_grade not in EVIDENCE_GRADE_CONFIDENCE:
        raise ValueError(
            f"Unknown REF-035 evidence_grade {evidence_grade!r}; expected one of {', '.join(EVIDENCE_GRADES)}"
        )
    return EVIDENCE_GRADE_CONFIDENCE[evidence_grade]
# alias: another published name; matching_alias: a free-text token kept for matching, never displayed (P5 D6).
LABEL_KINDS = ("canonical", "dba", "former", "short", "alias", "matching_alias")
PUBLIC_EXCLUDED_LABEL_KINDS: tuple[str, ...] = ("matching_alias",)
# Database/spreadsheet epoch sentinels that never represent real civic observation or validity dates.
# Mirrored in connectors/_io.py (which stays zero-internal-imports).
SENTINEL_DATES: frozenset[date] = frozenset(
    {
        date(1753, 1, 1),   # SQL Server DATETIME minimum
        date(1899, 12, 30), # Excel / COM OLE Automation epoch
    }
)
LIFECYCLE_EVENT_KINDS = ("renamed", "merged", "split", "duplicate", "withdrawn", "deactivated", "reactivated", "rekinded")
METHOD_VERSION_PATTERN = r"^[a-z0-9][a-z0-9_.:-]*@[0-9A-Za-z][0-9A-Za-z_.+-]*$"

# Identifier systems in linked/entity-identifiers, with the RefSpec definition
# that governs each value and the L1 record each value resolves to. Systems
# with no shared definition: federal_agencies (the Federal Register slug),
# ipeds_system (IPEDS F1SYSCOD system codes) and ipeds_unitid_previous (a
# re-issued UnitID's earlier tenure, the bioguide_previous pattern; ss-kssi).
# A system keys one entity kind (guard:system-single-kind), so Wikidata QIDs
# are `wikidata` on people and `wikidata_org` on organizations.
SYSTEM_DEFINITIONS: Mapping[str, str | None] = {
    "bioguide": "bioguide-id",
    "fjc": "fjc-nid",
    "fec_candidate": "fec-candidate-id",
    "nppes": "npi",
    "sam": "uei",
    "sec": "sec-cik",
    "ein": "ein",
    "fec_committee": "fec-committee-id",
    "lda_registrant": "lda-registrant-id",
    "lda_client": "lda-client-id",
    "regulations_gov_agency": "regulations-gov-agency-code",
    "federal_agencies": None,
    # The Federal Register API's numeric agency id (the Agency Registry View keys agencies by it). Agency entities stay
    # anchored on the slug their IDs were issued for; the numeric id is a value on the same entity (R1).
    "federal_register_agency": None,
    # Phase 2 people (ADJUDICATION sheet A; RefSpec 10b0cf84).
    "bioguide_previous": "bioguide-previous-id",
    "ballotpedia": "ballotpedia-title",
    "bonica_rid": "bonica-rid",
    "cspan": "cspan-id",
    "google_entity_id": "google-entity-id",
    "govtrack": "govtrack-id",
    "house_history": "house-history-id",
    "icpsr": "icpsr-id",
    "lis": "lis-id",
    "maplight": "maplight-id",
    "opensecrets": "opensecrets-id",
    "pictorial": "pictorial-id",
    "thomas": "thomas-id",
    "votesmart": "votesmart-id",
    "wikidata": "wikidata-qid",
    "wikipedia": "wikipedia-title",
    # Phase 2 organizations.
    "fdic_cert": "fdic-cert",
    "ipeds_system": None,
    "ipeds_unitid": "ipeds-unitid",
    "ipeds_unitid_previous": None,
    "lei": "lei",
    "opeid": "opeid",
    "ror": "ror-id",
    "sec_series": "sec-series-id",
    "wikidata_org": "wikidata-qid",
    # Relationship endpoints (RefSpec REF-086 lda-lobbyist-id, multiplicity `multiple`).
    "lda_lobbyist": "lda-lobbyist-id",
    # Government bodies (plans/gov-bodies.md GB3/GB4; RefSpec 8b48132b GB1 definitions). eCFR agency
    # slugs, OPM EHRI subelement codes and FJC court labels have no RefSpec definition: local grammars.
    "federal_hierarchy_org": "federal-hierarchy-org-id",
    "fpds_agency": "fpds-agency-code",
    "ecfr_agency": None,
    "opm_subelement": None,
    "lcnaf": "lcnaf-id",
    "house_committee": "house-committee-code",
    "thomas_committee": "thomas-committee-id",
    "courtlistener_court": "courtlistener-court-id",
    "pacer_pcl_court": "pacer-pcl-court-id",
    "fjc_court_label": None,
    # SEC Section 16 reporting owners who are people (plans/relationships.md D4: a person CIK anchor);
    # the same CIK grammar as `sec`, which keys organizations (guard:system-single-kind).
    "sec_person": "sec-cik",
    # A congressional-tech hearing appearance (CT `witness_key`, RefSpec REF-085; plans/witness-s1.md T3): spicy-regs'
    # own subject_kind. Multiplicity `multiple` (a person holds many appearances), so it never anchors or merges alone.
    "ct_witness_appearance": "ct-witness-appearance-key",
    # Civic person resolution registries (RefSpec REF-086, ss-oiux Wave 1): CourtListener people and SCDB Supreme
    # Court justices are `once_per_entity`; Senate presidential nominations are `multiple` event keys (never anchors).
    "courtlistener_person": "courtlistener-person-id",
    "scdb_justice": "scdb-justice-id",
    "senate_nomination": "senate-nomination-id",
    # Wave 2 institutional, foreign-agent, sanctions, and exclusion registries (RefSpec 2-INT):
    "congressional_institution": "congressional-institution-id",
    "fara_reg": "fara-reg-id",
    "ofac_uid": "ofac-uid",
    "sam_exclusion_id": "sam-exclusion-id",
    # Wave 3 multi-sector ownership, capital markets, and 50-state/gov-infra registries (RefSpec 3-INT):
    "cms_pac_id": "cms-pac-id",
    "cms_ccn": "cms-ccn",
    # Organization Type-2 NPI (entity_kind='organization'); clinician Type-1 NPIs stay on 'nppes' (person).
    "npi": "npi",
    "gleif_ra_entity": "gleif-ra-entity-id",
    "bic": "iso-bic",
    "mic": "iso-mic",
    "pudl_ex21_sub": None,
    "sec_crd": "sec-crd-number",
    "sec_adv_file": "sec-adv-file-number",
    "dotgov_domain": "dotgov-domain",
    "ocd_person": "ocd-person-id",
    "ocd_organization": "ocd-organization-id",
    "fcc_frn": "fcc-frn",
    "epa_frs": "epa-frs-id",
    "epa_tri_facility": "epa-tri-facility-id",
    "cisa_dotgov_org": None,
    "epa_tri_org": None,
    "opm_plum_appointee": None,
    # Wave 4A U.S. state business charters (RefSpec 4-INT state-charter-id, once_per_entity).
    # Inherits global once_per_entity directly from RefSpec (zero MULTIPLICITY_OVERRIDES entry)
    # so guard:merge-gives-two-once-per-entity-values, StateChartersConnector, and er_cascade
    # stay 100% consistent and cross-state charters never auto-merge without an owner ruling.
    "state_charter": "state-charter-id",
    # Juice Tier-0 GLEIF crosswalk identifiers & Lane B1 Tier-2 org systems (multiple/secondary).
    "opencorporates_id": None,
    "gem_entity_id": None,
    "isin": None,
    "irs_eo_bmf": None,
    "sec_adv_owner": None,
    "cms_ma_plan": None,
    # Wave C Dark-R2 institutional registries (aligned 1:1 with merged connectors/wavec_registry.py).
    "irs990_grant_org": None,
    "irs527_org": None,
    "cms_open_payments_entity": None,
    "cms_open_payments_hospital": None,
    "courtlistener_school": None,
    "scorecard_publisher": None,
    "election_vendor_org": None,
    # Carries multiplicity="once_per_entity" in wavec_registry.WAVEC_NEW_REFSPEC_SCHEMES["election-jurisdiction-fips"]
    # once installed in RefSpec; validated locally via LOCAL_GRAMMARS until the RefSpec definition ships.
    "election_jurisdiction": None,
    "state_lobbying_firm": None,
    "state_lobbying_client": None,
    "state_lobbyist": None,
    "state_legislature": None,
    # LegiScan state bills & legislator crosswalk (ss-ckyg; multiplicity=multiple across chamber/state->federal tenures).
    "legiscan_person": None,
    # Wave 2 / seed-v73 RefSpec organization identifier systems (RefSpec 980afa7a, 14 schemes; all organization kind).
    # 6 once_per_entity (fed_rssd, permid, pcaob_firm_id, faca_committee_id, ncua_charter, ferc_cid) and
    # 8 multiple / NON_MERGE_KEY_SYSTEMS (cage, duns, qcc, nrc_docket, faa_n_number, fcc_facility_id, olms_file_num, dol_ebsa_ein_pn).
    "cage": "cage",
    "duns": "duns",
    "fed_rssd": "fed-rssd",
    "permid": "permid",
    "qcc": "qcc",
    "nrc_docket": "nrc-docket",
    "faa_n_number": "faa-n-number",
    "fcc_facility_id": "fcc-facility-id",
    "pcaob_firm_id": "pcaob-firm-id",
    "olms_file_num": "olms-file-num",
    "faca_committee_id": "faca-committee-id",
    "ncua_charter": "ncua-charter",
    "ferc_cid": "ferc-cid",
    "dol_ebsa_ein_pn": "dol-ebsa-ein-pn",
}
# Grammars for registered systems with no RefSpec definition; the landing,
# the relationship extraction and guard:relationship-endpoint-registered read them with the definitions'.
LOCAL_GRAMMARS: Mapping[str, str] = {
    "federal_register_agency": r"^[1-9][0-9]{0,4}$",
    "ecfr_agency": r"^[a-z0-9]+(-[a-z0-9]+)*$",
    "opm_subelement": r"^[A-Z0-9]{2,4}$",
    "fjc_court_label": r"^[0-9a-f]{64}$",
    "pudl_ex21_sub": r"^pudl-ex21-sub:[0-9a-f]{16}$",
    "cisa_dotgov_org": r"^dotgov:[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?(?:\.[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?)*\.gov$",
    "epa_tri_org": r"^tri-fac:[0-9]{4}[0-9A-Z][A-Z0-9]{10}$",
    "opm_plum_appointee": r"^plum:[0-9]{4}:[0-9a-f]{16}$",
    "opencorporates_id": r"^[a-z0-9_-]+/[^ \t\n\r\f\v\|]{1,128}$",
    "gem_entity_id": r"^E[0-9]{10,16}$",
    "isin": r"^[A-Z]{2}[A-Z0-9]{9}[0-9]$",
    "irs_eo_bmf": r"^[0-9]{9}$",
    "sec_adv_owner": r"^sec-adv-owner:[0-9a-f]{16}$",
    "cms_ma_plan": r"^cms-ma-entity:[0-9a-f]{16}$",
    # Wave C institutional & state-lobbying grammars (mirrors merged wavec_registry.py; hash-keyed Tier-2, zero bare EIN/CCN).
    "irs990_grant_org": r"^irs990-org:[0-9a-f]{16}$",
    "irs527_org": r"^irs527-org:[0-9a-f]{16}$",
    "cms_open_payments_entity": r"^cms-amgpo:[A-Za-z0-9_-]{1,32}$",
    "cms_open_payments_hospital": r"^cms-hosp-op:[0-9a-f]{16}$",
    "courtlistener_school": r"^cl-school:[1-9][0-9]{0,11}$",
    "scorecard_publisher": r"^scorecard-pub:[a-z0-9][a-z0-9_-]{0,62}$",
    "election_vendor_org": r"^elec-vendor:[a-z0-9][a-z0-9_-]{0,62}$",
    "election_jurisdiction": r"^elec-gov:[A-Z]{2}:[0-9]{2,10}$",
    "state_lobbying_firm": r"^slob-firm:[a-z]{2}:[a-z0-9_.-]{1,48}$",
    "state_lobbying_client": r"^slob-client:[a-z]{2}:[a-z0-9_.-]{1,48}$",
    "state_lobbyist": r"^slob-person:[a-z]{2}:[a-z0-9_.-]{1,48}$",
    "state_legislature": r"^state-leg:us-[a-z]{2}$",
    "legiscan_person": r"^ls-person:[1-9][0-9]{0,11}$",
}
# The entity kind each system keys (guard:system-single-kind holds the index to one kind).
PERSON_SYSTEMS = (
    "bioguide", "fjc", "fec_candidate", "nppes", "bioguide_previous", "ballotpedia", "bonica_rid", "cspan",
    "google_entity_id", "govtrack", "house_history", "icpsr", "lis", "maplight", "opensecrets", "pictorial",
    "thomas", "votesmart", "wikidata", "wikipedia", "lda_lobbyist", "sec_person", "ct_witness_appearance",
    "courtlistener_person", "scdb_justice", "senate_nomination", "ocd_person", "opm_plum_appointee",
    "state_lobbyist", "legiscan_person",
)
# Name-only relationship endpoints (plans/relationships.md "mention keys"): `<family>:<sha16 of the
# normalized text>`. Never anchors, never merge keys, never in the identifier index; a mention resolves
# to an entity only through a current positive judgement whose other side the index holds.
MENTION_SYSTEMS: Mapping[str, str] = {"org_mention": "organization", "person_mention": "person"}
MENTION_IDENTIFIER_PATTERN = r"^[a-z0-9][a-z0-9-]*:[0-9a-f]{16}$"
# G5: a judgement side naming a mention system whose kind is not the judgement's entity_kind (SQL over `j`).
_MENTION_KIND_MISMATCH = "(" + " OR ".join(
    f"(j.{side}_source_system = '{system}' AND j.entity_kind <> '{kind}')"
    for side in ("left", "right") for system, kind in MENTION_SYSTEMS.items()) + ")"
SYSTEM_KINDS: Mapping[str, str] = {
    **{system: "person" if system in PERSON_SYSTEMS else "organization" for system in SYSTEM_DEFINITIONS},
    **MENTION_SYSTEMS,
}
# Systems whose values are re-issued to a different entity over time: they are
# once_per_entity only among values current at as_of, and an entity recovers its
# ledger ID only through a value it still holds (an end-dated value never does).
TIME_SCOPED_SYSTEMS = ("bioguide", "ipeds_unitid")
# L1 datasets that carry identifiers of many systems, one system per row in a
# discriminator column: an identifier joins only the rows of its own system.
DISCRIMINATED_SOURCES: Mapping[str, str] = {"bundle-identifier-claims": "source_system"}
_CLAIMS = ("bundle-identifier-claims", "source_identifier", False)
_LEGACY_SOURCES: Mapping[str, tuple[tuple[str, str, bool], ...]] = {
    "bioguide": (("bioguide-members-ref", "bioguide_id", True), _CLAIMS),
    "fjc": (("fjc-judges-ref", "fjc_nid", True), _CLAIMS),
    "fec_candidate": (("fec-candidates-ref", "candidate_id", True), _CLAIMS),
    "nppes": (("nppes-providers-ref", "npi", True),),
    "sam": (("sam-entities-ref", "uei", True), _CLAIMS),
    "sec": (("sec-issuers-ref", "cik", True), _CLAIMS),
    "ein": (("irs-exempt-organizations-ref", "ein", True), ("sec-issuers-ref", "ein", False), _CLAIMS),
    "fec_committee": (("fec-committees-ref", "committee_id", True), _CLAIMS),
    "lda_registrant": (("lda-registrants-ref", "registrant_id", True), _CLAIMS),
    "lda_client": (("lda-clients-ref", "client_id", True), _CLAIMS),
    # A dual-code agency's codes (E3 section 14) are carried by their claims; a single code by its agency row too.
    "regulations_gov_agency": (("federal-agencies", "agency_code", False), _CLAIMS),
    "federal_agencies": (("federal-agencies", "agency_id", True),),
}
# One owner for "which L1 records can carry this identifier": the catalog's
# identifier-to-source relationships and the build's provenance both read it.
# (target dataset, column, whether the column is the target's key); every
# Phase 2 system resolves to the bundle claims that carry it.
SYSTEM_SOURCES: Mapping[str, tuple[tuple[str, str, bool], ...]] = {
    system: _LEGACY_SOURCES.get(system, (_CLAIMS,)) for system in SYSTEM_DEFINITIONS
}
# entity-matches names L1 registries; where a registry's key is an indexed
# identifier under another system label, this maps it.
MATCH_IDENTIFIER_SYSTEMS: Mapping[str, str] = {"irs_eo": "ein"}
# answers/entity-resolution: how each status answers.
RESOLUTION_STATUSES: Mapping[str, str] = {
    "active": "current", "inactive": "current", "merged": "redirected", "duplicate": "redirected", "rekinded": "redirected",
    "split": "split", "withdrawn": "withdrawn",
}
JUDGEMENT_COLUMNS = (
    "judgement_id", "entity_kind", "left_source_system", "left_source_identifier", "right_source_system",
    "right_source_identifier", "judgement", "evidence_grade", "method_version", "actor", "created_at",
    "retracted_at", "rationale", "audience",
)
# Semantic verdict columns that cannot mutate on an existing judgement_id (ss-8pyl):
# pair identity and verdict polarity. evidence_grade enforces a floor (no downgrade),
# and retracted_at is monotonic (cannot be cleared or edited once set).
IMMUTABLE_VERDICT_COLUMNS = (
    "entity_kind", "left_source_system", "left_source_identifier",
    "right_source_system", "right_source_identifier", "judgement",
)


def _grade_rank_sql(alias: str) -> str:
    """SQL CASE mapping REF-035 evidence grades E1 (strongest = 1) through E5 (weakest = 5)."""
    whens = " ".join(f"WHEN '{grade}' THEN {rank}" for grade, rank in EVIDENCE_GRADE_RANK.items())
    return f"CASE {alias}.evidence_grade {whens} END"
# The EIN definition's usageNote: shared across related filers (a sponsor and its
# PAC); a crosswalk attribute, never a merge key. Wave 3 adds facility/domain keys
# (cms_ccn, dotgov_domain, epa_frs, epa_tri_facility) that never merge legal operators.
# Wave 2 / seed-v73 adds site/branch/filing/plan/facility codes (cage, duns, qcc,
# nrc_docket, faa_n_number, fcc_facility_id, olms_file_num, dol_ebsa_ein_pn).
NON_MERGE_KEY_SYSTEMS = (
    "ein",
    "cms_ccn",
    "dotgov_domain",
    "epa_frs",
    "epa_tri_facility",
    "cage",
    "duns",
    "qcc",
    "nrc_docket",
    "faa_n_number",
    "fcc_facility_id",
    "olms_file_num",
    "dol_ebsa_ein_pn",
)


# Owner contract changes (E3, queue-pass/SHEETS.md sections 6 and 14, approved 2026-12-05;
# Juice J0-8 cardinality relaxation for SEC Form ADV 801-/802- transitions and multi-NPI hospital
# subparts): systems this catalog treats as `multiple` although their RefSpec definition says
# once_per_entity. OPEID names a federal student-aid participation agreement a main campus shares
# with its branches; regulations.gov publishes two codes for some agencies; SEC advisers transition
# between 801- (registered) and 802- (exempt reporting) file numbers on the same CRD entity; and
# hospital PECOS PAC entities routinely hold multiple Type-2 subpart NPIs (nppes clinician Type-1
# NPIs remain strictly once_per_entity). A `multiple` system is never a merge key, nor an
# anchor-recovery key unless named in RECOVERY_OVERRIDES.
MULTIPLICITY_OVERRIDES: Mapping[str, str] = {
    "opeid": "multiple",
    "regulations_gov_agency": "multiple",
    "sec_adv_file": "multiple",
    "npi": "multiple",
}


def system_multiplicity(system: str) -> str | None:
    """A registered system's multiplicity in this catalog: the owner's override, else its RefSpec definition's."""
    if system in MULTIPLICITY_OVERRIDES:
        return MULTIPLICITY_OVERRIDES[system]
    stem = SYSTEM_DEFINITIONS[system]
    return definition_multiplicity(stem) if stem is not None else None


def definition_multiplicity(stem: str) -> str | None:
    """The refspec-vendor `multiplicity` custom property of an installed definition."""
    definition = json.loads(definition_path(stem).read_bytes())
    values = [prop["value"] for prop in definition.get("customProperties", ())
              if prop.get("vendor") == "refspec" and prop.get("property") == "multiplicity"]
    return values[0] if values else None


def system_pattern(system: str) -> str | None:
    """The value grammar of a registered system: its RefSpec definition's pattern, else its local grammar."""
    stem = SYSTEM_DEFINITIONS[system]
    if stem is None:
        return LOCAL_GRAMMARS.get(system)
    options = json.loads(definition_path(stem).read_bytes()).get("logicalTypeOptions") or {}
    return options.get("pattern")


def once_per_entity_systems() -> tuple[str, ...]:
    """Identifier systems allowed one value per entity: the RefSpec definition's multiplicity, after the owner's
    overrides (MULTIPLICITY_OVERRIDES)."""
    return tuple(sorted(system for system in SYSTEM_DEFINITIONS if system_multiplicity(system) == "once_per_entity"))


# Owner ruling 5, 2026-12-06 (ss-37fx): schemes whose values each name one entity although an entity may hold several
# (multiplicity stays `multiple`). A minted witness is anchored on its lowest LDA lobbyist ID; when its ratified
# component later gains a lower one, it recovers its issued ID through the lobbyist ID it was issued for (the ledger
# recovers only through issued anchors, so ct_witness_appearance counts once an entity is anchored on a witness_key).
# Two candidate IDs for one claim (two minted witnesses ruled one person) still refuse (ledger.resolve).
# Ratified ADJUDICATION D8 Amendment (2026-12-23, ss-cx8b): exact 4 colliding House-era IDs
# (= 8 lda_registrant IDs) permanently excluded from corporate anchoring or organization indexing.
EXCLUDED_HOUSE_COLLISION_IDS: tuple[str, ...] = ("37155", "39431", "39636", "40030")
EXCLUDED_LDA_REGISTRANT_IDS: tuple[str, ...] = (
    "21596", "289911", "320452", "84217", "324332", "39440", "400305429", "400306433",
)
# Generic Congressional/branch catch-all LDA covered-office mentions permanently excluded from entity
# minting and mention resolution (also blocks FEC PAC C00084749 collision).
EXCLUDED_CONGRESS_CATCHALL_MENTIONS: Mapping[str, str] = {
    "lda-covered-office:51bd0c34fab2999c": "United States House Committee",
    "lda-covered-office:8148af07d183d05c": "United States Senate Committee",
    "lda-covered-office:4d30c6073cfbff13": "United States Congressional Committee",
    "lda-covered-office:67ed3cdbe0b8005f": "United States Executive Branch",
    "lda-covered-office:e593ebddb2dcfdbb": "United States Federal Judiciary",
}

RECOVERY_OVERRIDES: Mapping[str, str] = {
    "lda_lobbyist": "owner ruling 5, 2026-12-06 (ss-37fx): one person per Senate-issued lobbyist ID",
    "ct_witness_appearance": "owner ruling 5, 2026-12-06 (ss-37fx): one person per CT hearing appearance",
    "senate_nomination": "one person per single-named Senate presidential nomination (ss-uwj0)",
    "fec_candidate": "one person per clean FEC federal candidate registration ID (ss-si6u); re-issued mixed-person IDs are held out",
    "lda_registrant": (
        "Ratified ADJUDICATION D8 Amendment (2026-12-23): one corporate organization per admitted "
        "non-colliding Senate-era corporate registrant passing the 5-condition fail-closed filter; "
        "excludes the 4 colliding House-era IDs (8 registrant IDs) and solo-lobbyist individuals "
        "while keeping lda_registrant multiplicity='multiple'"
    ),
    "opm_plum_appointee": (
        "one confirmed senior political appointee (PAS/PA/NA) per deterministic OPM Plum Book anchor (Wave 3D)"
    ),
}


def anchor_recovery_systems() -> tuple[str, ...]:
    """Identifier systems an entity may recover its issued ID through after its anchor changes.

    Only schemes whose values name one entity each: the once_per_entity schemes,
    the Federal Register agency slug (one agency per slug; it has no RefSpec
    definition), and the schemes the owner named one-entity-per-value
    (RECOVERY_OVERRIDES: lda_lobbyist and ct_witness_appearance, owner ruling 5,
    2026-12-06 (ss-37fx); they stay `multiple`, several values per entity). Never
    EIN or any other `multiple` scheme, whose values can be shared.

    Anchor policy (R1): agency IDs were issued for the FR slug and stay anchored
    there; the numeric FR id is an identifier on the same entity, not an anchor.
    The ledger recovers only through issued anchors, so a corrected slug keeps its
    ID only when the agency still holds the earlier slug (as a rename does). Moving
    agency anchors to the numeric id would need the ledger to recover through
    non-anchor identifiers: an owner decision, not made here.
    """
    return (*once_per_entity_systems(), "federal_agencies", *RECOVERY_OVERRIDES)


def _in(values: Sequence[str]) -> str:
    return ", ".join("'" + value.replace("'", "''") + "'" for value in values)


def _valid_at(alias: str, as_of: str) -> str:
    """An identifier or label is current at as_of when as_of falls inside both bounds."""
    return (f"({alias}.valid_from IS NULL OR {alias}.valid_from <= {as_of}) "
            f"AND ({alias}.valid_through IS NULL OR {alias}.valid_through >= {as_of})")


# The release's effective date, carried on every answers/entity-resolution row.
_AS_OF = "(SELECT MAX(as_of) FROM ${object})"


def _rule(name: str, description: str, query: str) -> dict[str, Any]:
    return {"name": name, "description": description, "type": "sql", "query": query.strip(), "mustBe": 0}


# Merge edges for the two closure guards (ss-9vzn): only current positive
# judgements whose sides the index places on DIFFERENT entities, plus redirects.
# Nearly every positive is intra-entity and never enters the closure, so the
# walk runs over a few hundred edges instead of every judgement. DataFusion
# inlines CTEs, so `edge` reads `merge` once (both directions from one scan)
# and each closure walks from its own few start points.
_MERGE_EDGES = """
WITH RECURSIVE
idx AS (
  SELECT entity_kind, source_system, source_identifier, COALESCE(person_id, org_id) AS entity_id,
    valid_from, valid_through
  FROM entity_identifiers
),
merge AS (
  SELECT l.entity_id AS a, r.entity_id AS b
  FROM entity_judgements AS j
  JOIN idx AS l ON l.entity_kind = j.entity_kind AND l.source_system = j.left_source_system
    AND l.source_identifier = j.left_source_identifier
  JOIN idx AS r ON r.entity_kind = j.entity_kind AND r.source_system = j.right_source_system
    AND r.source_identifier = j.right_source_identifier
  WHERE j.retracted_at IS NULL AND j.judgement = 'positive' AND l.entity_id <> r.entity_id
  UNION ALL
  SELECT superseded_id AS a, current_id AS b FROM entity_redirects
),
edge AS (
  SELECT CASE WHEN d.forward THEN a ELSE b END AS a, CASE WHEN d.forward THEN b ELSE a END AS b
  FROM merge CROSS JOIN (VALUES (TRUE), (FALSE)) AS d(forward)
),
"""

_SPINE = """
spine AS (
  SELECT 'person' AS entity_kind, person_id AS entity_id, status, canonical_name FROM people
  UNION ALL
  SELECT 'organization' AS entity_kind, org_id AS entity_id, status, canonical_name FROM organizations
)
"""

def _target_kind(kind: str, rekinded: str) -> str:
    """SQL: the entity kind a redirect or lifecycle event points at; a re-kind (E3 s8) points at the other kind."""
    return (f"CASE WHEN {rekinded} THEN CASE {kind} WHEN 'person' THEN 'organization' ELSE 'person' END "
            f"ELSE {kind} END")


# Every entity reference outside the identifier index, with the kind of entity it names.
_ENTITY_REFS = f"""       SELECT entity_kind, entity_id FROM entity_labels
       UNION ALL SELECT entity_kind, entity_id FROM entity_lifecycle_events
       UNION ALL SELECT {_target_kind("entity_kind", "event_kind = 'rekinded'")}, related_entity_id
         FROM entity_lifecycle_events WHERE related_entity_id IS NOT NULL
       UNION ALL SELECT entity_kind, superseded_id FROM entity_redirects
       UNION ALL SELECT {_target_kind("entity_kind", "reason = 'rekinded'")}, current_id FROM entity_redirects"""

_PAIR_KEYS = ("entity_kind", "left_source_system", "left_source_identifier",
              "right_source_system", "right_source_identifier")

# Primary keys of the supplied linked tables, by SQL input name.
LINKED_PRIMARY_KEYS: Mapping[str, tuple[str, ...]] = {
    "people": ("person_id",),
    "organizations": ("org_id",),
    "entity_identifiers": ("entity_kind", "source_system", "source_identifier"),
    "entity_judgements": ("judgement_id",),
    "entity_redirects": ("superseded_id",),
    # A name used in two tenures is two rows (R2), numbered by tenure.
    "entity_labels": ("entity_id", "label_kind", "label", "tenure"),
    "entity_lifecycle_events": ("event_id",),
}

CLOSED_LISTS: tuple[tuple[str, str, tuple[str, ...]], ...] = (
    ("people", "primary_role", PERSON_PRIMARY_ROLES),
    ("people", "status", STATUSES),
    ("people", "audience", AUDIENCES),
    ("organizations", "status", STATUSES),
    ("organizations", "audience", AUDIENCES),
    ("entity_identifiers", "entity_kind", ENTITY_KINDS),
    ("entity_identifiers", "source_system", tuple(SYSTEM_DEFINITIONS)),
    ("entity_identifiers", "audience", AUDIENCES),
    ("entity_judgements", "entity_kind", ENTITY_KINDS),
    ("entity_judgements", "judgement", JUDGEMENTS),
    ("entity_judgements", "evidence_grade", EVIDENCE_GRADES),
    ("entity_judgements", "audience", AUDIENCES),
    ("entity_judgements", "left_source_system", (*SYSTEM_DEFINITIONS, *MENTION_SYSTEMS)),
    ("entity_judgements", "right_source_system", (*SYSTEM_DEFINITIONS, *MENTION_SYSTEMS)),
    ("entity_redirects", "entity_kind", ENTITY_KINDS),
    ("entity_redirects", "reason", REDIRECT_REASONS),
    ("entity_labels", "entity_kind", ENTITY_KINDS),
    ("entity_labels", "label_kind", LABEL_KINDS),
    ("entity_lifecycle_events", "entity_kind", ENTITY_KINDS),
    ("entity_lifecycle_events", "event_kind", LIFECYCLE_EVENT_KINDS),
)


def entity_resolution_guards() -> list[dict[str, Any]]:
    """The identity guards, as ODCS SQL quality rules on answers/entity-resolution."""
    once = once_per_entity_systems()
    rules: list[dict[str, Any]] = []

    # (1) Merge refusal.
    rules.append(_rule(
        "guard:merge-across-negative-judgement",
        "No current negative judgement may join two identifiers that positive judgements, redirects or the index place in one entity.",
        _MERGE_EDGES + """
neg AS (
  SELECT l.entity_id AS a, r.entity_id AS b
  FROM entity_judgements AS j
  JOIN idx AS l ON l.entity_kind = j.entity_kind AND l.source_system = j.left_source_system
    AND l.source_identifier = j.left_source_identifier
  JOIN idx AS r ON r.entity_kind = j.entity_kind AND r.source_system = j.right_source_system
    AND r.source_identifier = j.right_source_identifier
  WHERE j.retracted_at IS NULL AND j.judgement = 'negative'
),
reach(origin, entity_id) AS (
  SELECT a AS origin, a AS entity_id FROM neg
  UNION
  SELECT reach.origin, edge.b FROM reach JOIN edge ON edge.a = reach.entity_id
)
SELECT COUNT(*) AS violations FROM neg JOIN reach ON reach.origin = neg.a AND reach.entity_id = neg.b
""",
    ))
    rules.append(_rule(
        "guard:merge-gives-two-once-per-entity-values",
        f"No entity, after identity-equivalence merges, may hold two overlapping validity intervals of a once_per_entity scheme ({', '.join(once)}; read from the RefSpec definitions' multiplicity), including end-dated intervals. Historical organization reason='merged' predecessors properly end-dated on or before redirect.since stay distinct from their pre-merger peers.",
        _MERGE_EDGES + f"""
reach(origin, entity_id) AS (
  SELECT a AS origin, a AS entity_id FROM edge
  UNION
  SELECT reach.origin, edge.b FROM reach JOIN edge ON edge.a = reach.entity_id
),
comp AS (SELECT origin AS entity_id, MIN(entity_id) AS rep FROM reach GROUP BY origin),
once_vals AS (
  SELECT COALESCE(comp.rep, idx.entity_id) AS rep, idx.entity_id, idx.entity_kind, idx.source_system,
         idx.source_identifier, idx.valid_from, idx.valid_through,
         CASE WHEN idx.entity_kind = 'organization' AND r.superseded_id IS NOT NULL AND r.reason = 'merged'
                   AND idx.valid_through IS NOT NULL AND idx.valid_through <= r.since
              THEN 1 ELSE 0 END AS ended_by_merge
  -- Keep tiny comp (WITH RECURSIVE) and entity_redirects on CollectLeft while 10M+ idx rows stream past.
  FROM entity_redirects AS r
  RIGHT JOIN (
    comp RIGHT JOIN idx ON comp.entity_id = idx.entity_id
  ) ON r.superseded_id = idx.entity_id
  WHERE idx.source_system IN ({_in(once)})
),
-- Pre-filter to (rep, entity_kind, source_system) groups carrying at least two distinct identifiers
-- before the interval-overlap self-join: mathematically identical (a.source_identifier < b.source_identifier
-- implies MIN <> MAX in the group) while shrinking the self-join build input from 10M+ rows to ~dozens.
multi_once_keys AS (
  SELECT rep, entity_kind, source_system
  FROM once_vals
  GROUP BY rep, entity_kind, source_system
  HAVING MIN(source_identifier) <> MAX(source_identifier)
),
once_candidates AS (
  SELECT o.*
  FROM multi_once_keys AS m
  JOIN once_vals AS o
    ON o.rep = m.rep
   AND o.entity_kind = m.entity_kind
   AND o.source_system = m.source_system
)
SELECT COUNT(*) AS violations
FROM once_candidates AS a
JOIN once_candidates AS b
  ON a.rep = b.rep
 AND a.entity_kind = b.entity_kind
 AND a.source_system = b.source_system
 AND a.source_identifier < b.source_identifier
WHERE COALESCE(a.valid_through, DATE '9999-12-31') >= COALESCE(b.valid_from, DATE '0001-01-01')
  AND COALESCE(b.valid_through, DATE '9999-12-31') >= COALESCE(a.valid_from, DATE '0001-01-01')
  AND (a.entity_id = b.entity_id OR (a.ended_by_merge = 0 AND b.ended_by_merge = 0))
""",
    ))
    rules.append(_rule(
        "guard:non-merge-key-positive",
        f"No current positive judgement may equate an identifier of a non-merge-key system ({', '.join(NON_MERGE_KEY_SYSTEMS)}).",
        f"""
SELECT COUNT(*) AS violations FROM entity_judgements
WHERE retracted_at IS NULL AND judgement = 'positive'
  AND (left_source_system IN ({_in(NON_MERGE_KEY_SYSTEMS)}) OR right_source_system IN ({_in(NON_MERGE_KEY_SYSTEMS)}))
""",
    ))
    rules.append(_rule(
        "guard:positive-judgement-applied",
        "Both sides of a current positive judgement resolve, after one redirect hop, to the same current entity (a mention resolution has one indexed side; guard:relationship-mention-resolves-once covers it).",
        f"""
WITH idx AS (
  SELECT i.entity_kind, i.source_system, i.source_identifier,
    COALESCE(r.current_id, COALESCE(i.person_id, i.org_id)) AS entity_id
  FROM entity_identifiers AS i
  LEFT JOIN entity_redirects AS r ON r.superseded_id = COALESCE(i.person_id, i.org_id)
)
SELECT COUNT(*) AS violations
FROM entity_judgements AS j
LEFT JOIN idx AS l ON l.entity_kind = j.entity_kind AND l.source_system = j.left_source_system
  AND l.source_identifier = j.left_source_identifier
LEFT JOIN idx AS r ON r.entity_kind = j.entity_kind AND r.source_system = j.right_source_system
  AND r.source_identifier = j.right_source_identifier
WHERE j.retracted_at IS NULL AND j.judgement = 'positive'
  AND (l.entity_id IS NULL OR r.entity_id IS NULL OR l.entity_id <> r.entity_id)
  AND j.left_source_system NOT IN ({_in(tuple(MENTION_SYSTEMS))}) AND j.right_source_system NOT IN ({_in(tuple(MENTION_SYSTEMS))})
""",
    ))

    # (2) Closed value lists (fused per table to avoid redundant scans) and the method@version shape.
    closed_by_table: dict[str, list[tuple[str, tuple[str, ...]]]] = {}
    for table, column, values in CLOSED_LISTS:
        closed_by_table.setdefault(table, []).append((column, values))
    for table, checks in closed_by_table.items():
        desc = "; ".join(f"{column} takes only {', '.join(values)}" for column, values in checks) + "."
        pred = " OR ".join(f"({column} IS NULL OR {column} NOT IN ({_in(values)}))" for column, values in checks)
        rules.append(_rule(
            f"guard:closed-list:{table}",
            f"{table}: {desc}",
            f"SELECT COUNT(*) AS violations FROM {table} WHERE {pred}",
        ))
    rules.append(_rule(
        "guard:method-version-shape",
        "entity_judgements.method_version is method@version.",
        f"SELECT COUNT(*) AS violations FROM entity_judgements WHERE NOT regexp_like(method_version, '{METHOD_VERSION_PATTERN}')",
    ))

    # (3b) one source system names one entity kind across the index: a system
    # keying both people and organizations would let one identifier answer twice
    # behind the consumers' filtered (non-key-complete) cross-catalog links.
    rules.append(_rule(
        "guard:system-single-kind",
        "Every source system keys exactly one entity kind across entity_identifiers.",
        """
SELECT COUNT(*) AS violations FROM (
  SELECT source_system FROM entity_identifiers
  GROUP BY source_system HAVING COUNT(DISTINCT entity_kind) > 1
)
""",
    ))

    # (3c) every indexed value fits its system's grammar: the RefSpec definition's pattern, else the local grammar
    # (LOCAL_GRAMMARS: federal_register_agency, eCFR slugs, OPM codes, FJC court labels until RefSpec defines them).
    # The landing queues misfits; this re-checks at the release boundary, so a value written after landing cannot slip by.
    branches = " ".join(f"WHEN '{system}' THEN NOT regexp_like(source_identifier, '{pattern.replace(chr(39), chr(39) * 2)}')"
                        for system in SYSTEM_DEFINITIONS if (pattern := system_pattern(system)))
    rules.append(_rule(
        "guard:identifier-grammar",
        "Every entity_identifiers value fits its system's grammar (RefSpec definition, else guards.LOCAL_GRAMMARS).",
        f"SELECT COUNT(*) AS violations FROM entity_identifiers WHERE CASE source_system {branches} ELSE FALSE END",
    ))

    # (3) entity_kind agrees with the populated id column and exact 16-hex Tier-1 / Tier-2 id grammar.
    rules.append(_rule(
        "guard:entity-kind-id-column",
        "Person identifiers fill person_id only and organization identifiers org_id only; every entity_id matches ^(person|ref_person):[0-9a-f]{16}$ or ^(org|ref_org):[0-9a-f]{16}$.",
        """
SELECT
  (SELECT COUNT(*) FROM entity_identifiers
   WHERE NOT ((entity_kind = 'person' AND org_id IS NULL AND person_id IS NOT NULL AND regexp_like(person_id, '^(person|ref_person):[0-9a-f]{16}$'))
           OR (entity_kind = 'organization' AND person_id IS NULL AND org_id IS NOT NULL AND regexp_like(org_id, '^(org|ref_org):[0-9a-f]{16}$'))))
  + (SELECT COUNT(*) FROM people
     WHERE person_id IS NULL OR NOT regexp_like(person_id, '^(person|ref_person):[0-9a-f]{16}$'))
  + (SELECT COUNT(*) FROM organizations
     WHERE org_id IS NULL OR NOT regexp_like(org_id, '^(org|ref_org):[0-9a-f]{16}$'))
  + (SELECT COUNT(*) FROM (
""" + _ENTITY_REFS + """
     ) AS ids
     WHERE NOT ((entity_kind = 'person' AND regexp_like(entity_id, '^(person|ref_person):[0-9a-f]{16}$'))
             OR (entity_kind = 'organization' AND regexp_like(entity_id, '^(org|ref_org):[0-9a-f]{16}$'))))
  AS violations
""",
    ))

    # (4) Date ordering.
    rules.append(_rule(
        "guard:date-order",
        "valid_from <= valid_through on identifiers and labels; created_at <= retracted_at on judgements.",
        """
SELECT
  (SELECT COUNT(*) FROM entity_identifiers WHERE valid_from > valid_through)
  + (SELECT COUNT(*) FROM entity_labels WHERE valid_from > valid_through)
  + (SELECT COUNT(*) FROM entity_judgements WHERE created_at > retracted_at)
  AS violations
""",
    ))

    # (5) Parent hierarchy is acyclic.
    rules.append(_rule(
        "guard:parent-cycle",
        "No organization is its own ancestor through parent_org_id.",
        """
WITH RECURSIVE up(org_id, ancestor) AS (
  SELECT org_id, parent_org_id FROM organizations WHERE parent_org_id IS NOT NULL
  UNION
  SELECT up.org_id, o.parent_org_id FROM up JOIN organizations AS o ON o.org_id = up.ancestor
  WHERE o.parent_org_id IS NOT NULL
)
SELECT COUNT(DISTINCT org_id) AS violations FROM up WHERE org_id = ancestor
""",
    ))

    # ss-2rfc. Keep the small set of government entities on the build side.
    # Each source UEI must find exactly one correctly classified owner.
    rules.append(_rule(
        "guard:sam-federal-registrations",
        "SAM federal registrations belong to a federal agency, a reviewed child of that agency, or a federal registration with no exact agency match.",
        """
WITH federal AS (
  SELECT source_identifier AS uei FROM bundle_identifier_claims
  WHERE source_system = 'sam' AND claim_source = 'sam-federal-registration@v1'
),
agencies AS (
  SELECT org_id, UPPER(TRIM(canonical_name)) AS name FROM organizations
  WHERE org_kind = 'federal_agency' AND status = 'active' AND audience = 'publishable'
),
owners AS (
  SELECT o.org_id FROM organizations o
  LEFT JOIN agencies a ON a.name = UPPER(TRIM(o.canonical_name))
  WHERE o.status = 'active' AND o.audience = 'publishable' AND (
    (o.org_kind = 'federal_agency' AND a.org_id = o.org_id)
    OR (o.org_kind IN ('federal_agency_unit', 'federal_agency_registration') AND o.parent_org_id = a.org_id)
    OR (o.org_kind = 'federal_government_registration' AND a.org_id IS NULL AND o.parent_org_id IS NULL)
  )
)
SELECT (SELECT COUNT(*) FROM federal) - COUNT(DISTINCT f.uei) AS violations
FROM federal f
JOIN entity_identifiers i ON i.source_system = 'sam' AND i.source_identifier = f.uei
JOIN owners o ON o.org_id = i.org_id
""",
    ))

    # (6) Every identity reference resolves.
    # Avoid two concurrent 991K-row spine HashJoin build tables + two 138K-row judgement HashJoin build tables
    # (which exhausted DataFusion's 512 MiB fair pool; ss-ipw7): check all entity references against people +
    # organizations in one spillable GROUP BY, and resolve both judgement sides in a single LeftAnti pass over
    # entity_identifiers with zero second join back to entity_judgements.
    rules.append(_rule(
        "guard:identity-targets-resolve",
        "Identifiers, labels, events and redirects name existing entities; both sides of a judgement name indexed identifiers, except that a negative may name one side the index does not hold yet (a verified wrong pair stays recorded before its other side lands) and a mention resolution names a relationship mention key opposite an indexed identifier. A judgement naming a mention key is of that mention system's kind (org_mention organization, person_mention person), so a mention never resolves to an entity of the other kind.",
        f"""
WITH missing_entity_refs AS (
  SELECT SUM(is_ref) AS cnt
  FROM (
    SELECT 'person' AS entity_kind, person_id AS entity_id, 1 AS is_target, CAST(0 AS BIGINT) AS is_ref
    FROM people WHERE person_id IS NOT NULL
    UNION ALL
    SELECT 'organization', org_id, 1, CAST(0 AS BIGINT)
    FROM organizations WHERE org_id IS NOT NULL
    UNION ALL
    SELECT entity_kind, COALESCE(person_id, org_id), 0, CAST(1 AS BIGINT)
    FROM entity_identifiers
    UNION ALL
    SELECT entity_kind, entity_id, 0, CAST(1 AS BIGINT) FROM (
{_ENTITY_REFS}
    ) AS ref
  ) AS u
  GROUP BY entity_kind, entity_id
  HAVING MAX(is_target) = 0
),
j_ok_kind AS (
  SELECT
    ROW_NUMBER() OVER () AS rn,
    entity_kind,
    CASE WHEN judgement = 'negative' THEN 1 ELSE 0 END AS is_neg,
    CASE WHEN left_source_system IN ({_in(tuple(MENTION_SYSTEMS))}) THEN 1 ELSE 0 END AS l_mention,
    CASE WHEN right_source_system IN ({_in(tuple(MENTION_SYSTEMS))}) THEN 1 ELSE 0 END AS r_mention,
    left_source_system, left_source_identifier,
    right_source_system, right_source_identifier
  FROM entity_judgements AS j
  WHERE NOT COALESCE({_MENTION_KIND_MISMATCH}, FALSE)
),
j_sides AS (
  SELECT j.rn, s.side, j.is_neg, j.l_mention, j.r_mention, j.entity_kind,
    CASE WHEN s.side = 0 THEN j.left_source_system ELSE j.right_source_system END AS source_system,
    CASE WHEN s.side = 0 THEN j.left_source_identifier ELSE j.right_source_identifier END AS source_identifier
  FROM j_ok_kind AS j
  CROSS JOIN (SELECT 0 AS side UNION ALL SELECT 1 AS side) AS s
),
bad_judgement_rns AS (
  SELECT s.rn
  FROM j_sides AS s
  WHERE NOT EXISTS (
    SELECT 1 FROM entity_identifiers AS i
    WHERE i.entity_kind = s.entity_kind
      AND i.source_system = s.source_system
      AND i.source_identifier = s.source_identifier
  )
  GROUP BY s.rn
  HAVING NOT (MAX(s.is_neg) = 1 AND (MAX(CASE WHEN s.side = 0 THEN 1 ELSE 0 END) = 0 OR MAX(CASE WHEN s.side = 1 THEN 1 ELSE 0 END) = 0))
     AND NOT (MAX(CASE WHEN s.side = 0 THEN 1 ELSE 0 END) = 0 AND MAX(s.r_mention) = 1)
     AND NOT (MAX(CASE WHEN s.side = 1 THEN 1 ELSE 0 END) = 0 AND MAX(s.l_mention) = 1)
)
SELECT
  COALESCE(e.v, CAST(0 AS BIGINT)) + mk.v + bj.v AS violations
FROM (SELECT SUM(cnt) AS v FROM missing_entity_refs) AS e
CROSS JOIN (
  SELECT COUNT(*) AS v FROM entity_judgements AS j
  WHERE {_MENTION_KIND_MISMATCH}
) AS mk
CROSS JOIN (SELECT COUNT(*) AS v FROM bad_judgement_rns) AS bj
""",
    ))
    rules.append(_rule(
        "guard:index-names-current-entities",
        "Identifiers current at as_of resolve only to active or inactive entities; a withdrawn or superseded entity keeps its identifiers end-dated, never deleted.",
        "WITH " + _SPINE.strip() + f"""
SELECT COUNT(*) AS violations FROM entity_identifiers AS i
JOIN spine AS s ON s.entity_kind = i.entity_kind AND s.entity_id = COALESCE(i.person_id, i.org_id)
WHERE s.status NOT IN ({_in(CURRENT_STATUSES)}) AND {_valid_at("i", _AS_OF)}
""",
    ))

    # (7) One current judgement per pair, stored in one direction.
    rules.append(_rule(
        "guard:one-current-judgement-per-pair",
        "At most one unretracted judgement per source-identifier pair.",
        f"""
SELECT COUNT(*) AS violations FROM (
  SELECT {', '.join(_PAIR_KEYS)} FROM entity_judgements WHERE retracted_at IS NULL
  GROUP BY {', '.join(_PAIR_KEYS)} HAVING COUNT(*) > 1
) AS dup
""",
    ))
    rules.append(_rule(
        "guard:judgement-pair-order",
        "A pair is stored once, left side ordered before right by (source_system, source_identifier).",
        """
SELECT COUNT(*) AS violations FROM entity_judgements
WHERE NOT (left_source_system < right_source_system
  OR (left_source_system = right_source_system AND left_source_identifier < right_source_identifier))
""",
    ))

    # (8) Redirects resolve in one hop and agree with status.
    rules.append(_rule(
        "guard:redirect-one-hop",
        "Every redirect lands on an active or inactive entity that is not itself redirected.",
        "WITH " + _SPINE.strip() + f"""
SELECT COUNT(*) AS violations FROM entity_redirects AS r
LEFT JOIN spine AS s ON s.entity_kind = {_target_kind("r.entity_kind", "r.reason = 'rekinded'")} AND s.entity_id = r.current_id
LEFT JOIN entity_redirects AS again ON again.superseded_id = r.current_id
WHERE again.superseded_id IS NOT NULL OR s.status IS NULL OR s.status NOT IN ({_in(CURRENT_STATUSES)})
""",
    ))
    rules.append(_rule(
        "guard:status-redirect-agreement",
        "Merged and duplicate entities have exactly one redirect, whose reason is their status; no other entity has one.",
        "WITH " + _SPINE.strip() + f"""
SELECT COUNT(*) AS violations FROM spine AS s
LEFT JOIN (SELECT superseded_id, MIN(reason) AS reason, COUNT(*) AS n FROM entity_redirects GROUP BY superseded_id) AS r
  ON r.superseded_id = s.entity_id
WHERE (s.status IN ({_in(REDIRECT_REASONS)}) AND (r.n IS NULL OR r.n <> 1 OR r.reason <> s.status))
   OR (s.status NOT IN ({_in(REDIRECT_REASONS)}) AND r.n IS NOT NULL)
""",
    ))

    # Spine coherence: keys, labels, primary anchors, agency successions.
    for table, keys in LINKED_PRIMARY_KEYS.items():
        cols = ", ".join(keys)
        rules.append(_rule(
            f"guard:primary-key:{table}",
            f"{table} holds one row per ({cols}); for entity_identifiers this means each identifier has one owner.",
            f"SELECT COUNT(*) AS violations FROM (SELECT {cols} FROM {table} GROUP BY {cols} HAVING COUNT(*) > 1) AS dup",
        ))
    rules.append(_rule(
        "guard:canonical-label-agrees",
        "Each entity has exactly one canonical label current at the release's as_of date, equal to its canonical_name.",
        "WITH " + _SPINE.strip() + f""",
combined AS (
  SELECT entity_kind, entity_id, 1 AS s_cnt, canonical_name AS s_name, 0 AS l_cnt, CAST(NULL AS VARCHAR) AS l_name
  FROM spine
  UNION ALL
  SELECT entity_kind, entity_id, 0 AS s_cnt, CAST(NULL AS VARCHAR) AS s_name, 1 AS l_cnt, label AS l_name
  FROM entity_labels AS lab
  WHERE label_kind = 'canonical' AND {_valid_at("lab", _AS_OF)}
)
SELECT COUNT(*) AS violations FROM (
  SELECT entity_kind, entity_id,
    SUM(s_cnt) AS s_cnt, MIN(s_name) AS s_name,
    SUM(l_cnt) AS l_cnt, MIN(l_name) AS l_name
  FROM combined
  GROUP BY entity_kind, entity_id
) AS g
WHERE g.s_cnt > 0 AND (g.l_cnt <> 1 OR g.l_name <> g.s_name)
""",
    ))
    rules.append(_rule(
        "guard:label-tenures-disjoint",
        "Two intervals of one name of one kind on one entity never overlap: separate tenures stay separate rows (A -> B -> A never shows A during B).",
        """
WITH rep AS (
  SELECT l.* FROM entity_labels AS l
  JOIN (SELECT entity_id, label_kind, label FROM entity_labels GROUP BY entity_id, label_kind, label
        HAVING COUNT(*) > 1) AS r ON r.entity_id = l.entity_id AND r.label_kind = l.label_kind AND r.label = l.label
)
SELECT COUNT(*) AS violations FROM rep AS a
JOIN rep AS b ON b.entity_id = a.entity_id AND b.label_kind = a.label_kind AND b.label = a.label
  AND b.tenure > a.tenure
WHERE COALESCE(a.valid_through, DATE '9999-12-31') >= COALESCE(b.valid_from, DATE '0001-01-01')
  AND COALESCE(b.valid_through, DATE '9999-12-31') >= COALESCE(a.valid_from, DATE '0001-01-01')
""",
    ))
    rules.append(_rule(
        "guard:one-primary-anchor",
        "Each active or inactive entity has exactly one primary identifier current at as_of, its external anchor.",
        "WITH " + _SPINE.strip() + f""",
combined AS (
  SELECT entity_id, 1 AS s_cnt, 0 AS p_cnt
  FROM spine
  WHERE status IN ({_in(CURRENT_STATUSES)})
  UNION ALL
  SELECT COALESCE(person_id, org_id) AS entity_id, 0 AS s_cnt, 1 AS p_cnt
  FROM entity_identifiers AS i
  WHERE is_primary AND {_valid_at("i", _AS_OF)}
)
SELECT COUNT(*) AS violations FROM (
  SELECT entity_id, SUM(s_cnt) AS s_cnt, SUM(p_cnt) AS p_cnt
  FROM combined
  GROUP BY entity_id
) AS g
WHERE g.s_cnt > 0 AND g.p_cnt <> 1
""",
    ))
    rules.append(_rule(
        "guard:agency-succession-same-entity",
        "A Federal Register agency and its REF-072 successor resolve, after one redirect hop, to one entity: a rename is a label and a lifecycle event, never a new entity.",
        """
WITH slug AS (
  SELECT i.source_identifier AS agency_id, COALESCE(r.current_id, i.org_id) AS entity_id
  FROM entity_identifiers AS i
  LEFT JOIN entity_redirects AS r ON r.superseded_id = i.org_id
  WHERE i.entity_kind = 'organization' AND i.source_system = 'federal_agencies'
)
SELECT COUNT(*) AS violations FROM federal_agencies AS a
LEFT JOIN slug AS p ON p.agency_id = a.agency_id
LEFT JOIN slug AS s ON s.agency_id = a.successor_agency_id
WHERE a.successor_agency_id IS NOT NULL
  AND (p.entity_id IS NULL OR s.entity_id IS NULL OR p.entity_id <> s.entity_id)
""",
    ))
    # Judgement history (ss-8pyl): semantic verdict immutability.
    # Strictly refuse deleting a prior judgement_id, mutating pair identity, flipping verdict
    # polarity, downgrading evidence_grade (E1 strongest .. E5 weakest), or un-retracting /
    # editing an already-set retracted_at. Permit refreshing rationale prose or non-verdict
    # metadata (method_version, actor, created_at), upgrading evidence_grade, retracting an
    # unretracted row, and policy-driven audience changes (endpoint and witness audience bounds
    # are enforced by guard:judgement-audience-within-participants and guard:witness-publication-ratified-only).
    verdict_same = " AND ".join(
        f"(c.{col} IS NOT DISTINCT FROM p.{col})" for col in IMMUTABLE_VERDICT_COLUMNS
    )
    c_rank, p_rank = _grade_rank_sql("c"), _grade_rank_sql("p")
    rules.append(_rule(
        "guard:judgement-history-preserved",
        "Every judgement of the previously accepted release reappears with the same pair identity and verdict polarity, "
        "no evidence_grade downgrade (E1 strongest through E5 weakest), and no un-retraction or mutation of an already-set "
        "retracted_at. Refreshing rationale or non-verdict metadata, upgrading evidence_grade, retracting an unretracted "
        "row, and policy-driven audience changes are permitted; new rows append.",
        f"""
SELECT COUNT(*) AS violations FROM prior_entity_judgements AS p
LEFT JOIN entity_judgements AS c ON c.judgement_id = p.judgement_id
WHERE c.judgement_id IS NULL OR NOT ({verdict_same})
   OR ({c_rank}) IS NULL OR ({p_rank}) IS NULL OR ({c_rank}) > ({p_rank})
   OR NOT (p.retracted_at IS NULL OR (c.retracted_at IS NOT DISTINCT FROM p.retracted_at))
""",
    ))
    # Settlement history: a closed queue row is the record of how its ruling settled it (rulings.py, ss-7jtp).
    rules.append(_rule(
        "guard:settled-queue-rows-preserved",
        "Every closed review-queue row of the previously accepted release reappears under its own queue_id, except a row rulings.WITHDRAWN_QUEUE_ROWS records was never a settlement record.",
        f"""
SELECT COUNT(*) AS violations FROM prior_review_queue AS p
LEFT JOIN review_queue AS c ON c.queue_id = p.queue_id
WHERE p.disposition = 'closed' AND c.queue_id IS NULL AND p.queue_id NOT IN ({_in(sorted(WITHDRAWN_QUEUE_ROWS))})
""",
    ))

    # Publication: an identifier is never more public than its owning entity, and held witness keys stay internal.
    rules.append(_rule(
        "guard:identifier-audience",
        "No publishable entity_identifiers row may sit on an internal_evidence_only entity or name a WITNESS_REVISION_HOLDS ct_witness_appearance key.",
        f"""
WITH internal_spine AS (
  SELECT 'person' AS entity_kind, person_id AS entity_id FROM people WHERE COALESCE(audience, '') <> 'publishable'
  UNION ALL
  SELECT 'organization', org_id FROM organizations WHERE COALESCE(audience, '') <> 'publishable'
)
SELECT
  (SELECT COUNT(*) FROM entity_identifiers AS i
   JOIN internal_spine AS s
     ON s.entity_kind = i.entity_kind AND s.entity_id = COALESCE(i.person_id, i.org_id)
   WHERE COALESCE(i.audience, '') <> 'internal_evidence_only')
  + (SELECT COUNT(*) FROM entity_identifiers
     WHERE COALESCE(audience, '') <> 'internal_evidence_only'
       AND source_system = 'ct_witness_appearance'
       AND source_identifier IN ({_in(WITNESS_REVISION_HOLDS)}))
  AS violations
""",
    ))

    # Publication: a judgement is never more public than the entities it names, and non-positive judgements stay internal.
    rules.append(_rule(
        "guard:judgement-audience-within-participants",
        "A current (unretracted) publishable judgement is positive and names only publishable entities; non-positive judgements and private participants keep it internal.",
        "WITH " + _SPINE.strip() + """,
side AS (
  SELECT judgement_id, entity_kind, judgement, left_source_system AS source_system, left_source_identifier AS source_identifier
  FROM entity_judgements WHERE audience = 'publishable' AND retracted_at IS NULL
  UNION ALL
  SELECT judgement_id, entity_kind, judgement, right_source_system, right_source_identifier
  FROM entity_judgements WHERE audience = 'publishable' AND retracted_at IS NULL
),
aud AS (
  SELECT entity_id, audience FROM (
    SELECT person_id AS entity_id, audience FROM people UNION ALL SELECT org_id, audience FROM organizations
  ) AS a
)
SELECT COUNT(DISTINCT side.judgement_id) AS violations FROM side
LEFT JOIN entity_identifiers AS i ON i.entity_kind = side.entity_kind AND i.source_system = side.source_system
  AND i.source_identifier = side.source_identifier
LEFT JOIN aud ON aud.entity_id = COALESCE(i.person_id, i.org_id)
WHERE aud.audience IS NULL OR aud.audience <> 'publishable' OR side.judgement IS NULL OR side.judgement <> 'positive'
""",
    ))

    # entity-matches is a second identity answer: where its key is indexed, it must agree.
    match_system = "CASE m.source_system " + " ".join(
        f"WHEN '{registry}' THEN '{system}'" for registry, system in MATCH_IDENTIFIER_SYSTEMS.items()
    ) + " ELSE m.source_system END"
    rules.append(_rule(
        "guard:match-agrees-with-index",
        "Every entity-matches row names an identifier current at as_of in the index and targets the current entity the index resolves it to (after one redirect hop). A match whose key is absent or retired, or whose entity no longer answers, refuses.",
        "WITH " + _SPINE.strip() + f""",
idx AS (
  SELECT i.entity_kind, i.source_system, i.source_identifier,
    COALESCE(r.current_id, COALESCE(i.person_id, i.org_id)) AS entity_id
  FROM entity_identifiers AS i
  LEFT JOIN entity_redirects AS r ON r.superseded_id = COALESCE(i.person_id, i.org_id)
  WHERE {_valid_at("i", _AS_OF)}
)
SELECT COUNT(*) AS violations FROM entity_matches AS m
LEFT JOIN idx ON idx.entity_kind = m.entity_kind AND idx.source_system = {match_system}
  AND idx.source_identifier = m.source_key
LEFT JOIN spine AS s ON s.entity_kind = idx.entity_kind AND s.entity_id = idx.entity_id
WHERE idx.entity_id IS NULL OR m.entity_id <> idx.entity_id
   OR s.status IS NULL OR s.status NOT IN ({_in(CURRENT_STATUSES)})
""",
    ))
    grade_conf_sql = " ".join(
        f"WHEN '{grade}' THEN CAST({conf} AS DOUBLE)"
        for grade, conf in EVIDENCE_GRADE_CONFIDENCE.items()
    )
    rules.append(_rule(
        "guard:match-judgement-references-valid",
        "Every entity-matches row carries a REF-035 evidence_grade (E1..E5) and a non-blank method@version "
        "identifier; when legacy confidence is populated (non-null), it matches the grade proxy; when judgement_id "
        "is set, it resolves to a current (unretracted) positive judgement in entity_judgements agreeing on "
        "entity_kind, evidence_grade, and method_version, and referencing the row's (source_system, source_key) "
        "on its left or right side.",
        f"""
SELECT COUNT(*) AS violations
FROM entity_matches AS m
LEFT JOIN entity_judgements AS j ON j.judgement_id = m.judgement_id
WHERE m.entity_kind IS NULL
   OR m.source_system IS NULL
   OR m.source_key IS NULL
   OR m.evidence_grade IS NULL
   OR m.evidence_grade NOT IN ({_in(EVIDENCE_GRADES)})
   OR m.method_version IS NULL
   OR TRIM(m.method_version) = ''
   OR m.method_version <> TRIM(m.method_version)
   OR m.method_version NOT LIKE '_%@_%'
   OR m.method_version LIKE '% %'
   OR m.method_version LIKE '%@%@%'
   OR (m.confidence IS NOT NULL
       AND NOT COALESCE(ABS(m.confidence - CASE m.evidence_grade {grade_conf_sql} END) <= 1e-9, FALSE))
   OR (m.match_method = 'judgement_reference' AND m.judgement_id IS NULL)
   OR (m.judgement_id IS NOT NULL AND (
         j.judgement_id IS NULL
      OR j.retracted_at IS NOT NULL
      OR j.judgement IS NULL OR j.judgement <> 'positive'
      OR (j.entity_kind IS DISTINCT FROM m.entity_kind)
      OR j.evidence_grade IS NULL OR j.evidence_grade <> m.evidence_grade
      OR j.method_version IS NULL OR j.method_version <> m.method_version
      OR NOT COALESCE(
           (j.left_source_system = {match_system} AND j.left_source_identifier = m.source_key)
        OR (j.right_source_system = {match_system} AND j.right_source_identifier = m.source_key),
           FALSE
      )
   ))
""",
    ))

    # Retired entities without one successor: split has successors, withdrawn has none.
    rules.append(_rule(
        "guard:split-successors",
        "A split entity names at least two successors through split lifecycle events, each a current entity; no other entity has split events.",
        "WITH " + _SPINE.strip() + f""",
succ AS (
  SELECT e.entity_id, COUNT(DISTINCT e.related_entity_id) AS n,
    COUNT(CASE WHEN t.status IS NULL OR t.status NOT IN ({_in(CURRENT_STATUSES)}) THEN 1 END) AS bad
  FROM entity_lifecycle_events AS e
  LEFT JOIN spine AS t ON t.entity_kind = e.entity_kind AND t.entity_id = e.related_entity_id
  WHERE e.event_kind = 'split' GROUP BY e.entity_id
)
SELECT COUNT(*) AS violations FROM spine AS s LEFT JOIN succ ON succ.entity_id = s.entity_id
WHERE (s.status = 'split' AND (succ.n IS NULL OR succ.n < 2 OR succ.bad > 0))
   OR (s.status <> 'split' AND succ.n IS NOT NULL)
""",
    ))
    rules.append(_rule(
        "guard:retired-status-has-event",
        "Split, withdrawn, merged, duplicate and rekinded entities each carry a lifecycle event of that kind.",
        "WITH " + _SPINE.strip() + """
SELECT COUNT(*) AS violations FROM spine AS s
LEFT JOIN (SELECT DISTINCT entity_id, event_kind FROM entity_lifecycle_events) AS e
  ON e.entity_id = s.entity_id AND e.event_kind = s.status
WHERE s.status IN ('split', 'withdrawn', 'merged', 'duplicate', 'rekinded') AND e.entity_id IS NULL
""",
    ))
    # Owner D: an open succession dates a merge without retiring its original; any other merge retires it.
    listed = " OR ".join(f"e.evidence LIKE '%#{event_id}'" for event_id in sorted(OPEN_SUCCESSIONS))
    rules.append(_rule(
        "guard:open-succession-listed",
        "A merged lifecycle event on an entity whose status is current comes from an event in "
        "agencies.OPEN_SUCCESSIONS; any other merge redirects and retires its original.",
        "WITH " + _SPINE.strip() + f"""
SELECT COUNT(*) AS violations FROM entity_lifecycle_events AS e
JOIN spine AS s ON s.entity_kind = e.entity_kind AND s.entity_id = e.entity_id
WHERE e.event_kind = 'merged' AND s.status IN ({_in(CURRENT_STATUSES)}) AND NOT ({listed})
""",
    ))
    rules.append(_rule(
        "guard:succession-walk-terminates",
        "current_successor_entity_ids is set exactly for the entities with a succession step (merged, split, or "
        "deactivated with a related entity) dated on or before as_of, and lists only active or inactive entities with "
        "no step onward: a walk the recipe's bound cuts short, or a cycle, refuses.",
        "WITH " + _SPINE.strip() + f""",
step AS (
  SELECT DISTINCT entity_id, related_entity_id FROM entity_lifecycle_events
  WHERE event_kind IN ('merged', 'split', 'deactivated') AND related_entity_id IS NOT NULL
    AND effective_on <= {_AS_OF}
),
onward AS (SELECT DISTINCT entity_id FROM step),
ended AS (
  SELECT DISTINCT step.related_entity_id AS entity_id FROM step
  JOIN spine AS s ON s.entity_id = step.related_entity_id
  LEFT JOIN onward AS o ON o.entity_id = step.related_entity_id
  WHERE o.entity_id IS NULL AND s.status IN ({_in(CURRENT_STATUSES)})
),
answered AS (
  SELECT entity_id, current_successor_entity_ids AS ids FROM ${{object}} WHERE current_successor_entity_ids IS NOT NULL AND entity_kind <> 'gov_unit'
)
SELECT
  (SELECT COUNT(*) FROM onward AS o LEFT JOIN answered AS a ON a.entity_id = o.entity_id WHERE a.entity_id IS NULL)
  + (SELECT COUNT(*) FROM answered AS a LEFT JOIN onward AS o ON o.entity_id = a.entity_id WHERE o.entity_id IS NULL)
  + (SELECT COUNT(*) FROM (
       SELECT a.entity_id, a.ids, COUNT(e.entity_id) AS n FROM answered AS a
       LEFT JOIN ended AS e ON strpos(' ' || a.ids || ' ', ' ' || e.entity_id || ' ') > 0
       GROUP BY a.entity_id, a.ids
     ) AS listed WHERE listed.n <> length(listed.ids) - length(replace(listed.ids, ' ', '')) + 1)
  AS violations
""",
    ))
    rules.append(_rule(
        "guard:resolution-answers",
        "Only current and redirected IDs answer with a current_entity_id; split and withdrawn IDs answer NULL with their resolution_status, never themselves.",
        """
SELECT COUNT(*) AS violations FROM ${object}
WHERE (resolution_status IN ('split', 'withdrawn') AND current_entity_id IS NOT NULL)
   OR (resolution_status IN ('current', 'redirected') AND current_entity_id IS NULL)
   OR (resolution_status = 'redirected' AND current_entity_id = entity_id)
   OR (resolution_status = 'split' AND successor_entity_ids IS NULL)
""",
    ))
    rules.append(_rule(
        "guard:redirected-audience-never-elevated",
        "No entity_resolution row may carry audience = 'publishable' while its spine entity (people or organizations) "
        "or its redirect target carries audience <> 'publishable' (least-public privacy boundary).",
        """
WITH internal_spine AS (
  SELECT person_id AS entity_id FROM people WHERE COALESCE(audience, '') <> 'publishable'
  UNION ALL
  SELECT org_id AS entity_id FROM organizations WHERE COALESCE(audience, '') <> 'publishable'
)
SELECT
  (SELECT COUNT(*) FROM internal_spine AS s
   JOIN ${object} AS er ON er.entity_id = s.entity_id
   WHERE er.audience = 'publishable')
  + (SELECT COUNT(*) FROM internal_spine AS t
     JOIN ${object} AS er ON er.current_entity_id = t.entity_id
     WHERE er.audience = 'publishable' AND er.current_entity_id <> er.entity_id)
  AS violations
""",
    ))
    # Wave 2 entity-resolution guards (2A, 2B, 2C)
    rules.append(_rule(
        "guard:lda-house-collision-excluded",
        "None of the eight colliding House-era lda_registrant IDs (ss-cx8b) may ever anchor or be indexed as a current organization identifier.",
        f"""
SELECT COUNT(*) AS violations FROM entity_identifiers
WHERE entity_kind = 'organization'
  AND source_system = 'lda_registrant'
  AND source_identifier IN ({_in(EXCLUDED_LDA_REGISTRANT_IDS)})
""",
    ))
    rules.append(_rule(
        "guard:no-uncorroborated-990-person-mint",
        "IRS Form 990 Part VII and IRS Section 527 connectors NEVER mint new natural-person entities or primary person claims.",
        """
SELECT COUNT(*) AS violations FROM bundle_identifier_claims
WHERE entity_kind = 'person'
  AND (lower(claim_source) LIKE 'irs990%' OR lower(claim_source) LIKE 'irs527%')
""",
    ))
    rules.append(_rule(
        "guard:ofac-no-individual-public-export",
        "OFAC UIDs key only non-individual organizations, vessels, and aircraft in public exports.",
        """
SELECT COUNT(*) AS violations FROM entity_identifiers
WHERE source_system = 'ofac_uid' AND entity_kind <> 'organization'
""",
    ))
    rules.append(_rule(
        "guard:ror-d6-successor-not-merge",
        "ROR successor links remain directed temporal relationship edges and never auto-merge distinct ROR entities.",
        """
SELECT COUNT(*) AS violations FROM entity_judgements
WHERE retracted_at IS NULL AND judgement = 'positive'
  AND method_version LIKE 'ror-rels%'
  AND left_source_system = 'ror' AND right_source_system = 'ror'
""",
    ))
    # Wave 3 entity-resolution guards (3A, 3B, 3C, 3D)
    rules.append(_rule(
        "guard:cms-pac-id-10-digits",
        "Every indexed cms_pac_id is a 10-digit zero-padded numeric string and never the all-zero placeholder 0000000000.",
        """
SELECT COUNT(*) AS violations FROM entity_identifiers
WHERE source_system = 'cms_pac_id'
  AND (NOT regexp_like(COALESCE(source_identifier, ''), '^[0-9]{10}$') OR source_identifier = '0000000000')
""",
    ))
    rules.append(_rule(
        "guard:no-ccn-merge",
        "cms_ccn identifies a facility certification slot, never a legal operator: zero unretracted positive merge judgements and zero primary anchors on cms_ccn.",
        """
SELECT
  (SELECT COUNT(*) FROM entity_judgements
   WHERE retracted_at IS NULL AND judgement = 'positive'
     AND (left_source_system = 'cms_ccn' OR right_source_system = 'cms_ccn'))
  + (SELECT COUNT(*) FROM entity_identifiers
     WHERE source_system = 'cms_ccn' AND is_primary)
  AS violations
""",
    ))
    rules.append(_rule(
        "guard:gleif-ra-namespaced",
        "Every gleif_ra_entity identifier must be non-null, match mandatory composite '<ra_code>|<jurisdiction>|<native_id>' format, and exclude sentinel codes RA888888 and RA999999.",
        r"""
SELECT COUNT(*) AS violations FROM entity_identifiers
WHERE source_system = 'gleif_ra_entity'
  AND (source_identifier IS NULL
    OR NOT regexp_like(source_identifier, '^RA[0-9]{6}\|[A-Z]{2}(?:-[A-Z0-9]{1,3})?\|[^ \t\n\r\f\v\|]{1,64}$')
    OR starts_with(source_identifier, 'RA888888|')
    OR starts_with(source_identifier, 'RA999999|'))
""",
    ))
    rules.append(_rule(
        "guard:no-ein-merge",
        "No current positive judgement may merge organizations on bare EIN and no Tier-2 ref_org may use EIN as a primary entity anchor.",
        """
SELECT
  (SELECT COUNT(*) FROM entity_judgements
   WHERE retracted_at IS NULL AND judgement = 'positive'
     AND (left_source_system = 'ein' OR right_source_system = 'ein'))
  + (SELECT COUNT(*) FROM entity_identifiers
     WHERE source_system = 'ein' AND is_primary = TRUE
       AND COALESCE(org_id, '') LIKE 'ref_org:%')
  AS violations
""",
    ))
    rules.append(_rule(
        "guard:cisa-no-dhs-fr-227",
        "CISA (org:fed4a8fb97e99821) MUST NEVER receive DHS Federal Register agency ID 227 or homeland-security-department (raw or via redirect), cisa.gov / *.cisa.gov MUST resolve only to org:fed4a8fb97e99821, and no unretracted positive judgement may merge CISA with DHS FR 227 / homeland-security-department (ss-dr3d).",
        """
SELECT
  (SELECT COUNT(*) FROM entity_identifiers AS i
   LEFT JOIN entity_redirects AS r ON r.superseded_id = i.org_id
   WHERE (i.org_id = 'org:fed4a8fb97e99821' OR COALESCE(r.current_id, i.org_id) = 'org:fed4a8fb97e99821')
     AND i.source_system IN ('federal_register_agency', 'federal_agencies')
     AND i.source_identifier IN ('227', 'homeland-security-department'))
  + (SELECT COUNT(*) FROM entity_identifiers AS i
     LEFT JOIN entity_redirects AS r ON r.superseded_id = i.org_id
     WHERE i.source_system = 'dotgov_domain'
       AND (i.source_identifier = 'cisa.gov' OR i.source_identifier LIKE '%.cisa.gov')
       AND COALESCE(r.current_id, i.org_id, '') <> 'org:fed4a8fb97e99821')
  + (SELECT COUNT(*) FROM entity_judgements AS j
     WHERE j.retracted_at IS NULL AND j.judgement = 'positive'
       AND ((((j.left_source_system = 'federal_hierarchy_org' AND j.left_source_identifier = '500044551')
              OR (j.left_source_system = 'regulations_gov_agency' AND j.left_source_identifier = 'CISA'))
             AND ((j.right_source_system = 'federal_register_agency' AND j.right_source_identifier = '227')
                  OR (j.right_source_system = 'federal_agencies' AND j.right_source_identifier = 'homeland-security-department')))
         OR (((j.right_source_system = 'federal_hierarchy_org' AND j.right_source_identifier = '500044551')
              OR (j.right_source_system = 'regulations_gov_agency' AND j.right_source_identifier = 'CISA'))
             AND ((j.left_source_system = 'federal_register_agency' AND j.left_source_identifier = '227')
                  OR (j.left_source_system = 'federal_agencies' AND j.left_source_identifier = 'homeland-security-department')))))
  AS violations
""",
    ))
    rules.append(_rule(
        "guard:fcc-frn-ten-digit-text",
        "Every fcc_frn identifier must be a 10-digit leading-zero-preserving TEXT string excluding the all-zero sentinel 0000000000 (DataFusion regexp_like dialect).",
        """
SELECT COUNT(*) AS violations FROM entity_identifiers
WHERE source_system = 'fcc_frn'
  AND (NOT regexp_like(COALESCE(source_identifier, ''), '^[0-9]{10}$') OR source_identifier = '0000000000')
""",
    ))
    rules.append(_rule(
        "guard:epa-tri-no-tier1-factories",
        "EPA TRI facilities (organizations and epa_tri_org identifiers) must never be minted as Tier-1 organizations; they remain Tier-2 ref_org records.",
        """
SELECT
  (SELECT COUNT(*) FROM organizations
   WHERE org_kind = 'epa_tri_facility' AND COALESCE(org_id, '') NOT LIKE 'ref_org:%')
  + (SELECT COUNT(*) FROM entity_identifiers
     WHERE source_system = 'epa_tri_org' AND COALESCE(org_id, '') NOT LIKE 'ref_org:%')
  AS violations
""",
    ))
    # Wave 4 entity-resolution guards (4A state charters + 4B AI ER cascade)
    rules.append(_rule(
        "guard:no-registered-agent-merge",
        "No unretracted positive judgement may merge entities on registered-agent name or shared/statutory-agent address alone, and no E4/E5 state_charter judgement may pass without multi-locator evidence (DataFusion regexp_like dialect).",
        r"""
SELECT COUNT(*) AS violations FROM entity_judgements AS j
WHERE j.retracted_at IS NULL AND j.judgement = 'positive'
  AND (lower(COALESCE(j.method_version, '')) LIKE '%registered-agent%'
    OR lower(COALESCE(j.method_version, '')) LIKE '%shared-address%'
    OR lower(COALESCE(j.rationale, '')) LIKE '%registered_agent_only%'
    OR lower(COALESCE(j.rationale, '')) LIKE '%statutory_agent_address%'
    OR lower(COALESCE(j.rationale, '')) LIKE '%is_statutory_agent_address=true%'
    OR lower(COALESCE(j.rationale, '')) LIKE '%is_statutory_agent_address":true%'
    OR ((j.left_source_system = 'state_charter' OR j.right_source_system = 'state_charter')
        AND j.evidence_grade IN ('E4', 'E5')
        AND NOT regexp_like(COALESCE(j.rationale, ''), 'locators=\[.+,.+\]')))
""",
    ))
    rules.append(_rule(
        "guard:state-charter-no-private-individuals",
        "State business charters must never mint, redirect/rekind to, judge, or queue natural persons across entity_identifiers (including 1-hop entity_redirects), entity_judgements, or review_queue (seed-materialize batch).",
        """
SELECT
  (SELECT COUNT(*) FROM entity_identifiers AS i
   LEFT JOIN entity_redirects AS r ON r.superseded_id = COALESCE(i.org_id, i.person_id)
   WHERE i.source_system = 'state_charter'
     AND (i.entity_kind <> 'organization'
       OR i.person_id IS NOT NULL
       OR COALESCE(r.current_id, i.org_id, '') LIKE 'person:%'
       OR COALESCE(r.current_id, i.org_id, '') LIKE 'ref_person:%'))
  + (SELECT COUNT(*) FROM entity_judgements
     WHERE entity_kind = 'person'
       AND (left_source_system = 'state_charter' OR right_source_system = 'state_charter'))
  + (SELECT COUNT(*) FROM review_queue
     WHERE entity_kind = 'person'
       AND (left_source_system = 'state_charter' OR right_source_system = 'state_charter'))
  AS violations
""",
    ))
    rules.append(_rule(
        "guard:er-cascade-no-prose-rationale",
        "VLDB 2026 anti-hallucination positive structured-grammar guard (DataFusion regexp_like dialect): every er-cascade judgement and review_queue row must strictly match ^stage=stage[45];[A-Za-z0-9_.,:;=@|/~+-]+;locators=\\[[^\\]]*\\]$ (requiring non-empty locators=[.+] on active positive judgements), rejecting arbitrary LLM prose while allowing legitimate locator tokens inside locators=[...].",
        r"""
SELECT
  (SELECT COUNT(*) FROM entity_judgements AS j
   WHERE lower(COALESCE(j.method_version, '')) LIKE 'er-cascade%'
     AND (NOT regexp_like(COALESCE(j.rationale, ''), '^stage=stage[45];[A-Za-z0-9_.,:;=@|/~+-]+;locators=\[[^\]]*\]$')
       OR (j.retracted_at IS NULL AND j.judgement = 'positive'
           AND NOT regexp_like(COALESCE(j.rationale, ''), '^stage=stage[45];[A-Za-z0-9_.,:;=@|/~+-]+;locators=\[[^\]]+\]$'))))
  + (SELECT COUNT(*) FROM review_queue AS q
     WHERE lower(COALESCE(q.method_version, '')) LIKE 'er-cascade%'
       AND NOT regexp_like(COALESCE(q.detail, ''), '^stage=stage[45];[A-Za-z0-9_.,:;=@|/~+-]+;locators=\[[^\]]*\]$'))
  AS violations
""",
    ))
    from . import government
    rules.extend(government.guards(_rule))
    return rules


# Wave 2C (ss-0f84, 2026-12-25 owner A1 ratification): 10 census-audited person-corroboration@v1 witness strata
# (309/309 SAME = 129 LittleSis precheck + 180/180 blind census, 0 conflicts, 0 challenge violations; exact
# finite-pop hypergeometric 95% LB = 1.0000 per stratum, pooled Wilson 95% LB = 0.99132 >= 0.99).
WAVE2C_CORROB_ACTOR = "person-corroboration@v1"
WAVE2C_CORROB_EVIDENCE_GRADE = "E4"
WAVE2C_CORROB_RATIFICATION_RULING = WITNESS_WAVE2C_RATIFICATION
WAVE2C_RATIFIED_WITNESS_STRATA: tuple[tuple[str, str, int], ...] = (
    ("lda_lobbyist", "person-corrob-lda_lobbyist-gap_6_to_20y@v1", 8),
    ("lda_lobbyist", "person-corrob-lda_lobbyist-overlap_or_gap_le_5y@v1", 10),
    ("opm_plum_appointee", "person-corrob-opm_plum-gap_6_to_20y@v1", 8),
    ("opm_plum_appointee", "person-corrob-opm_plum-overlap_or_gap_le_5y@v1", 183),
    ("sec_person", "person-corrob-sec_s16-gap_6_to_20y@v1", 18),
    ("sec_person", "person-corrob-sec_s16-overlap_or_gap_le_5y@v1", 71),
    ("senate_nomination", "person-corrob-senate_nom-gap_6_to_20y@v1", 1),
    ("senate_nomination", "person-corrob-senate_nom-overlap_or_gap_le_5y@v1", 7),
    ("state_lobbyist", "person-corrob-state_lobbyist-gap_6_to_20y@v1", 1),
    ("state_lobbyist", "person-corrob-state_lobbyist-overlap_or_gap_le_5y@v1", 2),
)
WAVE2C_RATIFIED_METHOD_BY_RIGHT_SYSTEM: Mapping[str, tuple[str, ...]] = {
    "lda_lobbyist": (
        "person-corrob-lda_lobbyist-gap_6_to_20y@v1",
        "person-corrob-lda_lobbyist-overlap_or_gap_le_5y@v1",
    ),
    "opm_plum_appointee": (
        "person-corrob-opm_plum-gap_6_to_20y@v1",
        "person-corrob-opm_plum-overlap_or_gap_le_5y@v1",
    ),
    "sec_person": (
        "person-corrob-sec_s16-gap_6_to_20y@v1",
        "person-corrob-sec_s16-overlap_or_gap_le_5y@v1",
    ),
    "senate_nomination": (
        "person-corrob-senate_nom-gap_6_to_20y@v1",
        "person-corrob-senate_nom-overlap_or_gap_le_5y@v1",
    ),
    "state_lobbyist": (
        "person-corrob-state_lobbyist-gap_6_to_20y@v1",
        "person-corrob-state_lobbyist-overlap_or_gap_le_5y@v1",
    ),
}


def _audited_cross_source_witness_predicate(alias: str = "") -> str:
    """SQL predicate matching ONLY the blind-audited cross-system witness strata (one side is a
    non-witness external identifier system):
    - 3 Wave 3C CT-OFFICIALS strata (``ct-official-witnesses@v1`` on ``bioguide``, ``fjc``, ``senate_nomination``)
    - 6 Wave 2A WITNESS-LINKS-V2 strata (``witness-links-v2@v2`` on ``bioguide`` [E2/E4], ``senate_nomination``,
      ``courtlistener_person``, ``lda_lobbyist``, ``fec_candidate``)
    - 2 Wave 3 WITNESS-BIO-EXPANSION Slice 3A cross-system strata (``witness-bio-expansion@v1`` on ``lda_lobbyist`` at E4)
    - 3 Wave 4 WITNESS-ALL-PUBLIC-MINT Pass 1 cross-system strata (``witness-all-public-mint@v1`` on ``bioguide``,
      ``lda_lobbyist``, ``senate_nomination`` at E4)
    - 8 Wave 5 WITNESS-CLEANUP-RECOVERY cross-system strata
    - 12 Wave 6 WITNESS-FULL-CONSOLIDATION cross-system strata + 1 record-review stratum
    - 5 Wave 7 WITNESS-ORG-CONSOLIDATION cross-system strata
    - 10 Wave 2C PERSON-CORROBORATION census-audited cross-system strata (``person-corroboration@v1`` at E4 on
      ``lda_lobbyist``, ``opm_plum_appointee``, ``sec_person``, ``senate_nomination``, ``state_lobbyist``,
      excluding ``WITNESS_REVISION_HOLDS``)."""
    p = f"{alias}." if alias else ""
    wave2c_clauses = " OR ".join(
        f"({p}right_source_system = '{right_sys}' AND {p}method_version IN ({_in(methods)}))"
        for right_sys, methods in WAVE2C_RATIFIED_METHOD_BY_RIGHT_SYSTEM.items()
    )
    return (
        "("
        # Wave 3C (CT-OFFICIALS, seed-v33, 3 strata)
        f"({p}actor = 'ct-official-witnesses@v1' AND ("
        f"({p}left_source_system = 'bioguide' AND {p}right_source_system = 'ct_witness_appearance'"
        f" AND {p}method_version = 'ct-official-witness-bioguide@v1' AND {p}evidence_grade = 'E2')"
        f" OR ({p}left_source_system = 'ct_witness_appearance' AND {p}right_source_system = 'fjc'"
        f" AND {p}method_version = 'ct-official-witness-judicial@v1' AND {p}evidence_grade = 'E4')"
        f" OR ({p}left_source_system = 'ct_witness_appearance' AND {p}right_source_system = 'senate_nomination'"
        f" AND {p}method_version = 'ct-official-witness-nominee@v1' AND {p}evidence_grade = 'E4')"
        "))"
        # Wave 2A (WITNESS-LINKS-V2, seed-v35, 6 strata, +0 ledger IDs)
        f" OR ({p}actor = 'witness-links-v2@v2' AND ("
        f"({p}left_source_system = 'bioguide' AND {p}right_source_system = 'ct_witness_appearance'"
        f" AND {p}method_version = 'witness-links-bioguide-recovery@v2' AND {p}evidence_grade = 'E2')"
        f" OR ({p}left_source_system = 'bioguide' AND {p}right_source_system = 'ct_witness_appearance'"
        f" AND {p}method_version = 'witness-links-former-moc@v2' AND {p}evidence_grade = 'E4')"
        f" OR ({p}left_source_system = 'ct_witness_appearance' AND {p}right_source_system = 'senate_nomination'"
        f" AND {p}method_version = 'witness-links-nominee-position@v2' AND {p}evidence_grade = 'E4')"
        f" OR ({p}left_source_system = 'courtlistener_person' AND {p}right_source_system = 'ct_witness_appearance'"
        f" AND {p}method_version = 'witness-links-courtlistener@v2' AND {p}evidence_grade = 'E4')"
        f" OR ({p}left_source_system = 'ct_witness_appearance' AND {p}right_source_system = 'lda_lobbyist'"
        f" AND {p}method_version = 'witness-links-lda@v2' AND {p}evidence_grade = 'E4')"
        f" OR ({p}left_source_system = 'ct_witness_appearance' AND {p}right_source_system = 'fec_candidate'"
        f" AND {p}method_version = 'witness-links-fec-candidate@v2' AND {p}evidence_grade = 'E4')"
        "))"
        # Wave 3 (WITNESS-BIO-EXPANSION Slice 3A cross-system, seed-v36, 2 census-audited strata, +0 ledger IDs)
        f" OR ({p}actor = 'witness-bio-expansion@v1' AND {p}evidence_grade = 'E4'"
        f" AND {p}left_source_system = 'ct_witness_appearance' AND {p}right_source_system = 'lda_lobbyist'"
        f" AND {p}method_version IN ('witness-bio-domain-bar-orcid@v1', 'witness-bio-3ba-career-org@v1'))"
        # Wave 4 (WITNESS-ALL-PUBLIC-MINT Pass 1 cross-system, seed-v37, 3 census-audited strata, +0 ledger IDs)
        f" OR ({p}actor = 'witness-all-public-mint@v1' AND {p}evidence_grade = 'E4'"
        f" AND {p}method_version = 'witness-all-link-existing@v1' AND ("
        f"({p}left_source_system = 'bioguide' AND {p}right_source_system = 'ct_witness_appearance')"
        f" OR ({p}left_source_system = 'ct_witness_appearance' AND {p}right_source_system IN ('lda_lobbyist', 'senate_nomination'))"
        "))"
        # Wave 5 (WITNESS-CLEANUP-RECOVERY Pass 1 & verified duplicate merges, seed-v38, 8 cross-system strata)
        f" OR ({p}actor = 'witness-cleanup-recovery@v1' AND {p}evidence_grade = 'E4'"
        f" AND {p}method_version IN ('witness-cleanup-link-existing@v1', 'witness-cleanup-merge@v1') AND ("
        f"({p}left_source_system IN ('bioguide', 'courtlistener_person') AND {p}right_source_system = 'ct_witness_appearance')"
        f" OR ({p}left_source_system = 'ct_witness_appearance' AND {p}right_source_system IN ('fec_candidate', 'lda_lobbyist', 'senate_nomination'))"
        "))"
        # Wave 6 (WITNESS-FULL-CONSOLIDATION catalog-wide consolidation & final recovery, seed-v39, 12 cross-system strata)
        f" OR ({p}actor = 'witness-full-consolidation@v1' AND {p}evidence_grade = 'E4' AND ("
        f"({p}left_source_system = 'bioguide' AND {p}right_source_system = 'ct_witness_appearance'"
        f" AND {p}method_version IN ('witness-consolidation-bioguide@v1', 'witness-consolidation-link-existing@v1'))"
        f" OR ({p}left_source_system = 'courtlistener_person' AND {p}right_source_system = 'ct_witness_appearance'"
        f" AND {p}method_version = 'witness-consolidation-external@v1')"
        f" OR ({p}left_source_system = 'ct_witness_appearance' AND {p}right_source_system = 'fec_candidate'"
        f" AND {p}method_version = 'witness-consolidation-external@v1')"
        f" OR ({p}left_source_system = 'ct_witness_appearance' AND {p}right_source_system = 'fjc'"
        f" AND {p}method_version IN ('witness-consolidation-external@v1', 'witness-consolidation-link-existing@v1'))"
        f" OR ({p}left_source_system = 'ct_witness_appearance' AND {p}right_source_system = 'lda_lobbyist'"
        f" AND {p}method_version IN ('witness-consolidation-ctx@v1', 'witness-consolidation-external@v1',"
        f" 'witness-consolidation-link-existing@v1', 'witness-consolidation-rare@v1'))"
        f" OR ({p}left_source_system = 'ct_witness_appearance' AND {p}right_source_system = 'senate_nomination'"
        f" AND {p}method_version IN ('witness-consolidation-external@v1', 'witness-consolidation-link-existing@v1'))"
        "))"
        f" OR ({p}actor = 'witness-record-review@v1' AND {p}evidence_grade = 'E4'"
        f" AND {p}left_source_system = 'bioguide' AND {p}right_source_system = 'ct_witness_appearance'"
        f" AND {p}method_version = 'witness-record-review@v1')"
        f" OR ({p}actor = 'witness-org-consolidation@v1' AND {p}evidence_grade = 'E4' AND ("
        f"({p}left_source_system = 'bioguide' AND {p}right_source_system = 'ct_witness_appearance'"
        f" AND {p}method_version = 'witness-v40-bioguide@v1')"
        f" OR ({p}left_source_system = 'ct_witness_appearance' AND {p}right_source_system = 'fjc'"
        f" AND {p}method_version = 'witness-v40-cabinet-ext@v1')"
        f" OR ({p}left_source_system = 'ct_witness_appearance' AND {p}right_source_system = 'lda_lobbyist'"
        f" AND {p}method_version IN ('witness-v40-cabinet-ext@v1', 'witness-v40-ctx-org@v1'))"
        f" OR ({p}left_source_system = 'ct_witness_appearance' AND {p}right_source_system = 'senate_nomination'"
        f" AND {p}method_version = 'witness-v40-cabinet-ext@v1')"
        "))"
        # Wave 2C (PERSON-CORROBORATION, ss-0f84, owner A1 ratification 2026-12-25, 10 census-audited cross-system strata)
        f" OR ({p}actor = '{WAVE2C_CORROB_ACTOR}' AND {p}evidence_grade = '{WAVE2C_CORROB_EVIDENCE_GRADE}'"
        f" AND {p}left_source_system = 'ct_witness_appearance'"
        f" AND {p}left_source_identifier IS NOT NULL"
        f" AND {p}left_source_identifier NOT IN ({_in(WITNESS_REVISION_HOLDS)})"
        f" AND {p}right_source_identifier IS NOT NULL"
        f" AND ({wave2c_clauses}))"
        ")"
    )


def _audited_ct_to_ct_bridge_predicate(alias: str = "") -> str:
    """SQL predicate matching the 6 blind-audited ``ct_witness_appearance ~ ct_witness_appearance`` link-only
    bridges onto existing admitted or externally-anchored people (3 Wave 3 Slice 3A + 1 Wave 4 Pass 1 +
    2 Wave 5 WITNESS-CLEANUP-RECOVERY strata at E4)."""
    p = f"{alias}." if alias else ""
    return (
        "("
        f"({p}actor = 'witness-bio-expansion@v1' AND {p}evidence_grade = 'E4'"
        f" AND {p}left_source_system = 'ct_witness_appearance' AND {p}right_source_system = 'ct_witness_appearance'"
        f" AND {p}method_version IN ('witness-bio-contact-hmac@v1', 'witness-bio-domain-bar-orcid@v1', 'witness-bio-3ba-career-org@v1'))"
        f" OR ({p}actor = 'witness-all-public-mint@v1' AND {p}evidence_grade = 'E4'"
        f" AND {p}left_source_system = 'ct_witness_appearance' AND {p}right_source_system = 'ct_witness_appearance'"
        f" AND {p}method_version = 'witness-all-link-existing@v1')"
        f" OR ({p}actor = 'witness-cleanup-recovery@v1' AND {p}evidence_grade = 'E4'"
        f" AND {p}left_source_system = 'ct_witness_appearance' AND {p}right_source_system = 'ct_witness_appearance'"
        f" AND {p}method_version IN ('witness-cleanup-link-existing@v1', 'witness-cleanup-merge@v1'))"
        f" OR ({p}actor = 'witness-full-consolidation@v1' AND {p}evidence_grade = 'E4'"
        f" AND {p}left_source_system = 'ct_witness_appearance' AND {p}right_source_system = 'ct_witness_appearance'"
        f" AND {p}method_version IN ('witness-consolidation-ctx@v1', 'witness-consolidation-rare@v1', 'witness-consolidation-link-existing@v1'))"
        f" OR ({p}actor = 'witness-record-review@v1' AND {p}evidence_grade = 'E4'"
        f" AND {p}left_source_system = 'ct_witness_appearance' AND {p}right_source_system = 'ct_witness_appearance'"
        f" AND {p}method_version = 'witness-record-review@v1')"
        f" OR ({p}actor = 'witness-org-consolidation@v1' AND {p}evidence_grade = 'E4'"
        f" AND {p}left_source_system = 'ct_witness_appearance' AND {p}right_source_system = 'ct_witness_appearance'"
        f" AND {p}method_version = 'witness-v40-ctx-org@v1')"
        ")"
    )


def _wpm_intra_witness_predicate(alias: str = "") -> str:
    """SQL predicate matching the 5 blind-audited intra-witness dedupe strata
    (2 Wave 2B ``witness-public-mint@v1`` + 1 Wave 3 ``witness-bio-expansion@v1`` +
    1 Wave 4 ``witness-all-public-mint@v1`` + 1 Wave 5 ``witness-cleanup-recovery@v1`` at E4)."""
    p = f"{alias}." if alias else ""
    return (
        "("
        f"({p}actor = 'witness-public-mint@v1'"
        f" AND {p}left_source_system = 'ct_witness_appearance'"
        f" AND {p}right_source_system = 'ct_witness_appearance'"
        f" AND {p}evidence_grade = 'E4'"
        f" AND {p}method_version IN ('witness-public-mint-official-dedupe@v1', 'witness-public-mint-repeat-dedupe@v1'))"
        f" OR ({p}actor = 'witness-bio-expansion@v1'"
        f" AND {p}left_source_system = 'ct_witness_appearance'"
        f" AND {p}right_source_system = 'ct_witness_appearance'"
        f" AND {p}evidence_grade = 'E4'"
        f" AND {p}method_version = 'witness-bio-hmac-repeat-dedupe@v1')"
        f" OR ({p}actor = 'witness-all-public-mint@v1'"
        f" AND {p}left_source_system = 'ct_witness_appearance'"
        f" AND {p}right_source_system = 'ct_witness_appearance'"
        f" AND {p}evidence_grade = 'E4'"
        f" AND {p}method_version = 'witness-all-dedupe@v1')"
        f" OR ({p}actor = 'witness-cleanup-recovery@v1'"
        f" AND {p}left_source_system = 'ct_witness_appearance'"
        f" AND {p}right_source_system = 'ct_witness_appearance'"
        f" AND {p}evidence_grade = 'E4'"
        f" AND {p}method_version = 'witness-cleanup-dedupe@v1')"
        f" OR ({p}actor = 'witness-full-consolidation@v1'"
        f" AND {p}left_source_system = 'ct_witness_appearance'"
        f" AND {p}right_source_system = 'ct_witness_appearance'"
        f" AND {p}evidence_grade = 'E4'"
        f" AND {p}method_version = 'witness-consolidation-dedupe@v1')"
        ")"
    )


def _audited_witness_predicate(alias: str = "") -> str:
    """SQL predicate matching all 22 blind-audited automated witness strata
    (3 Wave 3C + 6 Wave 2A + 2 Wave 2B + 6 Wave 3 WITNESS-BIO-EXPANSION + 5 Wave 4 WITNESS-ALL-PUBLIC-MINT)."""
    return (
        f"({_audited_cross_source_witness_predicate(alias)}"
        f" OR {_audited_ct_to_ct_bridge_predicate(alias)}"
        f" OR {_wpm_intra_witness_predicate(alias)})"
    )


def witness_guards(expected_events: int, expected_quarantined: int) -> list[dict[str, Any]]:
    """The witness bridge guards (plans/witness-s1.md T6; parent plan S4; Wave 3C ss-uwj0; Wave 2A/2B seed-v35;
    Wave 3 WITNESS-BIO-EXPANSION seed-v36; Wave 4 WITNESS-ALL-PUBLIC-MINT seed-v37), as ODCS SQL quality rules on
    answers/witness-appearance-decisions. Each is linear or one hash join. They read the recipe inputs
    identity_review_events, ct_witness_appearances, witness_public_mint_admissions, review_queue, entity_judgements,
    entity_identifiers and people, and the recipe output (${object}). The import counts come from the pinned bytes
    (witnesses.EXPECTED)."""
    system = "'ct_witness_appearance'"
    names = f"({system} IN (left_source_system, right_source_system))"
    cross_j = _audited_cross_source_witness_predicate("j")
    ct_bridge_j = _audited_ct_to_ct_bridge_predicate("j")
    wpm_j = _wpm_intra_witness_predicate("j")
    v3_tiers = "('tier_2c_public_official', 'tier_2d_repeat_witness', 'tier_2d_bio_corroborated')"
    wbe_tiers = "('tier_3b_bio_hmac_repeat', 'tier_3b_bio_3ba_disclosure')"
    wapm_tiers = "('tier_4_deduped_witness', 'tier_4_single_hearing_witness')"
    wcr_tiers = "('tier_5_recovered_deduped_witness', 'tier_5_recovered_single_witness')"
    wfc_tiers = "('tier_6_recovered_deduped_witness', 'tier_6_recovered_single_witness')"
    quarantined_cte = """quarantined AS (
  SELECT left_source_system AS s, left_source_identifier AS v FROM review_queue
  WHERE category = 'identity-review-quarantine'
    AND ((disposition IS DISTINCT FROM 'closed') OR (ruling IS DISTINCT FROM 'owner-witness-v2-ratified-minted'))
  UNION SELECT right_source_system, right_source_identifier FROM review_queue
  WHERE category = 'identity-review-quarantine'
    AND ((disposition IS DISTINCT FROM 'closed') OR (ruling IS DISTINCT FROM 'owner-witness-v2-ratified-minted'))
)"""
    valid_admissions_sql = f"""SELECT anchor_witness_key
  FROM witness_public_mint_admissions
  WHERE audience = 'internal_evidence_only'
    AND ruling = '{WITNESS_PUBLICATION_V3}'
    AND primary_role = 'hearing_witness'
    AND (
      (method_version = 'witness-public-mint@v1' AND actor = 'witness-public-mint@v1' AND admission_tier IN {v3_tiers})
      OR (method_version = 'witness-bio-expansion@v1' AND actor = 'witness-bio-expansion@v1' AND admission_tier IN {wbe_tiers})
      OR (method_version = 'witness-all-public-mint@v1' AND actor = 'witness-all-public-mint@v1' AND admission_tier IN {wapm_tiers})
      OR (method_version = 'witness-cleanup-recovery@v1' AND actor = 'witness-cleanup-recovery@v1' AND admission_tier IN {wcr_tiers})
      OR (method_version = 'witness-full-consolidation@v1' AND actor = 'witness-full-consolidation@v1' AND admission_tier IN {wfc_tiers})
    )"""
    wk_eligibility_cte = f"""wpm_admitted_people AS (
  SELECT DISTINCT ia.person_id
  FROM entity_identifiers AS ia
  JOIN valid_admissions AS a ON a.anchor_witness_key = ia.source_identifier
  JOIN people AS p ON p.person_id = ia.person_id AND p.primary_role = 'hearing_witness'
  WHERE ia.entity_kind = 'person'
    AND ia.source_system = {system}
    AND ia.is_primary = true
),
ext_anchored_people AS (
  SELECT DISTINCT person_id
  FROM entity_identifiers
  WHERE entity_kind = 'person'
    AND is_primary = true
    AND source_system <> {system}
    AND person_id IS NOT NULL
),
wk_eligibility AS (
  SELECT
    i.source_identifier AS wk,
    i.person_id,
    CASE WHEN wp.person_id IS NOT NULL THEN 1 ELSE 0 END AS is_wpm_admitted,
    CASE WHEN wp.person_id IS NOT NULL OR ep.person_id IS NOT NULL THEN 1 ELSE 0 END AS is_ct_bridge_eligible
  FROM entity_identifiers AS i
  LEFT JOIN wpm_admitted_people AS wp ON wp.person_id = i.person_id
  LEFT JOIN ext_anchored_people AS ep ON ep.person_id = i.person_id
  WHERE i.entity_kind = 'person'
    AND i.source_system = {system}
    AND (wp.person_id IS NOT NULL OR ep.person_id IS NOT NULL)
)"""
    ct_bridge_ok = (
        f"({ct_bridge_j} AND wl.person_id IS NOT NULL AND wl.person_id = wr.person_id"
        " AND wl.is_ct_bridge_eligible = 1 AND wr.is_ct_bridge_eligible = 1)"
    )
    wpm_ok = (
        f"({wpm_j} AND wl.person_id IS NOT NULL AND wl.person_id = wr.person_id"
        " AND wl.is_ct_bridge_eligible = 1 AND wr.is_ct_bridge_eligible = 1)"
    )
    strata_summary = (
        "source-reviewed witness decisions and 65 blind-audited automated witness strata (3 Wave 3C CT-OFFICIALS, 6 Wave 2A WITNESS-LINKS-V2, "
        f"2 Wave 2B WITNESS-PUBLIC-MINT intra-witness dedupe strata, 6 Wave 3 WITNESS-BIO-EXPANSION strata, "
        f"5 Wave 4 WITNESS-ALL-PUBLIC-MINT strata, 11 Wave 5 WITNESS-CLEANUP-RECOVERY witness strata, "
        f"16 Wave 6 WITNESS-FULL-CONSOLIDATION witness strata, 6 Wave 7 WITNESS-ORG-CONSOLIDATION witness strata, "
        f"and 10 Wave 2C PERSON-CORROBORATION witness strata; "
        f"with ct_witness_appearance~ct_witness_appearance bridges requiring a {WITNESS_PUBLICATION_V3} admission "
        "or a non-witness primary anchor)"
    )
    return [
        _rule(
            "guard:witness-positive-owner-only",
            f"No current positive judgement names a ct_witness_appearance unless the owner recorded it (actor owner:...) or it belongs to one of the {strata_summary} touching no unratified quarantine hold: an unratified model or matcher never merges witnesses.",
            f"""
WITH {quarantined_cte},
valid_admissions AS (
  {valid_admissions_sql}
    AND NOT EXISTS (
      SELECT 1 FROM quarantined AS q
      WHERE q.s = {system} AND q.v = anchor_witness_key
    )
),
{wk_eligibility_cte}
SELECT COUNT(*) AS violations
FROM entity_judgements AS j
LEFT JOIN wk_eligibility AS wl
  ON j.left_source_system = {system} AND wl.wk = j.left_source_identifier
LEFT JOIN wk_eligibility AS wr
  ON j.right_source_system = {system} AND wr.wk = j.right_source_identifier
WHERE j.retracted_at IS NULL
  AND j.judgement = 'positive'
  AND {system} IN (j.left_source_system, j.right_source_system)
  AND NOT starts_with(j.actor, 'owner:')
  AND NOT (
    ({cross_j} OR {ct_bridge_ok} OR {wpm_ok})
    AND NOT EXISTS (
      SELECT 1 FROM quarantined AS q
      WHERE (q.s = j.left_source_system AND q.v = j.left_source_identifier)
         OR (q.s = j.right_source_system AND q.v = j.right_source_identifier)
    )
  )
""",
        ),
        _rule(
            "guard:witness-positive-is-ratified",
            f"Every current positive naming a ct_witness_appearance is an accepted identity_review decision's own pair (person-identity-review/1), an owner-ratified E5 closed quarantine recovery pair (person-identity-review/2, owner-witness-v2-ratified-minted), or one of the {strata_summary} touching no unratified quarantine hold: any unratified quarantined pair or unratified merge never merges witnesses.",
            f"""
WITH {quarantined_cte},
valid_admissions AS (
  {valid_admissions_sql}
    AND NOT EXISTS (
      SELECT 1 FROM quarantined AS q
      WHERE q.s = {system} AND q.v = anchor_witness_key
    )
),
{wk_eligibility_cte}
SELECT COUNT(*) AS violations
FROM entity_judgements AS j
LEFT JOIN wk_eligibility AS wl
  ON j.left_source_system = {system} AND wl.wk = j.left_source_identifier
LEFT JOIN wk_eligibility AS wr
  ON j.right_source_system = {system} AND wr.wk = j.right_source_identifier
WHERE j.retracted_at IS NULL
  AND j.judgement = 'positive'
  AND {system} IN (j.left_source_system, j.right_source_system)
  AND NOT (
    ({cross_j} OR {ct_bridge_ok} OR {wpm_ok})
    AND NOT EXISTS (
      SELECT 1 FROM quarantined AS q
      WHERE (q.s = j.left_source_system AND q.v = j.left_source_identifier)
         OR (q.s = j.right_source_system AND q.v = j.right_source_identifier)
    )
  )
  AND NOT EXISTS (
    SELECT 1 FROM identity_review_events AS e
    WHERE e.decision = 'accepted' AND j.left_source_system = {system} AND j.left_source_identifier = e.witness_key
      AND j.right_source_system = 'lda_lobbyist' AND 'lda_lobbyist:' || j.right_source_identifier = e.external_native_id)
  AND NOT EXISTS (
    SELECT 1 FROM review_queue AS q
    WHERE q.category = 'identity-review-quarantine' AND q.disposition = 'closed'
      AND q.ruling = 'owner-witness-v2-ratified-minted'
      AND starts_with(j.actor, 'owner:') AND j.evidence_grade = 'E5'
      AND j.method_version = 'spicy-regs-person-identity-review@2'
      AND q.left_source_system = {system} AND q.right_source_system = 'lda_lobbyist'
      AND j.left_source_system = {system} AND j.left_source_identifier = q.left_source_identifier
      AND j.right_source_system = 'lda_lobbyist' AND j.right_source_identifier = q.right_source_identifier)
""",
        ),
        _rule(
            "guard:witness-publication-ratified-only",
            f"The owner's publication rules ({WITNESS_PUBLICATION}, {WITNESS_PUBLICATION_V3}, {WAVE2C_CORROB_RATIFICATION_RULING}) publish ratified witness links, audited link-only witness strata (Wave 3C, Wave 2A, Wave 3 Slice 3A, Wave 4 Pass 1, Wave 2C PERSON-CORROBORATION), and clean human congressional witnesses backed by L1 witness-public-mint-admissions only: every admission row is internal_evidence_only under {WITNESS_PUBLICATION_V3} touching no unratified quarantine hold; every publishable judgement naming a ct_witness_appearance is a current owner E5 positive or one of the {strata_summary} touching no quarantine hold; every publishable ct_witness_appearance identifier is either named by such a publishable positive or is the primary anchor of a hearing_witness in valid_admissions (never an unbacked secondary appearance); no publishable witness person touches any unratified quarantine hold; an answer row is publishable only with its pair's publishable owner E5 positive; the imported events, CT appearances, and admission receipts stay internal_evidence_only.",
            f"""
WITH {quarantined_cte},
valid_admissions AS (
  {valid_admissions_sql}
    AND NOT EXISTS (
      SELECT 1 FROM quarantined AS q
      WHERE q.s = {system} AND q.v = anchor_witness_key
    )
),
{wk_eligibility_cte},
bad_admissions AS (
  SELECT anchor_witness_key
  FROM witness_public_mint_admissions
  WHERE audience IS NULL OR audience <> 'internal_evidence_only'
     OR ruling IS NULL OR ruling <> '{WITNESS_PUBLICATION_V3}'
     OR primary_role IS NULL OR primary_role <> 'hearing_witness'
     OR method_version IS NULL OR actor IS NULL OR admission_tier IS NULL
     OR NOT (
          (method_version = 'witness-public-mint@v1' AND actor = 'witness-public-mint@v1' AND admission_tier IN {v3_tiers})
          OR (method_version = 'witness-bio-expansion@v1' AND actor = 'witness-bio-expansion@v1' AND admission_tier IN {wbe_tiers})
          OR (method_version = 'witness-all-public-mint@v1' AND actor = 'witness-all-public-mint@v1' AND admission_tier IN {wapm_tiers})
          OR (method_version = 'witness-cleanup-recovery@v1' AND actor = 'witness-cleanup-recovery@v1' AND admission_tier IN {wcr_tiers})
          OR (method_version = 'witness-full-consolidation@v1' AND actor = 'witness-full-consolidation@v1' AND admission_tier IN {wfc_tiers})
        )
     OR EXISTS (
          SELECT 1 FROM quarantined AS q
          WHERE q.s = {system} AND q.v = anchor_witness_key
        )
),
published AS (SELECT * FROM entity_judgements WHERE audience <> 'internal_evidence_only' AND {names}),
sides AS (
  SELECT judgement_id, left_source_system AS s, left_source_identifier AS v FROM published
  UNION ALL SELECT judgement_id, right_source_system, right_source_identifier FROM published
),
published_wks AS (
  SELECT DISTINCT v AS wk FROM sides WHERE s = {system}
),
witness_people AS (
  SELECT DISTINCT p.person_id FROM people AS p JOIN entity_identifiers AS i ON i.person_id = p.person_id
  WHERE COALESCE(p.audience, '') <> 'internal_evidence_only' AND i.entity_kind = 'person' AND i.source_system = {system}
),
unbacked_pub_witness_ids AS (
  SELECT i.person_id, i.source_identifier
  FROM entity_identifiers AS i
  JOIN people AS p ON p.person_id = i.person_id
  LEFT JOIN published_wks AS pw ON pw.wk = i.source_identifier
  LEFT JOIN valid_admissions AS va ON va.anchor_witness_key = i.source_identifier
  WHERE i.entity_kind = 'person'
    AND i.source_system = {system}
    AND COALESCE(p.audience, '') <> 'internal_evidence_only'
    AND NOT (
      COALESCE(i.audience, '') = 'internal_evidence_only'
      AND COALESCE(i.source_identifier, '') IN ({_in(WITNESS_REVISION_HOLDS)})
    )
    AND pw.wk IS NULL
    AND NOT (
      i.is_primary = true
      AND p.primary_role = 'hearing_witness'
      AND va.anchor_witness_key IS NOT NULL
    )
)
SELECT
  (SELECT COUNT(*) FROM bad_admissions)
  + (SELECT COUNT(*) FROM published AS j
     LEFT JOIN wk_eligibility AS wl
       ON j.left_source_system = {system} AND wl.wk = j.left_source_identifier
     LEFT JOIN wk_eligibility AS wr
       ON j.right_source_system = {system} AND wr.wk = j.right_source_identifier
     WHERE j.retracted_at IS NOT NULL OR j.judgement <> 'positive'
       OR NOT ((j.evidence_grade = 'E5' AND starts_with(j.actor, 'owner:')) OR {cross_j} OR {ct_bridge_ok} OR {wpm_ok}))
  + (SELECT COUNT(DISTINCT sides.judgement_id) FROM sides JOIN quarantined AS q ON q.s = sides.s AND q.v = sides.v)
  + (SELECT COUNT(DISTINCT w.person_id) FROM witness_people AS w
     JOIN entity_identifiers AS i ON i.person_id = w.person_id JOIN quarantined AS q
       ON q.s = i.source_system AND q.v = i.source_identifier)
  + (SELECT COUNT(*) FROM unbacked_pub_witness_ids)
  + (SELECT COUNT(*) FROM ${{object}} AS x WHERE x.audience IS NULL OR (x.audience <> 'internal_evidence_only'
       AND NOT EXISTS (SELECT 1 FROM published AS j WHERE j.retracted_at IS NULL AND j.judgement = 'positive'
         AND j.evidence_grade = 'E5' AND starts_with(j.actor, 'owner:')
         AND j.left_source_system = {system} AND j.right_source_system = 'lda_lobbyist'
         AND j.left_source_identifier = x.witness_key AND j.right_source_identifier = x.lda_lobbyist_id)))
  + (SELECT COUNT(*) FROM identity_review_events WHERE audience IS NULL OR audience <> 'internal_evidence_only')
  + (SELECT COUNT(*) FROM ct_witness_appearances WHERE audience IS NULL OR audience <> 'internal_evidence_only')
  AS violations
""",
        ),
        _rule(
            "guard:identity-review-import-complete",
            f"Every pinned identity_review event is carried ({expected_events}), each accepted event has exactly one identity-review-import queue row naming it, and every quarantined pair ({expected_quarantined}) is queued: nothing is dropped.",
            f"""
WITH accepted AS (SELECT event_id FROM identity_review_events WHERE decision = 'accepted'),
imported AS (SELECT locator FROM review_queue WHERE category = 'identity-review-import')
SELECT
  ABS((SELECT COUNT(*) FROM identity_review_events) - {expected_events})
  + ABS((SELECT COUNT(*) FROM imported) - (SELECT COUNT(*) FROM accepted))
  + (SELECT COUNT(*) FROM accepted AS a LEFT JOIN imported AS q
       ON q.locator = 'spicy-regs:person_identity_decisions#' || a.event_id WHERE q.locator IS NULL)
  + ABS((SELECT COUNT(*) FROM review_queue WHERE category = 'identity-review-quarantine') - {expected_quarantined})
  AS violations
""",
        ),
        _rule(
            "guard:no-person-key-as-witness-key",
            "No ct_witness_appearance value anywhere (imported decisions, current keys, CT appearances, witness-public-mint admissions, queue sides, judgement sides, the index) equals a CT person_key of the pinned appearances: the two share the 16-hex shape (REF-085), so the guard checks values. The landing checks the whole pinned release; this re-checks the carried rows.",
            f"""
WITH v AS (
  SELECT witness_key AS value FROM identity_review_events
  UNION ALL SELECT witness_key_current FROM identity_review_events
  UNION ALL SELECT witness_key FROM ct_witness_appearances
  UNION ALL SELECT anchor_witness_key FROM witness_public_mint_admissions
  UNION ALL SELECT left_source_identifier FROM review_queue WHERE left_source_system = {system}
  UNION ALL SELECT right_source_identifier FROM review_queue WHERE right_source_system = {system}
  UNION ALL SELECT left_source_identifier FROM entity_judgements WHERE left_source_system = {system}
  UNION ALL SELECT right_source_identifier FROM entity_judgements WHERE right_source_system = {system}
  UNION ALL SELECT source_identifier FROM entity_identifiers WHERE source_system = {system}
)
SELECT COUNT(*) AS violations FROM v
WHERE v.value IN (SELECT person_key FROM ct_witness_appearances WHERE person_key IS NOT NULL)
""",
        ),
    ]


def crosswalk_agreement_rules(id_column: str, projections: Mapping[str, str], count_column: str) -> list[dict[str, Any]]:
    """Each crosswalk identifier column equals a current index value of its system, and is filled when one exists."""
    aud_guard = " AND (x.audience <> 'publishable' OR i.audience = 'publishable')"
    rules = []
    for column, system in projections.items():
        rules.append(_rule(
            f"guard:crosswalk-agrees:{column}",
            f"{column} is a {system} identifier of the row's entity current at the row's as_of date, and is filled whenever one exists.",
            f"""
SELECT
  (SELECT COUNT(*) FROM ${{object}} AS x
   LEFT JOIN entity_identifiers AS i ON i.{id_column} = x.{id_column} AND i.source_system = '{system}'
     AND i.source_identifier = x.{column} AND {_valid_at("i", "x.as_of")}{aud_guard}
   WHERE x.{column} IS NOT NULL AND i.source_identifier IS NULL)
  + (SELECT COUNT(*) FROM ${{object}} AS x
     JOIN entity_identifiers AS i ON i.{id_column} = x.{id_column} AND i.source_system = '{system}'
       AND {_valid_at("i", "x.as_of")}{aud_guard}
     WHERE x.{column} IS NULL)
  AS violations
""",
        ))
    # A live query can ask for a different date. Only the frozen output
    # must contain a count for every row, including entities with no links.
    rules.append(_rule(
        f"guard:release-count:{count_column}",
        f"{count_column} is populated for every entity at the release date.",
        f"SELECT COUNT(*) AS violations FROM ${{object}} WHERE {count_column} IS NULL OR {count_column} < 0",
    ))
    return rules


# --- Standing relationships (plans/relationships.md RL0; PHASE2-DECISIONS s2) ---------------------
#
# An edge is keyed on source identifiers, never entity IDs: identity is (subject, type, object), each
# endpoint a registered (system, identifier) pair. `asserted_by` and `evidence_locator` are required
# attributes outside the identity, so a merge, redirect or later LDA grouping never rewrites an edge;
# answers/projected-relationships projects edges to entity IDs at as_of.

# The closed relationship vocabulary: type -> (subject systems, object systems). Subject and object
# kinds follow from SYSTEM_KINDS. No judicial type exists yet: the signature guard refuses any edge
# with an `fjc` subject (Daniel Anderl Act: judges get official-position edges only, added with the
# courts lane), and no type carries a disclosed asset or outside position (5 U.S.C. 13107).
_CAND, _CMTE = ("fec_candidate",), ("fec_committee",)
_PUB_BOARD_PEOPLE = (
    "bioguide", "lda_lobbyist", "ct_witness_appearance", "fec_candidate", "senate_nomination", "sec_person",
)
_PUB_ORG_ANCHORS = (
    "sam", "sec", "ipeds_unitid", "ipeds_system", "fdic_cert", "ror", "fec_committee", "federal_agencies", "irs_eo_bmf",
)
_HEARING_ORGS = (
    "federal_agencies",
    "house_committee",
    "courtlistener_court",
    "congressional_institution",
    "sam",
    "sec",
    "ipeds_unitid",
    "ipeds_system",
    "fdic_cert",
    "ror",
    "fec_committee",
)
_SCHEDULE_R_ORGS = ("sam", "sec", "ipeds_unitid", "ipeds_system", "ror", "fec_committee", "irs_eo_bmf")
_WAVEC_CORP_SPINE = (
    "sam",
    "sec",
    "ipeds_unitid",
    "ror",
    "fec_committee",
    "lda_client",
    "lda_registrant",
    "federal_agencies",
    "org_mention",
)
RELATIONSHIP_TYPES: Mapping[str, tuple[tuple[str, ...], tuple[str, ...]]] = {
    # FEC-declared candidate/committee links (cn CAND_PCC; cm CMTE_DSGN; ccl), candidate -> committee.
    "principal_campaign_committee": (_CAND, _CMTE),  # CAND_PCC; designation P
    "authorized_committee": (_CAND, _CMTE),  # designation A
    "joint_fundraising_participant": (_CAND, _CMTE),  # designation J
    "leadership_pac_sponsor": (_CAND, _CMTE),  # designation D; FEC leadership-PAC sponsor lists
    "linked_candidate_committee": (_CAND, _CMTE),  # U, B, blank: stated without authorization
    "connected_organization": (
        ("fec_committee", "sam", "sec", "ipeds_unitid", "ipeds_system", "fdic_cert", "ror", "federal_agencies"),
        ("org_mention", "fec_committee", "sam", "sec", "ipeds_unitid", "ipeds_system", "fdic_cert", "ror", "federal_agencies"),
    ),
    # LDA representation and employment.
    "lobbies_for": (("lda_registrant",), ("lda_client",)),
    "lobbyist_at": (("lda_lobbyist",), ("lda_registrant",)),
    "lobbied_for": (("lda_lobbyist",), ("lda_client",)),
    "affiliated_organization": (
        ("lda_client", "fec_committee", "sam", "sec", "ipeds_unitid", "ipeds_system", "fdic_cert", "ror", "federal_agencies"),
        ("org_mention", "fec_committee", "sam", "sec", "ipeds_unitid", "ipeds_system", "fdic_cert", "ror", "federal_agencies"),
    ),
    "foreign_entity_interest": (("lda_client",), ("org_mention",)),
    # Congressional and 50-state legislative committee seats; the committee side is a mention until committee entities land.
    "committee_member": (("bioguide", "ocd_person"), ("org_mention", "house_committee", "ocd_organization")),
    "judge_of": (("fjc",), ("fjc_court_label",)),
    "appointed_by": (("fjc",), ("bioguide",)),
    # SEC Section 16 standing roles (Forms 3/4/5; RL4), reporting owner -> issuer. The owner-kind rule puts a
    # person owner on sec_person and an organization owner (a fund filing as director) on sec.
    "director_of": (("sec_person", "sec"), ("sec",)),
    "officer_of": (("sec_person", "sec"), ("sec",)),
    "ten_percent_owner_of": (("sec_person", "sec"), ("sec",)),
    # E3 section 5: a Forms 3/4/5 'other' role, its text verbatim in role_detail (never mapped onto the three above);
    # a former or ceased one ends at its last filing and is never assumed open (CLOSED_ROLE_TYPES).
    "insider_other_role_of": (("sec_person", "sec"), ("sec",)),
    "former_insider_role_of": (("sec_person", "sec"), ("sec",)),
    # USAspending's ultimate parent (RL5): the child UEI names the parent UEI USAspending reports as its top parent.
    "ultimate_parent": (("sam",), ("sam",)),
    # Wave 3A (ss-uwj0) + Wave 3D (OPM Plum Book): presidential & senior political appointments to federal agencies/courts.
    "appointed_to": (
        (
            "bioguide",
            "fjc",
            "courtlistener_person",
            "senate_nomination",
            "lda_lobbyist",
            "ct_witness_appearance",
            "opm_plum_appointee",
        ),
        ("federal_agencies", "federal_hierarchy_org", "courtlistener_court", "org_mention"),
    ),
    # Wave 3B (ss-uwj0) + Wave 2A: Senate LDA covered-position revolving-door disclosures (registered lobbyist -> federal office).
    "former_official_of": (
        ("bioguide", "lda_lobbyist"),
        ("federal_agencies", "house_committee", "congressional_institution", "org_mention"),
    ),
    # Wave 7 (seed-v40) + Wave 2A: Congressional hearing witness -> canonical organization represented at the hearing.
    "testified_representing": (("ct_witness_appearance",), _HEARING_ORGS),
    # Wave 2B: IRS Form 990 Part VII & IRS Section 527 governance (Daniel Anderl Act: judicial systems excluded).
    "nonprofit_officer_or_director_of": (_PUB_BOARD_PEOPLE, _PUB_ORG_ANCHORS),
    "political_org_director_of": (
        _PUB_BOARD_PEOPLE,
        ("fec_committee", "sam", "sec", "ipeds_unitid", "ipeds_system", "fdic_cert", "ror", "federal_agencies"),
    ),
    # Wave 2C: DOJ FARA, OFAC SDN, SAM Exclusions, OMB OIRA, FEC Deep, GSA IOLP, and ROR relationships.
    "fara_represents_principal": (("fara_reg",), ("org_mention",)),
    "fara_agent_at": (
        ("bioguide", "lda_lobbyist", "ct_witness_appearance", "senate_nomination", "fec_candidate"),
        ("fara_reg",),
    ),
    "ofac_related_to": (("ofac_uid",), ("ofac_uid",)),
    "excluded_by_agency": (("sam", "sam_exclusion_id"), ("federal_agencies", "org_mention")),
    "oira_meeting_with": (("org_mention",), ("federal_agencies",)),
    "affiliated_committee": (_CMTE, ("org_mention",)),
    "leases_facility_from": (("federal_agencies",), ("org_mention",)),
    "ror_parent_of": (("ror",), ("ror",)),
    "ror_successor_of": (("ror",), ("ror",)),
    # Wave 2D: CT witness disclosures (3-predicate separation) & IRS Form 990 Schedule R related/controlled orgs.
    "listed_affiliation_at_hearing": (("ct_witness_appearance",), (*_HEARING_ORGS, "org_mention")),
    "employed_by": (("ct_witness_appearance",), _HEARING_ORGS),
    "fiduciary_of": (("ct_witness_appearance",), _HEARING_ORGS),
    "affiliated_exempt_org": (_SCHEDULE_R_ORGS, (*_SCHEDULE_R_ORGS, "org_mention")),
    "controlled_by_exempt_org": ((*_SCHEDULE_R_ORGS, "org_mention"), _SCHEDULE_R_ORGS),
    "fiscally_sponsored_by": ((*_SCHEDULE_R_ORGS, "org_mention"), _SCHEDULE_R_ORGS),
    "related_taxable_org": (_SCHEDULE_R_ORGS, (*_SCHEDULE_R_ORGS, "org_mention")),
    # Wave 3A: CMS PECOS healthcare ownership, managerial control, CHOW transitions, and MA plan parents.
    "cms_direct_owner_of": (("cms_pac_id",), ("cms_pac_id",)),
    "cms_indirect_owner_of": (("cms_pac_id",), ("cms_pac_id",)),
    "cms_managing_control_of": (("cms_pac_id",), ("cms_pac_id",)),
    "cms_chow_successor_of": (("cms_pac_id",), ("cms_pac_id",)),
    "cms_ma_parent_of": (("org_mention", "cms_pac_id", "cms_ma_plan"), ("org_mention", "sec", "sam", "lei", "pudl_ex21_sub")),
    # Wave 3B: GLEIF Golden Copy RR-CDF accounting parents (distinct from SAM ultimate_parent), fund edges & PUDL SEC Ex-21.
    "gleif_direct_parent": (("lei",), ("lei",)),
    "gleif_ultimate_parent": (("lei",), ("lei",)),
    "gleif_fund_managed_by": (("lei",), ("lei",)),
    "gleif_subfund_of": (("lei",), ("lei",)),
    "pudl_ex21_subsidiary_of": (("sec", "pudl_ex21_sub", "org_mention"), ("sec",)),
    # Wave 3C: SEC FOIA Form ADV Schedule A/B corporate owners & SEC DERA 13F / N-CEN linkages.
    "sec_adv_direct_owner_of": (("sec_crd", "sec", "lei", "sec_adv_owner", "org_mention"), ("sec_crd", "sec", "lei")),
    "sec_adv_indirect_owner_of": (("sec_crd", "sec", "lei", "sec_adv_owner", "org_mention"), ("sec_crd", "sec", "lei")),
    "sec_13f_manager_of": (("sec", "sec_crd", "lei", "org_mention"), ("sec", "sec_crd", "lei", "org_mention")),
    "sec_ncen_adviser_of": (("sec",), ("sec_crd", "sec", "lei", "org_mention")),
    # Wave 3D: OpenStates CC0 50-state legislatures & EPA TRI parent-facility links.
    "state_legislator_in": (("ocd_person",), ("ocd_organization",)),
    "state_chamber_of": (("ocd_organization",), ("ocd_organization",)),
    "epa_tri_parent_of": (("epa_tri_org",), ("sam", "sec", "lei", "pudl_ex21_sub", "federal_agencies")),
    # Wave 4A: U.S. state business charter corporate-only manager edges & merger lineage (zero natural persons).
    "state_corporate_manager_of": (("state_charter",), ("state_charter",)),
    "state_charter_merged_into": (("state_charter",), ("state_charter",)),
    # Wave C Dark-R2 institutional predicates (26 predicates, aligned 1:1 with connectors/wavec_registry.py).
    "granted_to": (
        ("irs990_grant_org", "sam", "sec", "ipeds_unitid", "ror"),
        ("irs990_grant_org", "sam", "sec", "ipeds_unitid", "ror"),
    ),
    "lobbied_agency": (
        ("lda_client", "lda_registrant"),
        ("federal_agencies", "congressional_institution"),
    ),
    "lobbyist_conviction_recorded": (
        ("lda_lobbyist",),
        ("congressional_institution",),
    ),
    "commented_on_agency": (
        _WAVEC_CORP_SPINE,
        ("federal_agencies",),
    ),
    "represented_commenter": (
        _WAVEC_CORP_SPINE,
        _WAVEC_CORP_SPINE,
    ),
    "pharma_payment_to_hospital": (
        ("cms_open_payments_entity", "sam", "sec", "org_mention"),
        ("cms_open_payments_hospital", "cms_pac_id"),
    ),
    "manufactures_covered_drug": (
        ("cms_open_payments_entity", "sam", "sec", "org_mention"),
        ("federal_agencies",),
    ),
    "supports_candidate": (
        ("fec_committee", "sam", "sec", "org_mention"),
        ("fec_candidate",),
    ),
    "opposes_candidate": (
        ("fec_committee", "sam", "sec", "org_mention"),
        ("fec_candidate",),
    ),
    "electioneering_about_candidate": (
        ("fec_committee", "sam", "sec", "org_mention"),
        ("fec_candidate",),
    ),
    "fec_enforcement_respondent": (
        ("fec_committee", "fec_candidate", "sam", "sec", "org_mention"),
        ("federal_agencies",),
    ),
    "lobbyist_connected_pac": (
        ("fec_committee",),
        ("federal_agencies",),
    ),
    "paid_vendor": (
        ("fec_committee", "congressional_institution", "irs527_org", "sam", "sec"),
        ("sam", "sec", "ipeds_unitid", "ror", "org_mention"),
    ),
    "educated_at": (
        ("courtlistener_person",),
        ("ipeds_unitid", "ror", "courtlistener_school"),
    ),
    "panel_colleague_of": (
        ("courtlistener_person",),
        ("courtlistener_person",),
    ),
    "litigated_in_court": (
        ("sam", "sec", "ipeds_unitid", "ror", "org_mention"),
        ("courtlistener_court",),
    ),
    "law_firm_appeared_in_court": (
        ("sam", "sec", "org_mention"),
        ("courtlistener_court",),
    ),
    "filed_at_fcc": (
        ("sam", "sec", "ipeds_unitid", "ror", "org_mention"),
        ("federal_agencies",),
    ),
    "represented_before_fcc": (
        ("sam", "sec", "org_mention"),
        ("sam", "sec", "ipeds_unitid", "ror", "org_mention"),
    ),
    "protested_procurement_at": (
        ("sam", "sec", "org_mention"),
        ("federal_agencies",),
    ),
    "election_vendor_paid_by": (
        ("election_vendor_org", "sam", "sec"),
        ("election_jurisdiction",),
    ),
    "state_lobbies_for": (
        ("state_lobbying_firm", "state_charter", "sam", "sec"),
        ("state_lobbying_client", "state_charter", "sam", "sec"),
    ),
    "state_lobbyist_at": (
        ("state_lobbyist",),
        ("state_lobbying_firm", "state_lobbying_client", "state_charter", "sam", "sec"),
    ),
    "state_lobbied_bill": (
        ("state_lobbying_client", "state_lobbying_firm", "state_charter", "sam", "sec"),
        ("ocd_organization", "cisa_dotgov_org", "state_legislature", "org_mention"),
    ),
    # Canada's federal registry. Its firms, clients and lobbyists keep the identifier systems they were issued under.
    "canada_lobbies_for": (("state_lobbying_firm",), ("state_lobbying_client",)),
    "canada_lobbyist_at": (("state_lobbyist",), ("state_lobbying_firm", "state_lobbying_client")),
    "canada_lobbied_institution": (("state_lobbying_client", "state_lobbying_firm"), ("org_mention",)),
    "lobbied_bill_sponsored_by": (
        ("state_lobbying_client", "state_lobbying_firm", "state_charter", "sam", "sec"),
        ("ocd_person", "bioguide"),
    ),
    "state_official_dual_employment": (
        ("ocd_person",),
        ("state_lobbying_firm", "state_lobbying_client", "state_charter", "sam", "sec"),
    ),
    "sponsored_official_travel": (
        ("sam", "sec", "ipeds_unitid", "ror", "org_mention"),
        ("bioguide", "congressional_institution"),
    ),
    # Wave 2 / seed-v73 institutional, regulatory, oversight, and enforcement predicates (12 predicates).
    # bank_holding_subsidiary_of & telecom_holding_subsidiary_of strictly orient (subject = child, object = parent)
    # to match entity_graph.PARENT_PREDICATES and cross-source SCC cycle detection.
    "bank_holding_subsidiary_of": (
        ("fed_rssd", "fdic_cert", "lei", "sec", "sam", "ncua_charter", "org_mention"),
        ("fed_rssd", "fdic_cert", "lei", "sec", "sam", "org_mention"),
    ),
    "telecom_holding_subsidiary_of": (
        ("fcc_frn", "sam", "sec", "lei"),
        ("fcc_frn", "sam", "sec", "lei", "org_mention"),
    ),
    "broadcast_licensee_of": (
        ("fcc_frn", "sam", "sec", "lei", "state_charter", "org_mention"),
        ("fcc_facility_id", "fcc_frn", "org_mention"),
    ),
    "nuclear_licensee_of": (
        ("sam", "sec", "lei", "ferc_cid", "org_mention"),
        ("nrc_docket", "org_mention"),
    ),
    "utility_interlock_director_of": (
        ("person_mention", "sec_person", "bioguide", "lda_lobbyist", "ct_witness_appearance", "opm_plum_appointee"),
        ("ferc_cid", "sec", "sam", "lei", "org_mention"),
    ),
    "fed_reserve_director_of": (
        ("person_mention", "sec_person", "bioguide", "senate_nomination", "ct_witness_appearance", "opm_plum_appointee"),
        ("federal_agencies", "fed_rssd", "org_mention"),
    ),
    "university_president_of": (
        ("person_mention", "ct_witness_appearance", "bioguide", "senate_nomination", "opm_plum_appointee"),
        ("ipeds_unitid", "ipeds_system", "ror"),
    ),
    "audited_by": (
        ("sec", "lei", "sam"),
        ("pcaob_firm_id", "sec", "lei", "sam", "org_mention"),
    ),
    "plan_service_provider_for": (
        ("ein", "sec", "sec_crd", "lei", "sam", "org_mention"),
        ("dol_ebsa_ein_pn", "ein", "sec", "sam", "org_mention"),
    ),
    "union_persuader_for": (
        ("olms_file_num", "sam", "sec", "state_charter", "org_mention"),
        ("olms_file_num", "ein", "sam", "sec", "state_charter", "org_mention"),
    ),
    "faca_committee_member_of": (
        ("person_mention", "ct_witness_appearance", "bioguide", "senate_nomination", "lda_lobbyist", "opm_plum_appointee", "sec_person"),
        ("faca_committee_id", "federal_agencies", "org_mention"),
    ),
    "enforcement_action_against": (
        ("federal_agencies", "ocd_organization", "org_mention"),
        (
            "sam",
            "sec",
            "lei",
            "ein",
            "fdic_cert",
            "fed_rssd",
            "ncua_charter",
            "cms_ccn",
            "cms_pac_id",
            "npi",
            "epa_frs",
            "pcaob_firm_id",
            "fcc_frn",
            "state_charter",
            "org_mention",
        ),
    ),
}
# Owner audience-rule records (ss-abet): relationship_type -> the owner decision that lets edges of that
# type be publishable when both endpoints resolve to publishable entities at as_of (guard:relationship-audience).
# Free-text SEC Form 3/4/5 'other' and 'former' roles stay excluded (internal_evidence_only), and private
# individuals (sec_person, unratified/quarantined witnesses) stay internal_evidence_only so no edge touching
# a private individual ever publishes.
RELATIONSHIP_AUDIENCE_RULES: Mapping[str, str] = {
    # Congressional & campaign institutional links
    "committee_member": PUBLIC_FEDERAL_RECORDS,
    "judge_of": PUBLIC_FEDERAL_RECORDS,
    "appointed_by": PUBLIC_FEDERAL_RECORDS,
    "principal_campaign_committee": PUBLIC_FEDERAL_RECORDS,
    "authorized_committee": PUBLIC_FEDERAL_RECORDS,
    "joint_fundraising_participant": PUBLIC_FEDERAL_RECORDS,
    "leadership_pac_sponsor": PUBLIC_FEDERAL_RECORDS,
    "linked_candidate_committee": PUBLIC_FEDERAL_RECORDS,
    "connected_organization": PUBLIC_FEDERAL_RECORDS,
    # Lobbying (LDA statutory public filings; publishable only when both endpoints are publishable entities)
    "lobbies_for": PUBLIC_FEDERAL_RECORDS,
    "lobbyist_at": PUBLIC_FEDERAL_RECORDS,
    "lobbied_for": PUBLIC_FEDERAL_RECORDS,
    "affiliated_organization": PUBLIC_FEDERAL_RECORDS,
    "foreign_entity_interest": PUBLIC_FEDERAL_RECORDS,
    # Corporate structure & public SEC issuer filings (sec_person stays internal_evidence_only, so only
    # institutional / public-entity edges ever satisfy guard:relationship-audience)
    "ultimate_parent": PUBLIC_FEDERAL_RECORDS,
    "director_of": PUBLIC_FEDERAL_RECORDS,
    "officer_of": PUBLIC_FEDERAL_RECORDS,
    "ten_percent_owner_of": PUBLIC_FEDERAL_RECORDS,
    # Wave 3 (ss-uwj0): Senate-confirmed presidential appointments & Senate LDA revolving-door covered positions
    "appointed_to": PUBLIC_FEDERAL_RECORDS,
    "former_official_of": PUBLIC_FEDERAL_RECORDS,
    # Wave 7 (seed-v40): Congressional hearing witness -> represented canonical organization
    "testified_representing": PUBLIC_FEDERAL_RECORDS,
    # Wave 2B: IRS 990 Part VII & IRS 527 governance (already-publishable civic people only; judicial excluded)
    "nonprofit_officer_or_director_of": PUBLIC_FEDERAL_RECORDS,
    "political_org_director_of": PUBLIC_FEDERAL_RECORDS,
    # Wave 2C: DOJ FARA, OFAC SDN, SAM Exclusions, OMB OIRA, FEC Deep, GSA IOLP, ROR relationships
    "fara_represents_principal": PUBLIC_FEDERAL_RECORDS,
    "fara_agent_at": PUBLIC_FEDERAL_RECORDS,
    "ofac_related_to": PUBLIC_FEDERAL_RECORDS,
    "excluded_by_agency": PUBLIC_FEDERAL_RECORDS,
    "oira_meeting_with": PUBLIC_FEDERAL_RECORDS,
    "affiliated_committee": PUBLIC_FEDERAL_RECORDS,
    "leases_facility_from": PUBLIC_FEDERAL_RECORDS,
    "ror_parent_of": PUBLIC_FEDERAL_RECORDS,
    "ror_successor_of": PUBLIC_FEDERAL_RECORDS,
    # Wave 2D: CT witness disclosures & IRS Form 990 Schedule R related/controlled organizations
    "listed_affiliation_at_hearing": PUBLIC_FEDERAL_RECORDS,
    "employed_by": PUBLIC_FEDERAL_RECORDS,
    "fiduciary_of": PUBLIC_FEDERAL_RECORDS,
    "affiliated_exempt_org": PUBLIC_FEDERAL_RECORDS,
    "controlled_by_exempt_org": PUBLIC_FEDERAL_RECORDS,
    "fiscally_sponsored_by": PUBLIC_FEDERAL_RECORDS,
    "related_taxable_org": PUBLIC_FEDERAL_RECORDS,
    # Wave 3A: CMS PECOS healthcare ownership & MA plan parents
    "cms_direct_owner_of": PUBLIC_FEDERAL_RECORDS,
    "cms_indirect_owner_of": PUBLIC_FEDERAL_RECORDS,
    "cms_managing_control_of": PUBLIC_FEDERAL_RECORDS,
    "cms_chow_successor_of": PUBLIC_FEDERAL_RECORDS,
    "cms_ma_parent_of": PUBLIC_FEDERAL_RECORDS,
    # Wave 3B: GLEIF RR-CDF accounting parents, fund relationships & PUDL SEC Exhibit 21 subsidiaries
    "gleif_direct_parent": PUBLIC_FEDERAL_RECORDS,
    "gleif_ultimate_parent": PUBLIC_FEDERAL_RECORDS,
    "gleif_fund_managed_by": PUBLIC_FEDERAL_RECORDS,
    "gleif_subfund_of": PUBLIC_FEDERAL_RECORDS,
    "pudl_ex21_subsidiary_of": PUBLIC_FEDERAL_RECORDS,
    # Wave 3C: SEC FOIA ADV Schedule A/B corporate owners & DERA 13F/N-CEN
    "sec_adv_direct_owner_of": PUBLIC_FEDERAL_RECORDS,
    "sec_adv_indirect_owner_of": PUBLIC_FEDERAL_RECORDS,
    "sec_13f_manager_of": PUBLIC_FEDERAL_RECORDS,
    "sec_ncen_adviser_of": PUBLIC_FEDERAL_RECORDS,
    # Wave 3D: OpenStates CC0 50-state legislatures & EPA TRI parent-facility links
    "state_legislator_in": PUBLIC_FEDERAL_RECORDS,
    "state_chamber_of": PUBLIC_FEDERAL_RECORDS,
    "epa_tri_parent_of": PUBLIC_FEDERAL_RECORDS,
    # Wave 4A: U.S. state business charter corporate-only manager edges & merger lineage
    "state_corporate_manager_of": PUBLIC_FEDERAL_RECORDS,
    "state_charter_merged_into": PUBLIC_FEDERAL_RECORDS,
    # Wave C Dark-R2 institutional predicates (26 predicates, all publishable institutional records)
    "granted_to": PUBLIC_FEDERAL_RECORDS,
    "lobbied_agency": PUBLIC_FEDERAL_RECORDS,
    "lobbyist_conviction_recorded": PUBLIC_FEDERAL_RECORDS,
    "commented_on_agency": PUBLIC_FEDERAL_RECORDS,
    "represented_commenter": PUBLIC_FEDERAL_RECORDS,
    "pharma_payment_to_hospital": PUBLIC_FEDERAL_RECORDS,
    "manufactures_covered_drug": PUBLIC_FEDERAL_RECORDS,
    "supports_candidate": PUBLIC_FEDERAL_RECORDS,
    "opposes_candidate": PUBLIC_FEDERAL_RECORDS,
    "electioneering_about_candidate": PUBLIC_FEDERAL_RECORDS,
    "fec_enforcement_respondent": PUBLIC_FEDERAL_RECORDS,
    "lobbyist_connected_pac": PUBLIC_FEDERAL_RECORDS,
    "paid_vendor": PUBLIC_FEDERAL_RECORDS,
    "educated_at": PUBLIC_FEDERAL_RECORDS,
    "panel_colleague_of": PUBLIC_FEDERAL_RECORDS,
    "litigated_in_court": PUBLIC_FEDERAL_RECORDS,
    "law_firm_appeared_in_court": PUBLIC_FEDERAL_RECORDS,
    "filed_at_fcc": PUBLIC_FEDERAL_RECORDS,
    "represented_before_fcc": PUBLIC_FEDERAL_RECORDS,
    "protested_procurement_at": PUBLIC_FEDERAL_RECORDS,
    "election_vendor_paid_by": PUBLIC_FEDERAL_RECORDS,
    "state_lobbies_for": PUBLIC_FEDERAL_RECORDS,
    "state_lobbyist_at": PUBLIC_FEDERAL_RECORDS,
    "state_lobbied_bill": PUBLIC_FEDERAL_RECORDS,
    "canada_lobbies_for": PUBLIC_FEDERAL_RECORDS,
    "canada_lobbyist_at": PUBLIC_FEDERAL_RECORDS,
    "canada_lobbied_institution": PUBLIC_FEDERAL_RECORDS,
    "lobbied_bill_sponsored_by": PUBLIC_FEDERAL_RECORDS,
    "state_official_dual_employment": PUBLIC_FEDERAL_RECORDS,
    "sponsored_official_travel": PUBLIC_FEDERAL_RECORDS,
    # Wave 2 / seed-v73 public regulatory, oversight, and enforcement records (12 predicates)
    "bank_holding_subsidiary_of": PUBLIC_FEDERAL_RECORDS,
    "telecom_holding_subsidiary_of": PUBLIC_FEDERAL_RECORDS,
    "broadcast_licensee_of": PUBLIC_FEDERAL_RECORDS,
    "nuclear_licensee_of": PUBLIC_FEDERAL_RECORDS,
    "utility_interlock_director_of": PUBLIC_FEDERAL_RECORDS,
    "fed_reserve_director_of": PUBLIC_FEDERAL_RECORDS,
    "university_president_of": PUBLIC_FEDERAL_RECORDS,
    "audited_by": PUBLIC_FEDERAL_RECORDS,
    "plan_service_provider_for": PUBLIC_FEDERAL_RECORDS,
    "union_persuader_for": PUBLIC_FEDERAL_RECORDS,
    "faca_committee_member_of": PUBLIC_FEDERAL_RECORDS,
    "enforcement_action_against": PUBLIC_FEDERAL_RECORDS,
}
VALIDITY_BASES = ("stated", "observed_span", "cycle", "congress", "filing_period", "tax_year", "snapshot")
EPISODE_END_KINDS = ("exact", "open_as_of", "unknown", "point_event", "assumed_open_rule")
EPISODE_DATE_PRECISIONS = ("exact_day", "month", "congress", "year", "mixed", "unknown")
ASSERTION_BASES = ("publisher_stated", "publisher_stated_name_endpoint", "derived")
# The closed list of asserters: a stable publisher record family, and the one spicy-regs table its
# evidence_locator must name. Statutory wall layer 3 rides on it: an asserter outside this list, or a
# locator naming another table, refuses the release.
RELATIONSHIP_ASSERTERS: Mapping[str, str | None] = {
    "fec:candidate-master": "fec_candidate_history",
    "fec:committee-master": "fec_committee_history",
    "fec:ccl-linkage": "fec_relationships",
    "fec:leadership-pac": "fec_relationships",
    "lda:filing": "lobbying_filings",
    "lda:filing-lobbyists": "lobbying_activity_lobbyists",
    "lda:covered-position": "lobbying_activity_lobbyists",
    "lda:affiliated-organizations": "lobbying_affiliated_organizations",
    "lda:foreign-entities": "lobbying_foreign_entities",
    "congress:committee-assignments": "committee_assignments",
    "congress-legislators:membership": "membership",
    "fjc:service": "judges",
    "congress:nominations": "nominations",
    # SEC DERA insider data sets (SUBMISSION + REPORTINGOWNER only; no transaction or holding table is read).
    "sec:forms345": "insider_transactions_form345",
    # USAspending (RL5): the recipient profile API and the prime-transaction bulk download, read by ACQ-RL5.
    "usaspending:recipient-profile": "recipient_profile",
    "usaspending:prime-transaction-parent": "prime_transaction",
    # Wave 7 (seed-v40): Congressional-Tech active witness appearances (public hearing record).
    "congressional-tech:witness-appearances": "witnesses",
    # Wave 2B: IRS Form 990 Part VII & IRS Section 527 governance
    "irs990:part7-officers": "irs990_officers",
    "irs527:directors": "irs527_directors",
    "irs527:related-entities": "irs527_related_entities",
    # Wave 2C: DOJ FARA, OFAC SDN, SAM Exclusions, OMB OIRA, FEC Deep, GSA IOLP, ROR relationships
    "doj:fara-principals": "fara_foreign_principals",
    "doj:fara-short-forms": "fara_short_forms",
    "treasury:ofac-sdn": "ofac_entity_observations",
    "sam:exclusions": "sam_exclusion_observations",
    "omb:oira-meetings": "oira_meetings",
    "fec:registration-statements": "fec_registration_statements",
    "gsa:iolp-leases": "gsa_iolp_leases",
    "ror:relationships": "ror_relationships",
    # Wave 2D: CT witness disclosures (witness_career_claims avoids %disclosure% statutory wall) & IRS 990 Schedule R
    "congressional-tech:witness-career-claims": "witness_career_claims",
    "irs990:schedule-r": "irs990_schedule_r",
    # Wave 3A: CMS PECOS ownership, CHOW transitions, and MA plan parents
    "cms:pecos-ownership": "cms_provider_owners",
    "cms:pecos-chow": "cms_provider_chows",
    "cms:ma-plan-parents": "cms_ma_plan_parents",
    # Wave 3B: GLEIF Golden Copy RR-CDF & Catalyst PUDL SEC Exhibit 21
    "gleif:rr-cdf": "gleif_relationships",
    "sec:pudl-exhibit21": "pudl_ex21_subsidiaries",
    # Wave 3C: SEC FOIA Form ADV Schedule A/B & DERA 13F / N-CEN
    "sec:foia-adv-schedule-ab": "sec_adv_schedule_ab",
    "sec:dera-13f": "sec_dera_13f_managers",
    "sec:dera-ncen": "sec_dera_ncen_funds",
    # Wave 3D: OpenStates CC0 50-state legislatures, EPA TRI Basic, and OPM Plum Book
    "openstates:people": "openstates_roles",
    "openstates:committees": "openstates_roles",
    "openstates:organizations": "openstates_organizations",
    "epa:tri-basic": "epa_tri_facilities",
    "opm:plum-book": "opm_plum_positions",
    # Wave 4A: U.S. state business charter corporate-only managers & merger lineage
    "state-charter:corporate-officers": "state_corporate_managers",
    "state-charter:mergers": "state_charter_mergers",
    # Wave C Dark-R2 institutional asserters (aligned 1:1 with connectors/wavec_registry.py)
    "irs990:schedule-i-grants": "irs990_grants",
    "irs990:pf-grants": "irs990_pf_grants",
    "lda:lobbying-targets": "lobbying_activities",
    "lda:conviction-records": "lobbying_conviction_disclosures",
    "regulations-gov:org-comments": "comments",
    "cms:open-payments-hospitals": "cms_open_payments_summaries",
    "cms:open-payments-hospital-payments": "cms_open_payments_hospital_payments",
    "cms:part-b-manufacturers": "cms_part_b_manufacturer_associations",
    "fec:independent-expenditures": "fec_independent_expenditures",
    "fec:communication-costs": "fec_communication_costs",
    "fec:electioneering-communications": "fec_electioneering_communications",
    "fec:legal-enforcement": "fec_legal_parties",
    "fec:lobbyist-pacs": "fec_lobbyist_registrations",
    "fec:corporate-disbursements": "fec_disbursements",
    "courtlistener:educations": "court_people_educations",
    "courtlistener:panels": "court_opinion_cluster_panels",
    "courtlistener:dockets": "court_dockets",
    "fcc:ecfs-filings": "fcc_filings",
    "gao:bid-protests": "gao_decisions",
    "house:vendor-disbursements": "house_disbursements",
    "senate:vendor-disbursements": "senate_disbursements",
    "irs527:vendor-expenditures": "irs527_expenditures",
    "eavs-clc:election-vendor-checkbooks": "election_vendor_checkbooks",
    "state-lobbying:filings": "state_lobbying",
    "senate:gift-rule-travel": "senate_travel",
    "legiscan:state-bills": "legiscan_state_bills",
    # Wave 2 / seed-v73 regulatory, oversight, and enforcement asserters (12 asserters)
    "fed:nic-relationships": "fed_nic_relationships",
    "fcc:bdc-provider-ids": "fcc_bdc_providers",
    "fcc:form323-ownership": "fcc_form323_ownership",
    "nrc:operating-reactors": "nrc_operating_reactors",
    "ferc:form561-interlocks": "ferc_form561_interlocks",
    "fed:reserve-bank-directors": "fed_reserve_directors",
    "nces:ipeds-hd": "ipeds_directory",
    "pcaob:form-ap": "pcaob_form_ap",
    "dol:ebsa-form5500-sch-c": "dol_form5500_schedule_c",
    "dol:olms-persuaders": "dol_olms_persuaders",
    "gsa:faca-members": "gsa_faca_members",
    "federal:agency-enforcement": "agency_enforcement_actions",
    "seed:constructed": None,  # the constructed fixtures; locator `seed:<dataset>#<key>`
}
# Owner rule E5 (R12): asserters whose standing roles carry no stated end, and the years past the last-seen filing
# such a role counts as current (answers/projected-relationships.assumed_open). The projection SQL lists them literally.
OPEN_ENDED_ROLES: Mapping[str, int] = {"sec:forms345": 10}
# Types an open-ended asserter states as over: never assumed open (the projection SQL lists them literally).
CLOSED_ROLE_TYPES = ("former_insider_role_of",)
# The publisher namespace an asserter's evidence locator names its table in (`<namespace>:<table>@sha256:...`);
# every other asserter's evidence is a digest-verified spicy-regs table.
LOCATOR_NAMESPACES: Mapping[str, str] = {
    "sec:forms345": "sec-dera",
    "congress-legislators:membership": "congress-legislators",
    "fjc:service": "fjc",
    "usaspending:recipient-profile": "usaspending",
    "usaspending:prime-transaction-parent": "usaspending",
    "congressional-tech:witness-appearances": "congressional-tech",
    "congressional-tech:witness-career-claims": "congressional-tech",
    "ror:relationships": "ror",
    "gleif:rr-cdf": "gleif",
    "eavs-clc:election-vendor-checkbooks": "eavs-clc",
    "legiscan:state-bills": "legiscan",
    # Wave 2 / seed-v73 publisher namespaces
    "fed:nic-relationships": "fed-nic",
    "fcc:bdc-provider-ids": "fcc",
    "fcc:form323-ownership": "fcc",
    "nrc:operating-reactors": "nrc",
    "ferc:form561-interlocks": "ferc",
    "fed:reserve-bank-directors": "fed",
    "nces:ipeds-hd": "ipeds",
    "pcaob:form-ap": "pcaob",
    "dol:ebsa-form5500-sch-c": "dol-ebsa",
    "dol:olms-persuaders": "dol-olms",
    "gsa:faca-members": "gsa-faca",
    "federal:agency-enforcement": "agency-enforcement",
}
DEFAULT_LOCATOR_NAMESPACE = "spicy-regs"


def evidence_locator_description() -> str:
    """H6: the published evidence_locator contract, derived from LOCATOR_NAMESPACES (the map the guard reads), so
    it names every namespace a valid edge may carry and cannot drift from the guard."""
    by_namespace: dict[str, list[str]] = {}
    for asserter, namespace in LOCATOR_NAMESPACES.items():
        by_namespace.setdefault(namespace, []).append(asserter)
    named = "; ".join(f"{namespace} for {', '.join(sorted(asserters))}"
                      for namespace, asserters in sorted(by_namespace.items()))
    return (f"<namespace>:<table>@sha256:<file digest>#<native key JSON>, the namespace being the asserter's "
            f"publisher: {named}; {DEFAULT_LOCATOR_NAMESPACE} for every other asserter. seed:constructed edges "
            "carry seed:<dataset>#<key>.")
# Statutory walls (plans/relationships.md "Statutory enforcement points"). Contribution records
# (52 U.S.C. 30111(a)(4); ss-39zl "never link commenters or small donors") and financial disclosures
# (5 U.S.C. 13107) are never relationship sources: the source allowlist refuses these tables, the
# extraction filter drops individual-contributor rows, and the guards below refuse any edge that
# names them. SQL LIKE patterns over spicy-regs table names.
# Wave C scoping: institutional Schedule E (fec_independent_expenditures, PAC -> candidate only),
# strictly org-only rulemaking comments (comments, zero individuals), and corporate Schedule B
# vendor expenditures (irs527_expenditures) are admitted via Wave C's dedicated institutional
# connectors while keeping fec_receipts, fec_inaugural_donations, irs527_contributions,
# fec_intercommittee_transactions, fec_bundled_contributions, itcont, dime, and ALL personal
# financial disclosure tables (court_financial_disclosure*, house/senate/executive_disclosures)
# 100% permanently forbidden.
CONTRIBUTION_TABLE_PATTERNS = (
    "fec_receipts%", "fec_contribution%", "fec_individual%", "fec_intercommittee_transactions%",
    "fec_inaugural_donations%", "fec_bundled_contribution%", "itcont%", "indiv%", "org_committee_links%",
    "dime%",
    "irs527_contribution%", "irs527_form8872%", "%8872%",
)
DISCLOSURE_TABLE_PATTERNS = (
    "%financial_disclosure%", "%ptr%", "oge%",
    "house_disclosure%", "senate_disclosure%", "executive_disclosure%", "court_financial_disclosure%",
)
RELATIONSHIP_ID_PATTERN = r"^rel-[0-9a-f]{16}$"
# The seed-form locator, anchored (ss-zu29): a constructed edge names its fixture dataset in the extraction's own
# spelling, so a non-canonical form (seed:fec_receipts.csv#1, seed:fec_receipts:1) is refused, not passed whole.
SEED_LOCATOR_PATTERN = r"(?s)^seed:[a-z0-9_-]+#.+$"
# The table or dataset a locator names, in either form the contract allows: publisher `<ns>:<table>@sha256:...#...`
# and seed `seed:<dataset>#...` (I2: the seed form was returned whole, so no table pattern could match it). Read
# case-folded, with a dataset's hyphens as underscores (seed:fec-receipts names the table fec_receipts), so the
# statutory patterns below see one spelling; a key with a line break still matches ((?s)).
_LOCATOR_TABLE = ("replace(regexp_replace(regexp_replace(lower(evidence_locator), '(?s)^seed:([a-z0-9_-]+)(#.*)?$', "
                  "'\\1'), '(?s)^[a-z][a-z-]*:([a-z0-9_-]+)@.*$', '\\1'), '-', '_')")


def relationship_key(subject_system: str, subject_identifier: str, relationship_type: str,
                     object_system: str, object_identifier: str) -> str:
    """The canonical edge key: `system:identifier|type|system:identifier`.

    Injective: systems and types are closed lists without `:` or `|`, and `%` and `|` inside an
    identifier are percent-encoded (the RefSpec bridge-key rule, generalized; RL0c keeps the shape
    for RefSpec's EntityRelationshipKey).
    """
    def side(system: str, identifier: str) -> str:
        return f"{system}:{identifier.replace('%', '%25').replace('|', '%7C')}"
    return f"{side(subject_system, subject_identifier)}|{relationship_type}|{side(object_system, object_identifier)}"


def relationship_id(key: str, asserted_by: str, valid_from: str) -> str:
    """rel- and the first 16 hex of SHA-256 over the episode grain (key, asserter, valid_from)."""
    from hashlib import sha256
    return "rel-" + sha256("\x1f".join((key, asserted_by, valid_from)).encode("utf-8")).hexdigest()[:16]


def judgement_id(kind: str, left: tuple[str, str], right: tuple[str, str], created_at: Any) -> str:
    """jdg- and the first 16 hex of SHA-256 over the (sorted) pair and created_at: one judgement row's identity."""
    from hashlib import sha256
    (ls, li), (rs, ri) = sorted((left, right))
    return "jdg-" + sha256("|".join((kind, ls, li, rs, ri, created_at.isoformat())).encode("utf-8")).hexdigest()[:16]


def _sql_key(prefix: str = "") -> str:
    def side(role: str) -> str:
        return (f"{prefix}{role}_system || ':' || replace(replace({prefix}{role}_identifier, '%', '%25'), '|', '%7C')")
    return f"{side('subject')} || '|' || {prefix}relationship_type || '|' || {side('object')}"


def _like_any(column: str, patterns: Sequence[str]) -> str:
    return "(" + " OR ".join(f"{column} LIKE '{pattern}'" for pattern in patterns) + ")"


# ss-rexl. These registrations have competing namesakes in hearing records.
# See evaluation/hearing-namesakes.md for evidence and release criteria.
DISPUTED_HEARING_UEIS = ("F3JKMDGK3M67", "NNTCLJCLSFA9", "QUWHSAZBGA39")


# ss-2s0g. Changed hearing records need fresh attribution. Preserve the source
# and private decisions. See evaluation/witness-revision-holds.md for removal.
WITNESS_REVISION_HOLDS = (
    "006a8b9f542c34e0", "01bf15bf4423cf7b", "05c9de80bff1bfd9", "05cc88fb6c244cff", "0654918f5a168d28",
    "06aa2718a8a70872", "06c2704d098a1969", "06fa3eb379912a84", "0714d85ff98dad48", "076ff845b3970091",
    "082be3d0ebaed32d", "095642e62b1dbf54", "098bac7025e11ea4", "0acf3e7b52802af5", "0dcb3340d7fe7e24",
    "0ebe4713847a4c93", "0f568fb18fe0f3ef", "0fe717b83818ddd3", "115bddeffe07583f", "130ad962a2692ccb",
    "158af580355982e5", "16ab420a3cf65e52", "1747815c1d50e40e", "18fa74cb2fc989bc", "1963687d8e7de396",
    "1b09de1ac26648c7", "1e19e982f4ac097c", "1ecc5656024b01ae", "1ed341f9e80cea34", "1f6a837d36163184",
    "1ff7b06da87af062", "20ae33625b30af87", "20ee044d047cc4a6", "217b1f5ecaaf20c3", "21b58115684c0258",
    "21bcf284b41f83d8", "21c625c0c8bba751", "27dd756f3a2e8716", "28eb0df967c1c656", "2a2245f3b18a46eb",
    "2bb1c829e456964a", "2c4d1f061aa08817", "2c68642bc32fb28a", "2d1ac4074ef78f21", "2e55f7365303ec8f",
    "3085ccb81a7af0c1", "31e05eb75103b755", "31e559f3a4c4af97", "323b11cab6bbdb2e", "3305fc4ac3530145",
    "33145f3fc0faf3c8", "33333f3999e3c082", "356b6107d6ba1b39", "36e03d29adba1da3", "3b4171e397755a74",
    "3c59bb11d3ecab98", "3e595313f1a4c934", "3f23abea02547255", "41a31ec64e3a315b", "42e81a81a9721e81",
    "45508ddcc3b81853", "464c9bc4e669e5c7", "473864a3ba413136", "47a5997be618f5d6", "49daf018580ccaed",
    "4ac4c56d4096eac7", "4c33a807bf78e17e", "4cebb3486e9250e5", "4e634fde36b113ef", "520635e1b4f6a687",
    "535164278929ab99", "55ffb06e6343167f", "5626d4337a3afbd7", "563996b445ad62f8", "564541a53b2f108f",
    "5870956db7a07b8b", "59e4288005b50c1f", "5a6111f88b31eea6", "5ead3de5a65da0b0", "5ed73ea4df87a42b",
    "5ef6dd98017e12ee", "60a0affa2600bb34", "60fec2e58d01b4a1", "638de6c60cea0025", "646eec71ca6ab2ba",
    "6516949ffc1421bc", "65c138f360106a86", "671333eb51b76701", "67f5d9faf762326d", "6830c2f2bd439535",
    "6af2d81d29263ea5", "6b6871122b6847e8", "6d369e78fecbea8a", "6d5eacb6d5e51b42", "70fb9fabf8120299",
    "72ccaeec5a3d380f", "7783a13524c7ac7d", "78be01f2e8cd0e8e", "7afd97c79efe78b8", "7ba6c5de6e7b7528",
    "7ee7f5efdd4913bb", "83b3a8c0752ba722", "841a05b7e24ae97b", "84bc4c3105d15572", "875e2db12db3ae3c",
    "8a5a77c47156ff9a", "8b2c6597c6e395f5", "8d88aa2c14eadf74", "8db085726b9fe85f", "923fb060c5e377fc",
    "957dba5cd8c10836", "9703a96b28eb7068", "979d272f592abf3c", "97dbc3b141b42108", "9af1acdcf815dd73",
    "9cfa707caa63ae77", "9ebab960e75cf8ac", "9f24475603ce0aeb", "a086bfb386a1b3ab", "a08c4d02f51e334c",
    "a3b5ae82bc13fbac", "a444b847f447674d", "a56be35623bbd728", "a7eb7b4430091738", "a856db6e0030d2a8",
    "aa40d8d493736c17", "ac1b946ec6d0ab17", "ad404cfc397beb9d", "aec87b3981478bab", "af645ddc1b5252b6",
    "b24da8ff55d043da", "b4431ac888061f6f", "b7ecd8737b028bed", "b833863f00c7f04f", "b95efb821a862d73",
    "ba65c7b85cf7e684", "bbdae9c64f62e9da", "bc9ed22251303c05", "bd8cd1e23ea9daff", "bda197e6f113fd41",
    "be0424c26e639e7f", "c27ab0b5ef2e8981", "c2a883d0833a2764", "c2e3f68f70ba41db", "c33ca36c46347586",
    "c457ef8c6d6c366a", "c5e38b7f31c53c05", "c6712993c695b6d5", "c6c58cc561f6d745", "c7531117d35d4cec",
    "c9e6442a3ef29312", "ca97a5a729e4bb4a", "cf3caee50aa7b66c", "d3be40122057cc3c", "d6504f5e11bd66af",
    "d74a6f262dcbbf26", "d9a28db29c5d6e08", "da20ad6fab05a98e", "da2a89f21f6fa063", "db0da34d874cd5ca",
    "dbeed43b337b8e40", "dbfb0445883dcf8a", "dc3ea57711c8d27f", "dc8f519b5f6143b2", "dcec1f025f12cd46",
    "df2edcb0623083c1", "dfd9d2ba62c28f79", "e695c8c4dc67db86", "e7048a9e508ac738", "e93fb94d8e0e1e06",
    "e98056cd2408db03", "eb2dc7ce67a4ab37", "eff8809dd9d77239", "f022870f0cedf294", "f1a46bf900c7a3a3",
    "f4d5725565012894", "f7e100bb20cb5f71", "f7f0b0957b00da39", "f965b97b8e51a80b",
    # The only current supporting decision for each secondary uses a held primary.
    "539cd8b660dbc1a1", "cc08aa87d41f5530",
)

def disputed_hearing_target(alias: str) -> str:
    """Use the same predicate in the audience assignment and both release checks."""
    return (
        f"({alias}.relationship_type IN ('testified_representing', 'listed_affiliation_at_hearing', "
        f"'employed_by', 'fiduciary_of') AND ("
        f"({alias}.object_system = 'sam' AND {alias}.object_identifier IN ({_in(DISPUTED_HEARING_UEIS)})) "
        f"OR ({alias}.subject_system = 'ct_witness_appearance' "
        f"AND {alias}.subject_identifier IN ({_in(WITNESS_REVISION_HOLDS + REPRESENTATION_HOLDS)}))))"
    )


def relationship_episodes_guards() -> list[dict[str, Any]]:
    """Closed-list quality rules on answers/relationship-episodes."""
    checks = (
        ("end_kind", EPISODE_END_KINDS),
        ("date_precision", EPISODE_DATE_PRECISIONS),
        ("audience", AUDIENCES),
    )
    desc = "; ".join(f"{column} takes only {', '.join(values)}" for column, values in checks) + "."
    pred = " OR ".join(f"({column} IS NULL OR {column} NOT IN ({_in(values)}))" for column, values in checks)
    return [
        _rule(
            "guard:closed-list:relationship_episodes",
            f"relationship_episodes: {desc}",
            f"SELECT COUNT(*) AS violations FROM ${{object}} WHERE {pred}",
        ),
    ]


def relationship_guards() -> list[dict[str, Any]]:
    """The edge guards, as ODCS SQL quality rules on answers/projected-relationships.

    Each is linear or one hash join; none recurses. They read the recipe inputs
    entity_relationships, relationship_mentions, entity_identifiers, entity_judgements, people and
    organizations, and the projection itself (${object}).
    """
    rules: list[dict[str, Any]] = []
    rel_closed = (
        ("relationship_type", tuple(RELATIONSHIP_TYPES)),
        ("validity_basis", VALIDITY_BASES),
        ("assertion_basis", ASSERTION_BASES),
        ("audience", AUDIENCES),
        ("asserted_by", tuple(RELATIONSHIP_ASSERTERS)),
        ("subject_kind", ENTITY_KINDS),
        ("object_kind", ENTITY_KINDS),
    )
    rel_desc = "; ".join(f"{column} takes only {', '.join(values)}" for column, values in rel_closed) + "."
    rel_pred = " OR ".join(f"({column} IS NULL OR {column} NOT IN ({_in(values)}))" for column, values in rel_closed)
    rules.append(_rule(
        "guard:closed-list:entity_relationships",
        f"entity_relationships: {rel_desc}",
        f"SELECT COUNT(*) AS violations FROM entity_relationships WHERE {rel_pred}",
    ))
    # Endpoint systems are registered, each kind is its system's, each identifier fits its system's grammar.
    grammar = []
    for system in SYSTEM_DEFINITIONS:
        pattern = system_pattern(system)
        if pattern:
            for role in ("subject", "object"):
                grammar.append(f"({role}_system = '{system}' AND NOT regexp_like({role}_identifier, '{pattern.replace(chr(39), chr(39) * 2)}'))")
    for system in MENTION_SYSTEMS:
        for role in ("subject", "object"):
            grammar.append(f"({role}_system = '{system}' AND NOT regexp_like({role}_identifier, '{MENTION_IDENTIFIER_PATTERN}'))")
    kinds = ", ".join(f"('{system}', '{kind}')" for system, kind in SYSTEM_KINDS.items())
    rules.append(_rule(
        "guard:relationship-endpoint-registered",
        "Both endpoints name a registered identifier or mention system, carry that system's entity kind, and fit its grammar.",
        f"""
WITH kinds(system, kind) AS (VALUES {kinds})
SELECT
  (SELECT COUNT(*) FROM entity_relationships AS e
   LEFT JOIN kinds AS s ON s.system = e.subject_system AND s.kind = e.subject_kind
   LEFT JOIN kinds AS o ON o.system = e.object_system AND o.kind = e.object_kind
   WHERE s.system IS NULL OR o.system IS NULL)
  + (SELECT COUNT(*) FROM entity_relationships WHERE {' OR '.join(grammar)})
  AS violations
""",
    ))
    signatures = ", ".join(f"('{rtype}', '{subject}', '{obj}')" for rtype, (subjects, objects) in RELATIONSHIP_TYPES.items()
                           for subject in subjects for obj in objects)
    rules.append(_rule(
        "guard:relationship-signature",
        "Each edge's (type, subject system, object system) is one its type's signature allows; no judicial subject has a type outside official positions.",
        f"""
WITH sig(relationship_type, subject_system, object_system) AS (VALUES {signatures})
SELECT COUNT(*) AS violations FROM entity_relationships AS e
LEFT JOIN sig ON sig.relationship_type = e.relationship_type AND sig.subject_system = e.subject_system
  AND sig.object_system = e.object_system
WHERE sig.relationship_type IS NULL
""",
    ))
    asserter_tables = " ".join(f"WHEN '{asserter}' THEN '{table}'" for asserter, table in RELATIONSHIP_ASSERTERS.items()
                               if table is not None)
    namespaces = " ".join(f"WHEN '{asserter}' THEN '{ns}'" for asserter, ns in LOCATOR_NAMESPACES.items())
    rules.append(_rule(
        "guard:relationship-evidence",
        "Every edge carries its asserter, source digest and an evidence locator naming the asserter's own table in its publisher namespace (spicy-regs unless LOCATOR_NAMESPACES says otherwise; or a seed fixture's seed:<dataset>#<key>); method_version is method@version; the key and ID are their canonical forms (the ID re-derived from key, asserter and valid_from).",
        f"""
SELECT COUNT(*) AS violations FROM entity_relationships
WHERE asserted_by IS NULL OR source_sha256 IS NULL OR evidence_locator IS NULL OR TRIM(evidence_locator) = ''
   OR strpos(evidence_locator, chr(30)) > 0 OR strpos(evidence_locator, chr(31)) > 0
   OR method_version IS NULL OR NOT regexp_like(method_version, '{METHOD_VERSION_PATTERN}')
   OR NOT regexp_like(relationship_id, '{RELATIONSHIP_ID_PATTERN}')
   OR relationship_id <> 'rel-' || substr(encode(sha256(relationship_key || chr(31) || asserted_by || chr(31) || to_char(valid_from, '%Y-%m-%d')), 'hex'), 1, 16)
   OR relationship_key IS NULL OR relationship_key <> {_sql_key()}
   OR (asserted_by = 'seed:constructed' AND NOT regexp_like(evidence_locator, '{SEED_LOCATOR_PATTERN}'))
   OR (asserted_by <> 'seed:constructed' AND (NOT regexp_like(evidence_locator, '^' || CASE asserted_by {namespaces}
       ELSE '{DEFAULT_LOCATOR_NAMESPACE}' END || ':[a-z0-9_]+@sha256:[0-9a-f]{{64}}#.+$')
       OR {_LOCATOR_TABLE} <> CASE asserted_by {asserter_tables} END))
""",
    ))
    rules.append(_rule(
        "guard:relationship-dates",
        "Episodes have ordered dates and observations. Hearing placeholders cannot establish a year or current status. Normalized episodes carry valid ordinals, bases, precisions, and dated locators matching projected episode counts.",
        f"""
SELECT
  (SELECT COUNT(*) FROM entity_relationships
   WHERE valid_from IS NULL OR valid_from > valid_through OR first_observed_on > last_observed_on
      OR observation_count IS NULL OR observation_count < 1)
  + (SELECT COUNT(*) FROM relationship_episodes
     WHERE episode_ordinal IS NULL OR episode_ordinal < 1
        OR valid_from IS NULL OR valid_from > valid_through
        OR evidence_locator IS NULL OR TRIM(evidence_locator) = ''
        OR asserted_by IS NULL OR TRIM(asserted_by) = ''
        OR date_precision IS NULL
        OR date_precision NOT IN ({_in(EPISODE_DATE_PRECISIONS)})
        OR date_basis IS NULL OR TRIM(date_basis) = ''
        OR date_basis NOT IN ({_in(VALIDITY_BASES)})
        OR (relationship_type = 'testified_representing' AND date_precision = 'year'))
  + (SELECT COUNT(*) FROM ${{object}}
     WHERE valid_from IS NULL OR valid_from > valid_through OR date_precision IS NULL
        OR date_precision NOT IN ({_in(EPISODE_DATE_PRECISIONS)})
        OR episode_count IS NULL OR episode_count < 1
        OR (relationship_type = 'testified_representing'
            AND (date_precision = 'year' OR (date_precision = 'unknown' AND is_current))))
  + CASE WHEN COALESCE((SELECT SUM(episode_count) FROM ${{object}}), 0)
              <> (SELECT COUNT(*) FROM relationship_episodes) THEN 1 ELSE 0 END AS violations
""",
    ))
    rules.append(_rule(
        "guard:primary-key:entity_relationships",
        "entity_relationships holds one row per assertion episode (relationship_key, asserted_by, valid_from).",
        """
SELECT
  (SELECT COUNT(*) FROM (SELECT relationship_id FROM entity_relationships GROUP BY relationship_id HAVING COUNT(*) > 1) AS d)
  + (SELECT COUNT(*) FROM (SELECT relationship_key, asserted_by, valid_from FROM entity_relationships
       GROUP BY relationship_key, asserted_by, valid_from HAVING COUNT(*) > 1) AS d)
  AS violations
""",
    ))
    rules.append(_rule(
        "guard:relationship-mentions-recorded",
        "Every mention endpoint is recorded in source/relationship-mentions with its text; no mention is indexed as an entity identifier.",
        """
SELECT
  (SELECT COUNT(*) FROM (
     SELECT subject_system AS system, subject_identifier AS identifier FROM entity_relationships
     WHERE subject_system IN ('org_mention', 'person_mention')
     UNION ALL
     SELECT object_system, object_identifier FROM entity_relationships WHERE object_system IN ('org_mention', 'person_mention')
   ) AS m LEFT JOIN relationship_mentions AS r ON r.mention_system = m.system AND r.mention_identifier = m.identifier
   WHERE r.mention_identifier IS NULL)
  + (SELECT COUNT(*) FROM entity_identifiers WHERE source_system IN ('org_mention', 'person_mention'))
  AS violations
""",
    ))
    rules.append(_rule(
        "guard:relationship-mention-resolves-once",
        "A mention key resolves through current positive judgements to at most one entity.",
        f"""
WITH res AS (
  SELECT j.left_source_system AS system, j.left_source_identifier AS identifier, COALESCE(i.person_id, i.org_id) AS entity_id
  FROM entity_judgements AS j JOIN entity_identifiers AS i ON i.entity_kind = j.entity_kind
    AND i.source_system = j.right_source_system AND i.source_identifier = j.right_source_identifier
  WHERE j.retracted_at IS NULL AND j.judgement = 'positive' AND j.left_source_system IN ({_in(tuple(MENTION_SYSTEMS))})
  UNION ALL
  SELECT j.right_source_system, j.right_source_identifier, COALESCE(i.person_id, i.org_id)
  FROM entity_judgements AS j JOIN entity_identifiers AS i ON i.entity_kind = j.entity_kind
    AND i.source_system = j.left_source_system AND i.source_identifier = j.left_source_identifier
  WHERE j.retracted_at IS NULL AND j.judgement = 'positive' AND j.right_source_system IN ({_in(tuple(MENTION_SYSTEMS))})
)
SELECT COUNT(*) AS violations FROM (
  SELECT system, identifier FROM res GROUP BY system, identifier HAVING COUNT(DISTINCT entity_id) > 1
) AS clash
""",
    ))
    # Statutory wall, layer 3 (layers 1 and 2 are the source allowlist and the extraction filter in
    # spicyentities.relationships): no edge comes from a contribution record, and no FEC edge names a
    # private person by name.
    rules.append(_rule(
        "guard:no-contributor-edges",
        "No edge is asserted from a contribution record (52 U.S.C. 30111(a)(4)): no contribution asserter or locator table, and no FEC edge with a person-mention endpoint.",
        f"""
SELECT COUNT(*) AS violations FROM entity_relationships
WHERE {_like_any('asserted_by', ('%contribut%', '%receipt%', '%itcont%', '%indiv%', '%donor%', '%donation%', 'dime%'))}
   OR {_like_any(_LOCATOR_TABLE, CONTRIBUTION_TABLE_PATTERNS)}
   OR (asserted_by LIKE 'fec:%' AND (subject_system = 'person_mention' OR object_system = 'person_mention'))
""",
    ))
    rules.append(_rule(
        "guard:no-financial-disclosure-edges",
        "No edge is asserted from a financial disclosure (5 U.S.C. 13107): no locator names a disclosure table.",
        f"SELECT COUNT(*) AS violations FROM entity_relationships WHERE {_like_any(_LOCATOR_TABLE, DISCLOSURE_TABLE_PATTERNS)}",
    ))
    # Publication: an edge is never more public than either endpoint, in the linked table and the projection.
    # Narrow the index to the publishable edges' distinct endpoint keys and combine direct + mention
    # resolution into a single entity_identifiers/pub_entities pass + sequential UNION ALL branches so
    # DataFusion stays well within the 12 GiB fair pool at 22M+ organizations / 16M+ relationships.
    rules.append(_rule(
        "guard:relationship-audience",
        "A publishable edge, and a publishable projected edge, names only publishable entities and publishable identifiers at as_of (direct identifiers or mention resolutions).",
        f"""
WITH pub_entities AS (
  SELECT person_id AS entity_id FROM people WHERE audience = 'publishable'
  UNION ALL
  SELECT org_id AS entity_id FROM organizations WHERE audience = 'publishable'
),
pub_keys AS (
  SELECT subject_system AS source_system, subject_identifier AS source_identifier
  FROM entity_relationships WHERE audience = 'publishable'
  UNION
  SELECT object_system, object_identifier
  FROM entity_relationships WHERE audience = 'publishable'
),
mention_j AS (
  SELECT j.right_source_system AS source_system, j.right_source_identifier AS source_identifier,
    j.left_source_system AS other_system, j.left_source_identifier AS other_identifier
  FROM entity_judgements AS j
  WHERE j.retracted_at IS NULL AND j.judgement = 'positive'
    AND j.right_source_system IN ({_in(tuple(MENTION_SYSTEMS))})
  UNION ALL
  SELECT j.left_source_system, j.left_source_identifier, j.right_source_system, j.right_source_identifier
  FROM entity_judgements AS j
  WHERE j.retracted_at IS NULL AND j.judgement = 'positive'
    AND j.left_source_system IN ({_in(tuple(MENTION_SYSTEMS))})
),
key_targets AS (
  SELECT k.source_system AS key_system, k.source_identifier AS key_identifier,
         0 AS path_kind,
         k.source_system AS id_system, k.source_identifier AS id_identifier
  FROM pub_keys AS k
  UNION ALL
  SELECT m.source_system AS key_system, m.source_identifier AS key_identifier,
         1 AS path_kind,
         m.other_system AS id_system, m.other_identifier AS id_identifier
  FROM mention_j AS m
  JOIN pub_keys AS k ON k.source_system = m.source_system AND k.source_identifier = m.source_identifier
),
pub_endpoint AS (
  SELECT DISTINCT source_system, source_identifier FROM (
    SELECT t.key_system AS source_system, t.key_identifier AS source_identifier, t.path_kind
    FROM key_targets AS t
    JOIN entity_identifiers AS i ON i.source_system = t.id_system AND i.source_identifier = t.id_identifier
    LEFT JOIN entity_redirects AS r ON r.superseded_id = COALESCE(i.person_id, i.org_id)
    LEFT JOIN pub_entities AS pe ON pe.entity_id = COALESCE(r.current_id, COALESCE(i.person_id, i.org_id))
    WHERE {_valid_at("i", _AS_OF)}
    GROUP BY t.key_system, t.key_identifier, t.path_kind
    HAVING MIN(CASE WHEN pe.entity_id IS NOT NULL THEN 1 ELSE 0 END) = 1
       AND MIN(CASE WHEN i.audience = 'publishable' THEN 1 ELSE 0 END) = 1
  ) AS ok_paths
),
proj_entities AS (
  SELECT subject_entity_id AS entity_id FROM ${{object}} WHERE audience = 'publishable'
  UNION
  SELECT object_entity_id AS entity_id FROM ${{object}} WHERE audience = 'publishable'
)
SELECT SUM(v) AS violations FROM (
  SELECT COUNT(*) AS v
  FROM pub_keys AS k
  LEFT JOIN pub_endpoint AS p
    ON p.source_system = k.source_system AND p.source_identifier = k.source_identifier
  WHERE p.source_system IS NULL
  UNION ALL
  SELECT COUNT(*) AS v
  FROM proj_entities AS x
  LEFT JOIN pub_entities AS pe ON pe.entity_id = x.entity_id
  WHERE pe.entity_id IS NULL
) AS checks
""",
    ))
    # Publication policy (ss-abet): an edge, or a projected edge, is publishable only for a type the owner's
    # audience rule names (RELATIONSHIP_AUDIENCE_RULES) and only when both endpoints are publishable.
    allowed = (f"relationship_type NOT IN ({_in(tuple(RELATIONSHIP_AUDIENCE_RULES))})" if RELATIONSHIP_AUDIENCE_RULES
               else "TRUE")
    allowed_desc = ", ".join(sorted(RELATIONSHIP_AUDIENCE_RULES)) or "none"
    rules.append(_rule(
        "guard:relationship-audience-rule",
        f"No edge or projected edge is publishable unless an owner audience-rule record names its type (guards.RELATIONSHIP_AUDIENCE_RULES: {allowed_desc}).",
        f"""
SELECT
  (SELECT COUNT(*) FROM entity_relationships WHERE audience <> 'internal_evidence_only' AND {allowed})
  + (SELECT COUNT(*) FROM ${{object}} WHERE audience <> 'internal_evidence_only' AND {allowed})
  AS violations
""",
    ))
    rules.append(_rule(
        "guard:disputed-hearing-affiliations",
        "Keep changed appearances and disputed registration matches out of public hearing links and their projected evidence.",
        f"""
SELECT
  (SELECT COUNT(*) FROM entity_relationships e WHERE e.audience = 'publishable' AND {disputed_hearing_target("e")})
  + (SELECT COUNT(*) FROM ${{object}} p WHERE p.audience = 'publishable' AND {disputed_hearing_target("p")})
  AS violations
""",
    ))
    rules.append(_rule(
        "guard:relationship-self-loop",
        "No edge joins an endpoint, or after projection an entity, to itself, except an LDA self-filer (lobbies_for, role_detail in_house).",
        """
SELECT
  (SELECT COUNT(*) FROM entity_relationships
   WHERE subject_system = object_system AND subject_identifier = object_identifier)
  + (SELECT COUNT(*) FROM ${object}
     WHERE subject_entity_id = object_entity_id
       AND NOT (relationship_type = 'lobbies_for' AND COALESCE(role_detail, '') = 'in_house'))
  AS violations
""",
    ))
    # Wave 2 relationship guards (2A, 2B, 2C)
    catchalls = _in(tuple(sorted(EXCLUDED_CONGRESS_CATCHALL_MENTIONS)))
    rules.append(_rule(
        "guard:congress-catchall-excluded",
        "None of the five generic Congressional/branch catch-all LDA covered-office mentions may ever receive an unretracted positive judgement or resolve to any entity (including FEC PAC C00084749).",
        f"""
SELECT COUNT(*) AS violations FROM entity_judgements
WHERE retracted_at IS NULL AND judgement = 'positive'
  AND ((left_source_system = 'org_mention' AND left_source_identifier IN ({catchalls}))
    OR (right_source_system = 'org_mention' AND right_source_identifier IN ({catchalls})))
""",
    ))
    rules.append(_rule(
        "guard:sec-section16-private-10pct-internal",
        "Natural-person sec_person ten_percent_owner_of edges and sec_reporting_trust/family-vehicle edges MUST remain internal_evidence_only in both entity_relationships and projected_relationships, across both subject and object sides, even if the same person is a publishable officer/director elsewhere or the trust redirected.",
        """
WITH trust_seed AS (
  SELECT org_id
  FROM organizations
  WHERE org_kind = 'sec_reporting_trust'
),
trust_orgs AS (
  SELECT org_id FROM trust_seed
  UNION
  SELECT COALESCE(r.current_id, s.org_id) AS org_id
  FROM entity_redirects AS r
  RIGHT JOIN trust_seed AS s ON r.superseded_id = s.org_id
  UNION
  SELECT r.superseded_id AS org_id
  FROM entity_redirects AS r
  JOIN trust_seed AS s ON r.current_id = s.org_id
),
trust_all_orgs AS (
  SELECT org_id, 'organization' AS want_kind FROM trust_orgs
  UNION
  SELECT r.superseded_id AS org_id, 'organization' AS want_kind
  FROM entity_redirects AS r
  JOIN trust_orgs AS t ON r.current_id = t.org_id
),
trust_ids AS (
  SELECT DISTINCT i.source_system, i.source_identifier
  FROM trust_all_orgs AS t
  JOIN entity_identifiers AS i ON i.org_id = t.org_id
  WHERE i.entity_kind = t.want_kind
)
SELECT
  (SELECT COUNT(*) FROM entity_relationships AS e
   WHERE COALESCE(e.audience, '') <> 'internal_evidence_only'
     AND ((e.relationship_type = 'ten_percent_owner_of' AND e.subject_system = 'sec_person')
       OR EXISTS (SELECT 1 FROM trust_ids AS st
                  WHERE st.source_system = e.subject_system AND st.source_identifier = e.subject_identifier)
       OR EXISTS (SELECT 1 FROM trust_ids AS ot
                  WHERE ot.source_system = e.object_system AND ot.source_identifier = e.object_identifier)))
  + (SELECT COUNT(*) FROM ${object} AS p
     WHERE COALESCE(p.audience, '') <> 'internal_evidence_only'
       AND ((p.relationship_type = 'ten_percent_owner_of' AND p.subject_system = 'sec_person')
         OR EXISTS (SELECT 1 FROM trust_orgs AS pst WHERE pst.org_id = p.subject_entity_id)
         OR EXISTS (SELECT 1 FROM trust_orgs AS pot WHERE pot.org_id = p.object_entity_id)))
  AS violations
""",
    ))
    rules.append(_rule(
        "guard:no-judicial-private-boards",
        "Daniel Anderl Judicial Security Act: judicial people (fjc, courtlistener_person, scdb_justice, or primary_role judge/non_article_iii_judge, across any co-held identifier or redirect) cannot appear as subjects on nonprofit_officer_or_director_of or political_org_director_of edges in entity_relationships or projected_relationships.",
        """
WITH judicial_people AS (
  SELECT COALESCE(r.current_id, p.person_id) AS person_id
  FROM people AS p
  LEFT JOIN entity_redirects AS r ON r.superseded_id = p.person_id
  WHERE p.primary_role IN ('judge', 'non_article_iii_judge')
  UNION
  SELECT p.person_id AS person_id
  FROM people AS p
  WHERE p.primary_role IN ('judge', 'non_article_iii_judge')
  UNION
  SELECT COALESCE(r.current_id, i.person_id) AS person_id
  FROM entity_identifiers AS i
  LEFT JOIN entity_redirects AS r ON r.superseded_id = i.person_id
  WHERE i.entity_kind = 'person'
    AND i.person_id IS NOT NULL
    AND i.source_system IN ('fjc', 'courtlistener_person', 'scdb_justice')
  UNION
  SELECT i.person_id AS person_id
  FROM entity_identifiers AS i
  WHERE i.entity_kind = 'person'
    AND i.person_id IS NOT NULL
    AND i.source_system IN ('fjc', 'courtlistener_person', 'scdb_justice')
)
SELECT
  (SELECT COUNT(*) FROM entity_relationships AS e
   LEFT JOIN entity_identifiers AS si
     ON si.entity_kind = 'person'
    AND si.source_system = e.subject_system
    AND si.source_identifier = e.subject_identifier
   LEFT JOIN entity_redirects AS sr
     ON sr.superseded_id = si.person_id
   LEFT JOIN judicial_people AS jp_cur
     ON jp_cur.person_id = COALESCE(sr.current_id, si.person_id)
   LEFT JOIN judicial_people AS jp_raw
     ON jp_raw.person_id = si.person_id
   WHERE e.relationship_type IN ('nonprofit_officer_or_director_of', 'political_org_director_of')
     AND (e.subject_system IN ('fjc', 'courtlistener_person', 'scdb_justice')
       OR jp_cur.person_id IS NOT NULL
       OR jp_raw.person_id IS NOT NULL))
  + (SELECT COUNT(*) FROM ${object} AS p
     LEFT JOIN judicial_people AS jp
       ON jp.person_id = p.subject_entity_id
     WHERE p.relationship_type IN ('nonprofit_officer_or_director_of', 'political_org_director_of')
       AND (p.subject_system IN ('fjc', 'courtlistener_person', 'scdb_justice')
         OR jp.person_id IS NOT NULL))
  AS violations
""",
    ))
    rules.append(_rule(
        "guard:sam-exclusions-no-individuals",
        "No SAM exclusion edge or identifier may publish a natural-person Individual debarment.",
        """
SELECT COUNT(*) AS violations FROM entity_relationships
WHERE relationship_type = 'excluded_by_agency'
  AND (subject_kind <> 'organization' OR subject_system NOT IN ('sam', 'sam_exclusion_id'))
""",
    ))
    # Wave 3 relationship guards (3A, 3B, 3C, 3D)
    rules.append(_rule(
        "guard:cms-pac-id-10-digits-relationships",
        "Every cms_pac_id endpoint on entity_relationships is a 10-digit zero-padded numeric string and never 0000000000.",
        """
SELECT COUNT(*) AS violations FROM entity_relationships
WHERE (subject_system = 'cms_pac_id'
       AND (NOT regexp_like(COALESCE(subject_identifier, ''), '^[0-9]{10}$') OR subject_identifier = '0000000000'))
   OR (object_system = 'cms_pac_id'
       AND (NOT regexp_like(COALESCE(object_identifier, ''), '^[0-9]{10}$') OR object_identifier = '0000000000'))
""",
    ))
    rules.append(_rule(
        "guard:cms-individual-owners-internal",
        "CMS individual owners (TYPE - OWNER = 'I') and clinicians are never minted on cms_pac_id/npi and never appear on non-internal CMS edges in entity_relationships or projected_relationships (${object}), including after 1-hop entity_redirects.",
        r"""
WITH person_resolved_ids AS (
  SELECT DISTINCT i.source_system, i.source_identifier
  FROM entity_redirects AS r
  RIGHT JOIN entity_identifiers AS i
    ON r.superseded_id = COALESCE(i.person_id, i.org_id)
  WHERE COALESCE(r.current_id, COALESCE(i.person_id, i.org_id, '')) LIKE 'person:%'
     OR COALESCE(r.current_id, COALESCE(i.person_id, i.org_id, '')) LIKE 'ref_person:%'
)
SELECT
  (SELECT COUNT(*) FROM entity_identifiers
   WHERE source_system IN ('cms_pac_id', 'npi') AND entity_kind <> 'organization')
  + (SELECT COUNT(*) FROM entity_relationships AS e
     LEFT JOIN person_resolved_ids AS sp
       ON sp.source_system = e.subject_system AND sp.source_identifier = e.subject_identifier
     LEFT JOIN person_resolved_ids AS op
       ON op.source_system = e.object_system AND op.source_identifier = e.object_identifier
     WHERE (e.asserted_by IN ('cms:pecos-ownership', 'cms:pecos-chow', 'cms:ma-plan-parents')
            OR e.relationship_type LIKE 'cms_%')
       AND COALESCE(e.audience, '') <> 'internal_evidence_only'
       AND (e.subject_kind <> 'organization'
            OR e.object_kind <> 'organization'
            OR regexp_like(lower(COALESCE(e.evidence_locator, '')), '"type_owner"\s*:\s*"i"|individual_owner_withheld')
            OR sp.source_identifier IS NOT NULL
            OR op.source_identifier IS NOT NULL))
  + (SELECT COUNT(*) FROM ${object} AS p
     WHERE (p.asserted_by IN ('cms:pecos-ownership', 'cms:pecos-chow', 'cms:ma-plan-parents')
            OR p.relationship_type LIKE 'cms_%')
       AND COALESCE(p.audience, '') <> 'internal_evidence_only'
       AND (COALESCE(p.subject_entity_id, '') LIKE 'person:%'
            OR COALESCE(p.subject_entity_id, '') LIKE 'ref_person:%'
            OR COALESCE(p.object_entity_id, '') LIKE 'person:%'
            OR COALESCE(p.object_entity_id, '') LIKE 'ref_person:%'))
  AS violations
""",
    ))
    rules.append(_rule(
        "guard:gleif-no-repex-edges",
        "Reporting exceptions (repex) are strictly audit-only and must never emit corporate parent edges in entity_relationships or projected_relationships.",
        """
SELECT
  (SELECT COUNT(*) FROM entity_relationships
   WHERE lower(COALESCE(asserted_by, '')) LIKE '%repex%'
      OR ((lower(COALESCE(asserted_by, '')) LIKE '%gleif%'
           OR lower(COALESCE(evidence_locator, '')) LIKE '%gleif%')
          AND lower(COALESCE(evidence_locator, '')) LIKE '%repex%'))
  + (SELECT COUNT(*) FROM ${object}
     WHERE lower(COALESCE(asserted_by, '')) LIKE '%repex%')
  AS violations
""",
    ))
    rules.append(_rule(
        "guard:pudl-no-eia-bleed",
        "Catalyst PUDL SEC Exhibit 21 must never import quarantined EIA/FERC fuzzy utility linkages or link meta group inc with Cubico USA across entity_relationships or projected_relationships.",
        """
WITH meta_cubico_orgs AS (
  SELECT org_id, canonical_name
  FROM organizations
  WHERE lower(COALESCE(canonical_name, '')) LIKE '%meta group%'
     OR lower(COALESCE(canonical_name, '')) LIKE '%cubico usa%'
),
meta_cubico_ids AS (
  SELECT i.source_system, i.source_identifier, o.canonical_name
  FROM meta_cubico_orgs AS o
  JOIN entity_identifiers AS i ON i.org_id = o.org_id
  WHERE i.entity_kind = 'organization'
)
SELECT
  (SELECT COUNT(*) FROM entity_relationships AS e
   LEFT JOIN meta_cubico_ids AS so
     ON so.source_system = e.subject_system AND so.source_identifier = e.subject_identifier
   LEFT JOIN relationship_mentions AS sm
     ON sm.mention_system = e.subject_system AND sm.mention_identifier = e.subject_identifier
   LEFT JOIN meta_cubico_ids AS oo
     ON oo.source_system = e.object_system AND oo.source_identifier = e.object_identifier
   LEFT JOIN relationship_mentions AS om
     ON om.mention_system = e.object_system AND om.mention_identifier = e.object_identifier
   WHERE e.asserted_by = 'sec:pudl-exhibit21'
     AND (lower(COALESCE(e.subject_system, '')) LIKE '%eia%'
       OR lower(COALESCE(e.subject_system, '')) LIKE '%ferc%'
       OR lower(COALESCE(e.object_system, '')) LIKE '%eia%'
       OR lower(COALESCE(e.object_system, '')) LIKE '%ferc%'
       OR lower(COALESCE(e.evidence_locator, '')) LIKE '%_eia%'
       OR lower(COALESCE(e.evidence_locator, '')) LIKE '%eia_%'
       OR lower(COALESCE(e.evidence_locator, '')) LIKE '%_ferc%'
       OR lower(COALESCE(e.evidence_locator, '')) LIKE '%ferc_%'
       OR (lower(COALESCE(so.canonical_name, sm.mention_text, '')) LIKE '%meta group%'
           AND lower(COALESCE(oo.canonical_name, om.mention_text, '')) LIKE '%cubico usa%')
       OR (lower(COALESCE(so.canonical_name, sm.mention_text, '')) LIKE '%cubico usa%'
           AND lower(COALESCE(oo.canonical_name, om.mention_text, '')) LIKE '%meta group%')))
  + (SELECT COUNT(*) FROM ${object} AS p
     LEFT JOIN meta_cubico_orgs AS so ON so.org_id = p.subject_entity_id
     LEFT JOIN relationship_mentions AS sm
       ON sm.mention_system = p.subject_system AND sm.mention_identifier = p.subject_identifier
     LEFT JOIN meta_cubico_orgs AS oo ON oo.org_id = p.object_entity_id
     LEFT JOIN relationship_mentions AS om
       ON om.mention_system = p.object_system AND om.mention_identifier = p.object_identifier
     WHERE lower(COALESCE(p.asserted_by, '')) LIKE '%sec:pudl-exhibit21%'
       AND (lower(COALESCE(p.subject_system, '')) LIKE '%eia%'
         OR lower(COALESCE(p.subject_system, '')) LIKE '%ferc%'
         OR lower(COALESCE(p.object_system, '')) LIKE '%eia%'
         OR lower(COALESCE(p.object_system, '')) LIKE '%ferc%'
         OR (lower(COALESCE(so.canonical_name, sm.mention_text, '')) LIKE '%meta group%'
             AND lower(COALESCE(oo.canonical_name, om.mention_text, '')) LIKE '%cubico usa%')
         OR (lower(COALESCE(so.canonical_name, sm.mention_text, '')) LIKE '%cubico usa%'
             AND lower(COALESCE(oo.canonical_name, om.mention_text, '')) LIKE '%meta group%')))
  AS violations
""",
    ))
    rules.append(_rule(
        "guard:alpha-icon-derived-isolated",
        "Derived alpha-ICON ultimate_controller rows and derived ownership assertions must live strictly in derived_ultimate_controllers.parquet and never enter entity_relationships or projected_relationships.",
        """
SELECT
  (SELECT COUNT(*) FROM entity_relationships
   WHERE relationship_type = 'ultimate_controller'
      OR lower(COALESCE(method_version, '')) LIKE 'alpha-icon%'
      OR lower(COALESCE(asserted_by, '')) LIKE '%alpha-icon%'
      OR lower(COALESCE(evidence_locator, '')) LIKE '%alpha_icon%'
      OR lower(COALESCE(evidence_locator, '')) LIKE '%ultimate_controllers%'
      OR (assertion_basis = 'derived'
          AND relationship_type IN (
            'ultimate_parent',
            'gleif_direct_parent',
            'gleif_ultimate_parent',
            'pudl_ex21_subsidiary_of',
            'cms_direct_owner_of',
            'sec_adv_direct_owner_of',
            'controlled_by_exempt_org',
            'bank_holding_subsidiary_of',
            'telecom_holding_subsidiary_of'
          )))
  + (SELECT COUNT(*) FROM ${object}
     WHERE relationship_type = 'ultimate_controller'
        OR lower(COALESCE(asserted_by, '')) LIKE '%alpha-icon%')
  AS violations
""",
    ))
    rules.append(_rule(
        "guard:sec-adv-individuals-internal",
        "Natural-person Form ADV Schedule A/B owners (DE/FE/I = 'I') must remain strictly internal_evidence_only across both entity_relationships and projected_relationships (${object}), including 1-hop entity_redirects to people.",
        """
WITH person_ids AS (
  SELECT person_id AS entity_id FROM people
  UNION
  SELECT superseded_id AS entity_id FROM entity_redirects
  WHERE (entity_kind = 'person' AND COALESCE(reason, '') <> 'rekinded')
     OR current_id IN (SELECT person_id FROM people)
),
person_resolved_ids AS (
  SELECT DISTINCT i.source_system, i.source_identifier
  FROM person_ids AS pid
  JOIN (
    SELECT i.source_system, i.source_identifier, COALESCE(r.current_id, i.person_id, i.org_id) AS resolved_id
    FROM entity_redirects AS r
    RIGHT JOIN entity_identifiers AS i ON r.superseded_id = COALESCE(i.person_id, i.org_id)
  ) AS i ON i.resolved_id = pid.entity_id
)
SELECT
  (SELECT COUNT(*) FROM entity_relationships AS e
   LEFT JOIN person_resolved_ids AS sp
     ON sp.source_system = e.subject_system AND sp.source_identifier = e.subject_identifier
   LEFT JOIN person_resolved_ids AS op
     ON op.source_system = e.object_system AND op.source_identifier = e.object_identifier
   WHERE lower(COALESCE(e.asserted_by, '')) LIKE '%sec:foia-adv-schedule-ab%'
     AND COALESCE(e.audience, '') <> 'internal_evidence_only'
     AND (e.subject_kind = 'person' OR e.object_kind = 'person'
       OR sp.source_identifier IS NOT NULL OR op.source_identifier IS NOT NULL))
  + (SELECT COUNT(*) FROM ${object} AS p
     LEFT JOIN entity_redirects AS psr ON psr.superseded_id = p.subject_entity_id
     LEFT JOIN person_ids AS sp ON sp.entity_id = COALESCE(psr.current_id, p.subject_entity_id)
     LEFT JOIN entity_redirects AS por ON por.superseded_id = p.object_entity_id
     LEFT JOIN person_ids AS op ON op.entity_id = COALESCE(por.current_id, p.object_entity_id)
     WHERE lower(COALESCE(p.asserted_by, '')) LIKE '%sec:foia-adv-schedule-ab%'
       AND COALESCE(p.audience, '') <> 'internal_evidence_only'
       AND (p.subject_kind = 'person' OR p.object_kind = 'person'
         OR sp.entity_id IS NOT NULL OR op.entity_id IS NOT NULL))
  AS violations
""",
    ))
    rules.append(_rule(
        "guard:sec-formd-relatedpersons-internal",
        "SEC Form D RELATEDPERSONS must remain strictly internal_evidence_only across both entity_relationships and projected_relationships (${object}), catching relatedperson, related_person, formd_rp, and sec-formd-rp: markers.",
        """
WITH formd_rp_edges AS (
  SELECT relationship_key FROM entity_relationships
  WHERE lower(COALESCE(evidence_locator, '')) LIKE '%relatedperson%'
     OR lower(COALESCE(evidence_locator, '')) LIKE '%related_person%'
     OR lower(COALESCE(evidence_locator, '')) LIKE '%formd_rp%'
     OR lower(COALESCE(evidence_locator, '')) LIKE '%sec-formd-rp:%'
     OR lower(COALESCE(subject_identifier, '')) LIKE 'sec-formd-rp:%'
     OR lower(COALESCE(object_identifier, '')) LIKE 'sec-formd-rp:%'
     OR lower(COALESCE(role_detail, '')) LIKE '%related_person%'
     OR lower(COALESCE(role_detail, '')) LIKE '%relatedperson%'
)
SELECT
  (SELECT COUNT(*) FROM entity_relationships AS e
   WHERE COALESCE(e.audience, '') <> 'internal_evidence_only'
     AND (lower(COALESCE(e.evidence_locator, '')) LIKE '%relatedperson%'
       OR lower(COALESCE(e.evidence_locator, '')) LIKE '%related_person%'
       OR lower(COALESCE(e.evidence_locator, '')) LIKE '%formd_rp%'
       OR lower(COALESCE(e.evidence_locator, '')) LIKE '%sec-formd-rp:%'
       OR lower(COALESCE(e.subject_identifier, '')) LIKE 'sec-formd-rp:%'
       OR lower(COALESCE(e.object_identifier, '')) LIKE 'sec-formd-rp:%'
       OR lower(COALESCE(e.role_detail, '')) LIKE '%related_person%'
       OR lower(COALESCE(e.role_detail, '')) LIKE '%relatedperson%'))
  + (SELECT COUNT(*) FROM ${object} AS p
     LEFT JOIN formd_rp_edges AS f ON f.relationship_key = p.relationship_key
     WHERE COALESCE(p.audience, '') <> 'internal_evidence_only'
       AND (f.relationship_key IS NOT NULL
         OR lower(COALESCE(p.subject_identifier, '')) LIKE 'sec-formd-rp:%'
         OR lower(COALESCE(p.object_identifier, '')) LIKE 'sec-formd-rp:%'
         OR lower(COALESCE(p.subject_entity_id, '')) LIKE '%sec-formd-rp:%'
         OR lower(COALESCE(p.object_entity_id, '')) LIKE '%sec-formd-rp:%'
         OR lower(COALESCE(p.role_detail, '')) LIKE '%related_person%'
         OR lower(COALESCE(p.role_detail, '')) LIKE '%relatedperson%'))
  AS violations
""",
    ))
    rules.append(_rule(
        "guard:opm-plum-no-uncorroborated-sc-publish",
        "Uncorroborated Schedule C (SC) appointees must never be published in entity_relationships or projected_relationships as newly minted opm_plum_appointee entities.",
        """
SELECT
  (SELECT COUNT(*) FROM entity_relationships
   WHERE asserted_by = 'opm:plum-book'
     AND subject_system = 'opm_plum_appointee'
     AND role_detail LIKE '%[SC]%'
     AND COALESCE(audience, '') <> 'internal_evidence_only')
  + (SELECT COUNT(*) FROM ${object}
     WHERE lower(COALESCE(asserted_by, '')) LIKE '%opm:plum-book%'
       AND subject_system = 'opm_plum_appointee'
       AND role_detail LIKE '%[SC]%'
       AND COALESCE(audience, '') <> 'internal_evidence_only')
  AS violations
""",
    ))
    # Wave 4A relationship guard (zero review_queue dependency; seed-projections batch)
    rules.append(_rule(
        "guard:state-charter-no-private-individuals-relationships",
        "State business charter relationships must never reference or resolve (including 1-hop entity_redirects and multi-asserter projected_relationships) to natural persons across entity_relationships or ${object} (seed-projections batch; zero review_queue dependency).",
        """
WITH person_resolved_ids AS (
  SELECT DISTINCT i.source_system, i.source_identifier
  FROM entity_redirects AS r
  RIGHT JOIN entity_identifiers AS i
    ON r.superseded_id = COALESCE(i.org_id, i.person_id)
  WHERE COALESCE(r.current_id, i.org_id, i.person_id, '') LIKE 'person:%'
     OR COALESCE(r.current_id, i.org_id, i.person_id, '') LIKE 'ref_person:%'
)
SELECT
  (SELECT COUNT(*) FROM entity_relationships AS e
   LEFT JOIN person_resolved_ids AS sp
     ON sp.source_system = e.subject_system AND sp.source_identifier = e.subject_identifier
   LEFT JOIN person_resolved_ids AS op
     ON op.source_system = e.object_system AND op.source_identifier = e.object_identifier
   WHERE (lower(COALESCE(e.asserted_by, '')) LIKE '%state-charter:%'
       OR e.subject_system = 'state_charter'
       OR e.object_system = 'state_charter')
     AND (e.subject_kind <> 'organization'
       OR e.object_kind <> 'organization'
       OR sp.source_identifier IS NOT NULL
       OR op.source_identifier IS NOT NULL))
  + (SELECT COUNT(*) FROM ${object} AS p
     WHERE (lower(COALESCE(p.asserted_by, '')) LIKE '%state-charter:%'
         OR p.subject_system = 'state_charter'
         OR p.object_system = 'state_charter')
       AND (p.subject_kind <> 'organization'
         OR p.object_kind <> 'organization'
         OR COALESCE(p.subject_entity_id, '') LIKE 'person:%'
         OR COALESCE(p.subject_entity_id, '') LIKE 'ref_person:%'
         OR COALESCE(p.object_entity_id, '') LIKE 'person:%'
         OR COALESCE(p.object_entity_id, '') LIKE 'ref_person:%'))
  AS violations
""",
    ))
    return rules
