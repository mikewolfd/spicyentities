"""The E3 review-queue class rulings (queue-pass/SHEETS.md, all fifteen approved by the owner on 2026-12-05).

Every `linked/review-queue` row carries the ruling that decided it: `disposition` is `closed` (the ruling settled
it: landed, negative, rejected, no information, or a standing guard) or `held` (it waits, under a named hold).
Closed rows stay in the queue as the record of how they were settled; only held rows are open work. The code
that lands a ruling's consequence (an identifier, a judgement, an edge) marks the rows it settled with that
ruling's id; every other row takes its category's ruling here. A category no ruling covers refuses the build, so
a new queue category cannot ship undecided.
"""

from __future__ import annotations

from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from datetime import UTC, date, datetime
from typing import Any

RULED_AT = datetime(2026, 12, 5, 12, 0, tzinfo=UTC)  # the owner's approval of the sheet (OWNER-BATCH.md, E3)
SHEET = "queue-pass/SHEETS.md"
DISPOSITIONS = ("closed", "held")


@dataclass(frozen=True, slots=True)
class Ruling:
    section: int
    disposition: str  # closed | held
    text: str


# Ruling ids are `e3-s<section>-<rule>`; the text is the sheet's recommended class ruling, as approved.
RULINGS: Mapping[str, Ruling] = {
    # 1 LEI flags
    "e3-s1-lapsed-landed": Ruling(1, "closed", "LAPSED LEI landed at E2 with lei_registration_status=LAPSED"),
    "e3-s1-retired-landed": Ruling(1, "closed", "RETIRED LEI landed end-dated (approved retired-LEI rule; CIK padded)"),
    "e3-s1-issued-landed": Ruling(1, "closed", "ISSUED LEI with NULL entity status landed"),
    "e3-s1-validated-as-held": Ruling(1, "held", "validatedAs disagrees with registeredAs: held until the CIK side exists"),
    # 2 connected-organization name matches
    "e3-s2-a-landed": Ruling(2, "closed", "multi-word exactly-one-label match accepted: the mention resolves by an E5 positive"),
    "e3-s2-a-cycle-held": Ruling(2, "held", "committee target's cycles do not overlap the cycles the source named"),
    "e3-s2-b-self-reference": Ruling(2, "closed", "self-reference: the committee names itself; no information, no edge"),
    "e3-s2-c-surname-negative": Ruling(2, "closed", "one-word surname matched to an IPEDS school: negative"),
    "e3-s2-d-one-word-held": Ruling(2, "held", "one-word name: may be a sole proprietor (statutory wall); read individually"),
    # 3 relationship source conflicts
    "e3-s3-profile-current": Ruling(3, "closed", "both parents kept as dated edges; the recipient profile is current"),
    "e3-s3-same-name-reconciler": Ruling(3, "held", "same-name parent: an identity duplicate for the reconciler (ACQ-RL5 decision 3)"),
    "e3-s3-candidate-master-wins": Ruling(3, "closed", "the candidate master's principal committee is principal; others stay linked"),
    "e3-s3-no-candidate-master-held": Ruling(3, "held", "no candidate-master claim to decide the principal committee"),
    # 4 LDA termination anomalies
    "e3-s4-new-episode": Ruling(4, "closed", "a filing period more than one quarter after the termination opens a new episode"),
    "e3-s4-keep-stated-date": Ruling(4, "closed", "late or trailing report: the stated termination date stands"),
    "e3-s4-gap-held": Ruling(4, "held", "termination report more than a year after the stated date: likely a typo, read individually"),
    "e3-s4-no-episode-held": Ruling(4, "held", "termination precedes the first period: no episode, read individually"),
    "e3-s4-future-typo-clamped": Ruling(
        4,
        "closed",
        "Upstream LDA termination_date exceeds as_of + 1 year (typo, e.g. 3014-06-30): clamped to "
        "GREATEST(valid_from, COALESCE(last_observed_on, valid_from)) with raw date preserved in evidence_locator",
    ),
    # 5 SEC 'other' insider roles
    "e3-s5-other-role-landed": Ruling(5, "closed", "self-describing 'other' role landed verbatim as insider_other_role_of"),
    "e3-s5-former-role-landed": Ruling(5, "closed", "former or ceased role landed end-dated at last-seen (not assumed open)"),
    "e3-s5-pointer-held": Ruling(5, "held", "pointer or blank role text: the meaning is in remarks the build does not carry"),
    "e3-s5-no-period-held": Ruling(5, "held", "no usable period of report"),
    # 6 shared OPEIDs (contract change: opeid multiple, never a merge key)
    "e3-s6-shared-attribute": Ruling(6, "closed", "shared OPEID attached as a participation attribute on every UnitID; never a merge key"),
    # 7 UnitID reuse
    "e3-s7-ownership-change": Ruling(7, "closed", "not a re-issue: same campus, ownership changed (one city and state in every HD year)"),
    "e3-s7-state-gate-held": Ruling(7, "held", "the campus's city or state changed across HD years (the landing gate): read for a re-issue"),
    "e3-s7-merge-target-held": Ruling(7, "held", "IPEDS names a combine target the directory lacks, or a self-cycle"),
    # 8 SEC owner kind (contract change: re-kind by retire + redirect + mint; Wave 2 ss-szz0 fail-closed triage)
    "e3-s8-rekinded": Ruling(8, "closed", "an organization minted as a person: re-kinded (person retired, redirected, organization minted)"),
    "e3-s8-person-confirmed": Ruling(8, "closed", "a personal name the marker rule flagged: confirmed a person"),
    "e3-s8-corp-landed": Ruling(8, "closed", "ambiguous SEC reporting owner verified as an institutional corporate organization (Section 6 Open Decision #1, 2026-12-08): landed as publishable sec_registrant"),
    "e3-s8-trust-landed": Ruling(8, "closed", "ambiguous SEC reporting owner verified as a trust, GRAT, estate, or family vehicle (Section 6 Open Decision #1, 2026-12-08): landed strictly as internal_evidence_only sec_reporting_trust"),
    "e3-s8-slash-person-landed": Ruling(8, "closed", "ambiguous SEC reporting owner with a natural-person /ST/ state suffix (Section 6 Open Decision #1, 2026-12-08): landed strictly as internal_evidence_only sec_person"),
    "e3-s8-owner-kind-held": Ruling(8, "held", "owner kind undecided: ss-q1o3; a trust or GRAT is never linked to individuals in its title"),
    # 9 DIME
    # The sheet's "different surname: negative" (49) is not applied: one rid in each ticket group is the candidate, so
    # negating every rid is wrong for that one (the merge guard refused cand219231 ~ H4NH02399). Held for the owner.
    "e3-s9-different-surname-stopped": Ruling(9, "held", "different surnames under one FEC id: a ticket id, but one rid is the candidate; LAND-3 stopped the class negative, owner to re-rule"),
    "e3-s9-same-surname-held": Ruling(9, "held", "same surname under several rids: first-name and cycle check first"),
    "e3-s9-individual-held": Ruling(9, "held", "shared ICPSR or rid conflict: individual read"),
    "e3-s9-standing-guard": Ruling(9, "closed", "owner-decided mixed record: a standing guard, off the open count"),
    # 10 committees
    "e3-s10-era-heading": Ruling(10, "closed", "LCNAF era heading landed on the one committee entity, era-dated"),
    "e3-s10-gov-b-held": Ruling(10, "held", "GOV-B committee review item: ss-6vtc"),
    # 11 upstream holds
    "e3-s11-wikidata-rejected": Ruling(11, "closed", "Wikidata deprecated or malformed the value: rejected (negative)"),
    "e3-s11-upstream-held": Ruling(11, "held", "upstream defect with no class answer (blank name, retired bioguide)"),
    # 12 courts
    "e3-s12-seat-prefix-landed": Ruling(12, "closed", "FJC label accepted on the seat prefix"),
    "e3-s12-court-held": Ruling(12, "held", "court mapping item: ss-6vtc"),
    # 13 crosswalk conflicts
    "e3-s13-malformed-rejected": Ruling(13, "closed", "malformed upstream value: rejected (negative)"),
    "e3-s13-standing-guard": Ruling(13, "closed", "owner-decided merge artifact: a standing guard, off the open count"),
    "e3-s13-held": Ruling(13, "held", "crosswalk conflict: individual read"),
    # 14 agencies
    # Settled by owner decision D (G2-Q2): the walk replaced the hold. No landing path emits it any more; it names
    # the two SETTLED_RECORDS below, kept as the record of that settlement.
    "e3-s14-succession-walk": Ruling(14, "closed", "decided: walk the succession events (owner decision D, G2-Q2)"),
    "e3-s14-dual-code-landed": Ruling(14, "closed", "both regulations.gov codes landed (regulations_gov_agency multiple)"),
    "e3-s14-lcnaf-held": Ruling(14, "held", "agency LCNAF outside the mechanical basis: individual G2 decision"),
    # Owner notes outside the sheet (section 0): an upstream data error the owner recorded (ss-scgs, Heffernan).
    "owner-upstream-data-error": Ruling(0, "closed", "owner-recorded upstream data error: a standing note, never imported"),
    # Witness bridge S1 (owner, 2026-12-05, OWNER-BATCH "Witness rule ratification"): the owner ratified
    # person-identity-review/1 (AUDIT-20, 20/20 same) and deferred witness entity minting. A positive lands only when
    # both its sides sit on one entity, so the ratified pairs waited, held, until entities existed (seed-v24, v25).
    # Owner ruling 3 (2026-12-06, mint on demand) settled them: witnesses.py mints one person per ratified component
    # and closes each row it landed under owner-witness-ratified-minted. The held ruling names no row now; it stays
    # so the generations that shipped it remain explicable.
    "owner-witness-ratified-minted": Ruling(0, "closed", "ratified spicy-regs decision (person-identity-review/1, owner 2026-12-05): landed as a positive by owner:rule-ratification@2026-12-05 on the person minted for its ratified component (mint on demand, owner 2026-12-06)"),
    "owner-witness-v2-ratified-minted": Ruling(0, "closed", "ratified spicy-regs quarantined-pair recovery (person-identity-review/2, Section 6 Open Decision #2, owner 2026-12-08; 50/50 blind audit): landed as an E5 positive by owner:rule-ratification@2026-12-08 on the combined witness component"),
    "owner-witness-ratified-awaits-entities": Ruling(0, "held", "ratified spicy-regs decision (person-identity-review/1, owner 2026-12-05): lands as a positive by owner:rule-ratification@2026-12-05 once both sides sit on one entity; witness minting deferred"),
    # Owner ruling 6 (2026-12-06, ss-37fx): a ratified component over 60 nodes is minted and flagged for a read.
    "owner-witness-component-oversize-held": Ruling(0, "held", "ratified witness component over 60 nodes: minted (the refusal cap is 150), held for an owner read of its size (owner ruling 6, 2026-12-06)"),
    "owner-witness-quarantine-held": Ruling(0, "held", "pair the rule quarantined (gap over 5 years, undated, initial-only first name): never decided, held for an individual read (owner 2026-12-05)"),
    # Wave 2 judicial resolution (ss-szz0, Section 6 Open Decision #1, 2026-12-08): elevated or colliding CourtListener candidates stay held.
    "owner-cl-elevated-judge-held": Ruling(0, "held", "CourtListener non-Article-III judge candidate collides with an existing FJC/bioguide spine person or un-aliased same-court duplicate (Section 6 Open Decision #1, 2026-12-08): held out of fresh minting"),
    # Wave 3B registered Senate LDA lobbyists (ss-uwj0, 2026-12-08): junk/error names closed, ambiguous MoC matches and anti-chaining cuts held.
    "owner-lda-error-lobbyist-closed": Ruling(0, "closed", "junk, placeholder, or registered-in-error Senate LDA lobbyist entry (ss-uwj0): excluded and closed without minting"),
    "owner-lda-bioguide-moc-held": Ruling(0, "held", "ambiguous multi-candidate former Member of Congress match on Senate LDA covered_position (ss-uwj0): held for individual read"),
    "owner-lda-dedupe-cut-held": Ruling(0, "held", "candidate Senate LDA lobbyist merge cut by anti-chaining or bridge conflict gate (ss-uwj0): held split"),
    # Wave 4A-1 public FEC federal candidates (ss-si6u, 2026-12-08): non-candidate/junk closed, embedded-PII/reissued/cut rows held.
    "owner-fec-non-candidate-closed": Ruling(0, "closed", "FEC candidate row is blank, explicitly marked (NOT A CANDIDATE), or a non-person/committee/joke string (ss-si6u): excluded without minting"),
    "owner-fec-embedded-pii-held": Ruling(0, "held", "FEC candidate name field has its surname overwritten by embedded PII (street address) leaving no recoverable legal name (ss-si6u): held without publishing PII"),
    "owner-fec-reissued-mixed-held": Ruling(0, "held", "FEC candidate_id carries incompatible multi-person names across cycles indicating an upstream re-issued or overwritten ID (ss-si6u): held without conflating people"),
    "owner-fec-dedupe-cut-held": Ruling(0, "held", "FEC candidate merge pair cut by anti-chaining, bridge, or competing same-name legislator ambiguity gate (ss-si6u): held split"),
    # Wave 2B corroborated public congressional hearing witnesses (seed-v35): dirty/non-person/embedded-PII closed,
    # pure-Python Louvain/Leiden community & conflict cuts held.
    "witness-public-mint-dirty-excluded": Ruling(
        0,
        "closed",
        "CT witness appearance carries a non-person, multi-person, document-heading, or embedded-PII name "
        "(Wave 2B witness-public-mint@v1): excluded without minting",
    ),
    "witness-public-mint-community-cut": Ruling(
        0,
        "held",
        "Intra-witness candidate merge cut by pure-Python Louvain/Leiden community, bridge, or conflict gate "
        "(Wave 2B witness-public-mint@v1): held split",
    ),
    # Wave 3 bio-signal & verified 3B-A witness expansion (seed-v36): community cuts & ambiguous targets held.
    "witness-bio-expansion-community-cut": Ruling(
        0,
        "held",
        "Intra-witness bio-signal candidate merge cut by pure-Python Louvain/Leiden community, bridge, or conflict "
        "gate (Wave 3 witness-bio-expansion@v1): held split",
    ),
    "witness-bio-expansion-ambiguous-target": Ruling(
        0,
        "held",
        "Bio-signal witness bridge matched multiple incompatible existing seed-v35 people "
        "(Wave 3 witness-bio-expansion@v1): held without merging distinct entities",
    ),
    # Wave 4 all clean human congressional witness public mint (seed-v37): dirty/non-person/org-as-person/shifted
    # closed; Louvain/Leiden community cuts & ambiguous Pass 1 multi-target hits held.
    "witness-all-public-mint-dirty-excluded": Ruling(
        0,
        "closed",
        "CT witness appearance carries a non-person, org-as-person, shifted-column, document-heading, "
        "placeholder, or embedded-PII name (Wave 4 witness-all-public-mint@v1): excluded without minting",
    ),
    "witness-all-public-mint-community-cut": Ruling(
        0,
        "held",
        "Intra-witness candidate merge cut by pure-Python Louvain/Leiden community, bridge, or conflict gate "
        "(Wave 4 witness-all-public-mint@v1): held split",
    ),
    "witness-all-public-mint-ambiguous-target": Ruling(
        0,
        "held",
        "Existing-person witness link matched multiple incompatible active publishable seed-v36 people "
        "(Wave 4 witness-all-public-mint@v1): held without merging distinct entities",
    ),
    # Wave 5 witness cleanup & dirty-row recovery (seed-v38): remaining post-merge ambiguous targets held.
    "witness-cleanup-recovery-held": Ruling(
        0,
        "held",
        "Wave 5 witness-cleanup-recovery candidate matched multiple incompatible post-merge active people "
        "or was cut by anti-chaining/conflict gate: held without merging distinct entities",
    ),
    # Wave 6 catalog-wide witness consolidation & final recovery (seed-v39): remaining post-consolidation ambiguous targets held.
    "witness-full-consolidation-held": Ruling(
        0,
        "held",
        "Wave 6 witness-full-consolidation candidate matched multiple incompatible post-consolidation active people "
        "or lacked corroboration: held without merging distinct entities",
    ),
    # Wave 2A: Ratified ADJUDICATION D8 Amendment (2026-12-23) & Congressional institutional anchors
    "lda-registrant-solo-person-held": Ruling(
        0,
        "held",
        "Ratified ADJUDICATION D8 Amendment (2026-12-23): LDA registrant matches an own lobbyist or natural-person "
        "heuristic or lacks positive corporate/institutional evidence; held out of organization minting",
    ),
    "lda-registrant-house-collision-held": Ruling(
        0,
        "held",
        "Ratified ADJUDICATION D8 Amendment (2026-12-23): LDA registrant shares a colliding House-era registrant_id "
        "(ss-cx8b); permanently excluded from anchoring",
    ),
    "congress-catchall-excluded": Ruling(
        0,
        "closed",
        "Generic Congressional/branch catch-all LDA covered-office mention permanently excluded from entity minting "
        "and mention resolution (blocks FEC PAC C00084749 collision)",
    ),
    # Wave 2B: SEC Section 16 revolving-door cross-links, IRS 990 Part VII, and IRS 527 governance
    "sec-s16-civic-crosslink-review": Ruling(
        0,
        "held",
        "SEC Section 16 officer/director <-> publishable civic person candidate cross-link lacks Rule (i)/(ii) "
        "corroboration or collided across multiple publishable people/CIKs: held for blind audit to >= 0.99 Wilson LB",
    ),
    "sec-s16-existing-merge-2int": Ruling(
        0,
        "held",
        "Corroborated SEC Section 16 officer/director <-> publishable civic person cross-link touches an existing "
        "base seed-v68 sec_person entity: queued for serialized 2-INT redirect merge + positive judgement",
    ),
    "irs990-part7-namesake-ambiguous": Ruling(
        0,
        "held",
        "IRS Form 990 Part VII officer/director/trustee name matched multiple compatible publishable civic people: "
        "held without auto-linking distinct entities",
    ),
    "irs527-director-namesake-ambiguous": Ruling(
        0,
        "held",
        "IRS Section 527 Form 8871 director/officer name matched multiple compatible publishable civic people: "
        "held without auto-linking distinct entities",
    ),
    # Wave 2C: DOJ FARA, OFAC SDN, SAM Exclusions, OMB OIRA, FEC Deep, GSA IOLP, and ROR relationships
    "fara-solo-individual-held": Ruling(
        0,
        "held",
        "DOJ FARA registrant appears to be a solo natural person (short-form self-match or personal-name form): "
        "held out of corporate organization minting",
    ),
    "fara-inverted-dates-held": Ruling(
        0,
        "held",
        "DOJ FARA foreign-principal or short-form record has termination_date earlier than registration_date: "
        "held without emitting inverted interval",
    ),
    "sam-excl-inverted-dates-held": Ruling(
        0,
        "held",
        "SAM exclusion record carries termination_date earlier than active_date: held without emitting inverted interval",
    ),
    "oira-unmapped-agency-held": Ruling(
        0,
        "held",
        "OMB OIRA meeting row carries an agency_code outside the curated federal_agencies crosswalk: "
        "held without fuzzy agency guessing",
    ),
    "oira-requestor-uncorroborated-held": Ruling(
        0,
        "held",
        "OMB OIRA requestor_organization text lacks external non-name corroboration: "
        "kept as org_mention without name-only merge",
    ),
    "gsa-iolp-inverted-dates-held": Ruling(
        0,
        "held",
        "GSA IOLP lease record carries lease_expiration_date earlier than lease_effective_date: "
        "held without emitting inverted interval",
    ),
    "gsa-iolp-lessor-uncorroborated-held": Ruling(
        0,
        "held",
        "GSA IOLP facility/lessor string lacks corroborated organization anchor: "
        "kept as org_mention without name-only merge or building-as-org minting",
    ),
    "ror-parent-cycle-held": Ruling(
        0,
        "held",
        "ROR parent/child relationship participates in a directed strongly connected component cycle "
        "(Tarjan SCC >= 2): quarantined from ror_parent_of",
    ),
    # Wave 2D: FAC, Banks, USAspending raw parents, CT disclosures, FDP, historical EINs, and Schedule R canary
    "fac-multi-id-held": Ruling(
        0,
        "held",
        "FAC single-audit multi-UEI/multi-EIN companion row, self-audit, EIN conflict, or uncorroborated bare-EIN "
        "split held without Cartesian join or EIN-only merge",
    ),
    "bank-sam-abbrev-review": Ruling(
        0,
        "held",
        "FDIC/LEI vs SAM bank pair with street abbreviation, missing physical address, branch address, lapsed LEI, "
        "or non-RA000744 authority held for source review",
    ),
    "ct-disclosure-unverified-held": Ruling(
        0,
        "held",
        "Congressional Tech witness disclosure claim with unverified passage, missing role_exact employment dates, "
        "hearing hold, or unaudited org-matcher proposal held",
    ),
    "usaspending-cycle-held": Ruling(
        0,
        "held",
        "Multi-asserter USAspending ultimate_parent edge participating in a directed Tarjan SCC cycle quarantined "
        "from public parent links",
    ),
    "fdp-foundation-held": Ruling(
        0,
        "held",
        "FDP Clearinghouse university candidate blocked by separate-foundation isolation, invalid UEI, ambiguity, "
        "or missing non-name corroboration",
    ),
    "historical-ein-conflict-held": Ruling(
        0,
        "held",
        "Historical EIN candidate rejected due to shared-EIN conflict, non-empty crosswalk, missing tax-period "
        "bounds, non-primary locator, or uncorroborated name",
    ),
    "schedule-r-ein-hygiene-held": Ruling(
        0,
        "held",
        "IRS Form 990 Schedule R anomalous EIN (same_as_filer, all_zero, all_nines) stripped from EIN resolution "
        "and recorded for audit without merging",
    ),
    # Wave 3A: CMS PECOS ownership, CHOW, and MA plan parents
    "cms-npi-multi-pac-held": Ruling(
        0,
        "held",
        "CMS organization NPI maps to multiple distinct PECOS PAC IDs (e.g. CHOW transfer), belongs to a "
        "multi-NPI PAC (MULTIPLE NPI FLAG = 'Y' hospital subparts violating once_per_entity), already belongs "
        "to a distinct base organization, or disagrees with PECOS enrollment name/state: held strictly on npi "
        "without auto-attaching or merging",
    ),
    "cms-ccn-multi-holder-held": Ruling(
        0,
        "held",
        "CMS Certification Number (CCN) is claimed simultaneously by multiple active un-CHOWed PECOS PAC IDs "
        "or already indexed on a distinct base organization: held strictly on cms_ccn without auto-attaching or merging",
    ),
    # Wave 3B: GLEIF Golden Copy RR-CDF & Catalyst PUDL SEC Exhibit 21
    "gleif-status-held": Ruling(
        0,
        "held",
        "GLEIF Condition 1 hold: LEI carries RETIRED, MERGED, DUPLICATE, ANNULLED, or TRANSFERRED registration "
        "status and is held for review without minting",
    ),
    "gleif-uncorroborated-parent-held": Ruling(
        0,
        "held",
        "GLEIF Condition 2 hold: RR-CDF consolidation lacks FULLY_CORROBORATED ACCOUNTS_FILING or active "
        "PUBLISHED endpoints and stays internal_evidence_only",
    ),
    "gleif-parent-cycle-held": Ruling(
        0,
        "held",
        "GLEIF Condition 3 hold: RR-CDF parent relationship participates in a self-loop or directed Tarjan SCC "
        "cycle and is quarantined from public parent links",
    ),
    "pudl-ex21-html-garbage-filtered": Ruling(
        0,
        "closed",
        "Catalyst PUDL SEC Exhibit 21 row rejected by deterministic HTML/OCR garbage filter (unbalanced parens, "
        "markup, <3 ASCII letters, boilerplate, or pure suffix/jurisdiction)",
    ),
    # Wave 3C: SEC FOIA Form ADV Schedule A/B & SEC DERA bulk datasets
    "sec-adv-individual-owner-held": Ruling(
        0,
        "held",
        "SEC Form ADV Schedule A/B natural-person owner (DE/FE/I = 'I') held strictly internal_evidence_only; "
        "never minted into publishable people",
    ),
    "sec-formd-relatedperson-internal": Ruling(
        0,
        "held",
        "SEC Form D RELATEDPERSONS row held strictly internal_evidence_only; never minted into publishable people "
        "or projected relationships",
    ),
    "sec-capital-uncorroborated-held": Ruling(
        0,
        "held",
        "SEC Form ADV Item 1.D/1.N CIK or LEI claim failed name+state corroboration against active base entity "
        "and was held for audit",
    ),
    # Wave 3D: CISA .gov, OpenStates CC0, USAC E-Rate, EPA TRI, and OPM Plum Book
    "cisa-federal-unmapped-held": Ruling(
        0,
        "held",
        "Federal .gov domain agency/organization name is outside the curated federal agency crosswalk: "
        "held without fuzzy agency guessing",
    ),
    "openstates-external-id-review": Ruling(
        0,
        "held",
        "OpenStates legislator external ID (bioguide/wikidata/votesmart/ballotpedia) lacks unique corroborated "
        "base match or collided: held for review without bare name merge",
    ),
    "usac-frn-corroboration-review": Ruling(
        0,
        "held",
        "USAC E-Rate FCC FRN candidate link to SAM/SEC/IPEDS lacks verified address/source corroboration or "
        "collided: held for precision_gate review",
    ),
    "usac-frn-invalid-held": Ruling(
        0,
        "held",
        "USAC E-Rate row carries an all-zero (0000000000), integer-coerced, or non-numeric FRN: rejected from "
        "fcc_frn emission and held for audit",
    ),
    "epa-tri-parent-uncorroborated-held": Ruling(
        0,
        "held",
        "EPA TRI facility standardized parent company lacks corroborated SAM/SEC spine match (state or verified "
        "DUNS crosswalk required): held without bare fuzzy parent merge",
    ),
    "opm-plum-schedule-c-held": Ruling(
        0,
        "held",
        "OPM Plum Book Schedule C (SC) junior appointee lacks agency-corroborated proof tying to an "
        "already-publishable official: kept strictly internal/held out of public minting",
    ),
    "opm-plum-agency-unmapped-held": Ruling(
        0,
        "held",
        "OPM Plum Book agency name is outside the curated federal agency crosswalk: held without fuzzy agency guessing",
    ),
    "opm-plum-crosslink-review": Ruling(
        0,
        "held",
        "OPM Plum Book incumbent name matched an uncorroborated or multi-target publishable civic person: "
        "held for precision_gate >= 0.99 review without bare-name merge",
    ),
    # Wave 4A: U.S. state business charters (Tier-2 ref_org) & corporate-only managers
    "state-charter-agent-collision-held": Ruling(
        0,
        "held",
        "State charter candidate corroboration collided on a statutory registered agent, commercial mail-drop "
        "address, or ambiguous GLEIF state-SOS RA match: held without merging",
    ),
    "state-charter-manager-ambiguous-held": Ruling(
        0,
        "held",
        "Corporate manager matched multiple active state charters in the declared jurisdiction: "
        "held without bare-name edge guessing",
    ),
    "state-charter-manager-cycle-held": Ruling(
        0,
        "held",
        "Corporate manager edge participates in a directed Tarjan SCC cycle: quarantined from public manager "
        "edges while preserving acyclic bridges",
    ),
    "state-charter-merger-cycle-held": Ruling(
        0,
        "held",
        "State charter merger lineage edge participates in a directed Tarjan SCC cycle: quarantined from public "
        "merger lineage edges while preserving acyclic bridges",
    ),
    "cross-connector-name-state-held": Ruling(
        0,
        "held",
        "Phase-2 cross-connector exact (normalized legal name, state) candidate awaiting blind audit clearing "
        ">= 0.99 95% LB via org_precision_gate() before promotion",
    ),
    # Wave C Dark-R2 institutional holds (aligned 1:1 with connectors/wavec_registry.py)
    "irs990-self-grant-held": Ruling(
        0,
        "held",
        "IRS 990 grant row where recipient_ein equals filer ein: held out of granted_to.",
    ),
    "lda-target-agency-unmapped-held": Ruling(
        0,
        "held",
        "LDA government_entities label outside curated federal_agencies/congressional crosswalk: held without fuzzy guessing.",
    ),
    "reg-comments-agency-unmapped-held": Ruling(
        0,
        "held",
        "Regulations.gov agency_code outside curated federal_agencies crosswalk: held without fuzzy guessing.",
    ),
    "state-dual-employment-ambiguous-held": Ruling(
        0,
        "held",
        "State lobbying dual-employment official matched multiple OpenStates candidates: held without bare-name merge.",
    ),
    # LegiScan state bills & legislator external-ID bridge (ss-ckyg)
    "legiscan-external-id-collision-held": Ruling(
        0,
        "held",
        "LegiScan external ID collides across multiple non-US states or multiple base people: held without auto-merge.",
    ),
    "legiscan-bill-join-ambiguous-held": Ruling(
        0,
        "held",
        "State lobbying bill reference matched multiple LegiScan bills within the same state/session window: held fail-closed.",
    ),
    "legiscan-openstates-candidate-held": Ruling(
        0,
        "held",
        "LegiScan state legislator matched an OpenStates ocd_person on (state, chamber, district, term, exact name) without a shared external ID: held for audit without bare-name merge.",
    ),
    # Wave 4B: 5-Stage Context-Grounded AI ER Cascade
    "er-cascade-residual-held": Ruling(
        0,
        "held",
        "Wave 4B AI ER Cascade candidate pair held in review_queue (default emit_mode='review_queue', Stage 4 "
        "high uncertainty/rival margin/anti-chaining cut, or Stage 5 VLDB 2026 locator-verification abstain): "
        "awaits blind audit clearing >= 0.99 95% LB before any positive judgement promotion",
    ),
    "er-cascade-budget-deferred-held": Ruling(
        0,
        "held",
        "Wave 4B AI ER Cascade Stage 5 eligible residual pair deferred cleanly to review_queue when a hard "
        "run ceiling (max_pairs_per_run <= 2000, canary <= 500, max_input_tokens, max_output_tokens, or "
        "max_usd_cost <= $25.00) was reached",
    ),
    # 15 unnormalizable mentions
    "e3-s15-no-information": Ruling(15, "closed", "placeholder name with no information: no mention, no edge"),
}

# Owner audience rulings: decisions that make a class of rows publishable (person-level publication needs an
# affirmative rule in the decision record; private individuals stay internal_evidence_only).
WITNESS_PUBLICATION = "owner-witness-publication@2026-12-06"
WITNESS_PUBLICATION_V2 = "owner-witness-publication@2026-12-08"
WITNESS_PUBLICATION_V3 = "owner-witness-publication@2026-12-08-v3"
WITNESS_WAVE2C_RATIFICATION = "owner-witness-wave2c-ratification@2026-12-25"
PUBLIC_FEDERAL_RECORDS = "owner-public-federal-records@2026-12-07"
FEDERAL_JUDICIAL_RECORDS = "owner-federal-judicial-records@2026-12-08"
PUBLIC_FEDERAL_CANDIDATES = "owner-public-federal-candidates@2026-12-08"
SEC_SECTION16_OFFICERS_DIRECTORS = "owner-sec-section16-officers-directors@2026-12-23"
AUDIENCE_RULINGS: Mapping[str, str] = {
    # Owner ruling 4 (2026-12-06): "don't keep it internal only, it still offers user value". The ratified witness links
    # publish: the E5 positives, the people minted for them, their identifiers and labels (which carry their person's
    # audience), and the witness-appearance-decisions answer rows of those pairs. Everything unratified stays internal:
    # the quarantined pairs, the held same-name rows, and any person or claim they touch (a person holding a value a
    # quarantined pair names stays internal with its positives); the imported events and CT rows stay source-only.
    WITNESS_PUBLICATION: "ratified witness links publish; quarantined pairs and anything they touch stay internal",
    # Wave 2 (ss-szz0, Section 6 Open Decision #2, 2026-12-08): person-identity-review/2 extends witness publication
    # to the 522 owner-ratified recovered pairs (50/50 blind audit); the 31 remaining held quarantine pairs and any
    # component they touch stay strictly internal_evidence_only.
    WITNESS_PUBLICATION_V2: (
        "owner-ratified person-identity-review/2 recovered witness links publish alongside v1 ratified links; "
        "remaining held quarantine pairs and any person or positive they touch stay internal_evidence_only"
    ),
    # Wave 2B (seed-v35, 2026-12-08): corroborated public-official (Tier 2C) and repeat/bio-corroborated (Tier 2D)
    # congressional hearing witnesses minted under witness-public-mint@v1 publish alongside their intra-witness
    # deduplication links and ct_witness_appearance identifiers, backed fail-closed by L1
    # source/witness-public-mint-admissions; all 31 held quarantine pairs and uncorroborated 1-hearing private
    # witnesses stay strictly internal_evidence_only.
    WITNESS_PUBLICATION_V3: (
        "corroborated public-official (Tier 2C) and repeat/bio-corroborated (Tier 2D) congressional hearing witnesses "
        "minted under witness-public-mint@v1 publish with their intra-witness deduplication links and "
        "ct_witness_appearance identifiers backed by L1 witness-public-mint-admissions; all 31 held quarantine pairs "
        "and uncorroborated 1-hearing private witnesses stay strictly internal_evidence_only"
    ),
    # Wave 2C (ss-0f84, owner A1 decision 2026-12-25): 10 census-audited Org+Time person-corroboration@v1 witness
    # strata (309/309 SAME = 129 LittleSis precheck + 180/180 blind census, 0 conflicts, 0 challenge violations;
    # exact finite-pop hypergeometric 95% LB = 1.0000 per stratum, pooled Wilson 95% LB = 0.99132 >= 0.99).
    WITNESS_WAVE2C_RATIFICATION: (
        "owner-ratified Wave 2C person-corroboration@v1 E4 witness-to-career links across 10 census-audited strata "
        "(lda_lobbyist, opm_plum_appointee, sec_person, senate_nomination, state_lobbyist; overlap_or_gap_le_5y and "
        "gap_6_to_20y; 309/309 SAME, 0 conflicts) publish when both endpoints are publishable; WITNESS_REVISION_HOLDS, "
        "quarantined pairs, private/internal witnesses, and all unratified strata remain internal_evidence_only"
    ),
    # ss-abet (2026-12-07): public federal organization registries (SAM.gov registrants, SEC EDGAR issuers, FEC
    # committees, FDIC-insured institutions, agencies, congressional committees, courts, accredited schools) and public
    # institutional relationships publish by default when both endpoints are publishable. Private individuals
    # (sec_person insiders, unratified/quarantined witnesses, clinicians), provisional sub-units, statutorily
    # restricted sources (52 U.S.C. 30111(a)(4), 5 U.S.C. 13107), and constructed fixtures stay internal_evidence_only.
    PUBLIC_FEDERAL_RECORDS: (
        "public federal organization registries and public institutional relationships publish when both endpoints "
        "are publishable; private individuals, provisional sub-units, restricted sources, and fixtures stay internal"
    ),
    # Wave 2 (ss-szz0, Section 6 Open Decision #1, 2026-12-08): federal judicial identity records (CourtListener -> FJC
    # bridges, SCDB Supreme Court justice bridges, and non-Article-III federal magistrate, bankruptcy, special-court,
    # military-appeals, and federal ALJ judges) publish official judicial identity fields only under the Daniel Anderl
    # Judicial Security Wall.
    FEDERAL_JUDICIAL_RECORDS: (
        "federal judicial identity bridges (CourtListener, SCDB) and non-Article-III federal judges publish official "
        "judicial identity fields only under the Daniel Anderl Judicial Security Wall; elevated/ambiguous candidates stay held"
    ),
    # Wave 4A-1 (ss-si6u, 2026-12-08): public FEC federal candidate registrations (House, Senate, Presidential)
    # publish scrubbed official candidate identity fields only under a hard 11-column PII allowlist; residential
    # addresses, embedded PII tokens, contributor edges (52 U.S.C. 30111(a)(4)), financial disclosures (5 U.S.C. 13107),
    # and held/reissued/junk candidates are excluded.
    PUBLIC_FEDERAL_CANDIDATES: (
        "public FEC federal candidate registrations publish scrubbed official candidate identity fields only under a "
        "hard 11-column PII allowlist; residential addresses, embedded PII tokens, contributor edges "
        "(52 U.S.C. 30111(a)(4)), financial disclosures (5 U.S.C. 13107), and held/reissued/junk candidates are excluded"
    ),
    # Wave 2B (2026-12-23): Under 15 U.S.C. § 78p (Section 16(a)), officers and directors of SEC-registered public
    # issuers publish statutory corporate office/directorship metadata only; natural-person 10% owners and family
    # trusts stay strictly internal_evidence_only.
    SEC_SECTION16_OFFICERS_DIRECTORS: (
        "Under 15 U.S.C. § 78p (Section 16(a)), natural-person officers and directors of SEC-registered public issuers "
        "publish canonical display name (stripped of /ST/ suffix), sec_person CIK, and official director_of / officer_of "
        "role metadata when backed by >= 1 non-self, valid-period edge against a publishable SEC issuer. Natural-person "
        "ten_percent_owner_of edges, sec_reporting_trust/family vehicles, held sec-owner-kind items, and "
        "insider_other_role_of / former_insider_role_of remain strictly internal_evidence_only; zero residential "
        "addresses, SSNs, holdings, or trade values publish."
    ),
}

# Section 8 (contract change): the SEC reporting owners RL4 minted as people whose names the owner ruled organizations
# (re-kinded: the person is retired and redirected to a minted organization, nothing re-issued), and the five personal
# names the marker rule flagged, confirmed people. CIK -> name as SEC files it (sec-person-review, 2026-12-05).
S8_REKINDED: Mapping[str, str] = {
    "0002136721": "AI Alpine (Luxembourg) S.a.r.l.", "0001887853": "Bitfury Holding B.V.",
    "0002065260": "Bpifrance Investissement S.A.S.", "0002044291": "Byborg Enterprises S.A.",
    "0001219066": "CANTOR FITZGERALD SECURITIES", "0001636586": "Cavendish Square Holding B.V.",
    "0001273693": "Control Empresarial de Capitales S.A. de C.V.", "0001825471": "Danone S.A.",
    "0001597213": "Deutsche Telekom Holding B.V.", "0002044274": "Docler Holding S.a r.l.",
    "0001988262": "Frankenius Equity AB", "0001433317": "Frisco Holding II", "0001993642": "GBL Verwaltung S.A.",
    "0001882491": "GPE IX GP S.a.r.l.", "0001764293": "GPE VIII GP S.a.r.l.",
    "0001420106": "Gilde Healthcare Holding B.V.", "0001783455": "Gulf Hungary Holding Korlatolt Felelossegu Tarsasag",
    "0001392780": "HERCULES HOLDING II", "0001535327": "Jean Madar Holding SAS",
    "0001746867": "Joh. A. Benckiser s.a.r.l.", "0002149734": "LNA Holding SRL", "0001766340": "MFA Global S.a.r.l.",
    "0001766820": "MFA Holding S.a.r.l.", "0001709662": "Next Alt S.a.r.l.",
    "0001933233": "Opportunity Private Equity Gestora de Recursos Ltda.", "0001535326": "Philippe Benacin Holding SAS",
    "0001864839": "Prosus N.V.", "0002090032": "SPT Holding Sarl", "0001723829": "Sapphire Holding S.a r.l.",
    "0000314984": "THRIVENT FINANCIAL FOR LUTHERANS", "0002130094": "TPM, S.A. de C.V.",
    "0001941906": "TotalEnergies Gestion USA SARL", "0002010872": "Umbrella Global Energy, S.A.",
    "0002098201": "Wendel Luxenbourg S.A.", "0001283968": "Westend S.A.",
}
S8_CONFIRMED_PERSONS: Mapping[str, str] = {
    "0001065415": "BRYANT HOPE HOLDING", "0001065416": "HOLDING FRANK B JR",
    "0002083202": "Holding George Edward Bell", "0001563717": "Holding Olivia Britton",
    "0001268476": "DOUGLAS JAMES E III",
}
# The re-kind takes effect for this release: the person identifier and redirect end the day before its as_of.
S8_REKIND_SINCE = "2026-11-21"
# Section 8 class rule: a trust or GRAT is an organization and is never linked to the individuals its title names.
TRUST_MARKERS = r"(?i)\b(trust|trustees?|grat|co-trustees)\b"

# Settled (closed) rows carried forward verbatim as the record of how they were settled (closed rows stay in the
# queue). A landing path never re-emits a row settled here: its id hashes the citing release (method_version,
# locator), so a later view would re-key it (ss-7jtp). Each is byte for byte the row the release that settled it
# shipped, cited against View 1.6, which recorded them. guard:settled-queue-rows-preserved refuses a release that
# drops any closed row of the accepted release.
_VIEW_1_6 = "urn:ref:agency-registry-view:f0e62157e6380f2f46e1635a62c4f90bc87a7ca43a2de3b8eedae68f64ffb09b"
# GB7 (seed-v25) retired the agency-succession-held path when owner decision D replaced the BOEM/BSEE hold with the
# succession walk; its two rows as generation ff70e27a shipped them. Nothing re-emits the category.
_SO_3451_HOLD = ("SO 3451 leaves BOEM and BSEE open through its transition; the owner's rule for the 575/576 -> 627 "
                 "successor walk is pending (G2), so the merger is not applied")
_SUCCESSION_RECORDS = tuple(({
    "queue_id": queue_id, "category": "agency-succession-held", "reason": _SO_3451_HOLD, "entity_kind": "organization",
    "left_source_system": "federal_agencies", "left_source_identifier": "marine-minerals-administration",
    "right_source_system": "federal_agencies", "right_source_identifier": bureau, "proposed": "merged",
    "evidence_grade": "E4", "method_version": "agency-registry-view@1.6", "locator": f"{_VIEW_1_6}#event:fr575+fr576",
    "detail": "effective 2026-07-10", "source_sha256": "10907599491a76b303bbeb36157f80c35df19466cd524dbc1d055c402df8a6dd",
}, "e3-s14-succession-walk") for queue_id, bureau in (
    ("rq-8402da0404e8e970", "ocean-energy-management-bureau"),
    ("rq-aad85cb357a1bef3", "safety-and-environmental-enforcement-bureau")))
# E3 section 14: the four dual-code agencies' eight rows as LAND-3 (seed-v23) shipped them. agencies.agency_records
# lands both codes as identifiers and emits no row for a pair settled here.
DUAL_CODE_CATEGORY = "regulations-gov-code-ambiguous"
DUAL_CODE_REASON = ("the registry view gives the agency several regulations.gov codes; regulations_gov_agency is "
                     "multiple (E3 section 14), so both land")
_DUAL_CODE_RECORDS = tuple(({
    "queue_id": queue_id, "category": DUAL_CODE_CATEGORY, "reason": DUAL_CODE_REASON, "entity_kind": "organization",
    "left_source_system": "federal_agencies", "left_source_identifier": slug,
    "right_source_system": "regulations_gov_agency", "right_source_identifier": code, "proposed": "identifier",
    "evidence_grade": None, "method_version": "agency-registry-view@1.6", "locator": f"{_VIEW_1_6}#fr{fr}",
    "detail": f"codes {list(codes)}", "source_sha256": "d828872386204be3786510ad9a4300d8ede65a86295c99c036ac4e8a6cdb67bc",
}, "e3-s14-dual-code-landed") for slug, fr, codes in (
    ("advisory-council-on-historic-preservation", 225, ("ACHP", "HPAC")),
    ("corporation-for-national-and-community-service", 91, ("CNCS", "CORP")),
    ("community-development-financial-institutions-fund", 78, ("CDFI", "CDFIF")),
    ("federal-procurement-policy-office", 184, ("FPPO", "OFPP")),
) for code, queue_id in zip(codes, {
    225: ("rq-075b90c5ac694016", "rq-eb01bd61fe1ab7dd"), 91: ("rq-2958415d17ed54e4", "rq-fd1bfc43e759fd4a"),
    78: ("rq-5cb9f5f07ea3a5f3", "rq-29d3f7aac82be41f"), 184: ("rq-c7a55f90a7d0692c", "rq-516b1214efb53d6a")}[fr],
    strict=True))
SETTLED_RECORDS: tuple[tuple[Mapping[str, Any], str], ...] = (*_SUCCESSION_RECORDS, *_DUAL_CODE_RECORDS)
# Closed rows of an accepted release that no later release carries, each with why it was never a settlement record.
# guard:settled-queue-rows-preserved exempts exactly these. Batch 3 (GB7, seed-v25, View 1.7) re-emitted the eight
# dual-code rows above under new ids (the view version moved their citation) and dropped the originals. The copies
# settled nothing the originals had not; ss-7jtp restores the originals and withdraws the copies.
_REKEYED = "a View 1.7 re-emission of a settled dual-code row under a new id (batch 3); the View 1.6 original is the record (ss-7jtp)"
WITHDRAWN_QUEUE_ROWS: Mapping[str, str] = dict.fromkeys((
    "rq-07277d63543d2a56", "rq-cb044a455cfe782f", "rq-94f9b03772264851", "rq-f3827a99265c8db8",
    "rq-5e65504db6db87cc", "rq-6642a6d2033a8214", "rq-cc6dedbc676c6d33", "rq-c451483c79911ed1"), _REKEYED)


def settled_pairs(category: str) -> frozenset[tuple[tuple[str, str], tuple[str, str]]]:
    """The (left, right) sides of the settled records of a category, for the landing path that must not re-emit them."""
    return frozenset(((row["left_source_system"], row["left_source_identifier"]),
                      (row["right_source_system"], row["right_source_identifier"]))
                     for row, _ in SETTLED_RECORDS if row["category"] == category)

# Rows whose category alone decides the ruling: holds, and closes with no consequence to land. A ruling that lands
# something (an identifier, judgement, attribute or edge) is never applied by category: the code that lands it marks
# each row it settled, so a row whose landing failed cannot read as settled.
CATEGORY_RULINGS: Mapping[str, str] = {
    "merge-target-missing": "e3-s7-merge-target-held",
    "sec-owner-kind": "e3-s8-owner-kind-held",
    "dime-shared-icpsr": "e3-s9-individual-held",
    "dime-rid-conflict": "e3-s9-individual-held",
    "mixed-upstream-record": "e3-s9-standing-guard",
    **{f"committee-{kind}": "e3-s10-gov-b-held" for kind in (
        "d9-split-candidate", "era-name-disagreement", "lcnaf-id-on-two-codes", "parent-disagreement",
        "possible-duplicate", "wikidata-p244-disagree", "wikidata-p244-overlap-partial")},
    **{f"court-{kind}": "e3-s12-court-held" for kind in (
        "fjc-label-conflict", "fjc-label-courts-db-only", "fjc-label-neither", "pcl-listed-not-derived",
        "pcl-derived-not-listed")},
    "grammar-misfit": "e3-s13-malformed-rejected",
    "wikidata-merge-artifact": "e3-s13-standing-guard",
    **{c: "e3-s13-held" for c in ("identifier-conflict", "gleif-shared-value", "wikidata-double-unitid",
                                  "judgement-unapplied", "ror-wikidata-conflict", "wikidata-withdrawn")},
    "agency-lcnaf-judged": "e3-s14-lcnaf-held",
    "mention-unnormalizable": "e3-s15-no-information",
    "sec-role-no-period": "e3-s5-no-period-held",
    "lda-termination-before-first-period": "e3-s4-no-episode-held",
    "cl-elevated-judge-held": "owner-cl-elevated-judge-held",
    "lda-error-lobbyist-name": "owner-lda-error-lobbyist-closed",
    "lda-bioguide-moc-ambiguous": "owner-lda-bioguide-moc-held",
    "lda-dedupe-anti-chain-cut": "owner-lda-dedupe-cut-held",
    "fec-non-candidate-or-junk": "owner-fec-non-candidate-closed",
    "fec-embedded-pii-held": "owner-fec-embedded-pii-held",
    "fec-reissued-mixed-id": "owner-fec-reissued-mixed-held",
    "fec-dedupe-anti-chain-cut": "owner-fec-dedupe-cut-held",
    "witness-public-mint-dirty-excluded": "witness-public-mint-dirty-excluded",
    "witness-public-mint-community-cut": "witness-public-mint-community-cut",
    "witness-bio-expansion-community-cut": "witness-bio-expansion-community-cut",
    "witness-bio-expansion-ambiguous-target": "witness-bio-expansion-ambiguous-target",
    "witness-all-public-mint-dirty-excluded": "witness-all-public-mint-dirty-excluded",
    "witness-all-public-mint-community-cut": "witness-all-public-mint-community-cut",
    "witness-all-public-mint-ambiguous-target": "witness-all-public-mint-ambiguous-target",
    "witness-cleanup-recovery-held": "witness-cleanup-recovery-held",
    "witness-full-consolidation-held": "witness-full-consolidation-held",
    # Wave 2A
    "lda-termination-future-typo": "e3-s4-future-typo-clamped",
    "lda-registrant-solo-person-held": "lda-registrant-solo-person-held",
    "lda-registrant-house-collision-held": "lda-registrant-house-collision-held",
    "congress-catchall-excluded": "congress-catchall-excluded",
    # Wave 2B
    "sec-s16-civic-crosslink-review": "sec-s16-civic-crosslink-review",
    "sec-s16-existing-merge-2int": "sec-s16-existing-merge-2int",
    "irs990-part7-namesake-ambiguous": "irs990-part7-namesake-ambiguous",
    "irs527-director-namesake-ambiguous": "irs527-director-namesake-ambiguous",
    # Wave 2C (both connector-emitted categories and fragment ruling stems)
    "fara-solo-individual-registrant": "fara-solo-individual-held",
    "fara-solo-individual-held": "fara-solo-individual-held",
    "fara-inverted-dates": "fara-inverted-dates-held",
    "fara-inverted-dates-held": "fara-inverted-dates-held",
    "sam-excl-inverted-dates": "sam-excl-inverted-dates-held",
    "sam-excl-inverted-dates-held": "sam-excl-inverted-dates-held",
    "oira-unmapped-agency-code": "oira-unmapped-agency-held",
    "oira-unmapped-agency-held": "oira-unmapped-agency-held",
    "oira-requestor-uncorroborated": "oira-requestor-uncorroborated-held",
    "oira-requestor-uncorroborated-held": "oira-requestor-uncorroborated-held",
    "gsa-iolp-inverted-lease-dates": "gsa-iolp-inverted-dates-held",
    "gsa-iolp-inverted-dates-held": "gsa-iolp-inverted-dates-held",
    "gsa-iolp-uncorroborated-lessor": "gsa-iolp-lessor-uncorroborated-held",
    "gsa-iolp-lessor-uncorroborated-held": "gsa-iolp-lessor-uncorroborated-held",
    "ror-parent-cycle-quarantined": "ror-parent-cycle-held",
    "ror-parent-cycle-held": "ror-parent-cycle-held",
    # Wave 2D
    "fac-multi-id-held": "fac-multi-id-held",
    "fac-self-audit-held": "fac-multi-id-held",
    "fac-ein-conflict-held": "fac-multi-id-held",
    "fac-review-held": "fac-multi-id-held",
    "fac-split-bare-ein-held": "fac-multi-id-held",
    "bank-sam-abbrev-review": "bank-sam-abbrev-review",
    "ct-disclosure-hearing-hold": "ct-disclosure-unverified-held",
    "ct-disclosure-dated-employment-gap": "ct-disclosure-unverified-held",
    "ct-disclosure-invalid-dates": "ct-disclosure-unverified-held",
    "ct-disclosure-passage-unverified": "ct-disclosure-unverified-held",
    "ct-disclosure-matcher-proposal": "ct-disclosure-unverified-held",
    "ct-disclosure-unverified-held": "ct-disclosure-unverified-held",
    "usaspending-parent-cycle": "usaspending-cycle-held",
    "fdp-foundation-blocked": "fdp-foundation-held",
    "fdp-conflicting-uei-held": "fdp-foundation-held",
    "fdp-invalid-uei-held": "fdp-foundation-held",
    "fdp-ambiguous-target-held": "fdp-foundation-held",
    "fdp-uncorroborated-name-held": "fdp-foundation-held",
    "historical-ein-conflict": "historical-ein-conflict-held",
    "schedule-r-ein-hygiene": "schedule-r-ein-hygiene-held",
    "schedule-r-ein-hygiene-held": "schedule-r-ein-hygiene-held",
    "schedule-r-unsupported-anchor": "schedule-r-ein-hygiene-held",
    # Wave 3A
    "cms-npi-multi-pac": "cms-npi-multi-pac-held",
    "cms-npi-multi-pac-held": "cms-npi-multi-pac-held",
    "cms-ccn-multi-holder": "cms-ccn-multi-holder-held",
    "cms-ccn-multi-holder-held": "cms-ccn-multi-holder-held",
    # Wave 3B
    "gleif-status-held": "gleif-status-held",
    "gleif-uncorroborated-parent-held": "gleif-uncorroborated-parent-held",
    "gleif-parent-cycle-held": "gleif-parent-cycle-held",
    "pudl-ex21-html-garbage-filtered": "pudl-ex21-html-garbage-filtered",
    # Wave 3C
    "sec-adv-individual-owner-held": "sec-adv-individual-owner-held",
    "sec-formd-relatedperson-internal": "sec-formd-relatedperson-internal",
    "sec-capital-uncorroborated-held": "sec-capital-uncorroborated-held",
    # Wave 3D
    "cisa-federal-unmapped": "cisa-federal-unmapped-held",
    "cisa-federal-unmapped-held": "cisa-federal-unmapped-held",
    "openstates-external-id": "openstates-external-id-review",
    "openstates-external-id-review": "openstates-external-id-review",
    "usac-frn-corroboration": "usac-frn-corroboration-review",
    "usac-frn-corroboration-review": "usac-frn-corroboration-review",
    "usac-frn-invalid": "usac-frn-invalid-held",
    "usac-frn-invalid-held": "usac-frn-invalid-held",
    "epa-tri-parent-uncorroborated": "epa-tri-parent-uncorroborated-held",
    "epa-tri-parent-uncorroborated-held": "epa-tri-parent-uncorroborated-held",
    "opm-plum-schedule-c": "opm-plum-schedule-c-held",
    "opm-plum-schedule-c-held": "opm-plum-schedule-c-held",
    "opm-plum-agency-unmapped": "opm-plum-agency-unmapped-held",
    "opm-plum-agency-unmapped-held": "opm-plum-agency-unmapped-held",
    "opm-plum-crosslink": "opm-plum-crosslink-review",
    "opm-plum-crosslink-review": "opm-plum-crosslink-review",
    # Wave 4A
    "state-charter-agent-collision": "state-charter-agent-collision-held",
    "state-charter-agent-collision-held": "state-charter-agent-collision-held",
    "state-charter-manager-ambiguous": "state-charter-manager-ambiguous-held",
    "state-charter-manager-ambiguous-held": "state-charter-manager-ambiguous-held",
    "state-charter-manager-cycle": "state-charter-manager-cycle-held",
    "state-charter-manager-cycle-held": "state-charter-manager-cycle-held",
    "state-charter-merger-cycle": "state-charter-merger-cycle-held",
    "state-charter-merger-cycle-held": "state-charter-merger-cycle-held",
    "cross-connector-reconcile": "cross-connector-name-state-held",
    "cross-connector-name-state": "cross-connector-name-state-held",
    "cross-connector-name-state-held": "cross-connector-name-state-held",
    # Wave C (aligned verbatim with wavec_registry.WAVEC_CATEGORY_RULINGS)
    "irs990-self-grant": "irs990-self-grant-held",
    "irs990-self-grant-held": "irs990-self-grant-held",
    "lda-target-agency-unmapped": "lda-target-agency-unmapped-held",
    "lda-target-agency-unmapped-held": "lda-target-agency-unmapped-held",
    "reg-comments-agency-unmapped": "reg-comments-agency-unmapped-held",
    "reg-comments-agency-unmapped-held": "reg-comments-agency-unmapped-held",
    "state-dual-employment-ambiguous": "state-dual-employment-ambiguous-held",
    "state-dual-employment-ambiguous-held": "state-dual-employment-ambiguous-held",
    # LegiScan state bills & legislator bridge (ss-ckyg)
    "legiscan-external-id-collision": "legiscan-external-id-collision-held",
    "legiscan-external-id-collision-held": "legiscan-external-id-collision-held",
    "legiscan-bill-join-ambiguous": "legiscan-bill-join-ambiguous-held",
    "legiscan-bill-join-ambiguous-held": "legiscan-bill-join-ambiguous-held",
    "legiscan-openstates-candidate": "legiscan-openstates-candidate-held",
    "legiscan-openstates-candidate-held": "legiscan-openstates-candidate-held",
    # Wave 4B
    "er-cascade-residual-held": "er-cascade-residual-held",
    "er-cascade-budget-deferred-held": "er-cascade-budget-deferred-held",
    "er-cascade-auto-positive-review": "er-cascade-residual-held",
    "er-cascade-llm-abstain-held": "er-cascade-residual-held",
    "er-cascade-anti-chain-cut-held": "er-cascade-residual-held",
}


def _row_ruling(row: Mapping[str, Any]) -> str | None:
    """The ruling of a row its category alone does not decide, read from the row itself."""
    category = row["category"]
    if category == "relationship-source-conflict":
        # Both sides already stand as dated edges; the projection prefers one asserter for what is current
        # (answers/projected-relationships, `preferred`). Same-name parents go to the identity reconciler.
        if row["method_version"].startswith("rl5-"):
            return "e3-s3-same-name-reconciler" if "[held-same-name]" in row["detail"] else "e3-s3-profile-current"
        return ("e3-s3-candidate-master-wins" if "fec:candidate-master -> " in row["detail"]
                else "e3-s3-no-candidate-master-held")
    if category == "lda-filing-after-termination":
        return lda_ruling(row)
    if category == "upstream-hold":
        return "e3-s11-wikidata-rejected" if row["method_version"].startswith("wikidata@") else "e3-s11-upstream-held"
    return None


def lda_ruling(row: Mapping[str, Any]) -> str:
    """Section 4: a filing after the stated termination. When the last filing is not the termination report and starts
    more than one quarter (92 days) later, the relationship extraction opened a new episode (`_lda_pairs`, episodes);
    a late or trailing report keeps the stated date; a termination report more than a year after it is held."""
    import json
    import re

    match = re.fullmatch(r"terminated (\S+); first period \S+; last period from (\S+)", row["detail"])
    filings = json.loads(row["locator"].split("#", 1)[1])
    gap = (date.fromisoformat(match[2]) - date.fromisoformat(match[1])).days
    if filings["termination_filing"] != filings["last_filing"]:
        return "e3-s4-new-episode" if gap > 92 else "e3-s4-keep-stated-date"
    return "e3-s4-gap-held" if gap > 366 else "e3-s4-keep-stated-date"


def rule_queue(rows: Iterable[Mapping[str, Any]], decided: Mapping[str, str]) -> list[dict[str, Any]]:
    """Every queue row with its `disposition` and `ruling`: the landing's own decision for the rows it settled
    (`decided`, queue_id -> ruling id), else the row's or its category's ruling. Refuses an unruled row, a decision
    naming an unknown ruling, and a decision for a row the queue does not hold."""
    out, seen = [], set()
    for row in rows:
        ruling = decided.get(row["queue_id"]) or _row_ruling(row) or CATEGORY_RULINGS.get(row["category"])
        if ruling is None:
            raise ValueError(f"Queue category {row['category']!r} has no E3 ruling (row {row['queue_id']}); rule it "
                             f"in rulings.py before it ships")
        if ruling not in RULINGS:
            raise ValueError(f"Unknown ruling {ruling!r} for {row['queue_id']}")
        seen.add(row["queue_id"])
        out.append({**row, "disposition": RULINGS[ruling].disposition, "ruling": ruling})
    if stray := sorted(set(decided) - seen):
        raise ValueError(f"Rulings decided for {len(stray)} rows the queue does not hold, e.g. {stray[:3]}")
    return out
