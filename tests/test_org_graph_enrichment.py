"""Unit tests for Wave 8 ORG-GRAPH-ENRICHMENT (`seed-v41`) fail-closed resolver & negative controls."""

from __future__ import annotations

from spicyentities.acquisitions.org_graph_enrichment import (
    EnhancedCanonicalOrgIndex,
    strip_trailing_location,
)
from spicyentities.acquisitions.witness_org_and_final_consolidation import (
    OrgTarget,
    normalize_org_label,
)


def _sample_enhanced_index() -> EnhancedCanonicalOrgIndex:
    fed_res = OrgTarget("org:fed", "federal_agencies", "federal-reserve-system", "Federal Reserve System", "federal_agency")
    occ = OrgTarget("org:occ", "federal_agencies", "comptroller-of-the-currency", "Comptroller of the Currency", "federal_agency")
    cms = OrgTarget(
        "org:cms", "federal_agencies", "centers-for-medicare-medicaid-services",
        "Centers for Medicare & Medicaid Services", "federal_agency",
    )
    va = OrgTarget("org:va", "federal_agencies", "veterans-affairs-department", "Veterans Affairs Department", "federal_agency")
    exim = OrgTarget("org:exim", "federal_agencies", "export-import-bank", "Export-Import Bank", "federal_agency")
    lsc = OrgTarget("org:lsc", "federal_agencies", "legal-services-corporation", "Legal Services Corporation", "federal_agency")
    scotus = OrgTarget("org:scotus", "courtlistener_court", "scotus", "Supreme Court of the United States", "court")

    harvard = OrgTarget("org:harv", "ipeds_unitid", "166027", "Harvard University", "postsecondary_institution")
    gm = OrgTarget("org:gm", "sec", "0001467858", "General Motors Co", "sec_registrant")
    brookings = OrgTarget("org:brk", "sam", "BRK000000001", "THE BROOKINGS INSTITUTION", "sam_registrant")
    duckworth_llc = OrgTarget("org:duck", "sam", "DCK000000001", "DUCKWORTH LLC", "sam_registrant")
    whirlpool = OrgTarget("org:whr", "sam", "WHR000000001", "WHIRLPOOL CORP", "sam_registrant")
    compass_us = OrgTarget("org:cmp", "sam", "CMP000000001", "THE COMPASS GROUP INC", "sam_registrant")
    samsung_kr = OrgTarget("org:samkr", "sam", "SMK000000001", "SAMSUNG ELECTRONICS CO.,LTD.", "sam_registrant")
    save_america_inc = OrgTarget("org:sav", "sam", "SAV000000001", "Save America Inc", "sam_registrant")
    e_star = OrgTarget("org:estar", "sam", "EST000000001", "E* Systems Corporation", "sam_registrant")
    ark_deq = OrgTarget("org:adeq", "sam", "ADQ000000001", "ARKANSAS DIVISION OF ENVIRONMENTAL QUALITY", "sam_registrant")

    fed_by_slug = {
        "federal-reserve-system": fed_res,
        "comptroller-of-the-currency": occ,
        "centers-for-medicare-medicaid-services": cms,
        "veterans-affairs-department": va,
        "export-import-bank": exim,
        "legal-services-corporation": lsc,
    }
    fed_alias_map = {
        normalize_org_label("Board of Governors of the Federal Reserve System"): fed_res,
        normalize_org_label("Office of the Comptroller of the Currency"): occ,
        "occ": occ,
        "cms": cms,
        "vha": va,
        normalize_org_label("Export-Import Bank of the United States"): exim,
        normalize_org_label("Legal Services Corporation"): lsc,
        normalize_org_label("Supreme Court of the United States"): scotus,
    }
    auth_unique_norm = {
        normalize_org_label("Harvard University"): harvard,
        normalize_org_label("General Motors Company"): gm,
    }
    pub_unique_norm = {
        **auth_unique_norm,
        normalize_org_label("THE BROOKINGS INSTITUTION"): brookings,
        normalize_org_label("DUCKWORTH LLC"): duckworth_llc,
        normalize_org_label("WHIRLPOOL CORP"): whirlpool,
        normalize_org_label("THE COMPASS GROUP INC"): compass_us,
        normalize_org_label("SAMSUNG ELECTRONICS CO.,LTD."): samsung_kr,
        normalize_org_label("Save America Inc"): save_america_inc,
        normalize_org_label("E* Systems Corporation"): e_star,
        normalize_org_label("Division of Environmental Quality"): ark_deq,
    }
    return EnhancedCanonicalOrgIndex(
        fed_by_slug=fed_by_slug,
        court_by_id={"scotus": scotus},
        fed_alias_map=fed_alias_map,
        gov_unique_norm={normalize_org_label("Supreme Court of the United States"): scotus},
        auth_unique_norm=auth_unique_norm,
        pub_unique_norm=pub_unique_norm,
        pub_unique_non_fec_norm=pub_unique_norm,
    )


def test_strip_trailing_location_handles_cities_while_protecting_hometowns_and_campuses() -> None:
    assert strip_trailing_location("The Brookings Institution, Washington, DC") == "The Brookings Institution"
    assert strip_trailing_location("American Rivers, Washington, D.C.") == "American Rivers"
    assert strip_trailing_location("Mediacom Communications, West Des Moines, IA") == "Mediacom Communications"
    assert strip_trailing_location("Stephenson Equipment, Inc., Harrisburg, Pennsylvania") == "Stephenson Equipment, Inc."

    # Planted negative controls: NEVER strip bare 1-comma "City, State" hometowns, multi-campus universities,
    # semicolon compound strings, or bare counties!
    assert strip_trailing_location("Columbia, South Carolina") is None
    assert strip_trailing_location("Philadelphia, Pennsylvania") is None
    assert strip_trailing_location("San Diego, California") is None
    assert strip_trailing_location("Orange County, California") is None
    assert strip_trailing_location("University of California, Berkeley") is None
    assert strip_trailing_location("City of Boston, Massachusetts") is None
    assert strip_trailing_location("Floyd County, Iowa") is None
    assert strip_trailing_location("Cleveland, Ohio; National Association") is None


def test_witness_org_v2_positive_and_negative_controls() -> None:
    idx = _sample_enhanced_index()

    # Positive 1: "the"-normalized federal agency alias works
    hit = idx.resolve_witness_org("Board of Governors of the Federal Reserve System", "Chair")
    assert hit is not None and hit[0].anchor_identifier == "federal-reserve-system"

    # Positive 2: Sitting Designated Federal Officer is NOT blocked by nominee/designate guard
    dfo = idx.resolve_witness_org("Office of the Comptroller of the Currency (OCC)", "Designated Federal Officer (DFO)")
    assert dfo is not None and dfo[0].anchor_identifier == "comptroller-of-the-currency"

    # Positive 3: Trailing city/state stripped cleanly for real orgs
    brk = idx.resolve_witness_org("The Brookings Institution, Washington, DC", "Senior Fellow")
    assert brk is not None and brk[0].anchor_identifier == "BRK000000001"

    # Positive 4: Priority-unique authoritative non-SAM overrides SAM duplicates
    harv = idx.resolve_witness_org("Harvard University", "Professor of Economics")
    assert harv is not None and harv[0].anchor_system == "ipeds_unitid"
    gm = idx.resolve_witness_org("General Motors Company", "Chief Executive Officer")
    assert gm is not None and gm[0].anchor_system == "sec"

    # Negative 1: Confirmation-hearing "- Designate" nominees MUST be rejected!
    assert idx.resolve_witness_org("Export-Import Bank of the United States", "Inspector General - Designate") is None
    assert idx.resolve_witness_org("Board of Governors of the Federal Reserve System", "Member-Designate") is None
    assert idx.resolve_witness_org("Board of Governors of the Federal Reserve System", "Chairman Designate") is None

    # Negative 2: Municipal/county sub-unit + City, State MUST NOT strip jurisdiction onto unrelated SAM org!
    assert idx.resolve_witness_org("Division of Environmental Quality, City of Rochester, NY", "Director") is None

    # Negative 3: Commercial corporate suffix MUST NOT match federal acronym (`CMS CORPORATION` != CMS)
    assert idx.resolve_witness_org("CMS Corporation", "CEO") is None

    # Negative 4: Federal employee union representative (AFGE/AFL-CIO) MUST NOT map to agency
    assert (
        idx.resolve_witness_org(
            "Local 1738, Veterans Benefits Administration, American Federation of Government Employees (AFL-CIO)",
            "Shop Steward",
        )
        is None
    )


def test_org_mention_v1_positive_and_negative_controls() -> None:
    idx = _sample_enhanced_index()

    # Positive: Full statutory government corp, SCOTUS, corporate-suffixed single-word SAM, foreign SAM with matching suffix
    lsc = idx.resolve_org_mention("LEGAL SERVICES CORPORATION", "lda-affiliated-org")
    assert lsc is not None and lsc[0].anchor_identifier == "legal-services-corporation"

    scotus = idx.resolve_org_mention("Supreme Court of the United States", "lda-covered-office")
    assert scotus is not None and scotus[0].anchor_identifier == "scotus"

    whr = idx.resolve_org_mention("WHIRLPOOL CORPORATION", "fec-connected-org")
    assert whr is not None and whr[0].anchor_identifier == "WHR000000001"

    samkr = idx.resolve_org_mention("SAMSUNG ELECTRONICS CO LTD", "lda-foreign-entity")
    assert samkr is not None and samkr[0].anchor_identifier == "SMK000000001"

    # Negative 1: Commercial companies / acronyms MUST NOT map to federal agencies
    assert idx.resolve_org_mention("CMS CORPORATION", "lda-affiliated-org") is None
    assert idx.resolve_org_mention("VHA", "lda-affiliated-org") is None
    assert idx.resolve_org_mention("VHA INC", "fec-connected-org") is None

    # Negative 2: Politician bare surnames & political slogans in fec-connected-org MUST NOT map to SAM firms!
    assert idx.resolve_org_mention("DUCKWORTH", "fec-connected-org") is None
    assert idx.resolve_org_mention("SAVE AMERICA", "fec-connected-org") is None

    # Negative 3: Foreign PLC/LTD MUST NOT map to US-only INC/LLC in SAM
    assert idx.resolve_org_mention("COMPASS GROUP PLC", "lda-foreign-entity") is None

    # Negative 4: Asterisk symbol mismatch (`E-SYSTEMS INC` != `E* Systems Corporation`)
    assert idx.resolve_org_mention("E-SYSTEMS INC", "fec-connected-org") is None

    # Negative 5: Generic branch mentions blocked
    assert idx.resolve_org_mention("United States Senate", "lda-covered-office") is None
    assert idx.resolve_org_mention("United States House Committee", "lda-covered-office") is None


def test_ambiguous_school_short_name_stays_unassigned_even_after_location_removal():
    idx = _sample_enhanced_index()
    school = OrgTarget("org:school", "ipeds_unitid", "461351", "Manhattan Institute", "postsecondary_institution")
    policy = OrgTarget("org:policy", "ein", "132912529", "Manhattan Institute for Policy Research", "nonprofit")
    idx.auth_unique_norm[normalize_org_label(school.canonical_name)] = school
    idx.pub_unique_norm[normalize_org_label(policy.canonical_name)] = policy
    for label in ("Manhattan Institute", "The Manhattan Institute", "Manhattan Institute, New York, NY"):
        assert idx.resolve_witness_org(label, "Senior Fellow") is None
    assert idx.resolve_witness_org(policy.canonical_name, "Senior Fellow")[0] == policy


def test_court_alias_does_not_override_a_location() -> None:
    idx = _sample_enhanced_index()
    court = OrgTarget("org:court", "courtlistener_court", "vid", "District Court, Virgin Islands", "court")
    for label in ("Virgin Islands", court.canonical_name):
        idx.gov_unique_norm[normalize_org_label(label)] = court
    for label in ("U.S. Virgin Islands", "United States Virgin Islands", "Virgin Islands"):
        assert idx.resolve_witness_org(label, "Governor") is None
    assert idx.resolve_witness_org(court.canonical_name, "Judge")[0] == court
