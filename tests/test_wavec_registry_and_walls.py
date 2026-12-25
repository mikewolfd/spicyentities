"""Registry, metadata, statutory-wall, privacy-classifier, precision-gate, and hygiene tests for Wave C connectors."""

from __future__ import annotations

import hashlib
import re
from datetime import date
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from spicyentities.bundles import Pins
from spicyentities.connector_engine import (
    _FORBIDDEN_ASSERTER_PATTERNS,
    _FORBIDDEN_PREDICATE_PATTERNS,
    StatutoryWallViolationError,
)
from spicyentities.connector_spec import ConnectorContext, ConnectorInputPin, ConnectorSpec
from spicyentities.connectors._wavec_common import (
    check_wavec_org_precision_gate,
    has_corporate_or_institutional_marker,
    is_likely_law_firm,
    is_natural_person_or_placeholder_org,
    is_truthy_flag,
    iter_sequence,
    match_corroborated_org,
    normalize_ein,
    probe_agency_crosswalk,
    resolve_agency_target,
)
from spicyentities.connectors.wavec_registry import (
    WAVEC_CANONICAL_SUBFAMILIES,
    WAVEC_CATEGORY_RULINGS,
    WAVEC_CONNECTOR_CLASSES,
    WAVEC_CONNECTORS,
    WAVEC_GUARD_INTEGRATION_NOTES,
    WAVEC_LOCAL_GRAMMARS,
    WAVEC_NEW_REFSPEC_SCHEMES,
    WAVEC_NON_IDENTITY_HOLD_CATEGORIES,
    WAVEC_NON_MERGE_KEY_ASSERTIONS,
    WAVEC_RELATIONSHIP_ASSERTERS,
    WAVEC_RELATIONSHIP_AUDIENCE_RULES,
    WAVEC_RELATIONSHIP_FAMILY_MAP,
    WAVEC_RELATIONSHIP_TYPES,
    WAVEC_RULINGS,
    WAVEC_SYSTEM_DEFINITIONS,
    get_wavec_connectors,
    validate_wavec_connector_metadata,
)
from spicyentities.entity_graph import RELATIONSHIP_FAMILIES
from spicyentities.guards import NON_MERGE_KEY_SYSTEMS


def _write_pin(path: Path, table: pa.Table, *, system: str = "test", scope: str = "unit") -> ConnectorInputPin:
    path.parent.mkdir(parents=True, exist_ok=True)
    pq.write_table(table, path)
    digest = hashlib.sha256(path.read_bytes()).hexdigest()
    return ConnectorInputPin(
        system=system,
        provenance="retained",
        path=path,
        sha256=digest,
        observed_at="2026-12-24T00:00:00Z",
        scope=scope,
    )


def _sql_like_matches(value: str, pattern: str) -> bool:
    regex = "^" + re.escape(pattern.lower()).replace(r"\%", ".*").replace(r"\_", ".") + "$"
    return bool(re.match(regex, value.lower()))


def test_wavec_registry_all_eight_connectors_valid() -> None:
    connectors = get_wavec_connectors()
    assert len(WAVEC_CONNECTOR_CLASSES) == 8
    assert len(WAVEC_CONNECTORS) == 8
    assert len(connectors) == 8

    names = [c.name for c in connectors]
    assert names == [
        "irs990_grants",
        "lobbying_targets",
        "rulemaking_comments",
        "cms_open_payments",
        "fec_institutional",
        "courtlistener_institutional",
        "civic_oversight_and_vendors",
        "state_lobbying_and_travel",
    ]
    assert len(set(names)) == 8

    for conn in connectors:
        assert isinstance(conn, ConnectorSpec)
        violations = validate_wavec_connector_metadata(conn)
        assert violations == [], f"{conn.name} metadata violations: {violations}"


def test_wavec_predicates_and_asserters_clear_engine_forbidden_patterns() -> None:
    for pred in WAVEC_RELATIONSHIP_TYPES:
        for pat in _FORBIDDEN_PREDICATE_PATTERNS:
            assert not _sql_like_matches(pred, pat), f"Predicate {pred!r} tripped forbidden pattern {pat!r}"
        assert pred in WAVEC_RELATIONSHIP_FAMILY_MAP
        assert WAVEC_RELATIONSHIP_FAMILY_MAP[pred] in RELATIONSHIP_FAMILIES
        assert pred in WAVEC_RELATIONSHIP_AUDIENCE_RULES

    for asserter in WAVEC_RELATIONSHIP_ASSERTERS:
        for pat in _FORBIDDEN_ASSERTER_PATTERNS:
            assert not _sql_like_matches(asserter, pat), f"Asserter {asserter!r} tripped forbidden pattern {pat!r}"

    # P0-4 & P2-4: Dedicated CMS hospital-payments asserter registered; unused scorecard asserter absent.
    assert WAVEC_RELATIONSHIP_ASSERTERS["cms:open-payments-hospital-payments"] == "cms_open_payments_hospital_payments"
    assert "scorecards:publishers" not in WAVEC_RELATIONSHIP_ASSERTERS

    # Every Wave C predicate belongs to exactly one canonical subfamily.
    subfamily_preds = [p for preds in WAVEC_CANONICAL_SUBFAMILIES.values() for p in preds]
    assert sorted(subfamily_preds) == sorted(WAVEC_RELATIONSHIP_TYPES)

    # Wave 2 6-family split: the 5 grant/payment predicates map to grants_payments (not ownership_control).
    for gp_pred in (
        "granted_to",
        "paid_vendor",
        "pharma_payment_to_hospital",
        "manufactures_covered_drug",
        "election_vendor_paid_by",
    ):
        assert WAVEC_RELATIONSHIP_FAMILY_MAP[gp_pred] == "grants_payments"


def test_wavec_refspec_schemes_grammars_multiplicity_and_non_merge_keys() -> None:
    # P2-1: Synthetic bills are NEVER minted as organization entities.
    assert "state_bill" not in WAVEC_SYSTEM_DEFINITIONS
    assert "state-bill-id" not in WAVEC_NEW_REFSPEC_SCHEMES
    assert WAVEC_RELATIONSHIP_TYPES["state_lobbied_bill"][1] == (
        "ocd_organization",
        "cisa_dotgov_org",
        "state_legislature",
        "org_mention",
    )

    # P0-2: Hash-keyed Tier-2 local grammars (NEVER bare EIN or bare CMS CCN!).
    assert WAVEC_LOCAL_GRAMMARS["irs990_grant_org"] == r"^irs990-org:[0-9a-f]{16}$"
    assert WAVEC_LOCAL_GRAMMARS["irs527_org"] == r"^irs527-org:[0-9a-f]{16}$"
    assert WAVEC_LOCAL_GRAMMARS["cms_open_payments_hospital"] == r"^cms-hosp-op:[0-9a-f]{16}$"
    assert "irs527_org" in WAVEC_SYSTEM_DEFINITIONS

    # P1-5: Non-global publisher/state-scoped org schemes MUST carry multiplicity='multiple'.
    for scheme_name in (
        "cms-open-payments-entity-id",
        "courtlistener-school-id",
        "scorecard-publisher-id",
        "state-lobbying-firm-id",
        "state-lobbying-client-id",
        "state-lobbyist-id",
    ):
        assert WAVEC_NEW_REFSPEC_SCHEMES[scheme_name]["multiplicity"] == "multiple"

    for scheme_name, meta in WAVEC_NEW_REFSPEC_SCHEMES.items():
        pat = str(meta["pattern"])
        re.compile(pat)
        assert meta["system"] in WAVEC_SYSTEM_DEFINITIONS
        assert WAVEC_SYSTEM_DEFINITIONS[str(meta["system"])] == scheme_name

    for sys_name, pat in WAVEC_LOCAL_GRAMMARS.items():
        re.compile(pat)
        assert sys_name in WAVEC_SYSTEM_DEFINITIONS
        assert WAVEC_SYSTEM_DEFINITIONS[sys_name] is None

    for key in WAVEC_NON_MERGE_KEY_ASSERTIONS:
        assert key in NON_MERGE_KEY_SYSTEMS

    # P1-5: Category rulings, non-identity holds, and publish_public.py:2399 parity notes exported.
    for cat, ruling in WAVEC_CATEGORY_RULINGS.items():
        assert ruling in WAVEC_RULINGS, f"Category {cat!r} references missing ruling {ruling!r}"
    assert WAVEC_NON_IDENTITY_HOLD_CATEGORIES == frozenset({
        "irs990-self-grant",
        "lda-target-agency-unmapped",
        "reg-comments-agency-unmapped",
    })
    assert "state-dual-employment-ambiguous" not in WAVEC_NON_IDENTITY_HOLD_CATEGORIES
    assert any("publish_public.py:2399" in note for note in WAVEC_GUARD_INTEGRATION_NOTES["parity_files_to_update_together"])
    assert "fec_receipts" in WAVEC_GUARD_INTEGRATION_NOTES["permanently_forbidden_52_usc_tables"]
    assert "court_financial_disclosures" in WAVEC_GUARD_INTEGRATION_NOTES["permanently_forbidden_5_usc_13107_tables"]


def test_wavec_org_precision_gate_enforces_fail_closed(tmp_path: Path) -> None:
    assert check_wavec_org_precision_gate([
        {
            "record_kind": "review_queue",
            "entity_kind": "organization",
            "left_source_system": "org_mention",
            "right_source_system": None,
            "verdict_or_proposed": "positive",
            "method_version": "rulemaking-comments-connector@1.0",
            "actor": "connector:rulemaking-comments",
            "retracted_at": None,
        }
    ]) is None

    empty_pins = Pins({}, key=(str(tmp_path), "wavec-unit"))
    with pytest.raises(ValueError, match="Org precision gate"):
        check_wavec_org_precision_gate(
            [
                {
                    "record_kind": "judgement",
                    "entity_kind": "organization",
                    "left_source_system": "org_mention",
                    "right_source_system": "sam",
                    "verdict_or_proposed": "positive",
                    "method_version": "unverified-org-merge@1.0",
                    "actor": "connector:test",
                    "retracted_at": None,
                }
            ],
            pins=empty_pins,
            post_estimate_registry=(),
        )


@pytest.mark.parametrize(
    "bad_name",
    [
        "",
        "   ",
        "Individual",
        "Self",
        "Citizen",
        "Private Citizen",
        "Concerned Citizen",
        "None",
        "N/A",
        "NA",
        "Retired",
        "Student",
        "Anonymous",
        "SMITH, JOHN",
        "SMITH, JOHN A.",
        "Mr. John Doe",
        "jane.doe@example.com",
        "12345",
        # P0-1 planted adversarial privacy bypasses:
        "Dr. John Law",
        "Mr. & Mrs. Doe",
        "John & Mary Smith",
        "John and Mary Smith",
        "BANK, JOHN",
        "CHURCH, MARY",
        "LAW, DAVID",
        "Concerned Citizen for Action",
        "Retired Nurse",
        "Individual Teacher",
        "Private Citizen Group",
        "Self Employed Consultant",
        "Dr. Jane Smith, MD",
        "Mrs. Mary Trust",
    ],
)
def test_p0_1_natural_person_and_placeholder_rejection(bad_name: str) -> None:
    assert is_natural_person_or_placeholder_org(bad_name) is True
    assert has_corporate_or_institutional_marker(bad_name) is False
    assert is_likely_law_firm(bad_name) is False


@pytest.mark.parametrize(
    "person_name",
    [
        "John Smith",
        "JOHN SMITH",
        "JONES",
        "Jane A. Doe",
        "Maria Garcia",
        # P0-1 surname / state-abbr / generic-word collisions MUST NOT trigger corporate or law-firm markers:
        "John Church",
        "Mary Bank",
        "David Law",
        "Sarah Press",
        "Alice Power",
        "Robert Justice",
        "Robert Counsel",
        "John Smith, PA",
        "Jane Doe, PC",
        "Michael Watch",
        "Susan Group",
        "Thomas Service",
    ],
)
def test_p0_1_bare_person_and_surname_collisions_lack_corporate_and_law_firm_markers(person_name: str) -> None:
    assert has_corporate_or_institutional_marker(person_name) is False
    assert is_likely_law_firm(person_name) is False


@pytest.mark.parametrize(
    "org_name",
    [
        "Pfizer Inc.",
        "Lockheed Martin Corporation",
        "WilmerHale LLP",
        "American Petroleum Institute",
        "U.S. Chamber of Commerce",
        "AT&T",
        "AFL-CIO",
        "AARP",
        "City of Chicago",
        "Harvard University",
        "Johns Hopkins Hospital",
        "Law Offices of Smith & Associates",
        "Goldman Sachs & Co.",
        "JPMorgan Chase Bank, N.A.",
        "League of Conservation Voters",
        "First National Bank",
        "American Civil Liberties Union",
    ],
)
def test_p0_1_corporate_and_institutional_markers_accepted(org_name: str) -> None:
    assert is_natural_person_or_placeholder_org(org_name) is False
    assert has_corporate_or_institutional_marker(org_name) is True


def test_p0_1_law_firm_filter_rejects_individuals_and_married_couples() -> None:
    assert is_likely_law_firm("WilmerHale LLP") is True
    assert is_likely_law_firm("Skadden, Arps, Slate, Meagher & Flom LLP") is True
    assert is_likely_law_firm("Covington & Burling LLP") is True
    assert is_likely_law_firm("Law Offices of Smith & Associates") is True
    assert is_likely_law_firm("Acme Legal, P.C.") is True

    for non_firm in (
        "Jane Doe, Esq.",
        "John Smith",
        "Individual",
        "Dr. John Law",
        "David Law",
        "Mr. & Mrs. Doe",
        "John & Mary Smith",
        "John and Mary Smith",
        "John Smith, PA",
        "Jane Doe, PC",
        "Robert Counsel",
    ):
        assert is_likely_law_firm(non_firm) is False, f"{non_firm!r} must NOT pass is_likely_law_firm"


def test_p0_3_match_corroborated_org_enforces_allowed_systems_and_drops_bare_name_fallback() -> None:
    by_ein = {
        "131684331": [
            ("org:ford", "sam", "UEIFORD00001", "ford foundation", "NY"),
            ("org:bank", "fdic_cert", "12345", "first civic bank", "NY"),
        ],
    }
    by_name_state = {
        ("ford foundation", "NY"): [("org:ford", "sam", "UEIFORD00001")],
        ("first civic bank", "NY"): [("org:bank", "fdic_cert", "12345")],
        ("pfizer inc", "NY"): [("org:pfizer", "sec", "0000078003")],
    }

    # Allowed system + EIN + exact name + agreeing state -> matches!
    assert match_corroborated_org(
        "Ford Foundation",
        allowed_systems=frozenset({"sam", "sec"}),
        ein="131684331",
        state="NY",
        by_ein=by_ein,
        by_name_state=by_name_state,
    ) == ("sam", "UEIFORD00001", "ein+exact_name")

    # Disagreeing state on EIN + exact name -> MUST NOT match!
    assert match_corroborated_org(
        "Ford Foundation",
        allowed_systems=frozenset({"sam", "sec"}),
        ein="131684331",
        state="CA",
        by_ein=by_ein,
        by_name_state=by_name_state,
    ) is None

    # Disallowed base system (fdic_cert) -> MUST NOT match when only sam/sec allowed!
    assert match_corroborated_org(
        "First Civic Bank",
        allowed_systems=frozenset({"sam", "sec"}),
        ein="131684331",
        state="NY",
        by_ein=by_ein,
        by_name_state=by_name_state,
    ) is None

    # Bare corporate name WITHOUT state or EIN -> MUST NOT auto-match (P0-3 removed bare-name fallback)!
    assert match_corroborated_org(
        "Pfizer Inc.",
        allowed_systems=frozenset({"sam", "sec"}),
        state=None,
        by_ein=by_ein,
        by_name_state=by_name_state,
    ) is None

    # With matching state -> matches!
    assert match_corroborated_org(
        "Pfizer Inc.",
        allowed_systems=frozenset({"sam", "sec"}),
        state="NY",
        by_ein=by_ein,
        by_name_state=by_name_state,
    ) == ("sec", "0000078003", "exact_name+state")


def test_common_helpers_truthy_flag_and_iter_sequence() -> None:
    # P0-5: Boolean False and false-like strings MUST be False!
    for fval in (None, False, 0, "", "false", "False", "FALSE", "0", "N", "no", "none", "null", "f"):
        assert is_truthy_flag(fval) is False
    for tval in (True, 1, "true", "Y", "REFUND", "X"):
        assert is_truthy_flag(tval) is True

    # P2-2: Bare string does NOT iterate into single characters!
    assert list(iter_sequence("Verizon")) == ["Verizon"]
    assert list(iter_sequence(["A", "B"])) == ["A", "B"]
    assert list(iter_sequence(None)) == []
    assert list(iter_sequence({"name": "Corp"})) == [{"name": "Corp"}]


def test_ein_hygiene_rejects_placeholders() -> None:
    assert normalize_ein("13-1684331") == "131684331"
    assert normalize_ein("042103580") == "042103580"
    for bad in ("", "000000000", "999999999", "123456789", "987654321", "111111111", "12345", "abcdefghi"):
        assert normalize_ein(bad) is None


@pytest.mark.parametrize(
    "forbidden_table",
    [
        "fec_receipts",
        "fec_inaugural_donations",
        "irs527_contributions",
        "fec_intercommittee_transactions",
        "fec_bundled_contributions",
        "court_financial_disclosures",
        "court_financial_disclosure_investments",
        "house_disclosures",
        "senate_disclosures",
        "executive_disclosures",
    ],
)
def test_every_wavec_connector_rejects_planted_statutory_wall_tables(
    tmp_path: Path, forbidden_table: str
) -> None:
    dummy = _write_pin(
        tmp_path / f"{forbidden_table}.parquet",
        pa.table({"id": ["1"]}),
        system=forbidden_table,
        scope=forbidden_table,
    )
    for conn in get_wavec_connectors():
        ctx = ConnectorContext(
            as_of=date(2026, 12, 24),
            base_tables={},
            scratch_dir=tmp_path / "scratch" / conn.name,
            input_pins={forbidden_table: dummy},
        )
        with pytest.raises(StatutoryWallViolationError):
            conn.extract(ctx)


def test_zero_private_paths_in_wavec_source_files() -> None:
    repo_root = Path(__file__).resolve().parents[1]
    connectors_dir = repo_root / "src" / "spicyentities" / "connectors"
    tests_dir = repo_root / "tests"
    reviews_dir = repo_root / "evaluation" / "visual-reviews"
    wavec_files = [
        connectors_dir / "_wavec_common.py",
        connectors_dir / "irs990_grants.py",
        connectors_dir / "lobbying_targets.py",
        connectors_dir / "rulemaking_comments.py",
        connectors_dir / "cms_open_payments.py",
        connectors_dir / "fec_institutional.py",
        connectors_dir / "courtlistener_institutional.py",
        connectors_dir / "civic_oversight_and_vendors.py",
        connectors_dir / "state_lobbying_and_travel.py",
        connectors_dir / "wavec_registry.py",
        *sorted(tests_dir.glob("test_wavec_*.py")),
        *sorted(reviews_dir.glob("wavec-*.md")),
    ]
    forbidden_needles = (
        "/" + "Users/",
        "~" + "/",
        "." + "gemini",
        "/" + "private/",
    )
    for path in wavec_files:
        text = path.read_text(encoding="utf-8")
        for needle in forbidden_needles:
            assert needle not in text, f"Private path {needle!r} leaked in {path.name}"


def test_wavec_all_eight_connectors_have_real_raw_visual_reviews_and_docs() -> None:
    repo_root = Path(__file__).resolve().parents[1]
    seen_docs: set[str] = set()
    for conn in get_wavec_connectors():
        vref = conn.raw_visual_review_ref
        assert vref.disposition in ("valid", "corrected"), (
            f"{conn.name} still has disposition={vref.disposition!r}"
        )
        # Reject placeholder repeated-hex SHA-256 values ("1"*64 .. "8"*64, etc.)
        assert len(set(vref.original_sha256)) > 4, (
            f"{conn.name} has placeholder original_sha256={vref.original_sha256!r}"
        )
        doc_path = repo_root / vref.review_doc_path
        assert doc_path.is_file(), f"Missing visual review doc for {conn.name}: {doc_path}"
        doc_text = doc_path.read_text(encoding="utf-8")
        assert vref.original_sha256 in doc_text, (
            f"{conn.name} review doc {vref.review_doc_path} must cite verified original_sha256 {vref.original_sha256}"
        )
        seen_docs.add(vref.review_doc_path)
    assert len(seen_docs) == 8


def test_visual_review_regressions_placeholders_and_lda_agency_crosswalk() -> None:
    for placeholder in (
        "SEE STATEMENT",
        "SEE SCHEDULE ATTACHED",
        "See Attached",
        "See Attached Schedule",
    ):
        assert is_natural_person_or_placeholder_org(placeholder) is True

    by_code, by_name = probe_agency_crosswalk({})
    assert resolve_agency_target("Army, Dept of (Corps of Engineers)", by_code=by_code, by_name=by_name) == (
        "federal_agencies",
        "army-department",
    )
    assert resolve_agency_target("Army, Dept of (Other)", by_code=by_code, by_name=by_name) == (
        "federal_agencies",
        "army-department",
    )
    assert resolve_agency_target("Navy, Dept of", by_code=by_code, by_name=by_name) == (
        "federal_agencies",
        "navy-department",
    )
    assert resolve_agency_target("Air Force, Dept of", by_code=by_code, by_name=by_name) == (
        "federal_agencies",
        "air-force-department",
    )
    assert resolve_agency_target("President of the U.S.", by_code=by_code, by_name=by_name) == (
        "federal_agencies",
        "executive-office-of-the-president",
    )
    assert resolve_agency_target("EOP", by_code=by_code, by_name=by_name) == (
        "federal_agencies",
        "executive-office-of-the-president",
    )
    assert resolve_agency_target("ODNI", by_code=by_code, by_name=by_name) == (
        "federal_agencies",
        "national-intelligence-office-of-the-national-director",
    )
    assert resolve_agency_target("EXIM", by_code=by_code, by_name=by_name) == (
        "federal_agencies",
        "export-import-bank",
    )
