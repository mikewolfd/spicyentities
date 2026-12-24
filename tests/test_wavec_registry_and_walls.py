"""Registry, metadata, statutory-wall, precision-gate, and hygiene tests for Wave C connectors."""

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
    normalize_ein,
)
from spicyentities.connectors.wavec_registry import (
    WAVEC_CANONICAL_SUBFAMILIES,
    WAVEC_CONNECTOR_CLASSES,
    WAVEC_CONNECTORS,
    WAVEC_GUARD_INTEGRATION_NOTES,
    WAVEC_LOCAL_GRAMMARS,
    WAVEC_NEW_REFSPEC_SCHEMES,
    WAVEC_NON_MERGE_KEY_ASSERTIONS,
    WAVEC_RELATIONSHIP_ASSERTERS,
    WAVEC_RELATIONSHIP_AUDIENCE_RULES,
    WAVEC_RELATIONSHIP_FAMILY_MAP,
    WAVEC_RELATIONSHIP_TYPES,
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

    # Every Wave C predicate belongs to exactly one canonical subfamily.
    subfamily_preds = [p for preds in WAVEC_CANONICAL_SUBFAMILIES.values() for p in preds]
    assert sorted(subfamily_preds) == sorted(WAVEC_RELATIONSHIP_TYPES)


def test_wavec_refspec_schemes_grammars_and_non_merge_keys() -> None:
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

    assert "fec_receipts" in WAVEC_GUARD_INTEGRATION_NOTES["permanently_forbidden_52_usc_tables"]
    assert "court_financial_disclosures" in WAVEC_GUARD_INTEGRATION_NOTES["permanently_forbidden_5_usc_13107_tables"]


def test_wavec_org_precision_gate_enforces_fail_closed(tmp_path: Path) -> None:
    # Review-queue rows (not merge-bearing positive judgements) pass cleanly with None.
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

    # Un-audited merge-bearing org judgement MUST fail closed inside precision.org_precision_gate().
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
    ],
)
def test_natural_person_and_placeholder_rejection(bad_name: str) -> None:
    assert is_natural_person_or_placeholder_org(bad_name) is True
    assert has_corporate_or_institutional_marker(bad_name) is False


@pytest.mark.parametrize("person_name", ["John Smith", "JOHN SMITH", "JONES", "Jane A. Doe", "Maria Garcia"])
def test_bare_person_names_lack_corporate_marker(person_name: str) -> None:
    assert has_corporate_or_institutional_marker(person_name) is False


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
    ],
)
def test_corporate_and_institutional_markers_accepted(org_name: str) -> None:
    assert has_corporate_or_institutional_marker(org_name) is True


def test_law_firm_filter_rejects_solo_individuals() -> None:
    assert is_likely_law_firm("WilmerHale LLP") is True
    assert is_likely_law_firm("Skadden, Arps, Slate, Meagher & Flom LLP") is True
    assert is_likely_law_firm("Covington & Burling LLP") is True
    assert is_likely_law_firm("Jane Doe, Esq.") is False
    assert is_likely_law_firm("John Smith") is False
    assert is_likely_law_firm("Individual") is False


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
