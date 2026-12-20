"""Unit tests for Wave 7 WITNESS-ORG-CONSOLIDATION (seed-v40) helpers and fail-closed guards."""

from __future__ import annotations

import pytest

from spicyentities.acquisitions.witness_org_and_final_consolidation import (
    CanonicalOrgIndex,
    OrgTarget,
    _is_one_edit_away,
    normalize_org_label,
)


def _sample_org_index() -> CanonicalOrgIndex:
    doe = OrgTarget("org:doe", "federal_agencies", "energy-department", "Energy Department", "federal_agency")
    epa = OrgTarget(
        "org:epa", "federal_agencies", "environmental-protection-agency", "Environmental Protection Agency", "federal_agency"
    )
    ftc = OrgTarget("org:ftc", "federal_agencies", "federal-trade-commission", "Federal Trade Commission", "federal_agency")
    dot = OrgTarget(
        "org:dot", "federal_agencies", "transportation-department", "Transportation Department", "federal_agency"
    )
    faa = OrgTarget(
        "org:faa", "federal_agencies", "federal-aviation-administration", "Federal Aviation Administration", "federal_agency"
    )
    gpo = OrgTarget(
        "org:gpo", "federal_agencies", "government-publishing-office", "Government Publishing Office", "federal_agency"
    )
    nasa = OrgTarget(
        "org:nasa",
        "federal_agencies",
        "national-aeronautics-and-space-administration",
        "National Aeronautics and Space Administration",
        "federal_agency",
    )
    whitman = OrgTarget("org:wsg", "sam", "WSG123456789", "THE WHITMAN STRATEGY GROUP LLC", "sam_registrant")
    columbia = OrgTarget("org:col", "ipeds_unitid", "190150", "Columbia University in the City of New York", "institution")

    fed_by_slug = {
        "energy-department": doe,
        "environmental-protection-agency": epa,
        "federal-trade-commission": ftc,
        "transportation-department": dot,
        "federal-aviation-administration": faa,
        "government-publishing-office": gpo,
        "national-aeronautics-and-space-administration": nasa,
    }
    fed_alias_map = {
        "energy department": doe,
        "department of energy": doe,
        "u s department of energy": doe,
        "doe": doe,
        "environmental protection agency": epa,
        "u s environmental protection agency": epa,
        "epa": epa,
        "federal trade commission": ftc,
        "ftc": ftc,
        "transportation department": dot,
        "department of transportation": dot,
        "u s department of transportation": dot,
        "federal aviation administration": faa,
        "faa": faa,
        "government printing office": gpo,
        "government publishing office": gpo,
        "gpo": gpo,
        "nasa": nasa,
        "national aeronautics and space administration": nasa,
    }
    pub_unique_norm = {
        "whitman strategy group": whitman,
        "columbia university": columbia,
    }
    return CanonicalOrgIndex(
        fed_by_slug=fed_by_slug,
        fed_alias_map=fed_alias_map,
        gov_unique_norm={},
        pub_unique_norm=pub_unique_norm,
    )


def test_normalize_org_label_strips_legal_suffixes_and_parentheticals() -> None:
    assert normalize_org_label("The Heritage Foundation, Inc. (Washington, D.C.)") == "heritage foundation"
    assert normalize_org_label("Morgan, Lewis & Bockius LLP") == "morgan lewis and bockius"
    assert normalize_org_label("  ") == ""


def test_is_one_edit_away_exact_typo_and_length_guards() -> None:
    assert _is_one_edit_away("lichfield group", "litchfield group")
    assert _is_one_edit_away("trout unlimited", "trout unlimted")
    assert _is_one_edit_away("barnes and thornburg", "barns and thornburg")
    assert _is_one_edit_away("national veteran small business", "national veterans small business")
    assert not _is_one_edit_away("short org", "short orgs")  # < 10 chars rejected
    assert not _is_one_edit_away("american medical association", "american dental association")


def test_org_index_federal_agency_and_state_agency_exclusion() -> None:
    idx = _sample_org_index()
    hit = idx.resolve("Office of Policy, U.S. Department of Energy", "Director", exclude_former=True)
    assert hit is not None
    assert hit[0].anchor_identifier == "energy-department"
    assert hit[1] == "federal_agency_org"

    # Cabinet title when org is blank
    cab = idx.resolve("", "Secretary of Energy", exclude_former=True)
    assert cab is not None
    assert cab[0].anchor_identifier == "energy-department"
    assert cab[1] == "federal_cabinet_title"

    # State agency MUST NOT map to federal agency
    assert idx.resolve("Texas Department of Transportation", "Director", exclude_former=True) is None
    assert idx.resolve("State of Maryland Department of Energy", "Secretary", exclude_former=True) is None


def test_org_index_strips_accompanied_by_and_excludes_former_or_nominee_on_edges() -> None:
    idx = _sample_org_index()

    # Accompanied by must never override primary witness agency
    peters = idx.resolve(
        "Department of Transportation; accompanied by Hon. Robert A. Sturgell, Acting Administrator, Federal Aviation Administration",
        "Secretary",
        exclude_former=True,
    )
    assert peters is not None
    assert peters[0].anchor_identifier == "transportation-department"

    # Former suffix stripped so current agency/org wins
    carson = idx.resolve(
        "Office of Inspector General, Government Printing Office and Former Deputy Assistant Inspector General for Audits, NASA",
        "Assistant Inspector General",
        exclude_former=True,
    )
    assert carson is not None
    assert carson[0].anchor_identifier == "government-publishing-office"

    whitman = idx.resolve(
        "The Whitman Strategy Group; Former Governor, State of New Jersey; and Former EPA Administrator",
        "President",
        exclude_former=True,
    )
    assert whitman is not None
    assert whitman[0].anchor_system == "sam"
    assert whitman[0].anchor_identifier == "WSG123456789"

    # Strictly former / retired / unconfirmed nominee positions produce NO testified_representing edge
    assert idx.resolve("Federal Trade Commission", "Former Chairman and Commissioner", exclude_former=True) is None
    assert idx.resolve("Department of Energy", "Nominee to be Assistant Secretary of Energy", exclude_former=True) is None
    assert idx.resolve("", "to be an Assistant Secretary of Energy", exclude_former=True) is None

    # Whereas Stage 1 person dedupe (exclude_former=False) retains former agency signal
    dedupe_hit = idx.resolve("Federal Trade Commission", "Former Chairman and Commissioner", exclude_former=False)
    assert dedupe_hit is not None
    assert dedupe_hit[0].anchor_identifier == "federal-trade-commission"


@pytest.mark.parametrize("role", ["Federal Transit Administrator Designate", "of Kansas, to be Assistant Secretary"])
def test_prospective_role_cannot_bind_organization_but_keeps_person_signal(role: str) -> None:
    idx = _sample_org_index()
    agency = "Department of Transportation"
    assert idx.resolve(agency, role, exclude_former=True) is None
    assert idx.resolve(agency, role, exclude_former=False) is not None
    assert idx.resolve(agency, "Designated Federal Officer", exclude_former=True) is not None


def test_candidate_filter_distinguishes_unknown_from_contradicted_testimony() -> None:
    import duckdb

    from spicyentities.hearing_representation import listing_filter

    with duckdb.connect() as con:
        assert con.sql(f"""
            SELECT w.name FROM (SELECT *, NULL::VARCHAR AS on_behalf_of, NULL::BLOB AS record_sha FROM (VALUES
                ('Unknown', NULL, NULL, 'a', 1),
                ('No', false, NULL, 'b', 1),
                ('Contradiction', true, NULL, 'c', 2),
                ('Jane to be Director', NULL, NULL, 'd', 1),
                ('Replaced', true, 'b', 'e', 1),
                ('Explicit nominee', NULL, NULL, 'af560164d46ffc72', 1),
                ('Oath with historical link', NULL, NULL, '0b2f7030a643fa32', 1),
                ('Oath without historical link', NULL, NULL, 'e4f7d64edb4b2d01', 1)
            ) t(name, testified, superseded_by, witness_key, event_id)) w
            JOIN (VALUES (1, NULL), (2, true)) m(event_id, not_held) USING(event_id)
            WHERE {listing_filter()}
        """).fetchall() == [("Unknown",)]


def test_state_constituency_does_not_make_a_federal_legislator_a_state_representative() -> None:
    idx = _sample_org_index()
    state = OrgTarget("org:il", "sam", "GQ46SB5L2HK4", "State of Illinois", "sam_registrant")
    idx.pub_unique_norm["state of illinois"] = state
    assert idx.resolve("State of Illinois", "United States Senator", exclude_former=True) is None
    assert idx.resolve("State of Illinois", "Governor", exclude_former=True)[0] == state


def test_ambiguous_short_name_is_insufficient_for_a_school_link() -> None:
    idx = _sample_org_index()
    school = OrgTarget("org:school", "ipeds_unitid", "461351", "Manhattan Institute", "postsecondary_institution")
    idx.pub_unique_norm[normalize_org_label(school.canonical_name)] = school
    assert idx.resolve("The Manhattan Institute", "Senior Fellow", exclude_former=True) is None


@pytest.mark.parametrize("label, role", [
    ("U.S. Social Security Administration (Appearing in a Personal Capacity)", "Judge"),
    ("Department of Transportation", "Speaking on behalf of union members"),
    ("Minnesota, accompanied by counsel", "Claremont"),
    ("The Williams Company", "Senior Vice President"),
    ("Inc., Pittsburgh, PA", "Basic Business Concepts"),
])
def test_unsupported_hearing_roles_and_locations(label, role) -> None:
    idx = _sample_org_index()
    school = OrgTarget("org:school", "ipeds_unitid", "174066", "University of Minnesota", "postsecondary_institution")
    for alias in ("Minnesota", "Williams", "Pittsburgh, PA", label):
        idx.pub_unique_norm[normalize_org_label(alias)] = school
    assert idx.resolve(label, role, exclude_former=True) is None


def test_an_explicit_party_requires_the_same_source_and_target(monkeypatch):
    import duckdb
    import pyarrow as pa

    from spicyentities import hearing_representation as policy

    key, (digest, system, target) = next(iter(policy.CONFIRMED.items()))
    listing = pa.table({
        "witness_key": [key], "event_id": [1], "name": ["Speaker"],
        "position": ["Director"], "organization": ["Listed unit"],
        "on_behalf_of": ["Named organization"], "record_sha": [bytes.fromhex(digest)],
        "testified": [True], "superseded_by": [None],
        "source": ["house_xml"], "source_locator": ["panel"], "listing_status": ["listed"],
    })
    meetings = pa.table({"event_id": [1], "not_held": [False]})
    data = {"wit-ct-witnesses": listing, "wit-ct-meetings": meetings}

    class Pinned:
        def table(self, name, columns):
            return data[name].select(columns)

    with duckdb.connect() as con:
        con.register("w", listing)
        con.register("m", meetings)
        assert con.sql(f"SELECT {policy.listing_filter()} FROM w JOIN m USING(event_id)").fetchone() == (True,)
        con.register("w", listing.set_column(6, "record_sha", pa.array([b"x" * 32])))
        assert con.sql(f"SELECT {policy.listing_filter()} FROM w JOIN m USING(event_id)").fetchone() == (False,)

    monkeypatch.setattr(policy, "_house_negatives", lambda pins: {})
    monkeypatch.setattr(policy, "REVIEW", {})
    monkeypatch.setattr(policy, "CONFIRMED", {key: [digest, system, target]})
    edges = pa.table({
        "relationship_type": ["testified_representing"], "subject_identifier": [key],
        "object_system": [system], "object_identifier": [target],
    })
    policy.verify_representation_review(Pinned(), edges)
    with pytest.raises(ValueError, match="evidence changed"):
        policy.verify_representation_review(Pinned(), edges.set_column(3, "object_identifier", pa.array(["different"])))
    data["wit-ct-witnesses"] = listing.set_column(8, "superseded_by", pa.array(["replacement"]))
    with pytest.raises(ValueError, match="superseded"):
        policy.verify_representation_review(Pinned(), edges)


def test_enrollment_and_student_representation_are_different() -> None:
    idx = _sample_org_index()
    agency = "Department of Transportation"
    for title in ("Student Athlete", "Student Veteran, Bachelor of Science in Nursing", "Graduate"):
        assert idx.resolve(agency, title, exclude_former=True) is None
    for title in ("Student Representative", "Student Loan Ombudsman", "Director of Graduate Studies"):
        assert idx.resolve(agency, title, exclude_former=True) is not None


def test_house_replay_binds_source_evidence_even_for_listings_without_a_link(monkeypatch):
    """The checked-in replay covers more listings than the historical organization rows."""
    import json

    import pyarrow as pa

    from spicyentities import hearing_representation as policy
    from spicyentities.bundles import load_pins

    pins = load_pins()
    replay = json.loads(pins.bytes("witness-review-house-oath"))
    listings = [
        dict(witness_key=r["witness_key"], source=r["source"], source_locator=r["source_locator"],
             event_id=r["event_id"], record_sha=bytes.fromhex(r["record_sha"]), testified=None,
             listing_status="listed", superseded_by=None, name="Witness", organization="Listed unit",
             position="Director", on_behalf_of=None)
        for r in replay["corrections"]
    ]
    keys = {row["witness_key"] for row in listings}
    historical = sorted(keys.intersection(policy.REVIEW["reported_no"]))
    assert len(keys) == len(listings) == 32 and len(historical) == 17
    assert not keys.intersection(policy.CONFIRMED)
    monkeypatch.setattr(policy, "CONFIRMED", {})
    monkeypatch.setattr(policy, "REVIEW", {"reported_no": historical})
    edges = pa.Table.from_pylist([
        dict(relationship_type="testified_representing", subject_identifier=k,
             object_system="sam", object_identifier="test") for k in historical
    ])

    class Reviewed:
        def __getitem__(self, name):
            return pins[name]

        def bytes(self, name):
            assert name == "witness-review-house-oath"
            return json.dumps(replay).encode()

        def table(self, name, columns):
            if name == "wit-ct-witnesses":
                return pa.Table.from_pylist(listings).select(columns)
            assert name == "wit-ct-meetings"
            events = sorted({row["event_id"] for row in listings})
            return pa.table({"event_id": events, "not_held": [False] * len(events)})

    policy.verify_representation_review(Reviewed(), edges)
    unrelated = next(row for row in listings if row["witness_key"] not in historical)
    for field, stale in (("source_locator", "other panel"), ("record_sha", b"x" * 32),
                         ("event_id", -1), ("testified", True), ("superseded_by", "other")):
        with monkeypatch.context() as change:
            change.setitem(unrelated, field, stale)
            with pytest.raises(ValueError, match="differs from the original"):
                policy.verify_representation_review(Reviewed(), edges)
    with monkeypatch.context() as change:
        change.setitem(replay, "witnesses_sha256", "0" * 64)
        with pytest.raises(ValueError, match="does not match the pinned archive"):
            policy.verify_representation_review(Reviewed(), edges)
    replay["corrections"][0]["source_value"] = "Yes"
    with pytest.raises(ValueError, match="Invalid House testimony correction"):
        policy.verify_representation_review(Reviewed(), edges)
