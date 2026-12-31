"""Date precision, source boundaries and public interval reads (ss-gtwx/ss-llh1)."""

from collections import Counter
from datetime import date
import json

import duckdb
import pyarrow as pa
import pytest

from spicyentities._seed_data import _edge
from spicyentities.acquisitions import official_tenures as tenures
from spicyentities.acquisitions.official_tenures import _episode, _memberships, _president
from spicyentities.guards import relationship_guards
from spicyentities.paths import DATAMAP_ROOT, REPO_ROOT

BIO = "B001236"
SEAT = "ssaf00"
DAY = date.fromisoformat


def test_history_splits_on_a_gap_or_a_new_congress_and_preserves_bounds():
    snapshots = [
        (DAY(day), key, "a" * 64, {(BIO, SEAT)} if present else set())
        for day, key, present in (("2024-01-06", "a", True), ("2024-02-15", "b", True),
                                  ("2024-03-18", "c", False), ("2024-08-23", "d", True),
                                  ("2025-01-04", "e", True))
    ]
    rows = list(_memberships(snapshots))
    assert [(r["valid_from"], r["valid_through"], r["observation_count"]) for r in rows] == [
        (DAY("2024-01-06"), DAY("2024-02-15"), 2),
        (DAY("2024-08-23"), DAY("2024-08-23"), 1),
        (DAY("2025-01-04"), DAY("2025-01-04"), 1),
    ]
    locators = [json.loads(r["evidence_locator"].split("#", 1)[1]) for r in rows]
    assert locators[0]["next"] == locators[1]["prior"] == "c"
    assert locators[1]["next"] is locators[2]["prior"] is None
    assert all(r["audience"] == "internal_evidence_only" and r["validity_basis"] == "observed_span" for r in rows)


def test_committee_refresh_requires_new_terms_even_with_continuing_senators(monkeypatch, tmp_path):
    log = b"old 2027-01-02T12:00:00Z\nnew 2027-01-03T12:00:00Z\n"
    roster = b"HSTT: [{bioguide: X000001}]\nSSAF: [{bioguide: X000002}]\nJSEC: [{bioguide: X000001}]"
    monkeypatch.setattr(tenures, "_git", lambda repo, command, *args: log if command == "log" else roster)
    terms = {
        "X000001": [("2025-01-03", "2027-01-03", "rep")],
        "X000002": [("2025-01-03", "2031-01-03", "sen")],
    }
    stats = Counter()
    with pytest.raises(ValueError, match=r"2027-01-03 .*Congress 120.*2/3.*p1-receipts.*REVISION"):
        list(_memberships(tenures._snapshots(tmp_path, terms, stats)))
    assert stats["no_matching_term"] == 2

    terms["X000001"].append(("2027-01-03", "2029-01-03", "rep"))
    stats = Counter()
    rows = list(_memberships(tenures._snapshots(tmp_path, terms, stats)))
    assert stats["no_matching_term"] == 0
    assert len(rows) == 6
    for day in (DAY("2027-01-02"), DAY("2027-01-03")):
        assert {r["object_identifier"] for r in rows if r["valid_from"] == r["valid_through"] == day} == {
            "hstt00", "ssaf00", "jsec00",
        }


def test_newest_roster_supersedes_transition_misses_but_not_stale_terms(monkeypatch, tmp_path):
    def git(repo, command, *args):
        if command == "log":
            return b"transition 2027-01-04T12:00:00Z\nlatest 2027-02-01T12:00:00Z\n"
        if args[0].startswith("transition:"):
            return b"HSTT: [{bioguide: X000001}]\nSSAF: [{bioguide: X000002}]"
        return b"SSAF: [{bioguide: X000002}]"

    monkeypatch.setattr(tenures, "_git", git)
    terms = {
        "X000001": [("2025-01-03", "2027-01-03", "rep")],
        "X000002": [("2025-01-03", "2031-01-03", "sen")],
    }
    with pytest.raises(ValueError, match="2027-01-04 .*Congress 120.*1/2"):
        list(tenures._snapshots(tmp_path, terms, Counter()))

    # Both pins cover the 120th. An outgoing member remains in January only.
    terms["X000003"] = [("2027-01-03", "2029-01-03", "rep")]
    stats = Counter()
    rows = list(_memberships(tenures._snapshots(tmp_path, terms, stats)))
    assert stats["no_matching_term"] == 1
    assert len(rows) == 1
    assert rows[0]["observation_count"] == 2
    assert rows[0]["valid_through"] == DAY("2027-02-01")


def test_snapshot_counts_only_supported_seats_and_allows_five_percent_missing(monkeypatch, tmp_path):
    terms = {f"X{i:06}": [("2025-01-03", "2031-01-03", "sen")] for i in range(19)}
    members = [*terms, "X999999"]

    def git(repo, command, *args):
        if command == "log":
            return b"reset 2027-01-03T12:00:00Z\nnew 2027-01-12T12:00:00Z\n"
        if args[0].startswith("reset:"):
            return b"[]"
        return json.dumps({"SSAF": [{"bioguide": bio} for bio in members], "invalid": [{}] * 30}).encode()

    monkeypatch.setattr(tenures, "_git", git)
    # Even a small miss matters when every match is a continuing senator.
    with pytest.raises(ValueError, match="1/20 supported seats"):
        list(tenures._snapshots(tmp_path, terms, Counter()))
    terms["X000000"] = [("2027-01-03", "2033-01-03", "sen")]
    stats = Counter()
    assert len(list(_memberships(tenures._snapshots(tmp_path, terms, stats)))) == 19
    assert stats["no_matching_term"] == stats["empty_rosters"] == 1
    assert stats["unsupported_committee"] == 30
    members.append("X999998")
    with pytest.raises(ValueError, match="2/21 supported seats"):
        list(tenures._snapshots(tmp_path, terms, Counter()))


def test_president_needs_both_the_named_officeholder_and_the_presidential_term():
    bush = {"id": {"bioguide": "B001166"},
            "name": {"first": "George", "middle": "Herbert Walker", "last": "Bush"},
            "terms": [{"type": "prez", "start": "1989-01-20", "end": "1993-01-20"},
                      {"type": "viceprez", "start": "1981-01-20", "end": "1989-01-20"}]}
    assert _president([bush], "George H.W. Bush", DAY("1989-01-20")) == "B001166"
    assert _president([bush], "George W. Bush", DAY("1989-01-20")) is None
    assert _president([bush], "George H.W. Bush", DAY("1988-03-01")) is None
    assert _president([bush], "George H.W. Bush", DAY("1993-01-20")) is None
    assert _president([bush, bush], "George H.W. Bush", DAY("1992-02-09")) is None
    assert _president([bush], "None (reassignment)", DAY("1992-02-09")) is None


def _project(con):
    rows = []
    for start, end in (("2025-01-03", "2025-02-02"), ("2025-04-01", "2025-05-31")):
        locator = f"congress-legislators:membership@sha256:{'a' * 64}#{start}"
        edge = _episode("committee_member", BIO, SEAT, DAY(start), DAY(end), 2, locator)
        rows.append(edge | {"audience": "publishable"})
    # A mixed-audience key must expose no episode locators at all.
    private = [_episode("committee_member", BIO, "ssag00", r["valid_from"], r["valid_through"],
                        1, "private") | {"audience": r["audience"]} for r in rows]
    private[0]["audience"] = "internal_evidence_only"
    _project_rows(con, rows + private, "2025-03-01")


def _project_rows(con, rows, as_of):
    table = pa.Table.from_pylist(rows)
    # An all-open set still has a nullable date column in the catalog.
    table = table.set_column(table.schema.get_field_index("valid_through"), "valid_through",
                             table["valid_through"].cast(pa.date32()))
    con.register("entity_relationships", table)
    con.execute("""
        CREATE TABLE people AS SELECT 'person:1' AS person_id, 'publishable' AS audience,
                                      'legislator' AS primary_role;
        CREATE TABLE organizations AS SELECT * FROM (VALUES
          ('org:1', 'publishable'),
          ('org:2', 'publishable')
        ) t(org_id, audience);
        CREATE TABLE entity_identifiers AS SELECT * FROM (VALUES
          ('ct_witness_appearance','aaaaaaaaaaaaaaaa','person:1',NULL,NULL::DATE,NULL::DATE,'publishable'),
          ('bioguide','B001236','person:1', NULL,NULL::DATE,NULL::DATE,'publishable'),
          ('federal_agencies','environmental-protection-agency',NULL,'org:1',NULL::DATE,NULL::DATE,'publishable'),
          ('epa_frs','110000000001',NULL,'org:2',NULL::DATE,NULL::DATE,'publishable'),
          ('house_committee','ssaf00',NULL,'org:1',NULL::DATE,NULL::DATE,'publishable'),
          ('house_committee','ssag00',NULL,'org:2',NULL::DATE,NULL::DATE,'publishable')
        ) t(source_system, source_identifier, person_id, org_id, valid_from, valid_through, audience);
        CREATE TABLE entity_redirects (superseded_id VARCHAR, current_id VARCHAR);
        CREATE TABLE entity_judgements (left_source_system VARCHAR,left_source_identifier VARCHAR,
               right_source_system VARCHAR,right_source_identifier VARCHAR,judgement VARCHAR,retracted_at TIMESTAMP);
    """)
    episodes_sql = (DATAMAP_ROOT / "answers/sql/relationship_episodes.sql").read_text()
    con.execute(
        "CREATE TABLE relationship_episodes AS " + episodes_sql,
        {"as_of": as_of, "event_cutoff_date": "2026-11-22"},
    )
    projection = (DATAMAP_ROOT / "answers/sql/projected_relationships.sql").read_text()
    con.execute("CREATE TABLE projected_relationships AS " + projection, {"as_of": as_of})
    con.execute((REPO_ROOT / "sql/official_tenures.sql").read_text())


@pytest.mark.parametrize("basis", ["snapshot", "observed_span"])
def test_enforcement_listing_cannot_establish_action_date_or_current_status(basis):
    listing = _edge(
        "enforcement_action_against", ("federal_agencies", "environmental-protection-agency"),
        ("epa_frs", "110000000001"), DAY("2026-12-24"), "epa_echo", "listing", validity=basis,
    ) | {"audience": "publishable", "asserted_by": "federal:agency-enforcement"}
    with duckdb.connect() as con:
        _project_rows(con, [listing], "2026-12-27")
        assert con.execute("SELECT date_precision, date_basis, end_kind FROM relationship_episodes").fetchall() == [
            ("unknown", basis, "unknown")
        ]
        assert con.execute("SELECT date_precision, is_current FROM projected_relationships").fetchall() == [
            ("unknown", False)
        ]
    action = listing | {"valid_from": DAY("2026-12-25"), "validity_basis": "stated"}
    with duckdb.connect() as con:
        _project_rows(con, [listing, action], "2026-12-27")
        assert con.execute("SELECT date_precision, date_basis FROM relationship_episodes ORDER BY valid_from").fetchall() == [
            ("unknown", basis), ("exact_day", "stated")
        ]


@pytest.mark.parametrize("other_source", [False, True])
def test_dated_action_keeps_its_role_detail_alongside_a_listing(other_source):
    action = _edge(
        "enforcement_action_against", ("federal_agencies", "environmental-protection-agency"),
        ("epa_frs", "110000000001"), DAY("2022-04-01"), "epa_echo", "order", validity="stated",
    ) | {"asserted_by": "federal:agency-enforcement", "role_detail": "source=epa_echo"}
    listing = action | {
        "valid_from": DAY("2026-12-24"), "validity_basis": "snapshot",
        "role_detail": "source=epa_echo;date_basis=listed_as_of",
    }
    if other_source:
        listing["asserted_by"] = "test:another-source"
    with duckdb.connect() as con:
        _project_rows(con, [action, listing], "2026-12-27")
        assert con.execute("SELECT valid_from, role_detail, date_precision FROM projected_relationships").fetchall() == [
            (DAY("2022-04-01"), "source=epa_echo", "mixed")
        ]


def test_interval_queries_do_not_bridge_gaps_and_reopen_exact_episodes():
    with duckdb.connect() as con:
        _project(con)
        pr_cols = [d[0] for d in con.execute("SELECT * FROM projected_relationships LIMIT 0").description]
        assert "episode_evidence" not in pr_cols
        assert con.execute("""SELECT episode_count, is_current FROM projected_relationships
                              WHERE audience='internal_evidence_only'""").fetchone() == (2, False)
        assert con.execute("FROM official_tenures(DATE '2025-03-01', DATE '2025-03-01')").fetchall() == []
        hits = con.execute("""SELECT valid_from, valid_through, date_precision, evidence_locator
                              FROM official_tenures(DATE '2025-02-02',DATE '2025-04-01') ORDER BY valid_from""").fetchall()
        assert [(s, e, precision) for s, e, precision, _ in hits] == [
            (DAY("2025-01-03"), DAY("2025-02-02"), "exact_day"),
            (DAY("2025-04-01"), DAY("2025-05-31"), "exact_day"),
        ]
        assert all(locator.endswith("#" + str(day)) for day, _, _, locator in hits)
        guard = next(r["query"] for r in relationship_guards() if r["name"] == "guard:relationship-dates")
        guard = guard.replace("${object}", "projected_relationships")
        assert con.execute(guard).fetchone() == (0,)
        con.execute("UPDATE relationship_episodes SET evidence_locator = '' WHERE audience='publishable' AND episode_ordinal = 1")
        assert con.execute(guard).fetchone() == (1,)
        con.execute("UPDATE relationship_episodes SET evidence_locator = 'congress-legislators:membership@sha256:a#2025-01-03' WHERE audience='publishable' AND episode_ordinal = 1")
        assert con.execute(guard).fetchone() == (0,)
        # Bad ordinal, out-of-domain/blank date_basis, and global episode_count parity must all trigger guard:relationship-dates.
        con.execute("UPDATE relationship_episodes SET episode_ordinal = 0 WHERE audience='publishable' AND episode_ordinal = 1")
        assert con.execute(guard).fetchone() == (1,)
        con.execute("UPDATE relationship_episodes SET episode_ordinal = 1 WHERE audience='publishable' AND episode_ordinal = 0")
        con.execute("UPDATE relationship_episodes SET date_basis = 'bogus' WHERE audience='publishable' AND episode_ordinal = 1")
        assert con.execute(guard).fetchone() == (1,)
        con.execute("UPDATE relationship_episodes SET date_basis = '   ' WHERE audience='publishable' AND episode_ordinal = 1")
        assert con.execute(guard).fetchone() == (1,)
        con.execute("UPDATE relationship_episodes SET date_basis = 'observed_span' WHERE audience='publishable' AND episode_ordinal = 1")
        assert con.execute(guard).fetchone() == (0,)
        con.execute("UPDATE projected_relationships SET episode_count = 99 WHERE audience='publishable'")
        assert con.execute(guard).fetchone() == (1,)
        con.execute("UPDATE projected_relationships SET episode_count = 2 WHERE audience='publishable'")
        # A mixed-precision hearing key must still refuse any 'year' episode inside relationship_episodes.
        con.execute("UPDATE projected_relationships SET relationship_type = 'testified_representing', date_precision = 'mixed' WHERE audience='publishable'")
        con.execute("UPDATE relationship_episodes SET relationship_type = 'testified_representing', date_precision = 'year' WHERE audience='publishable' AND episode_ordinal = 1")
        assert con.execute(guard).fetchone() == (1,)


@pytest.mark.parametrize("mutation", [
    "UPDATE people SET audience='internal_evidence_only'",
    "UPDATE organizations SET audience='internal_evidence_only'",
    "UPDATE people SET primary_role='hearing_witness'",
    "UPDATE relationship_episodes SET subject_system='sec_person'",
    "UPDATE relationship_episodes SET relationship_type='individual_contribution'",
    "UPDATE relationship_episodes SET relationship_type='financial_disclosure'",
])
def test_public_interval_refuses_private_endpoints_and_prohibited_sources(mutation):
    with duckdb.connect() as con:
        _project(con)
        con.execute(mutation)
        assert not con.execute("FROM official_tenures(DATE '2025-01-01',DATE '2025-12-31')").fetchall()


@pytest.mark.parametrize("day, precision, current", [
    ("2026-11-22", "unknown", False),  # Future listing capped at the snapshot.
    ("1995-01-01", "unknown", False),  # No meeting date or year.
    ("2015-01-01", "unknown", False),  # First year of a Congress is a proxy.
    ("2016-01-01", "unknown", False),  # A page URL alone gives no meeting date.
    ("2015-01-02", "exact_day", True),
    ("2026-11-20", "exact_day", True),
])
def test_only_exact_hearing_dates_support_current_on_the_recorded_day(day, precision, current):
    edge = _edge("testified_representing", ("ct_witness_appearance", "aaaaaaaaaaaaaaaa"),
                 ("house_committee", SEAT), DAY(day), "ct_witness_appearance", "witnesses#listing",
                 valid_through=DAY(day), validity="observed_span")
    with duckdb.connect() as con:
        _project_rows(con, [edge | {"audience": "publishable"}], day)
        assert con.execute(
            "SELECT date_precision, is_current, assumed_open FROM projected_relationships"
        ).fetchall() == [(precision, current, False)]
        assert con.execute(
            "SELECT valid_from, date_precision, evidence_locator FROM relationship_episodes"
        ).fetchall() == [(DAY(day), precision, "seed:witnesses#listing")]
        hit = con.execute("FROM official_tenures(?::DATE, ?::DATE)", [day, day]).fetchone()
        assert bool(hit) == current
        guard = next(r["query"] for r in relationship_guards() if r["name"] == "guard:relationship-dates")
        guard = guard.replace("${object}", "projected_relationships")
        assert con.execute(guard).fetchone() == (0,)
        con.execute("UPDATE projected_relationships SET is_current = TRUE")
        assert con.execute(guard).fetchone() == (0 if current else 1,)
        con.execute("UPDATE projected_relationships SET date_precision = 'year', is_current = FALSE")
        assert con.execute(guard).fetchone() == (1,)


def test_legacy_hearing_year_proxies_cannot_establish_interval_overlap():
    with duckdb.connect() as con:
        _project(con)
        con.execute("""UPDATE relationship_episodes SET relationship_type='testified_representing',
                       valid_from = DATE '2015-01-01', valid_through = DATE '2015-01-01',
                       date_precision = 'year', date_basis = 'observed_span',
                       asserted_by = 'ct:witness', evidence_locator = 'source'
                       WHERE audience='publishable'""")
        for day in ("2015-01-01", "2015-03-04", "2015-12-31"):
            assert not con.execute("FROM official_tenures(?::DATE, ?::DATE)", [day, day]).fetchall()
        for end in ("2015-12-31", "2016-12-31"):
            assert not con.execute("FROM official_tenures(DATE '2015-01-01', ?::DATE)", [end]).fetchall()


@pytest.mark.parametrize("mutation", [
    "financial_disclosures",
    "individual_contributions",
    "forbidden_asserter",
    "unlisted_asserter",
    "episode_count_mismatch",
])
def test_export_audit_rechecks_each_normalized_episode(mutation):
    from spicyentities.publish_public import (
        _relationship_episode_parity_violations,
        _relationship_statutory_violations,
    )
    with duckdb.connect() as con:
        _project(con)
        pr_rows = con.execute("FROM projected_relationships WHERE audience='publishable'").to_arrow_table().to_pylist()
        rows = con.execute(
            """SELECT e.* FROM relationship_episodes e
               JOIN projected_relationships r ON r.relationship_key = e.relationship_key
               WHERE e.audience='publishable' AND r.audience='publishable'
               ORDER BY e.episode_ordinal"""
        ).to_arrow_table().to_pylist()
    assert len(pr_rows) == 1 and len(rows) == 2
    pr_clean = pa.Table.from_pylist(pr_rows)
    ep_clean = pa.Table.from_pylist(rows)
    assert not _relationship_statutory_violations(ep_clean, "clean")
    assert not _relationship_episode_parity_violations(pr_clean, ep_clean)
    if mutation == "forbidden_asserter":
        rows[1]["asserted_by"] = "fec:individual"
        ep_bad = pa.Table.from_pylist(rows)
        assert _relationship_statutory_violations(ep_bad, "bad")
        assert _relationship_episode_parity_violations(pr_clean, ep_bad)
    elif mutation == "unlisted_asserter":
        # Valid non-forbidden asserter that is NOT listed on the parent projected_relationships row.
        rows[1]["asserted_by"] = "fjc:service"
        ep_bad = pa.Table.from_pylist(rows)
        assert not _relationship_statutory_violations(ep_bad, "statutory-only")
        parity_errors = _relationship_episode_parity_violations(pr_clean, ep_bad)
        assert any("unlisted episode asserter" in err for err in parity_errors)
    elif mutation == "episode_count_mismatch":
        pr_rows[0]["episode_count"] = 1
        parity_errors = _relationship_episode_parity_violations(pa.Table.from_pylist(pr_rows), ep_clean)
        assert any("episode_count disagrees" in err for err in parity_errors)
    else:
        rows[1]["evidence_locator"] = rows[1]["evidence_locator"].replace("membership@", mutation + "@")
        assert _relationship_statutory_violations(pa.Table.from_pylist(rows), "bad")


def test_congress_level_assignment_requires_whole_term_query():
    with duckdb.connect() as con:
        _project(con)
        con.execute("""UPDATE relationship_episodes SET date_precision = 'congress'
                       WHERE audience='publishable'""")
        assert not con.execute("FROM official_tenures(DATE '2025-01-03', DATE '2025-01-03')").fetchall()
        assert len(con.execute("FROM official_tenures(DATE '2025-01-03', DATE '2025-02-02')").fetchall()) == 1


def test_multi_congress_coalesced_assignment_matches_each_full_congress_and_refuses_partials():
    rows = [
        _edge("committee_member", ("bioguide", BIO), ("house_committee", SEAT),
              DAY("2021-01-03"), "congress:committee-assignments", "congress#117",
              valid_through=DAY("2023-01-02"), validity="congress") | {"audience": "publishable"},
        _edge("committee_member", ("bioguide", BIO), ("house_committee", SEAT),
              DAY("2023-01-03"), "congress:committee-assignments", "congress#118",
              valid_through=DAY("2025-01-02"), validity="congress") | {"audience": "publishable"},
    ]
    with duckdb.connect() as con:
        _project_rows(con, rows, "2026-11-22")
        assert con.execute(
            "SELECT valid_from, valid_through, date_precision FROM relationship_episodes"
        ).fetchall() == [(DAY("2021-01-03"), DAY("2025-01-02"), "congress")]

        def matches(start: str, end: str) -> int:
            return con.execute(
                "SELECT count(*) FROM official_tenures(?::DATE, ?::DATE)", [start, end]
            ).fetchone()[0]

        # Full single Congresses (117th and 118th) and the full coalesced span match.
        assert matches("2021-01-03", "2023-01-02") == 1
        assert matches("2023-01-03", "2025-01-02") == 1
        assert matches("2021-01-03", "2025-01-02") == 1
        # Single days, partial Congresses, and cross-boundary 2-year windows must not match.
        assert matches("2023-06-01", "2023-06-01") == 0
        assert matches("2023-01-03", "2023-01-03") == 0
        assert matches("2023-01-04", "2025-01-02") == 0
        assert matches("2023-01-03", "2025-01-01") == 0
        assert matches("2022-01-01", "2024-01-01") == 0


def test_disclosures_of_prior_service_only_support_observed_filing_years():
    with duckdb.connect() as con:
        _project(con)
        con.execute("""DELETE FROM relationship_episodes WHERE audience='publishable' AND episode_ordinal > 1""")
        con.execute("""UPDATE relationship_episodes SET relationship_type='former_official_of',
                       valid_from = DATE '2019-04-10', valid_through = DATE '2024-06-19',
                       date_precision = 'year', date_basis = 'observed_span',
                       asserted_by = 'lda:covered', evidence_locator = 'source'
                       WHERE audience='publishable'""")

        def matches(start, end):
            return con.execute("SELECT count(*) FROM official_tenures(?::DATE, ?::DATE)", [start, end]).fetchone()[0]

        assert matches("2021-03-01", "2021-03-01") == 0
        assert matches("2020-01-01", "2023-12-31") == 0
        assert matches("2019-01-02", "2024-12-30") == 0
        assert matches("2019-01-01", "2019-12-31") == 1
        assert matches("2024-01-01", "2024-12-31") == 1
        assert matches("2019-01-01", "2024-12-31") == 1
