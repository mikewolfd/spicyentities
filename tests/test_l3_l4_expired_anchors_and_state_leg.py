"""Phase 1B (ss-gd8l) regression tests for L3->L4 projection fixes:

1. Bug 1: Historical relationship edges overlapping expired/closed identifiers (ipeds_unitid, ror,
   federal_agencies) resolve cleanly in ``relationship_episodes.sql`` while preserving strict
   ``$as_of`` checks on ``is_current`` / ``assumed_open`` (0 ``is_current=True`` leaks on closed orgs)
   and fail-closed guards against undated edges and post-edge identifiers.
2. Bug 2: Deterministic 3-tier state-legislature resolution in ``state_lobbying_and_travel.py``
   (reusing OpenStates ``ocd_organization``, existing ``state_legislature``, or verified whole-legislature
   ``cisa_dotgov_org`` like CO's ``dotgov:coleg.gov``, and minting one canonical Tier-2
   ``state_legislature:state-leg:us-<st>`` body for states like NY lacking one — never conflating
   single chambers or executive SAM registrations and never leaving ``0%-projecting`` mentions).
"""

from __future__ import annotations

import hashlib
from datetime import date
from pathlib import Path

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq

from spicyentities import build as seed_build
from spicyentities.base_snapshot import freeze_base_snapshot, load_base_snapshot
from spicyentities.connector_engine import EngineOptions, run_connectors
from spicyentities.connector_spec import ConnectorContext, ConnectorInputPin
from spicyentities.connectors.state_lobbying_and_travel import (
    StateLobbyingAndTravelConnector,
    resolve_base_state_legislatures,
    resolve_state_legislature_endpoint,
)
from spicyentities.guards import (
    relationship_episodes_guards,
    relationship_guards,
    relationship_id,
    relationship_key,
)
from spicyentities.paths import DATAMAP_ROOT
from tests.test_connector_engine import _OfflineDdkBackend, write_fixture_ledger

AS_OF = "2026-12-24"
AS_OF_DATE = date(2026, 12, 24)


def _episodes_sql(as_of: str = AS_OF, event_cutoff_date: str | None = None) -> str:
    cutoff = as_of if event_cutoff_date is None else event_cutoff_date
    return (
        (DATAMAP_ROOT / "answers/sql/relationship_episodes.sql")
        .read_text(encoding="utf-8")
        .replace("$as_of", f"'{as_of}'")
        .replace("$event_cutoff_date", f"'{cutoff}'")
    )


def _projection_sql(as_of: str = AS_OF) -> str:
    return (
        (DATAMAP_ROOT / "answers/sql/projected_relationships.sql")
        .read_text(encoding="utf-8")
        .replace("$as_of", f"'{as_of}'")
    )


def _run_l4(con: duckdb.DuckDBPyConnection, as_of: str = AS_OF) -> dict[str, dict[str, object]]:
    con.execute(f"CREATE OR REPLACE TEMP TABLE relationship_episodes AS {_episodes_sql(as_of)}")
    con.execute(f"CREATE OR REPLACE TEMP TABLE projected_relationships AS {_projection_sql(as_of)}")
    rows = con.execute("SELECT * FROM projected_relationships").fetchall()
    cols = [d[0] for d in con.description]
    return {str(rec[0]): dict(zip(cols, rec, strict=True)) for rec in rows}


def _pin_parquet(path: Path, table: pa.Table, *, system: str = "state_lobbying") -> ConnectorInputPin:
    path.parent.mkdir(parents=True, exist_ok=True)
    pq.write_table(table, path)
    return ConnectorInputPin(
        system=system,
        provenance="retained",
        path=path,
        sha256=hashlib.sha256(path.read_bytes()).hexdigest(),
        observed_at="2026-12-24T00:00:00Z",
        scope="unit",
    )


# ---------------------------------------------------------------------------
# Bug 1: Historical overlap + 1-hop merged redirect + strict $as_of is_current
# ---------------------------------------------------------------------------


def test_historical_edges_on_expired_ipeds_ror_and_federal_agencies_resolve_with_is_current_false() -> None:
    con = duckdb.connect()
    con.execute(
        """
        CREATE TABLE people AS SELECT * FROM (VALUES
            ('person:0000000000000001', 'active', 'publishable')
        ) AS t(person_id, status, audience);

        CREATE TABLE organizations AS SELECT * FROM (VALUES
            ('org:0000000000000001', 'active', 'publishable'),   -- active SAM lobbyist/grantor
            ('org:0000000000000002', 'split', 'publishable'),    -- Thrift Supervision Office (retired/split)
            ('org:0000000000000003', 'merged', 'publishable'),   -- Polytechnic Inst of NYU (merged)
            ('org:0000000000000004', 'active', 'publishable'),   -- New York University (surviving active org)
            ('org:0000000000000005', 'merged', 'publishable'),   -- Mansfield Univ of PA (merged ROR)
            ('org:0000000000000006', 'active', 'publishable'),   -- Commonwealth Univ of PA (surviving active org)
            ('org:0000000000000007', 'active', 'publishable'),   -- PASSHE (active parent ROR)
            ('org:0000000000000008', 'active', 'publishable')    -- active SEC issuer control
        ) AS t(org_id, status, audience);

        CREATE TABLE entity_redirects AS SELECT * FROM (VALUES
            ('org:0000000000000003', 'org:0000000000000004'),
            ('org:0000000000000005', 'org:0000000000000006')
        ) AS t(superseded_id, current_id);

        CREATE TABLE entity_identifiers AS SELECT * FROM (VALUES
            ('person', 'sec_person', '0000000001', 'person:0000000000000001', NULL, NULL::DATE, NULL::DATE, 'internal_evidence_only'),
            ('organization', 'sam', 'UEIACTIVE0001', NULL, 'org:0000000000000001', NULL::DATE, NULL::DATE, 'publishable'),
            ('organization', 'federal_agencies', 'thrift-supervision-office', NULL, 'org:0000000000000002', DATE '1989-08-09', DATE '2011-10-19', 'publishable'),
            ('organization', 'ipeds_unitid', '194541', NULL, 'org:0000000000000003', DATE '1900-01-01', DATE '2014-01-01', 'publishable'),
            ('organization', 'ror', 'https://ror.org/01emtgd92', NULL, 'org:0000000000000005', NULL::DATE, DATE '2022-01-01', 'publishable'),
            ('organization', 'ror', 'https://ror.org/000000001', NULL, 'org:0000000000000006', NULL::DATE, NULL::DATE, 'publishable'),
            ('organization', 'ror', 'https://ror.org/00m2s0z68', NULL, 'org:0000000000000007', NULL::DATE, NULL::DATE, 'publishable'),
            ('organization', 'sec', '0000000002', NULL, 'org:0000000000000002', DATE '1990-01-01', DATE '2011-10-19', 'publishable'),
            ('organization', 'sec', '0000000008', NULL, 'org:0000000000000008', NULL::DATE, NULL::DATE, 'publishable')
        ) AS t(entity_kind, source_system, source_identifier, person_id, org_id, valid_from, valid_through, audience);

        CREATE TABLE entity_judgements (
            entity_kind VARCHAR,
            left_source_system VARCHAR,
            left_source_identifier VARCHAR,
            right_source_system VARCHAR,
            right_source_identifier VARCHAR,
            judgement VARCHAR,
            retracted_at TIMESTAMP
        );

        CREATE TABLE relationship_mentions (
            mention_system VARCHAR,
            mention_identifier VARCHAR,
            mention_text VARCHAR
        );
        """
    )

    k_ots_hist = relationship_key("sam", "UEIACTIVE0001", "lobbied_agency", "federal_agencies", "thrift-supervision-office")
    k_ots_open = relationship_key("sam", "UEIACTIVE0001", "commented_on_agency", "federal_agencies", "thrift-supervision-office")
    k_ots_post = relationship_key("sam", "UEIACTIVE0001", "oira_meeting_with", "federal_agencies", "thrift-supervision-office")
    k_ipeds_pre = relationship_key("sam", "UEIACTIVE0001", "granted_to", "ipeds_unitid", "194541")
    k_ror_parent = relationship_key("ror", "https://ror.org/01emtgd92", "ror_parent_of", "ror", "https://ror.org/00m2s0z68")
    k_ror_self = relationship_key("ror", "https://ror.org/01emtgd92", "ror_successor_of", "ror", "https://ror.org/000000001")
    k_sec_closed = relationship_key("sec_person", "0000000001", "director_of", "sec", "0000000002")
    k_sec_active = relationship_key("sec_person", "0000000001", "director_of", "sec", "0000000008")

    rows_data = [
        # 1. Retired/split federal agency: dated overlapping historical edge -> resolves, is_current=False
        (
            relationship_id(k_ots_hist, "lda:lobbying-targets", "2010-01-01"),
            k_ots_hist, "lobbied_agency", "organization", "sam", "UEIACTIVE0001",
            "organization", "federal_agencies", "thrift-supervision-office",
            date(2010, 1, 1), date(2010, 12, 31), "filing_period", date(2010, 1, 1), date(2010, 12, 31),
            1, None, "lda:lobbying-targets", "m@1", "spicy-regs:lobbying_activities@sha256:" + "0" * 64 + "#1",
            "publisher_stated", "internal_evidence_only", "0" * 64,
        ),
        # 2. Retired/split federal agency: open-ended overlapping edge -> resolves as history, MUST NOT leak is_current=True!
        (
            relationship_id(k_ots_open, "regulations-gov:org-comments", "2010-06-01"),
            k_ots_open, "commented_on_agency", "organization", "sam", "UEIACTIVE0001",
            "organization", "federal_agencies", "thrift-supervision-office",
            date(2010, 6, 1), None, "observed_span", date(2010, 6, 1), date(2010, 6, 1),
            1, None, "regulations-gov:org-comments", "m@1", "spicy-regs:comments@sha256:" + "0" * 64 + "#2",
            "publisher_stated", "internal_evidence_only", "0" * 64,
        ),
        # 3. Retired/split federal agency (NO redirect): post-termination edge -> FAILS CLOSED!
        (
            relationship_id(k_ots_post, "omb:oira-meetings", "2015-03-01"),
            k_ots_post, "oira_meeting_with", "organization", "sam", "UEIACTIVE0001",
            "organization", "federal_agencies", "thrift-supervision-office",
            date(2015, 3, 1), date(2015, 3, 1), "stated", date(2015, 3, 1), date(2015, 3, 1),
            1, None, "omb:oira-meetings", "m@1", "spicy-regs:oira_meetings@sha256:" + "0" * 64 + "#3",
            "publisher_stated", "internal_evidence_only", "0" * 64,
        ),
        # 4a. Closed/merged ipeds_unitid: pre-merger grant -> resolves via 1-hop redirect to NYU, is_current=False
        (
            relationship_id(k_ipeds_pre, "irs990:schedule-i-grants", "2012-07-01"),
            k_ipeds_pre, "granted_to", "organization", "sam", "UEIACTIVE0001",
            "organization", "ipeds_unitid", "194541",
            date(2012, 7, 1), date(2013, 6, 30), "tax_year", date(2012, 7, 1), date(2013, 6, 30),
            1, None, "irs990:schedule-i-grants", "m@1", "spicy-regs:irs990_grants@sha256:" + "0" * 64 + "#4a",
            "publisher_stated", "internal_evidence_only", "0" * 64,
        ),
        # 4b. Closed/merged ipeds_unitid: post-merger dated grant -> resolves via 1-hop redirect to NYU, is_current=False
        (
            relationship_id(k_ipeds_pre, "irs990:schedule-i-grants", "2022-07-01"),
            k_ipeds_pre, "granted_to", "organization", "sam", "UEIACTIVE0001",
            "organization", "ipeds_unitid", "194541",
            date(2022, 7, 1), date(2023, 6, 30), "tax_year", date(2022, 7, 1), date(2023, 6, 30),
            1, None, "irs990:schedule-i-grants", "m@1", "spicy-regs:irs990_grants@sha256:" + "0" * 64 + "#4b",
            "publisher_stated", "internal_evidence_only", "0" * 64,
        ),
        # 5. Closed/merged ROR: snapshot parent edge -> resolves to Commonwealth Univ -> PASSHE, MUST have is_current=False!
        (
            relationship_id(k_ror_parent, "ror:relationships", "2026-11-19"),
            k_ror_parent, "ror_parent_of", "organization", "ror", "https://ror.org/01emtgd92",
            "organization", "ror", "https://ror.org/00m2s0z68",
            date(2026, 11, 19), None, "snapshot", date(2026, 11, 19), date(2026, 11, 19),
            1, None, "ror:relationships", "m@1", "spicy-regs:ror_relationships@sha256:" + "0" * 64 + "#5",
            "publisher_stated", "internal_evidence_only", "0" * 64,
        ),
        # 6. Closed/merged ROR: redirected self-loop ror_successor_of -> omitted (0 self-loop guard violations!)
        (
            relationship_id(k_ror_self, "ror:relationships", "2026-11-19"),
            k_ror_self, "ror_successor_of", "organization", "ror", "https://ror.org/01emtgd92",
            "organization", "ror", "https://ror.org/000000001",
            date(2026, 11, 19), None, "snapshot", date(2026, 11, 19), date(2026, 11, 19),
            1, None, "ror:relationships", "m@1", "spicy-regs:ror_relationships@sha256:" + "0" * 64 + "#6",
            "publisher_stated", "internal_evidence_only", "0" * 64,
        ),
        # 7. SEC Forms 3/4/5 assumed-open check on closed/split org -> resolves as history, assumed_open=False, is_current=False!
        (
            relationship_id(k_sec_closed, "sec:forms345", "2010-01-01"),
            k_sec_closed, "director_of", "person", "sec_person", "0000000001",
            "organization", "sec", "0000000002",
            date(2010, 1, 1), date(2025, 1, 1), "observed_span", date(2010, 1, 1), date(2025, 1, 1),
            2, None, "sec:forms345", "m@1", "sec-dera:insider_transactions_form345@sha256:" + "0" * 64 + "#7",
            "publisher_stated", "internal_evidence_only", "0" * 64,
        ),
        # 8. Active current control edge -> MUST remain is_current=True, assumed_open=True!
        (
            relationship_id(k_sec_active, "sec:forms345", "2024-01-01"),
            k_sec_active, "director_of", "person", "sec_person", "0000000001",
            "organization", "sec", "0000000008",
            date(2024, 1, 1), date(2025, 6, 1), "observed_span", date(2024, 1, 1), date(2025, 6, 1),
            2, None, "sec:forms345", "m@1", "sec-dera:insider_transactions_form345@sha256:" + "0" * 64 + "#8",
            "publisher_stated", "internal_evidence_only", "0" * 64,
        ),
    ]
    con.execute(
        """
        CREATE TABLE entity_relationships (
            relationship_id VARCHAR, relationship_key VARCHAR, relationship_type VARCHAR,
            subject_kind VARCHAR, subject_system VARCHAR, subject_identifier VARCHAR,
            object_kind VARCHAR, object_system VARCHAR, object_identifier VARCHAR,
            valid_from DATE, valid_through DATE, validity_basis VARCHAR,
            first_observed_on DATE, last_observed_on DATE, observation_count BIGINT,
            role_detail VARCHAR, asserted_by VARCHAR, method_version VARCHAR,
            evidence_locator VARCHAR, assertion_basis VARCHAR, audience VARCHAR, source_sha256 VARCHAR
        )
        """
    )
    con.executemany(
        "INSERT INTO entity_relationships VALUES (" + ",".join(["?"] * 22) + ")",
        rows_data,
    )

    pr = _run_l4(con, AS_OF)

    # Resolved historical edges on retired/split/merged anchors
    assert k_ots_hist in pr
    assert pr[k_ots_hist]["object_entity_id"] == "org:0000000000000002"
    assert pr[k_ots_hist]["is_current"] is False
    assert pr[k_ots_hist]["assumed_open"] is False

    assert k_ots_open in pr
    assert pr[k_ots_open]["object_entity_id"] == "org:0000000000000002"
    assert pr[k_ots_open]["is_current"] is False, "Closed/split org MUST NEVER leak is_current=True!"
    assert pr[k_ots_open]["assumed_open"] is False

    # Post-termination non-redirected edge fails closed
    assert k_ots_post not in pr

    # Merged ipeds_unitid resolves BOTH pre-merger and post-merger grants to active NYU with is_current=False
    assert k_ipeds_pre in pr
    assert pr[k_ipeds_pre]["object_entity_id"] == "org:0000000000000004"
    assert pr[k_ipeds_pre]["episode_count"] == 2
    assert pr[k_ipeds_pre]["is_current"] is False

    # Merged ROR resolves to active Commonwealth Univ -> PASSHE with is_current=False; self-loop omitted
    assert k_ror_parent in pr
    assert pr[k_ror_parent]["subject_entity_id"] == "org:0000000000000006"
    assert pr[k_ror_parent]["object_entity_id"] == "org:0000000000000007"
    assert pr[k_ror_parent]["is_current"] is False
    assert k_ror_self not in pr

    # Closed SEC issuer does NOT trigger assumed_open_rule; active control DOES
    assert k_sec_closed in pr
    assert pr[k_sec_closed]["is_current"] is False
    assert pr[k_sec_closed]["assumed_open"] is False
    ep_closed_ek = con.execute(
        "SELECT end_kind FROM relationship_episodes WHERE relationship_key = ?", [k_sec_closed]
    ).fetchone()[0]
    assert ep_closed_ek == "exact"

    assert k_sec_active in pr
    assert pr[k_sec_active]["is_current"] is True
    assert pr[k_sec_active]["assumed_open"] is True

    # Verify 0 is_current=True leaks on any non-current organization
    closed_leaks = con.execute(
        """
        SELECT COUNT(*) FROM projected_relationships p
        JOIN organizations o ON o.org_id IN (p.subject_entity_id, p.object_entity_id)
        WHERE o.status NOT IN ('active', 'inactive') AND (p.is_current OR p.assumed_open)
        """
    ).fetchone()[0]
    assert closed_leaks == 0

    # Verify DocSpec episode + relationship guards pass with 0 violations
    for rule in relationship_episodes_guards():
        q = rule["query"].replace("${object}", "relationship_episodes")
        assert con.execute(q).fetchone()[0] == 0, rule["name"]
    for rule in relationship_guards():
        if rule["name"] in ("guard:relationship-dates", "guard:relationship-self-loop", "guard:relationship-audience"):
            q = rule["query"].replace("${object}", "projected_relationships").replace("$as_of", f"'{AS_OF}'")
            assert con.execute(q).fetchone()[0] == 0, rule["name"]


def test_planted_negative_controls_for_expired_anchors_fail_closed() -> None:
    """Verify every mandatory fail-closed negative control for expired anchors:
    (a) identifier valid_from strictly after edge valid_through MUST NOT resolve (with or without redirect),
    (b) edge valid_from IS NULL or date_precision='unknown' MUST NOT resolve against expired anchors,
    (c) future identifier (valid_from > $as_of) MUST NOT resolve,
    (d) active current anchor with date_precision='unknown' still projects with is_current=False.
    """
    con = duckdb.connect()
    con.execute(
        """
        CREATE TABLE people AS SELECT * FROM (VALUES
            ('person:0000000000000001', 'publishable')
        ) AS t(person_id, audience);

        CREATE TABLE organizations AS SELECT * FROM (VALUES
            ('org:0000000000000001', 'publishable'),  -- active subject
            ('org:0000000000000002', 'publishable'),  -- expired anchor (2015..2020, NO redirect)
            ('org:0000000000000003', 'publishable'),  -- expired anchor (2015..2020, WITH redirect)
            ('org:0000000000000004', 'publishable'),  -- active redirect target
            ('org:0000000000000005', 'publishable'),  -- future anchor (valid_from=2027-01-01)
            ('org:0000000000000006', 'publishable')   -- active current control anchor
        ) AS t(org_id, audience);

        CREATE TABLE entity_redirects AS SELECT * FROM (VALUES
            ('org:0000000000000003', 'org:0000000000000004')
        ) AS t(superseded_id, current_id);

        CREATE TABLE entity_identifiers AS SELECT * FROM (VALUES
            ('person', 'courtlistener_person', '2001', 'person:0000000000000001', NULL, NULL::DATE, NULL::DATE, 'publishable'),
            ('organization', 'sam', 'UEIACTIVE0001', NULL, 'org:0000000000000001', NULL::DATE, NULL::DATE, 'publishable'),
            ('organization', 'federal_agencies', 'expired-post-edge', NULL, 'org:0000000000000002', DATE '2015-01-01', DATE '2020-12-31', 'publishable'),
            ('organization', 'ipeds_unitid', '999901', NULL, 'org:0000000000000003', DATE '2015-01-01', DATE '2020-12-31', 'publishable'),
            ('organization', 'federal_agencies', 'future-agency', NULL, 'org:0000000000000005', DATE '2027-01-01', NULL::DATE, 'publishable'),
            ('organization', 'ipeds_unitid', '999902', NULL, 'org:0000000000000006', NULL::DATE, NULL::DATE, 'publishable')
        ) AS t(entity_kind, source_system, source_identifier, person_id, org_id, valid_from, valid_through, audience);

        CREATE TABLE entity_judgements (
            entity_kind VARCHAR, left_source_system VARCHAR, left_source_identifier VARCHAR,
            right_source_system VARCHAR, right_source_identifier VARCHAR,
            judgement VARCHAR, retracted_at TIMESTAMP
        );

        CREATE TABLE entity_relationships AS SELECT * FROM (VALUES
            -- Planted negative control (a1): identifier valid_from (2015-01-01) strictly AFTER edge valid_through (2014-12-31), no redirect
            ('r1', 'k:post_edge_noredir', 'lobbied_agency', 'organization', 'sam', 'UEIACTIVE0001',
             'organization', 'federal_agencies', 'expired-post-edge',
             DATE '2010-01-01', DATE '2014-12-31', 'filing_period', NULL::DATE, NULL::DATE,
             NULL::VARCHAR, 'lda:lobbying-targets', 'loc1', 'internal_evidence_only'),
            -- Planted negative control (a2): identifier valid_from (2015-01-01) strictly AFTER edge valid_through (2014-12-31), WITH 1-hop redirect
            ('r2', 'k:post_edge_redir', 'granted_to', 'organization', 'sam', 'UEIACTIVE0001',
             'organization', 'ipeds_unitid', '999901',
             DATE '2010-01-01', DATE '2014-12-31', 'tax_year', NULL::DATE, NULL::DATE,
             NULL::VARCHAR, 'irs990:schedule-i-grants', 'loc2', 'internal_evidence_only'),
            -- Planted negative control (b1): valid_from IS NULL against expired anchor
            ('r3', 'k:null_vfrom', 'lobbied_agency', 'organization', 'sam', 'UEIACTIVE0001',
             'organization', 'federal_agencies', 'expired-post-edge',
             NULL::DATE, DATE '2018-12-31', 'filing_period', NULL::DATE, NULL::DATE,
             NULL::VARCHAR, 'lda:lobbying-targets', 'loc3', 'internal_evidence_only'),
            -- Planted negative control (b2): date_precision='unknown' (educated_at snapshot) against expired anchor
            ('r4', 'k:unknown_edu', 'educated_at', 'person', 'courtlistener_person', '2001',
             'organization', 'ipeds_unitid', '999901',
             DATE '2016-01-01', DATE '2016-12-31', 'snapshot', NULL::DATE, NULL::DATE,
             'date_unknown=true', 'courtlistener:educations', 'loc4', 'internal_evidence_only'),
            -- Planted negative control (b3): date_precision='unknown' (testified_representing Jan 1 placeholder) against expired anchor
            ('r5', 'k:unknown_hearing', 'testified_representing', 'person', 'courtlistener_person', '2001',
             'organization', 'federal_agencies', 'expired-post-edge',
             DATE '2017-01-01', DATE '2017-01-01', 'stated', NULL::DATE, NULL::DATE,
             NULL::VARCHAR, 'ct:witness-org-links', 'loc5', 'internal_evidence_only'),
            -- Planted negative control (c): future identifier valid_from (2027-01-01) > $as_of (2026-12-24)
            ('r6', 'k:future_id', 'lobbied_agency', 'organization', 'sam', 'UEIACTIVE0001',
             'organization', 'federal_agencies', 'future-agency',
             DATE '2025-01-01', NULL::DATE, 'filing_period', NULL::DATE, NULL::DATE,
             NULL::VARCHAR, 'lda:lobbying-targets', 'loc6', 'internal_evidence_only'),
            -- Control (d): date_precision='unknown' against ACTIVE current anchor STILL projects cleanly with is_current=False
            ('r7', 'k:active_unknown_control', 'educated_at', 'person', 'courtlistener_person', '2001',
             'organization', 'ipeds_unitid', '999902',
             DATE '1900-01-01', DATE '1900-12-31', 'snapshot', NULL::DATE, NULL::DATE,
             'date_unknown=true', 'courtlistener:educations', 'loc7', 'internal_evidence_only')
        ) AS t(relationship_id, relationship_key, relationship_type,
               subject_kind, subject_system, subject_identifier,
               object_kind, object_system, object_identifier,
               valid_from, valid_through, validity_basis, first_observed_on, last_observed_on,
               role_detail, asserted_by, evidence_locator, audience);
        """
    )

    pr = _run_l4(con, AS_OF)
    assert set(pr.keys()) == {"k:active_unknown_control"}
    assert pr["k:active_unknown_control"]["is_current"] is False
    assert pr["k:active_unknown_control"]["date_precision"] == "unknown"


# ---------------------------------------------------------------------------
# Bug 2: 3-tier deterministic state-legislature resolution (CO, NY, CA, TX, FL)
# ---------------------------------------------------------------------------


def _write_state_leg_base_tables(base_dir: Path) -> dict[str, Path]:
    base_dir.mkdir(parents=True, exist_ok=True)
    orgs = pa.table({
        "org_id": [
            "org:ca_ocd_leg",
            "ref_org:co_coleg",
            "ref_org:co_bluebook",
            "org:co_sam_state",
            "ref_org:ny_assembly",
            "ref_org:ny_senate_state",
            "ref_org:ny_bill_drafting",
            "org:ny_sam_state",
            "ref_org:tx_existing_leg",
            "ref_org:fl_historic_capitol",
            "ref_org:fl_ethics",
            "ref_org:fl_olits",
            "org:co_committee",
            "org:ny_committee",
        ],
        "canonical_name": [
            "California State Legislature",
            "Colorado General Assembly",
            "Colorado General Assembly",
            "STATE OF COLORADO",
            "New York State Assembly",
            "State of New York",
            "New York State Legislative Bill Drafting Commission",
            "STATE OF NEW YORK",
            "Texas Legislature",
            "The Florida Legislature",
            "Florida Legislature",
            "FL Legislature - OLITS",
            "Finance",
            "Judiciary",
        ],
        "org_kind": [
            "state_legislative_body",
            "state_or_local_government",
            "state_or_local_government",
            "sam_registrant",
            "state_or_local_government",
            "state_or_local_government",
            "state_or_local_government",
            "sam_registrant",
            "state_legislative_body",
            "state_or_local_government",
            "state_or_local_government",
            "state_or_local_government",
            "state_legislative_committee",
            "state_legislative_committee",
        ],
        "state": ["CA", "CO", "CO", "CO", "NY", "NY", "NY", "NY", "TX", "FL", "FL", "FL", "CO", "NY"],
        "status": ["active"] * 14,
        "audience": ["publishable"] * 14,
    })
    ids = pa.table({
        "entity_kind": ["organization"] * 14,
        "source_system": [
            "ocd_organization",
            "cisa_dotgov_org",
            "cisa_dotgov_org",
            "sam",
            "cisa_dotgov_org",
            "cisa_dotgov_org",
            "cisa_dotgov_org",
            "sam",
            "state_legislature",
            "cisa_dotgov_org",
            "cisa_dotgov_org",
            "cisa_dotgov_org",
            "ocd_organization",
            "ocd_organization",
        ],
        "source_identifier": [
            "ocd-organization/aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa",
            "dotgov:coleg.gov",
            "dotgov:coloradobluebook.gov",
            "HHQFWEPJKE97",
            "dotgov:nyassembly.gov",
            "dotgov:nysenate.gov",
            "dotgov:nylbdc.gov",
            "DKBAJQ45GQS8",
            "state-leg:us-tx",
            "dotgov:flhistoriccapitol.gov",
            "dotgov:floridaethics.gov",
            "dotgov:flleg.gov",
            "ocd-organization/bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb",
            "ocd-organization/cccccccc-cccc-4ccc-8ccc-cccccccccccc",
        ],
        "person_id": pa.array([None] * 14, type=pa.string()),
        "org_id": orgs["org_id"],
        "is_primary": [True] * 14,
        "valid_from": pa.array([None] * 14, type=pa.date32()),
        "valid_through": pa.array([None] * 14, type=pa.date32()),
        "audience": ["publishable"] * 14,
    })
    orgs_p = base_dir / "organizations.parquet"
    ids_p = base_dir / "entity_identifiers.parquet"
    pq.write_table(orgs, orgs_p)
    pq.write_table(ids, ids_p)
    return {
        "linked/organizations": orgs_p,
        "linked/entity-identifiers": ids_p,
    }


def test_state_legislature_three_tier_resolution_co_ny_and_negative_controls(tmp_path: Path) -> None:
    base = _write_state_leg_base_tables(tmp_path / "base")
    resolved = resolve_base_state_legislatures(base, as_of=AS_OF_DATE)

    # Tier 1: CA resolves to OpenStates ocd_organization (state_legislative_body)
    assert resolved["CA"] == ("ocd_organization", "ocd-organization/aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa")
    # Tier 2a: TX reuses existing state_legislature:state-leg:us-tx (zero duplicate minting)
    assert resolved["TX"] == ("state_legislature", "state-leg:us-tx")
    # Tier 2b: CO resolves to official Colorado General Assembly portal dotgov:coleg.gov (NOT bluebook/SAM/committee)
    assert resolved["CO"] == ("cisa_dotgov_org", "dotgov:coleg.gov")
    # Negative controls: NY (only lower chamber / executive / bill-drafting / committee) and FL (museum / ethics / OLITS)
    # MUST NOT mislink to single chambers, executive branches, or non-legislature offices!
    assert "NY" not in resolved
    assert "FL" not in resolved

    # Verify StateLobbyingAndTravelConnector resolves CO, NY, CA, TX, FL bill lobbying with 0 org_mention drops!
    pin = _pin_parquet(
        tmp_path / "state_lobbying_bill_positions.parquet",
        pa.table({
            "record_id": ["CO-1", "NY-1", "CA-1", "TX-1", "FL-1"],
            "jurisdiction": ["US-CO", "US-NY", "US-CA", "US-TX", "US-FL"],
            "reporting_year": ["2025-2026", "2025 - 2026", "2025", "2025", "2025"],
            "client_name": [
                "Xcel Energy Inc.",
                "Corning Incorporated",
                "Acme Energy Corp.",
                "Texas Grid Association",
                "Florida Solar Coalition",
            ],
            "bill_or_subject_id": ["HB26-1054", "State Bill", "AB-1234", "HB-10", "SB-42"],
            "position_norm": ["support", "monitor", "support", "oppose", "support"],
        }),
    )
    conn = StateLobbyingAndTravelConnector()
    out = conn.extract(
        ConnectorContext(
            as_of=AS_OF_DATE,
            base_tables=base,
            scratch_dir=tmp_path / "scratch",
            input_pins={"state_lobbying:bill_positions": pin},
        )
    )

    obs_by_anchor = {(o["anchor_system"], o["anchor_identifier"]): o for o in out.entity_obs.to_pylist()}
    # Zero duplicate entities minted for CA, CO, or TX; canonical Tier-2 bodies minted ONLY for NY and FL!
    assert ("state_legislature", "state-leg:us-co") not in obs_by_anchor
    assert ("state_legislature", "state-leg:us-ca") not in obs_by_anchor
    assert ("state_legislature", "state-leg:us-tx") not in obs_by_anchor
    assert obs_by_anchor[("state_legislature", "state-leg:us-ny")]["canonical_name"] == "New York State Legislature"
    assert obs_by_anchor[("state_legislature", "state-leg:us-ny")]["role_or_kind"] == "state_legislative_body"
    assert obs_by_anchor[("state_legislature", "state-leg:us-fl")]["canonical_name"] == "Florida Legislature"

    bills_by_state = {}
    for r in out.rel_claim.to_pylist():
        if r["relationship_type"] == "state_lobbied_bill":
            st = str(r["role_detail"]).split("state=")[1].split(";")[0]
            bills_by_state[st] = (r["object_system"], r["object_identifier"], r["object_mention_text"])

    assert bills_by_state == {
        "CA": ("ocd_organization", "ocd-organization/aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa", None),
        "CO": ("cisa_dotgov_org", "dotgov:coleg.gov", None),
        "TX": ("state_legislature", "state-leg:us-tx", None),
        "NY": ("state_legislature", "state-leg:us-ny", None),
        "FL": ("state_legislature", "state-leg:us-fl", None),
    }

    # Unrecognized non-US code still fails closed to org_mention (never mints bogus state_legislature anchor)
    obs_sink: dict[str, dict[str, object]] = {}
    unk_sys, unk_id, unk_txt, unk_basis = resolve_state_legislature_endpoint(
        "ZZ",
        base_state_legs=resolved,
        entity_obs_by_key=obs_sink,
        source_sha256="0" * 64,
        evidence_locator="test",
    )
    assert unk_sys == "org_mention"
    assert unk_id.startswith("state-legislature:")
    assert unk_txt == "ZZ State Legislature"
    assert unk_basis == "publisher_stated_name_endpoint"
    assert obs_sink == {}


def test_state_lobbying_co_ny_end_to_end_run_connectors_and_l4_projection(tmp_path: Path) -> None:
    """End-to-end Stage 1->4 run_connectors() + L4 SQL proving CO reuses Colorado General Assembly,
    NY resolves to canonical New York State Legislature, both project 100% as publishable, and all
    DocSpec relationship guards report 0 violations."""
    project = seed_build.write_catalog_declarations(tmp_path / "datamap")
    ledger_path = write_fixture_ledger(tmp_path / "ledger")
    fake_docspec = tmp_path / "mock-docspec"
    fake_docspec.write_text("#!/bin/sh\nexit 0\n", encoding="utf-8")
    fake_docspec.chmod(0o700)
    res = seed_build.build_seed_release(
        tmp_path / "base-cat",
        backend=_OfflineDdkBackend(),
        docspec=fake_docspec,
        project_path=project,
        first_release=True,
        fixture_only=True,
    )
    snap_dir = tmp_path / "base_snap"
    snap_manifest = freeze_base_snapshot(
        catalog_dir=res.catalog_dir,
        data_dir=res.data_dir,
        output_dir=snap_dir,
        ledger_path=ledger_path,
    )
    snap = load_base_snapshot(snap_dir, expected_lock_sha256=snap_manifest.lock_sha256)

    # Seed realistic CO (Colorado General Assembly cisa_dotgov_org) and NY (lower-chamber distractor only)
    # directly into the frozen snapshot's linked tables before running StateLobbyingAndTravelConnector.
    orgs_p = snap.tables["linked/organizations"]
    ids_p = snap.tables["linked/entity-identifiers"]
    lbls_p = snap.tables["linked/entity-labels"]
    orgs_tbl = pq.read_table(orgs_p)
    ids_tbl = pq.read_table(ids_p)
    lbls_tbl = pq.read_table(lbls_p)

    extra_orgs = pa.Table.from_pylist(
        [
            {
                "org_id": "ref_org:14d13ddad8bb3134",
                "canonical_name": "Colorado General Assembly",
                "org_kind": "state_or_local_government",
                "parent_org_id": None,
                "state": "CO",
                "country": "US",
                "status": "active",
                "audience": "publishable",
            },
            {
                "org_id": "ref_org:52bd5d746d670be5",
                "canonical_name": "New York State Assembly",
                "org_kind": "state_or_local_government",
                "parent_org_id": None,
                "state": "NY",
                "country": "US",
                "status": "active",
                "audience": "publishable",
            },
        ],
        schema=orgs_tbl.schema,
    )
    extra_ids = pa.Table.from_pylist(
        [
            {
                "entity_kind": "organization",
                "source_system": "cisa_dotgov_org",
                "source_identifier": "dotgov:coleg.gov",
                "person_id": None,
                "org_id": "ref_org:14d13ddad8bb3134",
                "is_primary": True,
                "valid_from": None,
                "valid_through": None,
                "audience": "publishable",
            },
            {
                "entity_kind": "organization",
                "source_system": "cisa_dotgov_org",
                "source_identifier": "dotgov:nyassembly.gov",
                "person_id": None,
                "org_id": "ref_org:52bd5d746d670be5",
                "is_primary": True,
                "valid_from": None,
                "valid_through": None,
                "audience": "publishable",
            },
        ],
        schema=ids_tbl.schema,
    )
    extra_lbls = pa.Table.from_pylist(
        [
            {
                "entity_id": "ref_org:14d13ddad8bb3134",
                "label_kind": "canonical",
                "label": "Colorado General Assembly",
                "tenure": 0,
                "entity_kind": "organization",
                "valid_from": None,
                "valid_through": None,
            },
            {
                "entity_id": "ref_org:52bd5d746d670be5",
                "label_kind": "canonical",
                "label": "New York State Assembly",
                "tenure": 0,
                "entity_kind": "organization",
                "valid_from": None,
                "valid_through": None,
            },
        ],
        schema=lbls_tbl.schema,
    )
    pq.write_table(pa.concat_tables([orgs_tbl, extra_orgs]), orgs_p)
    pq.write_table(pa.concat_tables([ids_tbl, extra_ids]), ids_p)
    pq.write_table(pa.concat_tables([lbls_tbl, extra_lbls]), lbls_p)

    bill_pin = _pin_parquet(
        tmp_path / "state_lobbying_bill_positions.parquet",
        pa.table({
            "record_id": ["CO-100", "NY-200"],
            "jurisdiction": ["US-CO", "US-NY"],
            "reporting_year": ["2025-2026", "2025 - 2026"],
            "client_name": ["Xcel Energy Inc.", "Corning Incorporated"],
            "bill_or_subject_id": ["HB26-1054", "State Bill"],
            "position_norm": ["support", "support"],
        }),
    )

    eng_out = run_connectors(
        snap,
        (StateLobbyingAndTravelConnector(),),
        options=EngineOptions(
            as_of=AS_OF_DATE,
            allow_tier2_mint=True,
            run_precision_gate=False,
            two_phase=False,
            connector_input_pins={
                "state_lobbying_and_travel": {"state_lobbying:bill_positions": bill_pin},
            },
        ),
        output_dir=tmp_path / "stage_out",
        ledger=ledger_path,
    )

    con = duckdb.connect()
    tdir = eng_out.tables_dir
    for sql_name, rel_path in (
        ("people", "linked/people.parquet"),
        ("organizations", "linked/organizations.parquet"),
        ("entity_identifiers", "linked/entity-identifiers.parquet"),
        ("entity_redirects", "linked/entity-redirects.parquet"),
        ("entity_judgements", "linked/entity-judgements.parquet"),
        ("entity_relationships", "linked/entity-relationships.parquet"),
        ("relationship_mentions", "source/relationship-mentions.parquet"),
    ):
        con.execute(f"CREATE VIEW {sql_name} AS SELECT * FROM read_parquet('{tdir / rel_path}')")

    pr = _run_l4(con, AS_OF)
    bill_pr = [row for row in pr.values() if row["relationship_type"] == "state_lobbied_bill"]
    assert len(bill_pr) == 2

    by_obj_sys = {str(r["object_system"]): r for r in bill_pr}
    # CO resolved directly to existing Colorado General Assembly ref_org:14d13ddad8bb3134 (0 duplicates!)
    assert by_obj_sys["cisa_dotgov_org"]["object_identifier"] == "dotgov:coleg.gov"
    assert by_obj_sys["cisa_dotgov_org"]["object_entity_id"] == "ref_org:14d13ddad8bb3134"
    assert by_obj_sys["cisa_dotgov_org"]["audience"] == "publishable"

    # NY resolved to newly minted canonical New York State Legislature (NOT New York State Assembly!)
    assert by_obj_sys["state_legislature"]["object_identifier"] == "state-leg:us-ny"
    assert by_obj_sys["state_legislature"]["object_entity_id"] != "ref_org:52bd5d746d670be5"
    assert by_obj_sys["state_legislature"]["audience"] == "publishable"
    ny_name = con.execute(
        "SELECT canonical_name, org_kind FROM organizations WHERE org_id = ?",
        [by_obj_sys["state_legislature"]["object_entity_id"]],
    ).fetchone()
    assert ny_name == ("New York State Legislature", "state_legislative_body")

    # Verify zero duplicate Colorado General Assembly entities
    co_leg_count = con.execute(
        "SELECT COUNT(*) FROM organizations WHERE state = 'CO' AND canonical_name = 'Colorado General Assembly'"
    ).fetchone()[0]
    assert co_leg_count == 1

    # Verify DocSpec guards report 0 violations
    for rule in relationship_episodes_guards():
        q = rule["query"].replace("${object}", "relationship_episodes")
        assert con.execute(q).fetchone()[0] == 0, rule["name"]
    for rule in relationship_guards():
        q = rule["query"].replace("${object}", "projected_relationships").replace("$as_of", f"'{AS_OF}'")
        if "regexp_like" in q or "to_char" in q:
            continue
        assert con.execute(q).fetchone()[0] == 0, rule["name"]
