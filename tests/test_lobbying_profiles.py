"""Lobbying profile reconciliation (ss-eych): one decision per profile, nothing issued.

Each test builds a small world of `in_*` tables (the views `load_inputs` registers over pinned
files), runs `reconcile`, and reads the `lp_*` tables.
"""

from __future__ import annotations

import copy
import json
import re
from datetime import UTC, date, datetime
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from spicyentities import _seed_data
from spicyentities import landing
from spicyentities import lobbying_profiles as lp
from spicyentities.acquisitions.manifest import sha256_file

AS_OF = "2026-11-22"
RETAINED, LATER = "aaaaaaaaaaaa", "bbbbbbbbbbbb"
S, D, B, I, TS = pa.string(), pa.date32(), pa.bool_(), pa.int64(), pa.timestamp("us")
SCHEMAS: dict[str, list[tuple[str, pa.DataType]]] = {
    "in_scope": [("key_hash", S), ("channel", S), ("ref", S), ("variant", I)],
    "in_tax_refs": [("key_hash", S), ("ein", S)],
    "in_name_groups": [("key_hash", S), ("posts", I), ("dockets", I), ("agencies", I), ("tax_form", B),
                       ("lobbying", B), ("tax_ids", I)],
    "in_bridge_leads": [("channel", S), ("ref", S), ("org_id", S), ("route", S)],
    "in_clients": [("version", S), ("version_rank", I), ("retained", B), ("file_sha256", S), ("client_id", S),
                   ("registrant_id", S), ("registrant_client_number", S), ("name", S), ("state", S),
                   ("client_self_select", B), ("client_government_entity", B), ("effective_date", D),
                   ("captured_at", TS)],
    "in_registrants": [("version", S), ("version_rank", I), ("retained", B), ("file_sha256", S),
                       ("registrant_id", S), ("name", S), ("state", S), ("captured_at", TS)],
    "in_filings": [("filing_uuid", S), ("filing_type_display", S), ("filing_year", I),
                   ("dt_posted", pa.timestamp("us", tz="UTC")), ("registrant_id", S), ("registrant_name", S),
                   ("client_id", S), ("client_name", S), ("termination_date", D)],
    "in_claims": [("claim_id", S), ("source_system", S), ("source_identifier", S), ("entity_kind", S),
                  ("claim_source", S), ("upstream_status", S), ("source_sha256", S)],
    "in_identifiers": [("entity_kind", S), ("source_system", S), ("source_identifier", S), ("person_id", S),
                       ("org_id", S), ("is_primary", B), ("valid_from", D), ("valid_through", D)],
    "in_organizations": [("org_id", S), ("canonical_name", S), ("org_kind", S), ("state", S), ("status", S),
                         ("audience", S)],
    "in_labels": [("entity_id", S), ("label_kind", S), ("label", S), ("entity_kind", S), ("valid_from", D),
                  ("valid_through", D)],
    "in_judgements": [("judgement_id", S), ("entity_kind", S), ("left_source_system", S),
                      ("left_source_identifier", S), ("right_source_system", S), ("right_source_identifier", S),
                      ("judgement", S), ("retracted_at", pa.timestamp("us", tz="UTC"))],
    "in_review_queue": [("queue_id", S), ("category", S), ("left_source_system", S), ("left_source_identifier", S),
                        ("right_source_system", S), ("right_source_identifier", S), ("disposition", S), ("ruling", S)],
    "in_relationships": [("relationship_id", S), ("relationship_type", S), ("subject_system", S),
                         ("subject_identifier", S), ("object_system", S), ("object_identifier", S),
                         ("valid_from", D), ("valid_through", D), ("role_detail", S)],
}


class World:
    """Rows for every input table, with builders that keep a profile, its claim and its scope row together."""

    def __init__(self) -> None:
        self.rows: dict[str, list[dict[str, Any]]] = {name: [] for name in SCHEMAS}

    def registrant(self, rid: str, name: str, state: str | None = "DC", *, versions: tuple[str, ...] = (RETAINED, LATER),
                   scoped: bool = True, later_name: str | None = None) -> None:
        for version in versions:
            self.rows["in_registrants"].append({
                "version": version, "version_rank": int(version == LATER), "retained": version == RETAINED,
                "file_sha256": f"reg-{version}", "registrant_id": rid,
                "name": later_name if version == LATER and later_name else name, "state": state,
                "captured_at": datetime(2026, 12, 4 if version == RETAINED else 12)})
        self._catalog("lda_registrant", "registrant", rid, name, versions, scoped)

    def client(self, cid: str, rid: str, name: str, state: str | None = "DC", *, self_select: bool | None = False,
               versions: tuple[str, ...] = (RETAINED, LATER), scoped: bool = True, later_name: str | None = None) -> None:
        """`self_select` is three-valued in the source: True, False, or None when the record does not state it."""
        for version in versions:
            self.rows["in_clients"].append({
                "version": version, "version_rank": int(version == LATER), "retained": version == RETAINED,
                "file_sha256": f"cli-{version}", "client_id": cid, "registrant_id": rid,
                "registrant_client_number": cid[-2:], "name": later_name if version == LATER and later_name else name,
                "state": state, "client_self_select": self_select, "client_government_entity": False,
                "effective_date": date(2020, 1, 1), "captured_at": datetime(2026, 12, 4 if version == RETAINED else 12)})
        self._catalog("lda_client", "client", cid, name, versions, scoped)

    def _catalog(self, system: str, channel: str, ident: str, name: str, versions: tuple[str, ...], scoped: bool) -> None:
        if RETAINED in versions:  # the release holds one claim per retained profile
            self.rows["in_claims"].append({"claim_id": f"clm-{system}-{ident}", "source_system": system,
                                           "source_identifier": ident, "entity_kind": "organization",
                                           "claim_source": f"spicy-regs-lobbying-filings@{RETAINED}",
                                           "upstream_status": None, "source_sha256": "bundle"})
        if scoped:
            self.rows["in_scope"].append({"key_hash": f"k-{name.lower()}", "channel": channel, "ref": ident, "variant": 0})

    def filing(self, uuid: str, rid: str, cid: str, *, kind: str = "1st Quarter - Report", posted: str = "2021-04-20",
               client_name: str = "", registrant_name: str = "", year: int = 2021) -> None:
        self.rows["in_filings"].append({
            "filing_uuid": uuid, "filing_type_display": kind, "filing_year": year,
            "dt_posted": datetime.fromisoformat(posted).replace(hour=15, tzinfo=UTC), "registrant_id": rid,
            "registrant_name": registrant_name, "client_id": cid, "client_name": client_name, "termination_date": None})

    def organization(self, org_id: str, name: str, *, kind: str = "sam_registrant", state: str | None = "DC",
                     status: str = "active", anchor: tuple[str, str] | None = None,
                     anchor_valid_through: date | None = None) -> None:
        self.rows["in_organizations"].append({"org_id": org_id, "canonical_name": name, "org_kind": kind,
                                              "state": state, "status": status, "audience": "publishable"})
        self.rows["in_labels"].append({"entity_id": org_id, "label_kind": "canonical", "label": name,
                                       "entity_kind": "organization", "valid_from": None, "valid_through": None})
        system, value = anchor or ("sam", org_id.removeprefix("org:").upper().ljust(12, "X"))
        self.identifier(system, value, org_id, is_primary=True, valid_through=anchor_valid_through)

    def identifier(self, system: str, value: str, org_id: str, *, is_primary: bool | None = None,
                   valid_from: date | None = None, valid_through: date | None = None) -> None:
        self.rows["in_identifiers"].append({"entity_kind": "organization", "source_system": system,
                                            "source_identifier": value, "person_id": None, "org_id": org_id,
                                            "is_primary": (system == "sam") if is_primary is None else is_primary,
                                            "valid_from": valid_from, "valid_through": valid_through})

    def negative(self, left: tuple[str, str], right: tuple[str, str], *, retracted: bool = False) -> None:
        self.rows["in_judgements"].append({
            "judgement_id": f"jdg-{left[1]}-{right[1]}", "entity_kind": "organization",
            "left_source_system": left[0], "left_source_identifier": left[1], "right_source_system": right[0],
            "right_source_identifier": right[1], "judgement": "negative",
            "retracted_at": datetime(2026, 11, 1, tzinfo=UTC) if retracted else None})

    def run(self) -> duckdb.DuckDBPyConnection:
        con = duckdb.connect()
        for name, columns in SCHEMAS.items():
            con.register(name, pa.Table.from_pylist(self.rows[name], schema=pa.schema(columns)))
        lp.reconcile(con, as_of=AS_OF)
        return con


def rows(con: duckdb.DuckDBPyConnection, sql: str) -> list[dict[str, Any]]:
    cur = con.execute(sql)
    columns = [c[0] for c in cur.description]
    return [dict(zip(columns, row, strict=True)) for row in cur.fetchall()]


def decision(con: duckdb.DuckDBPyConnection, system: str, ident: str) -> dict[str, Any]:
    found, = rows(con, f"SELECT * FROM lp_decisions WHERE source_system = '{system}' AND source_identifier = '{ident}'")
    return found


def links(con: duckdb.DuckDBPyConnection, ident: str) -> dict[str, str]:
    return {f"{r['link_kind']}:{r['target_org_id'] or r['right_identifier']}": r["decision"] for r in rows(
        con, f"SELECT * FROM lp_links WHERE left_identifier = '{ident}' "
             f"OR (link_kind = 'self_filer' AND right_identifier = '{ident}')")}


_ORG_ID_RE = re.compile(r"\borg:[A-Za-z0-9_-]+")


def _extract_org_ids(value: Any) -> set[str]:
    if value is None:
        return set()
    if isinstance(value, str):
        return set(_ORG_ID_RE.findall(value))
    if isinstance(value, (list, tuple, set)):
        found: set[str] = set()
        for item in value:
            found.update(_extract_org_ids(item))
        return found
    return set()


def _assert_no_unissued_org_ids(con: duckdb.DuckDBPyConnection, world: World) -> None:
    """Assert no output column across any lp_* table holds an org_id absent from in_organizations."""
    known = {r["org_id"] for r in world.rows["in_organizations"]}
    for output in lp.OUTPUTS:
        for row in rows(con, f"SELECT * FROM lp_{output}"):
            for col, value in row.items():
                found = _extract_org_ids(value)
                unexpected = found - known
                assert not unexpected, f"lp_{output}.{col} emitted org IDs absent from in_organizations: {unexpected}"
    # Source-identifier columns on links, proposals, and review candidates never carry org IDs or fabricated schemes.
    for table, cols in (
        ("lp_links", ("left_system", "left_identifier", "right_system", "right_identifier")),
        ("lp_proposed_judgements", ("left_source_system", "left_source_identifier",
                                    "right_source_system", "right_source_identifier")),
        ("lp_review_candidates", ("left_source_system", "left_source_identifier",
                                  "right_source_system", "right_source_identifier")),
    ):
        for row in rows(con, f"SELECT {', '.join(cols)} FROM {table}"):
            for col, value in row.items():
                assert value != "spicyentities_org", f"{table}.{col} emitted fabricated spicyentities_org scheme"
                assert not _extract_org_ids(value), f"{table}.{col} held an entity ID instead of a source identifier: {value!r}"


@pytest.fixture
def world() -> World:
    """Two firms, one in-house filer and the clients the acceptance cases name."""
    w = World()
    w.registrant("9001", "Firm One LLP")
    w.registrant("9002", "Firm Two LLC")
    # One client, several registrants; and one firm, several clients.
    w.client("101", "9001", "Acme Widgets Inc")
    w.client("102", "9002", "ACME WIDGETS, INC.")
    w.client("103", "9001", "Beta Health Alliance")
    # A registrant filing for itself.
    w.registrant("9004", "Center for Example Diversity", "AZ")
    w.client("111", "9004", "CENTER FOR EXAMPLE DIVERSITY", "AZ", self_select=True)
    for n, kind in enumerate(("Registration", "1st Quarter - Report", "1st Quarter - Amendment")):
        w.filing(f"f-101-{n}", "9001", "101", kind=kind, posted=f"2021-0{n + 1}-10", client_name="Acme Widgets Inc",
                 registrant_name="Firm One LLP")
    return w


def test_every_scoped_profile_gets_exactly_one_decision_and_none_issues_an_id(world: World) -> None:
    world.organization("org:known1", "Epsilon Known Corp", state="TX")
    world.client("150", "9002", "Epsilon Known Corp", "TX")
    con = world.run()
    scoped = {(f"lda_{r['channel']}", r["ref"]) for r in world.rows["in_scope"]}
    decided = rows(con, "SELECT source_system, source_identifier, decision_id, owner_org_id, issues_org_id FROM lp_decisions")
    assert {(d["source_system"], d["source_identifier"]) for d in decided} == scoped
    assert len({d["decision_id"] for d in decided}) == len(decided) == len(scoped)
    assert all(d["owner_org_id"] is None for d in decided)
    _assert_no_unissued_org_ids(con, world)
    # The schemes themselves cannot anchor an organization; a once_per_entity registry can.
    assert not lp.can_anchor("lda_client") and not lp.can_anchor("lda_registrant") and lp.can_anchor("sam")


def test_one_client_with_several_registrants_is_one_candidate_group_of_client_profiles(world: World) -> None:
    con = world.run()
    first, second = decision(con, "lda_client", "101"), decision(con, "lda_client", "102")
    assert first["candidate_key"] == second["candidate_key"] and first["decision_id"] != second["decision_id"]
    group, = rows(con, f"SELECT * FROM lp_groups WHERE candidate_key = '{first['candidate_key']}'")
    assert group["members"] == ["lda_client:101", "lda_client:102"]
    assert (group["client_profiles"], group["client_registrants"], group["registrant_profiles"]) == (2, 2, 0)
    # A client profile alone, however many agree, cannot issue an organization ID.
    for d in (first, second):
        assert (d["outcome"], d["profile_basis"], d["issues_org_id"]) == ("unassigned_no_anchor", "client_profile_only", False)
        assert "no once_per_entity anchor" in d["reason"]
    assert not rows(con, "SELECT 1 FROM lp_proposed_judgements WHERE left_source_identifier IN ('101', '102')")


def test_one_firm_with_several_clients_keeps_the_firm_and_each_client_apart(world: World) -> None:
    world.filing("f-103-0", "9001", "103", kind="1st Quarter - Report", posted="2021-04-20",
                 client_name="Beta Health Alliance", registrant_name="Firm One LLP")
    world.rows["in_relationships"].append({
        "relationship_id": "rel-firm-101", "relationship_type": "lobbies_for", "subject_system": "lda_registrant",
        "subject_identifier": "9001", "object_system": "lda_client", "object_identifier": "101",
        "valid_from": date(2021, 1, 1), "valid_through": date(2021, 12, 31), "role_detail": None})
    world.rows["in_relationships"].append({
        "relationship_id": "rel-firm-103", "relationship_type": "lobbies_for", "subject_system": "lda_registrant",
        "subject_identifier": "9001", "object_system": "lda_client", "object_identifier": "103",
        "valid_from": date(2021, 1, 1), "valid_through": None, "role_detail": None})
    con = world.run()
    firm, acme, beta = (decision(con, s, i) for s, i in (("lda_registrant", "9001"), ("lda_client", "101"), ("lda_client", "103")))
    assert len({firm["decision_id"], acme["decision_id"], beta["decision_id"]}) == 3
    assert len({firm["candidate_key"], acme["candidate_key"], beta["candidate_key"]}) == 3
    assert (firm["profile_basis"], firm["counterparties"], firm["edges"]) == ("registrant_profile_only", 2, 2)
    firm_group, = rows(con, f"SELECT members, client_profiles, registrant_profiles FROM lp_groups WHERE candidate_key = '{firm['candidate_key']}'")
    assert firm_group == {"members": ["lda_registrant:9001"], "client_profiles": 0, "registrant_profiles": 1}
    assert links(con, "9001") == {}  # lobbying for a client is a relationship, never an identity link
    assert not rows(con, "SELECT 1 FROM lp_proposed_judgements WHERE right_source_identifier = '9001'")


def test_a_registrant_filing_for_itself_is_proposed_as_one_organization_but_still_unanchored(world: World) -> None:
    con = world.run()
    assert links(con, "111") == {"self_filer:9004": "proposed"}
    proposal, = rows(con, "SELECT * FROM lp_proposed_judgements")
    assert (proposal["left_source_system"], proposal["left_source_identifier"], proposal["right_source_system"],
            proposal["right_source_identifier"]) == ("lda_client", "111", "lda_registrant", "9004")
    assert (proposal["judgement"], proposal["evidence_grade"], proposal["method_version"], proposal["audience"]) == (
        "positive", "E2", lp.SELF_FILER_METHOD, "internal_evidence_only")
    for system, ident in (("lda_client", "111"), ("lda_registrant", "9004")):
        d = decision(con, system, ident)
        assert (d["outcome"], d["profile_basis"], d["issues_org_id"], d["owner_org_id"]) == (
            "unassigned_no_anchor", "self_filer_pair", False, None)
    assert decision(con, "lda_client", "111")["candidate_key"] == decision(con, "lda_registrant", "9004")["candidate_key"]


def test_a_self_selected_client_under_a_differently_named_filer_is_held(world: World) -> None:
    world.registrant("9005", "Example Parent Holdings")
    world.client("112", "9005", "Example Subsidiary", self_select=True)
    world.registrant("9006", "Example Variant Inc")
    world.client("115", "9006", "Example Variant", self_select=True)
    world.registrant("9007", "Unmarked Twin")
    world.client("116", "9007", "Unmarked Twin")
    world.registrant("9008", "Unstated Twin")
    world.client("122", "9008", "Unstated Twin", self_select=None)  # older records carry no flag at all
    con = world.run()
    assert links(con, "122") == {"self_filer:9008": "held_same_name_self_select_unstated"}
    assert decision(con, "lda_client", "122")["self_select"] is None
    assert links(con, "112") == {"self_filer:9005": "held_self_select_name_differs"}
    assert links(con, "115") == {"self_filer:9006": "held_self_select_name_variant"}
    assert links(con, "116") == {"self_filer:9007": "held_same_name_not_self_select"}
    assert not rows(con, "SELECT 1 FROM lp_proposed_judgements WHERE left_source_identifier IN ('112', '115', '116')")
    assert decision(con, "lda_client", "112")["profile_basis"] == "client_profile_only"
    held = rows(con, "SELECT category, proposed FROM lp_review_candidates WHERE left_source_identifier = '112'")
    assert held == [{"category": "lda-profile-held-self-select-name-differs", "proposed": "unsure"}]


def test_a_registrant_named_as_one_of_its_own_lobbyists_is_held_as_a_possible_person(world: World) -> None:
    world.registrant("9009", "PAT Q. EXAMPLE")
    world.client("123", "9009", "Pat Q. Example", self_select=True)
    world.rows["in_identifiers"].extend([
        {"entity_kind": "person", "source_system": "lda_lobbyist", "source_identifier": "L-1",
         "person_id": "person:p1", "org_id": None, "is_primary": True, "valid_from": None, "valid_through": None},
        {"entity_kind": "person", "source_system": "lda_lobbyist", "source_identifier": "L-2",
         "person_id": "person:p2", "org_id": None, "is_primary": True, "valid_from": None, "valid_through": None},
    ])
    world.rows["in_labels"].extend([
        {"entity_id": "person:p1", "label_kind": "canonical", "label": "Example, Pat Q.",
         "entity_kind": "person", "valid_from": None, "valid_through": None},
        {"entity_id": "person:p2", "label_kind": "canonical", "label": "Rivera, Alex",
         "entity_kind": "person", "valid_from": None, "valid_through": None},
    ])
    world.rows["in_relationships"].extend([
        {"relationship_id": "rel-1", "relationship_type": "lobbyist_at", "subject_system": "lda_lobbyist",
         "subject_identifier": "L-1", "object_system": "lda_registrant", "object_identifier": "9009",
         "valid_from": date(2020, 1, 1), "valid_through": None, "role_detail": None},
        # Negative control: registrant 9004 has an active lobbyist_at edge, but to a differently named person.
        {"relationship_id": "rel-2", "relationship_type": "lobbyist_at", "subject_system": "lda_lobbyist",
         "subject_identifier": "L-2", "object_system": "lda_registrant", "object_identifier": "9004",
         "valid_from": date(2020, 1, 1), "valid_through": None, "role_detail": None},
    ])
    con = world.run()
    assert links(con, "123") == {"self_filer:9009": "held_registrant_named_as_person"}
    assert decision(con, "lda_registrant", "9009")["named_as_own_lobbyist"] is True
    assert decision(con, "lda_registrant", "9004")["named_as_own_lobbyist"] is False
    assert links(con, "111") == {"self_filer:9004": "proposed"}
    assert not rows(con, "SELECT 1 FROM lp_proposed_judgements WHERE left_source_identifier = '123'")


def test_a_renamed_client_keeps_its_decision_id_and_records_both_names(world: World) -> None:
    world.client("104", "9002", "Old Name Coalition", later_name="New Name Coalition")
    world.filing("f-104-0", "9002", "104", client_name="Old Name Coalition", registrant_name="Firm Two LLC", posted="2019-04-20")
    before = copy.deepcopy(world)
    before.rows["in_clients"] = [r for r in before.rows["in_clients"] if r["version"] == RETAINED]
    before.rows["in_registrants"] = [r for r in before.rows["in_registrants"] if r["version"] == RETAINED]
    old, new = decision(before.run(), "lda_client", "104"), decision(world.run(), "lda_client", "104")
    assert old["decision_id"] == new["decision_id"]  # keyed on the source system and ID, never the name
    assert (old["current_name"], old["renamed"]) == ("Old Name Coalition", False)
    assert (new["current_name"], new["retained_name"], new["other_names"], new["renamed"]) == (
        "New Name Coalition", "Old Name Coalition", ["Old Name Coalition"], True)
    assert old["candidate_key"] != new["candidate_key"]  # the candidate group follows the current name
    names = rows(world.run(), "SELECT name, is_current, first_posted, seen_in FROM lp_profile_names "
                              "WHERE source_identifier = '104' ORDER BY name")
    assert names == [
        {"name": "New Name Coalition", "is_current": True, "first_posted": None, "seen_in": [f"profile@{LATER}"]},
        {"name": "Old Name Coalition", "is_current": False, "first_posted": date(2019, 4, 20),
         "seen_in": ["filings", f"profile@{RETAINED}"]}]


def test_similar_affiliates_stay_apart_and_same_named_organizations_are_held(world: World) -> None:
    world.client("105", "9001", "American Example Association")
    world.client("106", "9001", "American Example Association of California", "CA")
    # Two registered organizations share one name: neither is chosen.
    world.client("107", "9002", "Delta Rivers Council", "TX")
    world.organization("org:d1", "DELTA RIVERS COUNCIL", state="TX")
    world.organization("org:d2", "Delta Rivers Council", state="OR")
    # A committee of the same name is a different legal entity.
    world.client("117", "9002", "Gamma Growers")
    world.organization("org:g1", "GAMMA GROWERS", kind="political_committee", anchor=("fec_committee", "C00000001"))
    # A noncommittee FEC filing is no stronger evidence of a shared identity.
    world.client("119", "9002", "Gamma Dairies")
    world.organization("org:g2", "GAMMA DAIRIES", kind="fec_noncommittee_filer", anchor=("fec_committee", "C90000002"))
    # A looser name (legal suffix dropped) is a lead only.
    world.client("118", "9002", "Eta Logistics")
    world.organization("org:e1", "ETA LOGISTICS LLC")
    con = world.run()
    assert decision(con, "lda_client", "105")["candidate_key"] != decision(con, "lda_client", "106")["candidate_key"]
    assert links(con, "107") == {"existing_org:org:d1": "held_ambiguous_name", "existing_org:org:d2": "held_ambiguous_name"}
    assert links(con, "117") == {"existing_org:org:g1": "held_separate_kind"}
    assert links(con, "119") == {"existing_org:org:g2": "held_separate_kind"}
    assert links(con, "118") == {"existing_org:org:e1": "held_loose_name"}
    for ident in ("107", "117", "118", "119"):
        d = decision(con, "lda_client", ident)
        assert (d["outcome"], d["issues_org_id"], d["review_links"]) == ("existing_org_ambiguous", False, 0)


def test_one_organization_with_the_same_name_and_state_is_a_review_lead_never_a_landed_link(world: World) -> None:
    world.client("108", "9002", "Epsilon Energy Corp", "TX")
    world.organization("org:e5", "EPSILON ENERGY CORP", state="TX")
    world.client("119", "9002", "Theta Trust Company", "NY")
    world.organization("org:t1", "THETA TRUST COMPANY", state="DE")
    world.client("120", "9002", "Retired College", "PA")
    world.organization("org:r1", "Retired College", state="PA", status="merged")
    con = world.run()
    assert links(con, "108") == {"existing_org:org:e5": "review_name_state"}
    assert links(con, "119") == {"existing_org:org:t1": "held_state_unconfirmed"}
    assert links(con, "120") == {"existing_org:org:r1": "rejected_not_current"}
    assert [decision(con, "lda_client", i)["outcome"] for i in ("108", "119", "120")] == [
        "existing_org_candidate", "existing_org_ambiguous", "unassigned_no_anchor"]
    assert not rows(con, "SELECT 1 FROM lp_proposed_judgements WHERE left_source_identifier IN ('108', '119', '120')")
    lead, = rows(con, "SELECT category, proposed, right_source_system, right_source_identifier, reason, detail "
                      "FROM lp_review_candidates WHERE left_source_identifier = '108'")
    assert (lead["category"], lead["proposed"], lead["right_source_system"], lead["right_source_identifier"]) == (
        "lda-profile-review-name-state", "unsure", "sam", "E5XXXXXXXXXX")
    assert "ADJUDICATION D9" in lead["reason"]
    assert '"anchor_system":"sam"' in lead["detail"]  # the lead names the organization's own registry ID


def test_a_filing_amendment_adds_evidence_and_never_changes_the_decision(world: World) -> None:
    before = decision(world.run(), "lda_client", "101")
    assert (before["filings"], before["amendments"], before["registrations"]) == (3, 1, 1)
    world.filing("f-101-9", "9001", "101", kind="Registration - Amendment", posted="2021-05-10",
                 client_name="Acme Widgets Inc", registrant_name="Firm One LLP")
    after_con = world.run()
    after = decision(after_con, "lda_client", "101")
    assert (after["filings"], after["amendments"], after["registrations"]) == (4, 2, 1)
    assert after["last_filing_uuid"] == "f-101-9" and after["first_posted"] == before["first_posted"]
    for field in ("decision_id", "decision_digest", "outcome", "candidate_key"):
        assert after[field] == before[field]
    assert len(rows(after_con, "SELECT 1 FROM lp_decisions WHERE source_identifier = '101'")) == 1  # no second profile


def test_a_prior_negative_decision_rejects_the_link_it_names(world: World) -> None:
    world.client("109", "9002", "Zeta Foundation", "NY")
    world.organization("org:z1", "ZETA FOUNDATION", state="NY", anchor=("sam", "ZETAZETAZETA"))
    world.registrant("9003", "Iota Institute")
    world.client("110", "9003", "Iota Institute", self_select=True)
    allowed = copy.deepcopy(world)
    world.negative(("lda_client", "109"), ("sam", "ZETAZETAZETA"))
    world.negative(("lda_registrant", "9003"), ("lda_client", "110"))  # either side order
    retracted = copy.deepcopy(allowed)
    retracted.negative(("lda_client", "109"), ("sam", "ZETAZETAZETA"), retracted=True)

    con = world.run()
    assert links(con, "109") == {"existing_org:org:z1": "rejected_prior_negative"}
    assert links(con, "110") == {"self_filer:9003": "rejected_prior_negative"}
    d = decision(con, "lda_client", "109")
    assert (d["outcome"], d["rejected_links"], d["review_links"]) == ("unassigned_no_anchor", 1, 0)
    assert decision(con, "lda_client", "110")["profile_basis"] == "client_profile_only"
    assert not rows(con, "SELECT 1 FROM lp_proposed_judgements WHERE left_source_identifier = '110'")
    rejected = rows(con, "SELECT left_source_identifier, right_source_system, right_source_identifier, proposed, prior_judgement_id "
                         "FROM lp_review_candidates WHERE category = 'lda-profile-rejected-prior-negative' ORDER BY 1")
    assert rejected == [
        {"left_source_identifier": "109", "right_source_system": "sam", "right_source_identifier": "ZETAZETAZETA",
         "proposed": "negative", "prior_judgement_id": "jdg-109-ZETAZETAZETA"},
        {"left_source_identifier": "110", "right_source_system": "lda_registrant", "right_source_identifier": "9003",
         "proposed": "negative", "prior_judgement_id": "jdg-9003-110"}]
    # Without the negative, or once it is retracted, the same link is a lead again.
    for other in (allowed, retracted):
        assert links(other.run(), "109") == {"existing_org:org:z1": "review_name_state"}
    assert links(allowed.run(), "110") == {"self_filer:9003": "proposed"}


def test_source_version_differences_owned_profiles_and_prior_holds_are_accounted_for(world: World) -> None:
    world.client("113", "9001", "Kappa Ports Association", versions=(LATER,))  # captured after the bundle pin
    world.client("114", "9002", "Lambda Makers")
    world.organization("org:l1", "Unrelated Legal Name")
    world.identifier("lda_client", "114", "org:l1")
    world.rows["in_scope"].append({"key_hash": "k-ghost", "channel": "client", "ref": "999", "variant": 0})
    world.rows["in_review_queue"].extend([
        {"queue_id": "rq-open", "category": "lda-filing-after-termination", "left_source_system": "lda_client",
         "left_source_identifier": "103", "right_source_system": "lda_registrant", "right_source_identifier": "9001",
         "disposition": "held", "ruling": "e3-s4-gap-held"},
        # Settled queue row (disposition = 'closed') must NOT be reported as an open prior hold.
        {"queue_id": "rq-closed", "category": "lda-filing-after-termination", "left_source_system": "lda_client",
         "left_source_identifier": "101", "right_source_system": "lda_registrant", "right_source_identifier": "9001",
         "disposition": "closed", "ruling": "e3-s4-keep-stated-date"},
    ])
    con = world.run()
    later = decision(con, "lda_client", "113")
    assert (later["outcome"], later["in_retained"], later["claims"], later["versions"]) == (
        "held_source_version", False, 0, [LATER])
    assert "Refresh the bundle" in later["reason"] and later["retained_same_pair_ids"] == []
    owned = decision(con, "lda_client", "114")
    assert (owned["outcome"], owned["owner_org_id"]) == ("already_owned", "org:l1")
    assert decision(con, "lda_client", "999")["outcome"] == "held_no_source_record"
    # Open holds carry category, queue_id, and ruling; closed rows stay in prior_closed_rulings only.
    c103 = decision(con, "lda_client", "103")
    assert (c103["prior_hold_categories"], c103["prior_hold_queue_ids"], c103["prior_hold_rulings"], c103["prior_closed_rulings"]) == (
        ["lda-filing-after-termination"], ["rq-open"], ["e3-s4-gap-held"], [])
    c101 = decision(con, "lda_client", "101")
    assert (c101["prior_hold_categories"], c101["prior_hold_queue_ids"], c101["prior_hold_rulings"], c101["prior_closed_rulings"]) == (
        [], [], [], ["e3-s4-keep-stated-date"])
    r9001 = decision(con, "lda_registrant", "9001")
    assert (r9001["prior_hold_categories"], r9001["prior_hold_queue_ids"], r9001["prior_hold_rulings"], r9001["prior_closed_rulings"]) == (
        ["lda-filing-after-termination"], ["rq-open"], ["e3-s4-gap-held"], ["e3-s4-keep-stated-date"])
    flags = lp.summary(con)["flags"][0]
    assert (flags["with_prior_holds"], flags["with_prior_closed_queue_rows"]) == (2, 2)


def test_a_tax_number_corroborates_a_name_lead_and_never_links_on_its_own(world: World) -> None:
    world.client("121", "9002", "Mu Medical Society")
    world.rows["in_tax_refs"].append({"key_hash": "k-mu medical society", "ein": "111111111"})
    world.organization("org:m1", "Completely Different Name")
    world.identifier("ein", "111111111", "org:m1")
    world.rows["in_name_groups"].append({"key_hash": "k-mu medical society", "posts": 40, "dockets": 7, "agencies": 2,
                                         "tax_form": True, "lobbying": True, "tax_ids": 1})
    con = world.run()
    assert links(con, "121") == {"existing_org:org:m1": "held_ein_never_merge_key"}
    d = decision(con, "lda_client", "121")
    assert (d["outcome"], d["eins"], d["nonprofit_supported"], d["max_posts"], d["max_dockets"]) == (
        "existing_org_ambiguous", ["111111111"], True, 40, 7)


def test_replaying_the_same_inputs_gives_identical_rows(world: World, tmp_path) -> None:
    world.client("108", "9002", "Epsilon Energy Corp", "TX")
    world.organization("org:e5", "EPSILON ENERGY CORP", state="TX")
    first = lp.export(world.run(), tmp_path / "first")
    world.rows = {name: list(reversed(table)) for name, table in world.rows.items()}  # input order must not matter
    second = lp.export(world.run(), tmp_path / "second")
    assert first == second and set(first) == set(lp.OUTPUTS)
    assert (tmp_path / "first/decisions.parquet").is_file()


def test_a_scheme_that_became_an_anchor_refuses_the_grouping_rule(world: World, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(lp, "system_multiplicity", lambda system: "once_per_entity")
    with pytest.raises(ValueError, match="no longer applies"):
        world.run()


def test_a_changed_pinned_file_is_refused(tmp_path) -> None:
    pinned = tmp_path / "clients.parquet"
    pinned.write_bytes(b"original")
    with pytest.raises(ValueError, match="differs from its pin"):
        lp._verified({"path": str(pinned), "sha256": "0" * 64})


def test_later_version_self_filed_pair_stays_held_and_never_proposes(world: World) -> None:
    """W1 regression: a self-filed pair missing from the retained version stays held and never enters proposals."""
    # Both sides exist only in the later source version (mirrors client 76383 / registrant 401111510).
    world.registrant("9010", "Later Only Coalition", "CA", versions=(LATER,))
    world.client("124", "9010", "Later Only Coalition", "CA", self_select=True, versions=(LATER,))
    # Mixed: registrant is retained, client is later-only, self_select=True.
    world.registrant("9011", "Retained Filer New Self Client", "WA", versions=(RETAINED, LATER))
    world.client("125", "9011", "Retained Filer New Self Client", "WA", self_select=True, versions=(LATER,))
    con = world.run()

    assert links(con, "124") == {"self_filer:9010": "held_source_version"}
    assert links(con, "125") == {"self_filer:9011": "held_source_version"}
    # Neither pair gets E2 or enters lp_proposed_judgements.
    for cid in ("124", "125"):
        link_row, = rows(con, f"SELECT decision, evidence_grade, evidence FROM lp_links WHERE left_identifier = '{cid}'")
        assert (link_row["decision"], link_row["evidence_grade"]) == ("held_source_version", None)
        ev = json.loads(link_row["evidence"])
        assert ev["client_in_retained"] is False
    assert not rows(con, "SELECT 1 FROM lp_proposed_judgements WHERE left_source_identifier IN ('124', '125')")

    # Neither later-only profile nor the retained registrant is labeled self_filer_pair.
    for sys_name, ident, expected_outcome, expected_basis in (
        ("lda_client", "124", "held_source_version", "client_profile_only"),
        ("lda_registrant", "9010", "held_source_version", "registrant_profile_only"),
        ("lda_client", "125", "held_source_version", "client_profile_only"),
        ("lda_registrant", "9011", "unassigned_no_anchor", "registrant_profile_only"),
    ):
        d = decision(con, sys_name, ident)
        assert (d["outcome"], d["profile_basis"], d["proposed_links"], d["held_links"]) == (
            expected_outcome, expected_basis, 0, 1)

    # Both held pairs appear in review_candidates under lda-profile-held-source-version.
    held = rows(con, "SELECT category, left_source_identifier, right_source_identifier, proposed, evidence_grade, reason "
                     "FROM lp_review_candidates WHERE left_source_identifier IN ('124', '125') ORDER BY 2")
    assert len(held) == 2
    assert [(r["category"], r["left_source_identifier"], r["right_source_identifier"], r["proposed"], r["evidence_grade"])
            for r in held] == [
        ("lda-profile-held-source-version", "124", "9010", "unsure", None),
        ("lda-profile-held-source-version", "125", "9011", "unsure", None),
    ]
    assert all("retained source version" in r["reason"] for r in held)


def test_review_candidates_pair_real_source_identifiers_and_match_landing_queue_contract(world: World) -> None:
    """W2: review candidates pair real anchor identifiers, sort like landing._Lander.queue, and match _seed_data."""
    # lda_client < sam: profile stays left, sam anchor goes right.
    world.client("126", "9002", "Alpha Anchor Corp", "VA")
    world.organization("org:a1", "ALPHA ANCHOR CORP", state="VA", anchor=("sam", "ALPHASAM0001"))
    # fec_committee < lda_client: canonical pair order puts fec_committee left and lda_client right.
    world.client("127", "9002", "Bravo PAC", "DC")
    world.organization("org:b1", "BRAVO PAC", kind="political_committee", state="DC", anchor=("fec_committee", "C00123456"))
    # Merged org whose primary anchor was end-dated before AS_OF still resolves to its real historical anchor.
    world.client("128", "9002", "Merged Historical Org", "PA")
    world.organization("org:h1", "MERGED HISTORICAL ORG", state="PA", status="merged",
                       anchor=("sec", "0000123456"), anchor_valid_through=date(2025, 12, 31))
    # Dangling bridge lead pointing to an org absent from in_organizations and in_identifiers -> NULL right side.
    world.client("129", "9002", "Dangling Bridge Org", "NY")
    world.rows["in_bridge_leads"].append({"channel": "client", "ref": "129", "org_id": "org:missing", "route": "bridge"})
    con = world.run()

    # Check schema alignment against _seed_data's linked/review-queue contract.
    rq_table = next(t for t in _seed_data._layer_definitions()["linked"]["tables"] if t["alias"] == "review-queue")
    rq_cols = {p["name"] for p in rq_table["odcs"]["properties"]}
    cand_cols = {r["column_name"] for r in rows(con, "DESCRIBE lp_review_candidates")}
    assert cand_cols == (rq_cols - set(lp.REVIEW_CANDIDATE_WRITER_COLUMNS)) | set(lp.REVIEW_CANDIDATE_EXTRA_COLUMNS)

    cands = rows(con, "SELECT * FROM lp_review_candidates")
    assert len(cands) == 4
    by_target = {r["target_org_id"]: r for r in cands}

    # Never emit fabricated spicyentities_org scheme anywhere in links or review_candidates.
    assert not rows(con, "SELECT 1 FROM lp_links WHERE left_system = 'spicyentities_org' OR right_system = 'spicyentities_org'")
    assert not rows(con, "SELECT 1 FROM lp_review_candidates WHERE left_source_system = 'spicyentities_org' "
                         "OR right_source_system = 'spicyentities_org'")

    # Verify exact real source-identifier pairing and landing._Lander.queue pair ordering.
    assert (by_target["org:a1"]["left_source_system"], by_target["org:a1"]["left_source_identifier"],
            by_target["org:a1"]["right_source_system"], by_target["org:a1"]["right_source_identifier"]) == (
        "lda_client", "126", "sam", "ALPHASAM0001")
    assert (by_target["org:b1"]["left_source_system"], by_target["org:b1"]["left_source_identifier"],
            by_target["org:b1"]["right_source_system"], by_target["org:b1"]["right_source_identifier"]) == (
        "fec_committee", "C00123456", "lda_client", "127")
    assert (by_target["org:h1"]["left_source_system"], by_target["org:h1"]["left_source_identifier"],
            by_target["org:h1"]["right_source_system"], by_target["org:h1"]["right_source_identifier"]) == (
        "lda_client", "128", "sec", "0000123456")
    assert (by_target["org:missing"]["left_source_system"], by_target["org:missing"]["left_source_identifier"],
            by_target["org:missing"]["right_source_system"], by_target["org:missing"]["right_source_identifier"]) == (
        "lda_client", "129", None, None)

    # Every queue_id matches landing._sha16 byte-for-byte, including NULL right-side identifiers, and every reason is populated.
    for row in cands:
        assert row["reason"] and row["reason"].strip()
        expected_id = "rq-" + landing._sha16(
            row["category"], row["entity_kind"], row["left_source_system"], row["left_source_identifier"],
            row["right_source_system"], row["right_source_identifier"], row["method_version"], row["locator"],
        )
        assert row["queue_id"] == expected_id


def test_blank_normalized_names_do_not_match_as_same_name(world: World) -> None:
    """N1: blank/punctuation-only normalized names never match as same_name or produce E2 proposals."""
    world.registrant("9020", "   ")
    world.client("130", "9020", "---", self_select=True)
    world.registrant("9021", "")
    world.client("131", "9021", "!!!", self_select=False)
    con = world.run()

    # Flagged blank pair is held as name-differs, never proposed E2.
    assert links(con, "130") == {"self_filer:9020": "held_self_select_name_differs"}
    assert not rows(con, "SELECT 1 FROM lp_proposed_judgements WHERE left_source_identifier IN ('130', '131')")
    # Unflagged blank pair creates no self-filer link at all.
    assert links(con, "131") == {}
    # Blank names are never merged into a shared empty-name candidate group.
    assert not rows(con, "SELECT 1 FROM lp_groups WHERE name_key = ''")


def test_bridge_only_leads_basis2_noncurrent_labels_and_edge_evidence(world: World) -> None:
    """N2e: bridge-only leads (basis 4), noncurrent/former labels (basis 2), and lp_edges evidence."""
    # Bridge-only lead: org name is completely unrelated, connected solely via in_bridge_leads.
    world.client("132", "9002", "Bridge Only Advocacy", "DC")
    world.organization("org:br1", "Completely Unrelated Legal Name", state="DC", anchor=("sam", "BRIDGEORG001"))
    world.rows["in_bridge_leads"].append({"channel": "client", "ref": "132", "org_id": "org:br1", "route": "comment_ein"})

    # Basis-2 lead (former label kind) and basis-2 lead (expired canonical label before AS_OF).
    world.client("133", "9002", "Former Label Institute", "MA")
    world.organization("org:fm1", "Current Name Institute", state="MA", anchor=("sam", "FORMERORG001"))
    world.rows["in_labels"].append({
        "entity_id": "org:fm1", "label_kind": "former", "label": "Former Label Institute",
        "entity_kind": "organization", "valid_from": date(2015, 1, 1), "valid_through": None})

    world.client("134", "9002", "Expired Label Trust", "IL")
    world.organization("org:ex1", "Renamed Current Trust", state="IL", anchor=("sam", "EXPIREDORG01"))
    world.rows["in_labels"].append({
        "entity_id": "org:ex1", "label_kind": "alias", "label": "Expired Label Trust",
        "entity_kind": "organization", "valid_from": date(2010, 1, 1), "valid_through": date(2024, 12, 31)})

    # Standing lobbies_for edge evidence (in-house + retained firm).
    world.rows["in_relationships"].extend([
        {"relationship_id": "rel-inhouse-1", "relationship_type": "lobbies_for", "subject_system": "lda_registrant",
         "subject_identifier": "9004", "object_system": "lda_client", "object_identifier": "111",
         "valid_from": date(2017, 4, 1), "valid_through": date(2026, 9, 30), "role_detail": "in_house"},
        {"relationship_id": "rel-firm-1", "relationship_type": "lobbies_for", "subject_system": "lda_registrant",
         "subject_identifier": "9001", "object_system": "lda_client", "object_identifier": "101",
         "valid_from": date(2021, 1, 1), "valid_through": date(2022, 12, 31), "role_detail": None},
    ])
    con = world.run()

    assert links(con, "132") == {"existing_org:org:br1": "held_bridge_other_label"}
    assert links(con, "133") == {"existing_org:org:fm1": "held_noncurrent_label"}
    assert links(con, "134") == {"existing_org:org:ex1": "held_noncurrent_label"}
    for cid in ("132", "133", "134"):
        assert decision(con, "lda_client", cid)["outcome"] == "existing_org_ambiguous"
    _assert_no_unissued_org_ids(con, world)

    for sys_name, ident in (("lda_client", "111"), ("lda_registrant", "9004")):
        d = decision(con, sys_name, ident)
        assert (d["edges"], d["edge_valid_from"], d["edge_valid_through"], d["edge_in_house"], d["first_relationship_id"]) == (
            1, date(2017, 4, 1), date(2026, 9, 30), True, "rel-inhouse-1")
    d101 = decision(con, "lda_client", "101")
    assert (d101["edges"], d101["edge_valid_from"], d101["edge_valid_through"], d101["edge_in_house"], d101["first_relationship_id"]) == (
        1, date(2021, 1, 1), date(2022, 12, 31), False, "rel-firm-1")


def test_duplicate_profile_id_in_one_version_is_refused(world: World) -> None:
    """N2a: duplicate profile IDs within one version fail loudly instead of nondeterministic arg_max."""
    dup = dict(world.rows["in_clients"][0])
    dup["name"] = "Conflicting Duplicate Name"
    world.rows["in_clients"].append(dup)
    with pytest.raises(ValueError, match="Duplicate profile IDs"):
        world.run()


def test_export_escapes_single_quotes_in_output_path(world: World, tmp_path: Path) -> None:
    """N2c: output paths containing single quotes are properly SQL-escaped."""
    out_dir = tmp_path / "bob's review {run}"
    digests = lp.export(world.run(), out_dir)
    assert set(digests) == set(lp.OUTPUTS)
    for name in lp.OUTPUTS:
        assert (out_dir / f"{name}.csv").is_file()
        assert (out_dir / f"{name}.parquet").is_file()


def test_require_lda_table_enforces_statutory_wall_and_expected_stems() -> None:
    """O3: statutory wall and table stem validation check actual input paths, not fixed constants."""
    assert lp._require_lda_table("clients", {"path": "/tmp/v1/lobbying_clients.parquet"}) == "lobbying_clients"
    assert lp._require_lda_table("registrants", {"path": "/tmp/v1/lobbying_registrants.parquet"}) == "lobbying_registrants"
    assert lp._require_lda_table("filings", {"path": "/tmp/v1/lobbying_filings.parquet"}) == "lobbying_filings"

    for kind in ("clients", "registrants", "filings"):
        for forbidden in ("fec_receipts.parquet", "house_disclosure.parquet", "FEC_CONTRIBUTION_2024.parquet"):
            with pytest.raises(ValueError, match="Statutory wall"):
                lp._require_lda_table(kind, {"path": f"/data/{forbidden}"})

    # Unlisted / swapped LDA table names are also refused.
    with pytest.raises(ValueError, match="not an allowlisted"):
        lp._require_lda_table("filings", {"path": "/data/lobbying_contributions.parquet"})
    with pytest.raises(ValueError, match="Expected LDA filings table"):
        lp._require_lda_table("filings", {"path": "/data/lobbying_clients.parquet"})
    with pytest.raises(ValueError, match="Expected LDA registrants table"):
        lp._require_lda_table("registrants", {"path": "/data/lobbying_clients.parquet"})


def _write_parquet(path: Path, schema_cols: list[tuple[str, pa.DataType]], records: list[dict[str, Any]]) -> dict[str, str]:
    path.parent.mkdir(parents=True, exist_ok=True)
    pq.write_table(pa.Table.from_pylist(records, schema=pa.schema(schema_cols)), path)
    return {"path": str(path), "sha256": sha256_file(path)}


def test_load_inputs_verifies_as_of_against_catalog_and_merges_multi_version_filings(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """O5 + N2b: load_inputs reads/checks as_of from verified catalog and merges multi-version filings without loss or double-counting."""
    root = tmp_path / "inputs {v1}"  # also verifies paths with { } don't break view registration
    # Scope files
    posts_entry = _write_parquet(
        root / "name-check.parquet",
        [("key_hash", S), ("candidate_ids", I)],
        [{"key_hash": "k-acme", "candidate_ids": 0}],
    )
    refs_entry = _write_parquet(
        root / "name-references.parquet",
        [("key_hash", S), ("channel", S), ("ref", S), ("variant", I)],
        [{"key_hash": "k-acme", "channel": "client", "ref": "101", "variant": 0}],
    )
    ng_path = root / "source-trace.csv"
    ng_path.write_text("key_hash,posts,dockets,agencies,tax_form,lobbying,tax_ids\nk-acme,5,2,1,false,true,0\n", encoding="utf-8")
    ng_entry = {"path": str(ng_path), "sha256": sha256_file(ng_path)}
    bridge_entry = _write_parquet(root / "anchor-review.parquet", SCHEMAS["in_bridge_leads"], [])

    # Two LDA versions, BOTH carrying lobbying_filings.parquet (one retained-only, one shared updated, one later-only).
    client_cols = [(c, t) for c, t in SCHEMAS["in_clients"] if c not in ("version", "version_rank", "retained", "file_sha256")]
    reg_cols = [(c, t) for c, t in SCHEMAS["in_registrants"] if c not in ("version", "version_rank", "retained", "file_sha256")]
    v1_clients = _write_parquet(root / "v1/lobbying_clients.parquet", client_cols, [{
        "client_id": "101", "registrant_id": "9001", "registrant_client_number": "01", "name": "Acme Widgets",
        "state": "DC", "client_self_select": False, "client_government_entity": False,
        "effective_date": date(2020, 1, 1), "captured_at": datetime(2026, 12, 4)}])
    v1_regs = _write_parquet(root / "v1/lobbying_registrants.parquet", reg_cols, [{
        "registrant_id": "9001", "name": "Firm One", "state": "DC", "captured_at": datetime(2026, 12, 4)}])
    v1_filings = _write_parquet(root / "v1/lobbying_filings.parquet", SCHEMAS["in_filings"], [
        {"filing_uuid": "f-v1-only", "filing_type_display": "Registration", "filing_year": 2020,
         "dt_posted": datetime(2020, 2, 1, 12, tzinfo=UTC), "registrant_id": "9001", "registrant_name": "Firm One",
         "client_id": "101", "client_name": "Acme Widgets Old", "termination_date": None},
        {"filing_uuid": "f-shared", "filing_type_display": "1st Quarter - Report", "filing_year": 2021,
         "dt_posted": datetime(2021, 4, 1, 12, tzinfo=UTC), "registrant_id": "9001", "registrant_name": "Firm One",
         "client_id": "101", "client_name": "Acme Shared V1", "termination_date": None},
    ])
    v2_clients = _write_parquet(root / "v2/lobbying_clients.parquet", client_cols, [{
        "client_id": "101", "registrant_id": "9001", "registrant_client_number": "01", "name": "Acme Widgets",
        "state": "DC", "client_self_select": False, "client_government_entity": False,
        "effective_date": date(2020, 1, 1), "captured_at": datetime(2026, 12, 12)}])
    v2_regs = _write_parquet(root / "v2/lobbying_registrants.parquet", reg_cols, [{
        "registrant_id": "9001", "name": "Firm One", "state": "DC", "captured_at": datetime(2026, 12, 12)}])
    v2_filings = _write_parquet(root / "v2/lobbying_filings.parquet", SCHEMAS["in_filings"], [
        {"filing_uuid": "f-shared", "filing_type_display": "1st Quarter - Amendment", "filing_year": 2021,
         "dt_posted": datetime(2021, 4, 15, 12, tzinfo=UTC), "registrant_id": "9001", "registrant_name": "Firm One",
         "client_id": "101", "client_name": "Acme Shared V2", "termination_date": None},
        {"filing_uuid": "f-v2-only", "filing_type_display": "2nd Quarter - Report", "filing_year": 2022,
         "dt_posted": datetime(2022, 7, 1, 12, tzinfo=UTC), "registrant_id": "9001", "registrant_name": "Firm One",
         "client_id": "101", "client_name": "Acme Widgets", "termination_date": None},
    ])

    # Minimal mock lock-verified catalog tables.
    cat_versions, members = [], []
    for view_name, dataset in lp.CATALOG_TABLES.items():
        table_path = root / "catalog_tables" / f"{view_name}.parquet"
        entry = _write_parquet(table_path, SCHEMAS[view_name], [])
        ver_id = f"ver:{view_name}"
        members.append(ver_id)
        cat_versions.append({
            "id": ver_id, "dataset": dataset,
            "reference": {"value": {"location": table_path.as_uri(), "sha256": entry["sha256"]}},
        })
    fake_catalog = {
        "releases": [{"id": "rel:test", "members": members}],
        "versions": cat_versions,
        "selections": [{"release": "rel:test", "observedAt": "2026-11-22T00:00:00Z"}],
    }
    import ddk.catalog_delivery as catalog_delivery
    monkeypatch.setattr(catalog_delivery, "load_catalog_artifacts",
                        lambda *a, **kw: SimpleNamespace(catalog=fake_catalog))

    base_inputs = {
        "scope": {"posts": posts_entry, "references": refs_entry, "name_groups": ng_entry, "bridge_leads": bridge_entry},
        "lda_versions": [
            {"version": "v1", "retained": True, "clients": v1_clients, "registrants": v1_regs, "filings": v1_filings},
            {"version": "v2", "retained": False, "clients": v2_clients, "registrants": v2_regs, "filings": v2_filings},
        ],
        "release": {"id": "rel:test", "lock_sha256": "0" * 64, "catalog": str(root / "catalog")},
    }

    # 1) Omitted as_of is read from the verified catalog's selection.observedAt, and multi-version filings merge cleanly.
    con = duckdb.connect()
    manifest = lp.load_inputs(con, base_inputs)
    assert manifest["release"]["as_of"] == "2026-11-22"
    assert "lda_filings@v1" in manifest["files"] and "lda_filings@v2" in manifest["files"]
    lp.reconcile(con, as_of=manifest["release"]["as_of"])
    d = decision(con, "lda_client", "101")
    # 3 distinct filings: f-v1-only (preserved), f-shared (deduplicated, v2 amendment wins), f-v2-only (added).
    assert (d["filings"], d["registrations"], d["amendments"], d["first_filing_uuid"], d["last_filing_uuid"]) == (
        3, 1, 1, "f-v1-only", "f-v2-only")
    seen_names = {r["name"] for r in rows(con, "SELECT name FROM lp_profile_names WHERE source_identifier = '101'")}
    assert "Acme Widgets Old" in seen_names and "Acme Shared V2" in seen_names and "Acme Shared V1" not in seen_names

    # 2) Matching as_of succeeds.
    matching = copy.deepcopy(base_inputs)
    matching["release"]["as_of"] = "2026-11-22"
    assert lp.load_inputs(duckdb.connect(), matching)["release"]["as_of"] == "2026-11-22"

    # 3) Mismatched as_of is refused loudly.
    mismatched = copy.deepcopy(base_inputs)
    mismatched["release"]["as_of"] = "2026-12-01"
    with pytest.raises(ValueError, match="differs from the verified catalog's observedAt date"):
        lp.load_inputs(duckdb.connect(), mismatched)

    # 4) Malformed as_of in reconcile() is refused.
    with pytest.raises(ValueError):
        lp.reconcile(con, as_of="2026-11-22' OR 1=1 --")
