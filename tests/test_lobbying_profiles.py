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

from spicyentities import _seed_data, landing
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


PROPOSAL_SCHEMA: list[tuple[str, pa.DataType]] = [
    ("pid", I), ("client_id", S), ("registrant_id", S), ("filing_uuid", S), ("entry_index", I),
    ("source_table", S), ("relationship_type", S), ("name", S), ("client_name", S), ("registrant_name", S),
    ("source_sha256", S), ("evidence_locator", S), ("filing_release", S), ("filing_year", I),
    ("filing_period", S), ("valid_from", D), ("valid_through", D), ("client_valid_from", D),
    ("client_valid_through", D), ("dt_posted", S), ("approved_id", S), ("mapping_judgement_id", S),
    ("mapping_grade", S), ("mapping_method_version", S), ("country", S), ("state", S), ("city", S),
    ("address", S), ("url", S), ("amendment_status", S), ("period_status", S),
]


def _register_proposals(con: duckdb.DuckDBPyConnection, proposals: list[dict[str, Any]], *,
                        holds: list[dict[str, Any]] | None = None) -> None:
    empty_row = {col: None for col, _ in PROPOSAL_SCHEMA}
    normalized = [{**empty_row, **row} for row in proposals]
    con.register("_in_proposals_tbl", pa.Table.from_pylist(normalized, schema=pa.schema(PROPOSAL_SCHEMA)))
    con.execute("CREATE OR REPLACE TEMP VIEW in_proposals AS SELECT * FROM _in_proposals_tbl")
    if holds is not None:
        h_schema = pa.schema([
            ("pid", I), ("filing_uuid", S), ("entry_index", I), ("mapping_judgement_id", S),
            ("discrepancy_kind", S), ("recommended_action", S), ("recommended_target_org_id", S),
            ("rationale", S), ("evidence_locator", S),
        ])
        h_empty = {f.name: None for f in h_schema}
        con.register("_in_holds_tbl", pa.Table.from_pylist([{**h_empty, **h} for h in holds], schema=h_schema))
        con.execute("CREATE OR REPLACE TEMP VIEW in_discrepancy_holds AS SELECT * FROM _in_holds_tbl")


def _proposal_world() -> tuple[World, list[dict[str, Any]]]:
    w = World()
    # 1. Assigned client (already owned in entity_identifiers on a current org).
    w.registrant("9001", "Assigned Firm LLC")
    w.client("1001", "9001", "Assigned Co Inc", self_select=False)
    w.organization("org:assigned1", "Assigned Co Inc", state="DC", anchor=("sam", "ASSIGNED0001"))
    w.identifier("lda_client", "1001", "org:assigned1")

    # 2. Proposed E2 self-filer client (same name, client_self_select=True, no existing org lead).
    w.registrant("9002", "SelfCo Holdings Inc")
    w.client("1002", "9002", "SelfCo Holdings Inc", self_select=True)

    # 3. Proposed unique name+state existing_org lead (ungraded; distinct from assigned).
    w.registrant("9003", "Outside Firm LLC")
    w.client("1003", "9003", "Unique Lead Corp", state="NY", self_select=False)
    w.organization("org:uniquelead", "Unique Lead Corp", state="NY", anchor=("sam", "UNIQUELEAD01"))

    # 4. Ambiguous client (two active orgs share exact name).
    w.registrant("9004", "Ambiguous Firm LLC")
    w.client("1004", "9004", "Twin Name Inc", state="CA", self_select=False)
    w.organization("org:twin1", "Twin Name Inc", state="CA", anchor=("sam", "TWIN00000001"))
    w.organization("org:twin2", "Twin Name Inc", state="TX", anchor=("sec", "0001234567"))

    # 5. Held (wrong affiliate geography: Madrid ES vs Brasil affiliate, while client IS an E2 self-filer!).
    w.registrant("9005", "Santander Holdings USA, Inc.", state="MA")
    w.client("1005", "9005", "Santander Holdings USA, Inc.", state="MA", self_select=True)
    w.organization("org:sant_br", "Banco Santander (Brasil) S.A.", state=None, anchor=("sec", "0001471055"))
    w.organization("org:sant_es", "BANCO SANTANDER, S.A.", state=None, anchor=("sam", "QM43SMYLMDE4"))

    # 6. Ambiguous duplicate split ID (Verisk SEC vs SAM).
    w.registrant("9006", "Federal Advisors LLC")
    w.client("1006", "9006", "Insurance Services Office, Inc.", state="NJ", self_select=None)
    w.organization("org:verisk_sec", "Verisk Analytics, Inc.", state=None, anchor=("sec", "0001442145"))
    w.organization("org:verisk_sam", "VERISK ANALYTICS, INC.", state="NJ", anchor=("sam", "NA3EHAFMMNB7"))

    # 7. Held (legal-form & state mismatch: 1X Inc CA vs LLC WY).
    w.registrant("9007", "Miller Firm LLC", state="TX")
    w.client("1007", "9007", "1X TECHNOLOGIES, INC.", state="CA", self_select=False)
    w.organization("org:onex_llc", "1X TECHNOLOGIES LLC", state="WY", anchor=("sam", "F63DMWWZSYB8"))

    # 8. Held (prior negative judgement rejecting self-filer pair).
    w.registrant("9008", "Negated Pair Inc")
    w.client("1008", "9008", "Negated Pair Inc", self_select=True)
    w.rows["in_judgements"].append({
        "judgement_id": "jdg-neg-1008", "entity_kind": "organization",
        "left_source_system": "lda_client", "left_source_identifier": "1008",
        "right_source_system": "lda_registrant", "right_source_identifier": "9008",
        "judgement": "negative", "retracted_at": None,
    })

    # 9. Held (open prior review-queue hold).
    w.registrant("9009", "Queued Firm LLC")
    w.client("1009", "9009", "Queued Firm LLC", self_select=True)
    w.rows["in_review_queue"].append({
        "queue_id": "rq-open-1009", "category": "lda-profile-hold",
        "left_source_system": "lda_client", "left_source_identifier": "1009",
        "right_source_system": None, "right_source_identifier": None,
        "disposition": "held", "ruling": None,
    })

    # 10. Held (absent from retained version, present only in later).
    w.registrant("9010", "Later Firm LLC", versions=(LATER,))
    w.client("1010", "9010", "Later Client Inc", versions=(LATER,))

    # 11. Missing (in scope with no record in any pinned LDA source version).
    w.rows["in_scope"].append({"key_hash": "k-missing", "channel": "client", "ref": "1011", "variant": 0})

    # Positive mention judgements (E5 snapshot mappings) for discrepancy cases.
    for jid, mention, sys_name, ident in (
        ("jdg-sant-e5", "lda-foreign-entity:sant", "sec", "0001471055"),
        ("jdg-verisk-e5", "lda-affiliated-org:verisk", "sec", "0001442145"),
        ("jdg-onex-e5", "lda-affiliated-org:onex", "sam", "F63DMWWZSYB8"),
    ):
        w.rows["in_judgements"].append({
            "judgement_id": jid, "entity_kind": "organization",
            "left_source_system": "org_mention", "left_source_identifier": mention,
            "right_source_system": sys_name, "right_source_identifier": ident,
            "judgement": "positive", "retracted_at": None,
        })

    def prop(pid: int, cid: str, rid: str, party: str, *, table: str = "lobbying_affiliated_organizations",
             rel: str = "affiliated_organization", target: str | None = None, jid: str | None = None,
             country: str = "US", state: str | None = "DC", city: str | None = "Washington") -> dict[str, Any]:
        return {
            "pid": pid, "client_id": cid, "registrant_id": rid,
            "filing_uuid": f"00000000-0000-0000-0000-{pid:012d}", "entry_index": 0,
            "source_table": table, "relationship_type": rel, "name": party,
            "client_name": f"client-{cid}", "registrant_name": f"reg-{rid}",
            "source_sha256": f"sha256:{pid:064x}",
            "evidence_locator": f"spicy-regs:{table}@sha256:{'a' * 64}#{pid}",
            "filing_release": "gen/test", "filing_year": 2026, "filing_period": "first_quarter",
            "valid_from": date(2026, 1, 1), "valid_through": date(2026, 3, 31),
            "dt_posted": "2026-03-30 12:00:00+00",
            "approved_id": target, "mapping_judgement_id": jid,
            "mapping_grade": "E5" if jid else None,
            "mapping_method_version": "org-mention-resolve@v1" if jid else None,
            "country": country, "state": state, "city": city,
        }

    proposals = [
        prop(1, "1001", "9001", "Assigned Party Inc", target="org:assigned1"),
        prop(2, "1002", "9002", "SelfCo Affiliate Inc"),
        prop(3, "1003", "9003", "Unique Lead Partner Inc", target="org:uniquelead"),
        prop(4, "1004", "9004", "Twin Partner Inc", target="org:twin1"),
        prop(5, "1005", "9005", "BANCO SANTANDER, S.A.", table="lobbying_foreign_entities",
             rel="foreign_entity_interest", target="org:sant_br", jid="jdg-sant-e5",
             country="ES", state=None, city="Madrid"),
        prop(6, "1006", "9006", "VERISK ANALYTICS, INC.", target="org:verisk_sec", jid="jdg-verisk-e5",
             state="NJ", city="Jersey City"),
        prop(7, "1007", "9007", "1X TECHNOLOGIES, INC.", target="org:onex_llc", jid="jdg-onex-e5",
             state="CA", city="San Carlos"),
        prop(8, "1008", "9008", "Negated Affiliate Inc"),
        prop(9, "1009", "9009", "Queued Affiliate Inc"),
        prop(10, "1010", "9010", "Later Affiliate Inc"),
        prop(11, "1011", "9011", "Missing Affiliate Inc"),
    ]
    return w, proposals


def test_reconcile_proposals_outcomes_discrepancies_and_guards():
    from spicyentities.guards import validate_lobbying_link_grade

    w, proposals = _proposal_world()
    con = w.run()
    _register_proposals(con, proposals)
    lp.reconcile_proposals(con, as_of=AS_OF)

    by_pid = {r["pid"]: r for r in rows(con, "SELECT * FROM lp_proposal_outcomes ORDER BY pid")}
    by_cid = {r["client_id"]: r for r in rows(con, "SELECT * FROM lp_client_outcomes ORDER BY client_id")}
    assert len(by_pid) == 11 and len(by_cid) == 11

    # All 5 outcome buckets exercised and kept strictly distinct.
    assert by_pid[1]["outcome"] == "assigned" and by_pid[1]["approved_org_id"] == "org:assigned1"
    assert by_pid[2]["outcome"] == "proposed" and by_pid[2]["approved_org_id"] is None
    assert by_pid[2]["self_filer_evidence_grade"] == "E2"
    assert by_pid[3]["outcome"] == "proposed" and by_pid[3]["approved_org_id"] is None
    assert by_pid[3]["self_filer_evidence_grade"] is None
    assert by_pid[4]["outcome"] == "ambiguous" and by_pid[4]["approved_org_id"] is None
    # Santander: client 1005 stays a valid E2 self-filer proposal; proposal 5 is held for wrong affiliate!
    assert by_cid["1005"]["outcome"] == "proposed" and by_cid["1005"]["self_filer_evidence_grade"] == "E2"
    assert by_pid[5]["outcome"] == "held" and by_pid[5]["outcome_reason"] == "held_identity_discrepancy"
    assert by_pid[5]["discrepancy_kinds"] == ["wrong_affiliate_geography"]
    assert by_pid[5]["recommended_target_org_ids"] == ["org:sant_es"]
    # Verisk: duplicate split ID held for review as ambiguous, never auto-merged.
    assert by_pid[6]["outcome"] == "ambiguous" and by_pid[6]["outcome_reason"] == "duplicate_split_id_ambiguous"
    assert by_pid[6]["discrepancy_kinds"] == ["duplicate_split_id"]
    # 1X: legal-form & state mismatch held.
    assert by_pid[7]["outcome"] == "held" and by_pid[7]["outcome_reason"] == "held_identity_discrepancy"
    assert by_pid[7]["discrepancy_kinds"] == ["legal_form_state_mismatch"]
    # Prior negative, open hold, later-only version, and missing source record.
    assert by_pid[8]["outcome"] == "held" and by_pid[8]["outcome_reason"] == "rejected_prior_negative"
    assert by_pid[9]["outcome"] == "held" and by_pid[9]["outcome_reason"] == "held_prior_review_queue"
    assert by_pid[10]["outcome"] == "held" and by_pid[10]["outcome_reason"] == "held_source_version"
    assert by_pid[11]["outcome"] == "missing" and by_pid[11]["outcome_reason"] == "held_no_source_record"

    # Decision IDs are reused from lp_decisions; native keys/dates/locators preserved.
    dec_ids = {r["source_identifier"]: r["decision_id"] for r in rows(
        con, "SELECT source_identifier, decision_id FROM lp_decisions WHERE source_system = 'lda_client'"
    )}
    for cid, expected in dec_ids.items():
        assert by_cid[cid]["decision_id"] == expected
    assert by_pid[5]["valid_from"] == date(2026, 1, 1) and by_pid[5]["knowledge_date"] == date(2026, 3, 30)
    assert by_pid[5]["evidence_locator"].startswith("spicy-regs:lobbying_foreign_entities@sha256:")
    assert lp.proposal_summary(con)["totals"]["assigned_from_proposal_count"] == 0

    # REF-035 guardrails reject disallowed merge bases and wrong grades.
    for bad_basis in ("name", "state", "address", "network", "connected_component", "ein"):
        with pytest.raises(ValueError, match="Disallowed lobbying merge basis"):
            validate_lobbying_link_grade("self_filer", "proposed", "E2", basis=bad_basis)
    with pytest.raises(ValueError, match="must carry E2"):
        validate_lobbying_link_grade("self_filer", "proposed", "E1")
    with pytest.raises(ValueError, match="existing_org"):
        validate_lobbying_link_grade("existing_org", "review_name_state", "E3")
    with pytest.raises(ValueError, match="must carry E1"):
        validate_lobbying_link_grade("accepted_identifier", "accepted", "E2")


def test_reconcile_proposals_deterministic_replay_and_withdrawal(tmp_path: Path):
    w, proposals = _proposal_world()
    con1 = w.run()
    _register_proposals(con1, proposals)
    lp.reconcile_proposals(con1, as_of=AS_OF)
    h1 = lp.export_proposals(con1, tmp_path / "run1")

    # Reversed input order across tables yields byte-identical CSV digests.
    w_rev = World()
    w_rev.rows = {name: list(reversed(items)) for name, items in w.rows.items()}
    con2 = w_rev.run()
    _register_proposals(con2, list(reversed(proposals)))
    lp.reconcile_proposals(con2, as_of=AS_OF)
    h2 = lp.export_proposals(con2, tmp_path / "run2")
    assert h1 == h2

    # Retracting a challenged judgement withdraws only that proposal and clears proposed_target_org_id.
    w_wd = copy.deepcopy(w)
    for row in w_wd.rows["in_judgements"]:
        if row["judgement_id"] == "jdg-sant-e5":
            row["retracted_at"] = datetime(2026, 12, 22, 0, 0, tzinfo=UTC)
    con_wd = w_wd.run()
    _register_proposals(con_wd, proposals)
    lp.reconcile_proposals(con_wd, as_of=AS_OF)
    by_pid = {r["pid"]: r for r in rows(con_wd, "SELECT * FROM lp_proposal_outcomes ORDER BY pid")}
    assert by_pid[5]["withdrawn"] is True
    assert by_pid[5]["outcome"] == "held"
    assert by_pid[5]["outcome_reason"] == "mapping_judgement_retracted"
    assert by_pid[5]["proposed_target_org_id"] is None
    assert by_pid[2]["outcome"] == "proposed" and by_pid[2]["withdrawn"] is False


def test_wrong_affiliate_geography_ignores_matching_country_and_false_substrings():
    w = World()
    w.registrant("8001", "Test Reg LLC")
    w.client("8101", "8001", "Test Client Inc", self_select=False)
    w.organization("org:spain", "Banco Santander (Spain) S.A.", state=None, anchor=("sam", "SPAIN0000001"))
    w.organization("org:brasil", "Banco Santander (Brasil) S.A.", state=None, anchor=("sec", "0001471055"))
    w.organization("org:sant_plain", "BANCO SANTANDER, S.A.", state=None, anchor=("sam", "SANTPLAIN001"))
    w.organization("org:nm", "Acme (New Mexico) Corp", state="NM", anchor=("sam", "ACMENM000001"))
    w.organization("org:duke", "Acme (Duke) Corp", state="NC", anchor=("sam", "ACMEDUKE0001"))
    w.organization("org:multi", "Foo (US) (Brasil) S.A.", state=None, anchor=("sam", "FOOMULTI0001"))

    def make_prop(pid: int, party: str, target: str, country: str | None, city: str | None) -> dict[str, Any]:
        return {
            "pid": pid, "client_id": "8101", "registrant_id": "8001",
            "filing_uuid": f"10000000-0000-0000-0000-{pid:012d}", "entry_index": 0,
            "source_table": "lobbying_foreign_entities", "relationship_type": "foreign_entity_interest",
            "name": party, "client_name": "Test Client Inc", "registrant_name": "Test Reg LLC",
            "source_sha256": f"sha256:{pid:064x}",
            "evidence_locator": f"spicy-regs:lobbying_foreign_entities@sha256:{'b' * 64}#{pid}",
            "filing_release": "gen/test", "filing_year": 2026, "filing_period": "first_quarter",
            "valid_from": date(2026, 1, 1), "valid_through": date(2026, 3, 31),
            "dt_posted": "2026-03-30T23:30:00-04:00",
            "approved_id": target, "country": country, "city": city,
        }

    proposals = [
        make_prop(1, "BANCO SANTANDER, S.A.", "org:spain", "ES", "Madrid"),
        make_prop(2, "BANCO SANTANDER, S.A.", "org:brasil", "BR", "Sao Paulo"),
        make_prop(3, "Acme Corp", "org:nm", "US", "New York"),
        make_prop(4, "Acme Corp", "org:duke", "US", "New York"),
        make_prop(5, "BANCO SANTANDER, S.A.", "org:brasil", "ES", "Madrid"),
        make_prop(6, "Foo S.A.", "org:multi", "US", "New York"),
        make_prop(7, "BANCO SANTANDER, S.A.", "org:brasil", None, None),
    ]
    con = w.run()
    # Duplicate explicit hold rows must deduplicate cleanly on discrepancy_id.
    dup_hold = {
        "pid": 1, "filing_uuid": "10000000-0000-0000-0000-000000000001", "entry_index": 0,
        "mapping_judgement_id": None, "discrepancy_kind": "wrong_affiliate_geography",
        "recommended_action": "hold_for_review", "recommended_target_org_id": None,
        "rationale": "dup check", "evidence_locator": None,
    }
    _register_proposals(con, proposals, holds=[dup_hold, dup_hold])
    lp.reconcile_proposals(con, as_of=AS_OF)

    geo_pids = {
        r["pid"] for r in rows(
            con,
            "SELECT pid FROM lp_discrepancies WHERE detection_source = 'structural_check' "
            "AND discrepancy_kind = 'wrong_affiliate_geography'",
        )
    }
    assert geo_pids == {5, 6, 7}
    # Duplicate explicit holds collapsed to 1 row.
    explicit_count = rows(
        con, "SELECT count(*) AS n FROM lp_discrepancies WHERE detection_source = 'explicit_hold' AND pid = 1"
    )[0]["n"]
    assert explicit_count == 1
    # Non-UTC dt_posted normalized to UTC date (2026-03-30T23:30:00-04:00 -> 2026-03-31).
    kd = rows(con, "SELECT knowledge_date FROM lp_proposal_outcomes WHERE pid = 1")[0]["knowledge_date"]
    assert kd == date(2026, 3, 31)


def test_unvalidated_judgements_self_filer_target_and_assigned_negative_precedence():
    from spicyentities.guards import validate_lobbying_link_grade

    w = World()
    # Self-filer client with an unrelated snapshot approved_id backed by a current positive judgement.
    w.registrant("7001", "Self HoldCo Inc")
    w.client("7101", "7001", "Self HoldCo Inc", self_select=True)
    w.organization("org:unrelated", "Unrelated Corp", state="DC", anchor=("sam", "UNRELATED001"))
    w.rows["in_judgements"].append({
        "judgement_id": "jdg-unrel-pos", "entity_kind": "organization",
        "left_source_system": "org_mention", "left_source_identifier": "lda-affiliated-org:unrel",
        "right_source_system": "sam", "right_source_identifier": "UNRELATED001",
        "judgement": "positive", "retracted_at": None,
    })

    # Unvalidated mapping_judgement_status ('unsure' and 'missing_from_catalog').
    w.registrant("7002", "Outside Firm Two LLC")
    w.client("7102", "7002", "Candidate Co", state="NY", self_select=False)
    w.organization("org:cand", "Candidate Co", state="NY", anchor=("sam", "CANDCO000001"))
    w.rows["in_judgements"].append({
        "judgement_id": "jdg-unsure", "entity_kind": "organization",
        "left_source_system": "org_mention", "left_source_identifier": "lda-affiliated-org:cand",
        "right_source_system": "sam", "right_source_identifier": "CANDCO000001",
        "judgement": "unsure", "retracted_at": None,
    })

    # Assigned client whose self-filer pair carries a current negative judgement.
    w.registrant("7003", "Assigned Neg Inc")
    w.client("7103", "7003", "Assigned Neg Inc", self_select=True)
    w.organization("org:asgn_neg", "Assigned Neg Inc", state="DC", anchor=("sam", "ASGNNEG00001"))
    w.identifier("lda_client", "7103", "org:asgn_neg")
    w.negative(("lda_client", "7103"), ("lda_registrant", "7003"))

    def prop(pid: int, cid: str, rid: str, target: str, jid: str) -> dict[str, Any]:
        return {
            "pid": pid, "client_id": cid, "registrant_id": rid,
            "filing_uuid": f"20000000-0000-0000-0000-{pid:012d}", "entry_index": 0,
            "source_table": "lobbying_affiliated_organizations", "relationship_type": "affiliated_organization",
            "name": f"Party {pid}", "client_name": cid, "registrant_name": rid,
            "source_sha256": f"sha256:{pid:064x}",
            "evidence_locator": f"spicy-regs:lobbying_affiliated_organizations@sha256:{'c' * 64}#{pid}",
            "filing_release": "gen/test", "filing_year": 2026, "filing_period": "first_quarter",
            "valid_from": date(2026, 1, 1), "valid_through": date(2026, 3, 31),
            "dt_posted": "2026-03-30 12:00:00+00",
            "approved_id": target, "mapping_judgement_id": jid,
            "mapping_grade": "E5", "mapping_method_version": "org-mention-resolve@v1",
            "country": "US", "state": "DC",
        }

    proposals = [
        prop(1, "7101", "7001", "org:unrelated", "jdg-unrel-pos"),
        prop(2, "7102", "7002", "org:cand", "jdg-unsure"),
        prop(3, "7102", "7002", "org:cand", "jdg-does-not-exist"),
        prop(4, "7103", "7003", "org:asgn_neg", "jdg-unrel-pos"),
    ]
    con = w.run()
    _register_proposals(con, proposals)
    lp.reconcile_proposals(con, as_of=AS_OF)

    by_pid = {r["pid"]: r for r in rows(con, "SELECT * FROM lp_proposal_outcomes ORDER BY pid")}
    by_cid = {r["client_id"]: r for r in rows(con, "SELECT * FROM lp_client_outcomes ORDER BY client_id")}
    # Self-filer E2 does NOT attach unrelated snapshot approved_id.
    assert by_pid[1]["outcome"] == "proposed" and by_pid[1]["proposal_basis"] == "self_filer_pair"
    assert by_pid[1]["proposed_target_org_id"] is None and by_pid[1]["snapshot_target_org_id"] == "org:unrelated"
    # 'unsure' and 'missing_from_catalog' are held with no proposed_target_org_id.
    assert (by_pid[2]["outcome"], by_pid[2]["outcome_reason"], by_pid[2]["proposed_target_org_id"]) == (
        "held", "mapping_judgement_unsure", None
    )
    assert (by_pid[3]["outcome"], by_pid[3]["outcome_reason"], by_pid[3]["proposed_target_org_id"]) == (
        "held", "mapping_judgement_missing_from_catalog", None
    )
    # Assigned client with registrant negative aligns across proposal and client outcomes (never assigned+NULL).
    assert (by_pid[4]["outcome"], by_pid[4]["outcome_reason"], by_pid[4]["approved_org_id"]) == (
        "held", "rejected_prior_negative", None
    )
    assert (by_cid["7103"]["outcome"], by_cid["7103"]["outcome_reason"], by_cid["7103"]["approved_org_id"]) == (
        "held", "rejected_prior_negative", None
    )

    # Stricter validate_lobbying_link_grade rejects invalid decision/grade/kind combos.
    for args in (
        ("self_filer", "accepted", "E1"),
        ("self_filer", "assigned", "E2"),
        ("self_filer", "held_source_version", "E2"),
        ("accepted_identifier", "proposed", "E5"),
        ("accepted_identifier", "rejected_prior_negative", "E1"),
        ("unknown_kind", "proposed", "E2"),
    ):
        with pytest.raises(ValueError):
            validate_lobbying_link_grade(*args)


def test_assigned_client_discrepancy_retraction_owner_negative_and_null_knowledge_date() -> None:
    """Blocking discrepancies override assigned proposals without crashing lp_client_outcomes,
    owner-level negatives hold both proposal and client, and missing dates stay NULL."""
    w = World()
    # 1. Assigned client with an explicit hold and a structural wrong-affiliate discrepancy.
    w.registrant("7200", "Firm A LLC")
    w.client("7201", "7200", "Assigned Discrepancy Co", self_select=False)
    w.organization("org:asgn_hold", "Assigned Discrepancy Co", state="DC", anchor=("sam", "ASGNHOLD0001"))
    w.identifier("lda_client", "7201", "org:asgn_hold")
    w.organization("org:sant_br2", "Banco Santander (Brasil) S.A.", state=None, anchor=("sec", "0001471055"))

    # 2. Assigned client whose ONLY proposals are retracted / unsure (must NOT crash bad_client_assigned).
    w.client("7202", "7200", "Assigned Retracted Co", self_select=False)
    w.organization("org:asgn_wd", "Assigned Retracted Co", state="NY", anchor=("sam", "ASGNWD000001"))
    w.identifier("lda_client", "7202", "org:asgn_wd")
    w.rows["in_judgements"].extend([
        {
            "judgement_id": "jdg-retracted-7202", "entity_kind": "organization",
            "left_source_system": "org_mention", "left_source_identifier": "lda-affiliated-org:r7202",
            "right_source_system": "sam", "right_source_identifier": "ASGNWD000001",
            "judgement": "positive", "retracted_at": datetime(2026, 12, 20, 0, 0, tzinfo=UTC),
        },
        {
            "judgement_id": "jdg-unsure-7202", "entity_kind": "organization",
            "left_source_system": "org_mention", "left_source_identifier": "lda-affiliated-org:u7202",
            "right_source_system": "sam", "right_source_identifier": "ASGNWD000001",
            "judgement": "unsure", "retracted_at": None,
        },
    ])

    # 3. Assigned client with a direct negative judgement against its own approved owner org.
    w.client("7203", "7200", "Assigned Owner Neg Co", self_select=False)
    w.organization("org:asgn_ownneg", "Assigned Owner Neg Co", state="VA", anchor=("sam", "OWNNEG000001"))
    w.identifier("lda_client", "7203", "org:asgn_ownneg")
    w.negative(("lda_client", "7203"), ("sam", "OWNNEG000001"))

    def make_prop(pid: int, cid: str, party: str, *, target: str | None = None, jid: str | None = None,
                  dt_posted: str | None = "2026-03-30 12:00:00+00", country: str = "US") -> dict[str, Any]:
        return {
            "pid": pid, "client_id": cid, "registrant_id": "7200",
            "filing_uuid": f"30000000-0000-0000-0000-{pid:012d}", "entry_index": 0,
            "source_table": "lobbying_affiliated_organizations", "relationship_type": "affiliated_organization",
            "name": party, "client_name": cid, "registrant_name": "Firm A LLC",
            "source_sha256": f"sha256:{pid:064x}",
            "evidence_locator": f"spicy-regs:lobbying_affiliated_organizations@sha256:{'d' * 64}#{pid}",
            "filing_release": "gen/test", "filing_year": 2026, "filing_period": "first_quarter",
            "valid_from": date(2026, 1, 1), "valid_through": date(2026, 3, 31),
            "dt_posted": dt_posted, "approved_id": target, "mapping_judgement_id": jid,
            "mapping_grade": "E5" if jid else None,
            "mapping_method_version": "org-mention-resolve@v1" if jid else None,
            "country": country, "state": "DC",
        }

    proposals = [
        make_prop(1, "7201", "Explicit Held Party", target="org:asgn_hold", dt_posted=None),
        make_prop(2, "7201", "BANCO SANTANDER, S.A.", target="org:sant_br2", country="ES"),
        make_prop(3, "7202", "Retracted Party", target="org:asgn_wd", jid="jdg-retracted-7202"),
        make_prop(4, "7202", "Unsure Party", target="org:asgn_wd", jid="jdg-unsure-7202"),
        make_prop(5, "7203", "Owner Neg Party", target="org:asgn_ownneg"),
    ]
    holds = [{
        "pid": 1, "filing_uuid": "30000000-0000-0000-0000-000000000001", "entry_index": 0,
        "mapping_judgement_id": None, "discrepancy_kind": "wrong_affiliate_geography",
        "recommended_action": "hold_for_review", "recommended_target_org_id": None,
        "rationale": "Explicit hold on assigned client filing", "evidence_locator": None,
    }]

    con = w.run()
    _register_proposals(con, proposals, holds=holds)
    lp.reconcile_proposals(con, as_of=AS_OF)

    by_pid = {r["pid"]: r for r in rows(con, "SELECT * FROM lp_proposal_outcomes ORDER BY pid")}
    by_cid = {r["client_id"]: r for r in rows(con, "SELECT * FROM lp_client_outcomes ORDER BY client_id")}

    # Explicit hold AND structural wrong-affiliate discrepancy both hold proposals even when client is assigned.
    assert (by_pid[1]["outcome"], by_pid[1]["outcome_reason"], by_pid[1]["approved_org_id"]) == (
        "held", "held_identity_discrepancy", None
    )
    assert (by_pid[2]["outcome"], by_pid[2]["outcome_reason"], by_pid[2]["approved_org_id"]) == (
        "held", "held_identity_discrepancy", None
    )
    # Missing known_on and dt_posted leaves knowledge_date NULL (never fabricated as as_of).
    assert by_pid[1]["knowledge_date"] is None
    assert (by_cid["7201"]["outcome"], by_cid["7201"]["approved_org_id"], by_cid["7201"]["held_proposals"]) == (
        "assigned", "org:asgn_hold", 2
    )

    # Retracted/unsure proposals on an assigned client hold the proposals without crashing client outcomes.
    assert (by_pid[3]["outcome"], by_pid[3]["outcome_reason"], by_pid[3]["approved_org_id"]) == (
        "held", "mapping_judgement_retracted", None
    )
    assert (by_pid[4]["outcome"], by_pid[4]["outcome_reason"], by_pid[4]["approved_org_id"]) == (
        "held", "mapping_judgement_unsure", None
    )
    assert (by_cid["7202"]["outcome"], by_cid["7202"]["approved_org_id"], by_cid["7202"]["held_proposals"]) == (
        "assigned", "org:asgn_wd", 2
    )

    # Direct negative against the client's own approved owner org holds BOTH proposal and client.
    assert (by_pid[5]["outcome"], by_pid[5]["outcome_reason"], by_pid[5]["approved_org_id"]) == (
        "held", "rejected_prior_negative", None
    )
    assert (by_cid["7203"]["outcome"], by_cid["7203"]["outcome_reason"], by_cid["7203"]["approved_org_id"]) == (
        "held", "rejected_prior_negative", None
    )


def test_multi_self_filer_links_fail_closed_without_column_mixing() -> None:
    """Multiple self_filer links for one client select one coherent winning row (negative > held > proposed)."""
    w = World()
    w.registrant("7300", "Multi Self HoldCo")
    w.client("7301", "7300", "Multi Self HoldCo", self_select=True)
    w.registrant("7302", "Multi Self NegCo")
    w.client("7303", "7302", "Multi Self NegCo", self_select=True)
    con = w.run()

    # Add a second self_filer row for 7301 (held, grade=NULL) alongside its proposed/E2 row,
    # and a rejected_prior_negative row for 7303 alongside its proposed/E2 row.
    con.execute("""INSERT INTO lp_links
        (link_id, link_kind, left_system, left_identifier, right_system, right_identifier,
         target_org_id, decision, evidence_grade, method_version, prior_judgement_id, evidence)
    VALUES
        ('lpl:extra-held', 'self_filer', 'lda_client', '7301', 'lda_registrant', '7399',
         NULL, 'held_self_select_name_differs', NULL, 'lda-self-filer@1', NULL, '{}'),
        ('lpl:extra-neg', 'self_filer', 'lda_client', '7303', 'lda_registrant', '7398',
         NULL, 'rejected_prior_negative', NULL, 'lda-self-filer@1', 'jdg-extra-neg', '{}')""")

    proposals = [
        {
            "pid": 1, "client_id": "7301", "registrant_id": "7300",
            "filing_uuid": "40000000-0000-0000-0000-000000000001", "entry_index": 0,
            "source_table": "lobbying_affiliated_organizations", "relationship_type": "affiliated_organization",
            "name": "P1", "client_name": "Multi Self HoldCo", "registrant_name": "Multi Self HoldCo",
            "source_sha256": "sha256:" + "1" * 64, "evidence_locator": "spicy-regs:t@sha256:" + "1" * 64 + "#1",
            "filing_year": 2026,
        },
        {
            "pid": 2, "client_id": "7303", "registrant_id": "7302",
            "filing_uuid": "40000000-0000-0000-0000-000000000002", "entry_index": 0,
            "source_table": "lobbying_affiliated_organizations", "relationship_type": "affiliated_organization",
            "name": "P2", "client_name": "Multi Self NegCo", "registrant_name": "Multi Self NegCo",
            "source_sha256": "sha256:" + "2" * 64, "evidence_locator": "spicy-regs:t@sha256:" + "2" * 64 + "#2",
            "filing_year": 2026,
        },
    ]
    _register_proposals(con, proposals)
    lp.reconcile_proposals(con, as_of=AS_OF)

    by_pid = {r["pid"]: r for r in rows(con, "SELECT * FROM lp_proposal_outcomes ORDER BY pid")}
    by_cid = {r["client_id"]: r for r in rows(con, "SELECT * FROM lp_client_outcomes ORDER BY client_id")}
    assert (
        by_pid[1]["outcome"],
        by_pid[1]["outcome_reason"],
        by_pid[1]["self_filer_decision"],
        by_pid[1]["self_filer_evidence_grade"],
        by_pid[1]["self_filer_registrant_id"],
    ) == ("held", "held_self_select_name_differs", "held_self_select_name_differs", None, "7399")
    assert (
        by_cid["7301"]["outcome"],
        by_cid["7301"]["self_filer_decision"],
        by_cid["7301"]["self_filer_evidence_grade"],
    ) == ("held", "held_self_select_name_differs", None)

    assert (
        by_pid[2]["outcome"],
        by_pid[2]["outcome_reason"],
        by_pid[2]["self_filer_decision"],
        by_pid[2]["self_filer_evidence_grade"],
        by_pid[2]["prior_negative_judgement_id"],
    ) == ("held", "rejected_prior_negative", "rejected_prior_negative", None, "jdg-extra-neg")
    assert (
        by_cid["7303"]["outcome"],
        by_cid["7303"]["outcome_reason"],
        by_cid["7303"]["self_filer_evidence_grade"],
    ) == ("held", "rejected_prior_negative", None)


def test_run_wires_pinned_proposals_discrepancy_holds_and_statutory_wall(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """run()/load_inputs() wire pinned proposals + discrepancy_holds end-to-end and enforce statutory wall."""
    root = tmp_path / "cli_inputs"
    posts_entry = _write_parquet(
        root / "name-check.parquet", [("key_hash", S), ("candidate_ids", I)], [{"key_hash": "k-1", "candidate_ids": 0}]
    )
    refs_entry = _write_parquet(
        root / "name-references.parquet",
        [("key_hash", S), ("channel", S), ("ref", S), ("variant", I)],
        [{"key_hash": "k-1", "channel": "client", "ref": "101", "variant": 0}],
    )
    ng_path = root / "source-trace.csv"
    ng_path.write_text("key_hash,posts,dockets,agencies,tax_form,lobbying,tax_ids\nk-1,1,1,1,false,true,0\n", encoding="utf-8")
    ng_entry = {"path": str(ng_path), "sha256": sha256_file(ng_path)}
    bridge_entry = _write_parquet(root / "anchor-review.parquet", SCHEMAS["in_bridge_leads"], [])

    client_cols = [(c, t) for c, t in SCHEMAS["in_clients"] if c not in ("version", "version_rank", "retained", "file_sha256")]
    reg_cols = [(c, t) for c, t in SCHEMAS["in_registrants"] if c not in ("version", "version_rank", "retained", "file_sha256")]
    v1_clients = _write_parquet(root / "v1/lobbying_clients.parquet", client_cols, [{
        "client_id": "101", "registrant_id": "9001", "registrant_client_number": "01", "name": "Acme Widgets",
        "state": "DC", "client_self_select": True, "client_government_entity": False,
        "effective_date": date(2020, 1, 1), "captured_at": datetime(2026, 12, 4),
    }])
    v1_regs = _write_parquet(root / "v1/lobbying_registrants.parquet", reg_cols, [{
        "registrant_id": "9001", "name": "Acme Widgets", "state": "DC", "captured_at": datetime(2026, 12, 4),
    }])
    v1_filings = _write_parquet(root / "v1/lobbying_filings.parquet", SCHEMAS["in_filings"], [{
        "filing_uuid": "f-cli-1", "filing_type_display": "Registration", "filing_year": 2026,
        "dt_posted": datetime(2026, 3, 1, 12, tzinfo=UTC), "registrant_id": "9001", "registrant_name": "Acme Widgets",
        "client_id": "101", "client_name": "Acme Widgets", "termination_date": None,
    }])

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

    empty_row = {col: None for col, _ in PROPOSAL_SCHEMA}
    proposals_entry = _write_parquet(root / "lobbying_proposals.parquet", PROPOSAL_SCHEMA, [{
        **empty_row,
        "pid": 1, "client_id": "101", "registrant_id": "9001", "filing_uuid": "f-cli-1", "entry_index": 0,
        "source_table": "lobbying_affiliated_organizations", "relationship_type": "affiliated_organization",
        "name": "Acme Affiliate", "client_name": "Acme Widgets", "registrant_name": "Acme Widgets",
        "source_sha256": "sha256:" + "e" * 64, "evidence_locator": "spicy-regs:t@sha256:" + "e" * 64 + "#1",
        "filing_year": 2026, "dt_posted": "2026-03-01 12:00:00+00",
    }])
    holds_csv = root / "discrepancy_holds.csv"
    holds_csv.write_text(
        "pid,filing_uuid,entry_index,mapping_judgement_id,discrepancy_kind,recommended_action,recommended_target_org_id,rationale,evidence_locator\n"
        "1,f-cli-1,0,,wrong_affiliate_geography,hold_for_review,,CLI hold test,\n",
        encoding="utf-8",
    )
    holds_entry = {"path": str(holds_csv), "sha256": sha256_file(holds_csv)}

    inputs = {
        "scope": {"posts": posts_entry, "references": refs_entry, "name_groups": ng_entry, "bridge_leads": bridge_entry},
        "lda_versions": [
            {"version": "v1", "retained": True, "clients": v1_clients, "registrants": v1_regs, "filings": v1_filings},
        ],
        "release": {"id": "rel:test", "lock_sha256": "0" * 64, "catalog": str(root / "catalog")},
        "proposals": proposals_entry,
        "discrepancy_holds": holds_entry,
    }
    out = tmp_path / "out_cli"
    res = lp.run(inputs, out)
    assert "proposal_summary" in res and "proposal_outputs_csv_sha256" in res
    assert set(res["proposal_outputs_csv_sha256"]) == set(lp.PROPOSAL_OUTPUTS)
    assert res["proposal_summary"]["totals"]["proposals"] == 1
    assert res["proposal_summary"]["totals"]["discrepancy_rows"] == 1
    assert res["proposal_summary"]["by_proposal_outcome"][0]["outcome"] == "held"
    assert (out / "proposal_outcomes.parquet").exists() and (out / "discrepancies.csv").exists()

    # Statutory wall applies to pinned proposals and discrepancy_holds (including hyphenated stems).
    for bad_name, key in (
        ("fec_contributions.parquet", "proposals"),
        ("fec-contributions.parquet", "proposals"),
        ("fec-contributions.csv", "discrepancy_holds"),
    ):
        bad_path = root / bad_name
        bad_path.write_bytes(b"blocked")
        bad_inputs = copy.deepcopy(inputs)
        bad_inputs[key] = {"path": str(bad_path), "sha256": sha256_file(bad_path)}
        with pytest.raises(ValueError, match="Statutory wall"):
            lp.run(bad_inputs, tmp_path / f"out_bad_{bad_name}")

    # Unscoped client in pinned proposals CSV (present in LDA v1_clients, absent from scope.references)
    # is automatically scoped by load_inputs() and filing-UUID-only CSV holds with blank pid/entry_index work.
    v1_clients_2 = _write_parquet(root / "v1_extra/lobbying_clients.parquet", client_cols, [
        {
            "client_id": "101", "registrant_id": "9001", "registrant_client_number": "01", "name": "Acme Widgets",
            "state": "DC", "client_self_select": True, "client_government_entity": False,
            "effective_date": date(2020, 1, 1), "captured_at": datetime(2026, 12, 4),
        },
        {
            "client_id": "0202", "registrant_id": "9002", "registrant_client_number": "01", "name": "Unscoped SelfCo",
            "state": "VA", "client_self_select": True, "client_government_entity": False,
            "effective_date": date(2021, 1, 1), "captured_at": datetime(2026, 12, 4),
        },
    ])
    v1_regs_2 = _write_parquet(root / "v1_extra/lobbying_registrants.parquet", reg_cols, [
        {"registrant_id": "9001", "name": "Acme Widgets", "state": "DC", "captured_at": datetime(2026, 12, 4)},
        {"registrant_id": "9002", "name": "Unscoped SelfCo", "state": "VA", "captured_at": datetime(2026, 12, 4)},
    ])
    proposals_csv = root / "lobbying_proposals.csv"
    proposals_csv.write_text(
        "pid,client_id,registrant_id,filing_uuid,entry_index,source_table,relationship_type,name,client_name,registrant_name,source_sha256,evidence_locator,filing_year,dt_posted\n"
        f"1,0202,9002,f-uuid-only,0,lobbying_affiliated_organizations,affiliated_organization,Affiliate X,Unscoped SelfCo,Unscoped SelfCo,sha256:{'f' * 64},spicy-regs:t@sha256:{'f' * 64}#1,2026,2026-03-01 12:00:00+00\n",
        encoding="utf-8",
    )
    uuid_only_holds = root / "uuid_only_holds.csv"
    uuid_only_holds.write_text(
        'pid,filing_uuid,entry_index,mapping_judgement_id,discrepancy_kind,recommended_action,recommended_target_org_id,rationale,evidence_locator\n'
        '"",f-uuid-only,"","",wrong_affiliate_geography,hold_for_review,"",Blank pid/entry_index hold,""\n',
        encoding="utf-8",
    )
    csv_inputs = copy.deepcopy(inputs)
    csv_inputs["lda_versions"][0]["clients"] = v1_clients_2
    csv_inputs["lda_versions"][0]["registrants"] = v1_regs_2
    csv_inputs["proposals"] = {"path": str(proposals_csv), "sha256": sha256_file(proposals_csv)}
    csv_inputs["discrepancy_holds"] = {"path": str(uuid_only_holds), "sha256": sha256_file(uuid_only_holds)}
    csv_res = lp.run(csv_inputs, tmp_path / "out_csv_unscoped")
    # Client 0202 keeps leading zero, resolves as E2 self-filer client (NOT missing!), while proposal is held by UUID-only CSV hold.
    assert csv_res["proposal_summary"]["by_client_outcome"][0]["outcome"] == "proposed"
    assert csv_res["proposal_summary"]["by_proposal_outcome"][0]["outcome"] == "held"

    # Direct reconcile_proposals() fails closed if an existing lp_all client was omitted from in_scope / lp_decisions.
    w_unscoped = World()
    w_unscoped.registrant("9500", "Direct Reg LLC")
    w_unscoped.rows["in_clients"].append({
        "client_id": "9501", "registrant_id": "9500", "registrant_client_number": "1",
        "name": "Direct Unscoped Inc", "state": "DC", "client_self_select": False,
        "client_government_entity": False, "effective_date": date(2020, 1, 1),
        "captured_at": datetime(2026, 12, 4), "version": RETAINED, "version_rank": 0,
        "retained": True, "file_sha256": "a" * 64,
    })
    con_unscoped = w_unscoped.run()
    _register_proposals(con_unscoped, [{
        "pid": 1, "client_id": "9501", "registrant_id": "9500",
        "filing_uuid": "50000000-0000-0000-0000-000000000001", "entry_index": 0,
        "source_table": "lobbying_affiliated_organizations", "relationship_type": "affiliated_organization",
        "name": "P", "client_name": "Direct Unscoped Inc", "registrant_name": "Direct Reg LLC",
        "source_sha256": "sha256:" + "9" * 64, "evidence_locator": "spicy-regs:t@sha256:" + "9" * 64 + "#1",
        "filing_year": 2026,
    }])
    with pytest.raises(ValueError, match="omitted from in_scope"):
        lp.reconcile_proposals(con_unscoped, as_of=AS_OF)


def test_d8_amendment_scoped_corporate_lda_registrant_admission_and_exclusions() -> None:
    """Ratified 2026-12-23 ADJUDICATION D8 Amendment regression tests."""
    from spicyentities import landing_registrants
    from spicyentities.guards import (
        EXCLUDED_HOUSE_COLLISION_IDS,
        EXCLUDED_LDA_REGISTRANT_IDS,
    )

    # Raw unscoped can_anchor contract stays fail-closed for both lda_client and lda_registrant.
    assert lp.can_anchor("lda_client") is False
    assert lp.can_anchor("lda_client", scoped_corporate_anchor=True) is False
    assert lp.can_anchor("lda_registrant") is False
    assert lp.can_anchor("lda_registrant", scoped_corporate_anchor=True) is True
    assert lp.can_anchor("sam") is True
    assert landing_registrants.can_anchor_lda_registrant is lp.can_anchor_lda_registrant

    # All 8 colliding House-era lda_registrant IDs (ss-cx8b) MUST return False.
    assert len(EXCLUDED_LDA_REGISTRANT_IDS) == 8
    for reg_id in EXCLUDED_LDA_REGISTRANT_IDS:
        assert (
            lp.can_anchor_lda_registrant(
                reg_id,
                name="ACME GOVERNMENT RELATIONS LLC",
                distinct_lobbyist_count=5,
                corroborated_external_match=True,
            )
            is False
        ), reg_id

    # All 4 colliding House-era IDs + dynamic house_collision_count > 1 MUST return False.
    assert len(EXCLUDED_HOUSE_COLLISION_IDS) == 4
    for house_id in EXCLUDED_HOUSE_COLLISION_IDS:
        assert (
            lp.can_anchor_lda_registrant(
                "401105821",
                name="ACME GOVERNMENT RELATIONS LLC",
                house_registrant_id=house_id,
                distinct_lobbyist_count=5,
            )
            is False
        ), house_id
    assert (
        lp.can_anchor_lda_registrant(
            "401105821",
            name="ACME GOVERNMENT RELATIONS LLC",
            house_registrant_id="99999",
            house_collision_count=2,
        )
        is False
    )

    # Solo-lobbyist individuals (named as own lobbyist OR natural-person heuristics) MUST return False.
    assert (
        lp.can_anchor_lda_registrant(
            "401105821",
            name="JANE DOE STRATEGIES LLC",
            is_named_as_own_lobbyist=True,
            distinct_lobbyist_count=1,
        )
        is False
    )
    for solo_name in ("MR. JOHN SMITH", "DOE, JANE", "JANE Q. PUBLIC, ESQ.", "HON. ROBERT JONES", "   "):
        assert (
            lp.can_anchor_lda_registrant("401105821", name=solo_name, distinct_lobbyist_count=1)
            is False
        ), solo_name

    # Uncorroborated single-lobbyist name without corporate suffix MUST return False.
    assert lp.can_anchor_lda_registrant("401105821", name="PAT JORDAN", distinct_lobbyist_count=1) is False

    # Clean non-colliding Senate-era corporate registrant passes.
    assert (
        lp.can_anchor_lda_registrant(
            "401105821",
            name="CAPITOL POLICY PARTNERS LLC",
            house_registrant_id="51234",
            house_collision_count=1,
            distinct_lobbyist_count=1,
        )
        is True
    )
    assert (
        lp.can_anchor_lda_registrant(
            "401105822",
            name="CAPITOL POLICY TEAM",
            distinct_lobbyist_count=2,
        )
        is True
    )
    assert (
        lp.can_anchor_lda_registrant(
            "401105823",
            name="CAPITOL POLICY TEAM",
            corroborated_external_match=True,
        )
        is True
    )

    # P2-1 regression: reject truthiness coercion on bool/int admission flags & invalid counts.
    for bad_bool in ("false", "true", 0, 1, None):
        with pytest.raises(TypeError, match="scoped_corporate_anchor"):
            lp.can_anchor("lda_registrant", scoped_corporate_anchor=bad_bool)  # type: ignore[arg-type]
        with pytest.raises(TypeError, match="is_named_as_own_lobbyist"):
            lp.can_anchor_lda_registrant(
                "401105821",
                name="CAPITOL POLICY PARTNERS LLC",
                is_named_as_own_lobbyist=bad_bool,  # type: ignore[arg-type]
            )
        with pytest.raises(TypeError, match="corroborated_external_match"):
            lp.can_anchor_lda_registrant(
                "401105821",
                name="CAPITOL POLICY TEAM",
                corroborated_external_match=bad_bool,  # type: ignore[arg-type]
            )
    for bad_int in (True, False, "1", None, 1.5):
        with pytest.raises(TypeError, match="house_collision_count"):
            lp.can_anchor_lda_registrant(
                "401105821",
                name="CAPITOL POLICY PARTNERS LLC",
                house_collision_count=bad_int,  # type: ignore[arg-type]
            )
        with pytest.raises(TypeError, match="distinct_lobbyist_count"):
            lp.can_anchor_lda_registrant(
                "401105821",
                name="CAPITOL POLICY PARTNERS LLC",
                distinct_lobbyist_count=bad_int,  # type: ignore[arg-type]
            )
    assert lp.can_anchor_lda_registrant("401105821", name="CAPITOL POLICY PARTNERS LLC", house_collision_count=0) is False
    assert lp.can_anchor_lda_registrant("401105821", name="CAPITOL POLICY PARTNERS LLC", house_collision_count=-1) is False
    assert lp.can_anchor_lda_registrant("401105821", name="CAPITOL POLICY PARTNERS LLC", distinct_lobbyist_count=-1) is False
