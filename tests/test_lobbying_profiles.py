"""Lobbying profile reconciliation (ss-eych): one decision per profile, nothing issued.

Each test builds a small world of `in_*` tables (the views `load_inputs` registers over pinned
files), runs `reconcile`, and reads the `lp_*` tables.
"""

from __future__ import annotations

import copy
from datetime import UTC, date, datetime
from typing import Any

import duckdb
import pyarrow as pa
import pytest

from spicyentities import lobbying_profiles as lp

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
                        ("right_source_system", S), ("right_source_identifier", S)],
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
                     status: str = "active", anchor: tuple[str, str] | None = None) -> None:
        self.rows["in_organizations"].append({"org_id": org_id, "canonical_name": name, "org_kind": kind,
                                              "state": state, "status": status, "audience": "publishable"})
        self.rows["in_labels"].append({"entity_id": org_id, "label_kind": "canonical", "label": name,
                                       "entity_kind": "organization", "valid_from": None, "valid_through": None})
        system, value = anchor or ("sam", org_id.removeprefix("org:").upper().ljust(12, "X"))
        self.identifier(system, value, org_id)

    def identifier(self, system: str, value: str, org_id: str) -> None:
        self.rows["in_identifiers"].append({"entity_kind": "organization", "source_system": system,
                                            "source_identifier": value, "person_id": None, "org_id": org_id,
                                            "is_primary": system == "sam", "valid_from": None, "valid_through": None})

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
    return {f"{r['link_kind']}:{r['right_identifier']}": r["decision"] for r in rows(
        con, f"SELECT * FROM lp_links WHERE left_identifier = '{ident}' OR right_identifier = '{ident}'")}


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
    con = world.run()
    scoped = {(f"lda_{r['channel']}", r["ref"]) for r in world.rows["in_scope"]}
    decided = rows(con, "SELECT source_system, source_identifier, decision_id, issues_org_id FROM lp_decisions")
    assert {(d["source_system"], d["source_identifier"]) for d in decided} == scoped
    assert len({d["decision_id"] for d in decided}) == len(decided) == len(scoped)
    assert not any(d["issues_org_id"] for d in decided)
    assert not rows(con, "SELECT 1 FROM lp_groups WHERE issues_org_id")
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
    con = world.run()
    firm, acme, beta = (decision(con, s, i) for s, i in (("lda_registrant", "9001"), ("lda_client", "101"), ("lda_client", "103")))
    assert len({firm["candidate_key"], acme["candidate_key"], beta["candidate_key"]}) == 3
    assert firm["profile_basis"] == "registrant_profile_only" and firm["counterparties"] == 1  # clients in its filings
    assert links(con, "9001") == {}  # lobbying for a client is a relationship, never an identity link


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
    held = rows(con, "SELECT category, proposed FROM lp_review_rows WHERE left_source_identifier = '112'")
    assert held == [{"category": "lda-profile-held-self-select-name-differs", "proposed": "unsure"}]


def test_a_registrant_named_as_one_of_its_own_lobbyists_is_held_as_a_possible_person(world: World) -> None:
    world.registrant("9009", "PAT Q. EXAMPLE")
    world.client("123", "9009", "Pat Q. Example", self_select=True)
    world.rows["in_identifiers"].append({"entity_kind": "person", "source_system": "lda_lobbyist", "source_identifier": "L-1",
                                         "person_id": "person:p1", "org_id": None, "is_primary": True,
                                         "valid_from": None, "valid_through": None})
    world.rows["in_labels"].append({"entity_id": "person:p1", "label_kind": "canonical", "label": "Example, Pat Q.",
                                    "entity_kind": "person", "valid_from": None, "valid_through": None})
    world.rows["in_relationships"].append({
        "relationship_id": "rel-1", "relationship_type": "lobbyist_at", "subject_system": "lda_lobbyist",
        "subject_identifier": "L-1", "object_system": "lda_registrant", "object_identifier": "9009",
        "valid_from": date(2020, 1, 1), "valid_through": None, "role_detail": None})
    con = world.run()
    assert links(con, "123") == {"self_filer:9009": "held_registrant_named_as_person"}
    assert decision(con, "lda_registrant", "9009")["named_as_own_lobbyist"] is True
    assert decision(con, "lda_registrant", "9004")["named_as_own_lobbyist"] is False  # an organization filing for itself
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
    # A looser name (legal suffix dropped) is a lead only.
    world.client("118", "9002", "Eta Logistics")
    world.organization("org:e1", "ETA LOGISTICS LLC")
    con = world.run()
    assert decision(con, "lda_client", "105")["candidate_key"] != decision(con, "lda_client", "106")["candidate_key"]
    assert links(con, "107") == {"existing_org:org:d1": "held_ambiguous_name", "existing_org:org:d2": "held_ambiguous_name"}
    assert links(con, "117") == {"existing_org:org:g1": "held_separate_kind"}
    assert links(con, "118") == {"existing_org:org:e1": "held_loose_name"}
    for ident in ("107", "117", "118"):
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
    lead, = rows(con, "SELECT category, proposed, detail FROM lp_review_rows WHERE left_source_identifier = '108'")
    assert (lead["category"], lead["proposed"]) == ("lda-profile-review-name-state", "unsure")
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
    rejected = rows(con, "SELECT left_source_identifier, proposed, prior_judgement_id FROM lp_review_rows "
                         "WHERE category = 'lda-profile-rejected-prior-negative' ORDER BY 1")
    assert rejected == [
        {"left_source_identifier": "109", "proposed": "negative", "prior_judgement_id": "jdg-109-ZETAZETAZETA"},
        {"left_source_identifier": "110", "proposed": "negative", "prior_judgement_id": "jdg-9003-110"}]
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
    world.rows["in_review_queue"].append({
        "queue_id": "rq-1", "category": "lda-filing-after-termination", "left_source_system": "lda_client",
        "left_source_identifier": "103", "right_source_system": "lda_registrant", "right_source_identifier": "9001"})
    con = world.run()
    later = decision(con, "lda_client", "113")
    assert (later["outcome"], later["in_retained"], later["claims"], later["versions"]) == (
        "held_source_version", False, 0, [LATER])
    assert "Refresh the bundle" in later["reason"] and later["retained_same_pair_ids"] == []
    owned = decision(con, "lda_client", "114")
    assert (owned["outcome"], owned["owner_org_id"]) == ("already_owned", "org:l1")
    assert decision(con, "lda_client", "999")["outcome"] == "held_no_source_record"
    assert decision(con, "lda_client", "103")["prior_hold_categories"] == ["lda-filing-after-termination"]
    assert decision(con, "lda_registrant", "9001")["prior_hold_categories"] == ["lda-filing-after-termination"]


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
