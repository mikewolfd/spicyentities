"""Tests for hearing-topic lobbying profile reconciliation (ss-3o5f).

Covers every ticket acceptance criterion:
- 9 client + 1 registrant difference-cohort accounting and zero overlap with ss-eych
- firm with several clients, name changes, similarly named organizations, filing amendments
- name-only matches routed to review (never auto-accepted)
- client and registrant roles strictly separate from individual lobbyists
- reopenable evidence locators on every accepted and proposed edge
- strict public audience (`audience = 'publishable'`) isolation
- deterministic replay consistency
- digest-pin tampering, statutory-wall, and as_of mismatch refusals
- zero ledger mutation and zero entity ID issuance
"""

from __future__ import annotations

import copy
import csv
import json
import re
import sys
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from spicyentities import hearing_lobbying as hl
from spicyentities import lobbying_profiles as lp
from spicyentities.acquisitions.manifest import sha256_file

AS_OF = "2026-11-22"
RETAINED, LATER = "58ccc7e86b05", "9c32fdfb6b48"
S, D, B, INT, TS = pa.string(), pa.date32(), pa.bool_(), pa.int64(), pa.timestamp("us")
TZ = pa.timestamp("us", tz="UTC")

SCHEMAS: dict[str, list[tuple[str, pa.DataType]]] = {
    "in_diff_clients": [("client_id", S), ("earliest", INT), ("latest", INT), ("filing_records", INT), ("file_sha256", S)],
    "in_diff_registrants": [("registrant_id", S), ("earliest", INT), ("latest", INT), ("filing_records", INT), ("file_sha256", S)],
    "in_comment_delta": [("channel", S), ("ref", S)],
    "in_focus_orgs": [("org_id", S)],
    "in_clients": [
        ("version", S), ("version_rank", INT), ("retained", B), ("file_sha256", S), ("client_id", S),
        ("registrant_id", S), ("registrant_client_number", S), ("name", S), ("state", S),
        ("client_self_select", B), ("client_government_entity", B), ("effective_date", D), ("captured_at", TS),
    ],
    "in_registrants": [
        ("version", S), ("version_rank", INT), ("retained", B), ("file_sha256", S),
        ("registrant_id", S), ("name", S), ("state", S), ("captured_at", TS),
    ],
    "in_filings": [
        ("filing_uuid", S), ("filing_type_display", S), ("filing_year", INT), ("dt_posted", TZ),
        ("registrant_id", S), ("registrant_name", S), ("client_id", S), ("client_name", S), ("termination_date", D),
    ],
    "in_filing_files": [("filing_uuid", S), ("file_sha256", S)],
    "in_profile_capture_meta": [
        ("source_system", S), ("source_identifier", S), ("captured_filing_uuid", S), ("original_source_sha256", S),
    ],
    "in_claims": [
        ("claim_id", S), ("source_system", S), ("source_identifier", S), ("entity_kind", S),
        ("claim_source", S), ("upstream_status", S), ("source_sha256", S),
    ],
    "in_identifiers": [
        ("entity_kind", S), ("source_system", S), ("source_identifier", S), ("person_id", S),
        ("org_id", S), ("is_primary", B), ("valid_from", D), ("valid_through", D),
    ],
    "in_organizations": [
        ("org_id", S), ("canonical_name", S), ("org_kind", S), ("state", S), ("status", S), ("audience", S),
    ],
    "in_labels": [
        ("entity_id", S), ("label_kind", S), ("label", S), ("entity_kind", S), ("valid_from", D), ("valid_through", D),
    ],
    "in_judgements": [
        ("judgement_id", S), ("entity_kind", S), ("left_source_system", S), ("left_source_identifier", S),
        ("right_source_system", S), ("right_source_identifier", S), ("judgement", S),
        ("retracted_at", TZ), ("audience", S),
    ],
    "in_review_queue": [
        ("queue_id", S), ("category", S), ("left_source_system", S), ("left_source_identifier", S),
        ("right_source_system", S), ("right_source_identifier", S), ("disposition", S), ("ruling", S),
    ],
    "in_relationships": [
        ("relationship_id", S), ("relationship_key", S), ("relationship_type", S),
        ("subject_system", S), ("subject_identifier", S), ("object_system", S), ("object_identifier", S),
        ("valid_from", D), ("valid_through", D), ("role_detail", S), ("evidence_locator", S), ("audience", S),
    ],
    "in_projected_relationships": [
        ("relationship_key", S), ("relationship_type", S), ("subject_identifier", S),
        ("object_entity_id", S), ("valid_from", D), ("valid_through", D), ("audience", S),
    ],
    "in_catalog_digests": [("dataset", S), ("file_sha256", S)],
}


class HearingWorld:
    """In-memory test fixture modeling hearing organizations, LDA profiles, and catalog tables."""

    def __init__(self) -> None:
        self.rows: dict[str, list[dict[str, Any]]] = {name: [] for name in SCHEMAS}
        self.rows["in_catalog_digests"].extend([
            {"dataset": "linked/entity-identifiers", "file_sha256": "idsha" + "0" * 59},
            {"dataset": "linked/organizations", "file_sha256": "orgsha" + "0" * 58},
        ])

    def diff_client(self, cid: str, *, year: int = 2026, records: int = 1) -> None:
        self.rows["in_diff_clients"].append({
            "client_id": cid, "earliest": year, "latest": year, "filing_records": records,
            "file_sha256": "diffcli" + "0" * 57,
        })

    def diff_registrant(self, rid: str, *, year: int = 2026, records: int = 1) -> None:
        self.rows["in_diff_registrants"].append({
            "registrant_id": rid, "earliest": year, "latest": year, "filing_records": records,
            "file_sha256": "diffreg" + "0" * 57,
        })

    def comment_delta(self, channel: str, ref: str) -> None:
        self.rows["in_comment_delta"].append({"channel": channel, "ref": ref})

    def registrant(
        self,
        rid: str,
        name: str,
        state: str | None = "DC",
        *,
        versions: tuple[str, ...] = (RETAINED, LATER),
        later_name: str | None = None,
    ) -> None:
        for version in versions:
            self.rows["in_registrants"].append({
                "version": version, "version_rank": int(version == LATER), "retained": version == RETAINED,
                "file_sha256": f"regsha-{version}", "registrant_id": rid,
                "name": later_name if version == LATER and later_name else name,
                "state": state, "captured_at": datetime(2026, 12, 4 if version == RETAINED else 12, 19, 9, 6),
            })
        if RETAINED in versions:
            self.rows["in_claims"].append({
                "claim_id": f"clm-reg-{rid}", "source_system": "lda_registrant", "source_identifier": rid,
                "entity_kind": "organization", "claim_source": f"spicy-regs@{RETAINED}",
                "upstream_status": None, "source_sha256": "bundle",
            })

    def client(
        self,
        cid: str,
        rid: str,
        name: str,
        state: str | None = "DC",
        *,
        self_select: bool | None = False,
        versions: tuple[str, ...] = (RETAINED, LATER),
        later_name: str | None = None,
    ) -> None:
        for version in versions:
            self.rows["in_clients"].append({
                "version": version, "version_rank": int(version == LATER), "retained": version == RETAINED,
                "file_sha256": f"clisha-{version}", "client_id": cid, "registrant_id": rid,
                "registrant_client_number": cid[-2:],
                "name": later_name if version == LATER and later_name else name,
                "state": state, "client_self_select": self_select, "client_government_entity": False,
                "effective_date": date(2026, 11, 1),
                "captured_at": datetime(2026, 12, 4 if version == RETAINED else 12, 19, 9, 6),
            })
        if RETAINED in versions:
            self.rows["in_claims"].append({
                "claim_id": f"clm-cli-{cid}", "source_system": "lda_client", "source_identifier": cid,
                "entity_kind": "organization", "claim_source": f"spicy-regs@{RETAINED}",
                "upstream_status": None, "source_sha256": "bundle",
            })

    def filing(
        self,
        uuid: str,
        rid: str,
        cid: str,
        *,
        kind: str = "1st Quarter - Report",
        posted: str = "2025-04-20",
        client_name: str = "",
        registrant_name: str = "",
        year: int = 2025,
    ) -> None:
        self.rows["in_filings"].append({
            "filing_uuid": uuid, "filing_type_display": kind, "filing_year": year,
            "dt_posted": datetime.fromisoformat(posted).replace(hour=15, tzinfo=UTC),
            "registrant_id": rid, "registrant_name": registrant_name,
            "client_id": cid, "client_name": client_name, "termination_date": None,
        })
        self.rows["in_filing_files"].append({"filing_uuid": uuid, "file_sha256": "filsha" + "0" * 58})

    def organization(
        self,
        org_id: str,
        name: str,
        *,
        kind: str = "sam_registrant",
        state: str | None = "DC",
        status: str = "active",
        audience: str = "publishable",
        anchor: tuple[str, str] | None = None,
        hearing_witness_key: str | None = None,
        hearing_date: date = date(2025, 3, 15),
        hearing_audience: str = "publishable",
        in_focus: bool = False,
    ) -> None:
        self.rows["in_organizations"].append({
            "org_id": org_id, "canonical_name": name, "org_kind": kind,
            "state": state, "status": status, "audience": audience,
        })
        self.rows["in_labels"].append({
            "entity_id": org_id, "label_kind": "canonical", "label": name,
            "entity_kind": "organization", "valid_from": None, "valid_through": None,
        })
        system, value = anchor or ("sam", org_id.removeprefix("org:").upper().ljust(12, "X"))
        self.identifier(system, value, org_id, is_primary=True)
        if hearing_witness_key is not None:
            rkey = f"ct_witness_appearance:{hearing_witness_key}|testified_representing|{system}:{value}"
            self.rows["in_projected_relationships"].append({
                "relationship_key": rkey, "relationship_type": "testified_representing",
                "subject_identifier": hearing_witness_key, "object_entity_id": org_id,
                "valid_from": hearing_date, "valid_through": hearing_date, "audience": hearing_audience,
            })
            self.rows["in_relationships"].append({
                "relationship_id": f"rel-wit-{hearing_witness_key}", "relationship_key": rkey,
                "relationship_type": "testified_representing",
                "subject_system": "ct_witness_appearance", "subject_identifier": hearing_witness_key,
                "object_system": system, "object_identifier": value,
                "valid_from": hearing_date, "valid_through": hearing_date, "role_detail": "President",
                "evidence_locator": f'congressional-tech:witnesses@sha256:witsha#{{"witness_key":"{hearing_witness_key}"}}',
                "audience": hearing_audience,
            })
        if in_focus:
            self.rows["in_focus_orgs"].append({"org_id": org_id})

    def label(
        self,
        org_id: str,
        label: str,
        *,
        kind: str = "dba",
        valid_from: date | None = None,
        valid_through: date | None = None,
    ) -> None:
        self.rows["in_labels"].append({
            "entity_id": org_id, "label_kind": kind, "label": label,
            "entity_kind": "organization", "valid_from": valid_from, "valid_through": valid_through,
        })

    def identifier(
        self,
        system: str,
        value: str,
        org_id: str,
        *,
        is_primary: bool = False,
        valid_from: date | None = None,
        valid_through: date | None = None,
    ) -> None:
        self.rows["in_identifiers"].append({
            "entity_kind": "organization", "source_system": system, "source_identifier": value,
            "person_id": None, "org_id": org_id, "is_primary": is_primary,
            "valid_from": valid_from, "valid_through": valid_through,
        })

    def negative(
        self,
        left: tuple[str, str],
        right: tuple[str, str],
        *,
        retracted: bool = False,
        audience: str = "internal_evidence_only",
    ) -> None:
        self.rows["in_judgements"].append({
            "judgement_id": f"jdg-{left[1]}-{right[1]}", "entity_kind": "organization",
            "left_source_system": left[0], "left_source_identifier": left[1],
            "right_source_system": right[0], "right_source_identifier": right[1],
            "judgement": "negative",
            "retracted_at": datetime(2026, 11, 1, tzinfo=UTC) if retracted else None,
            "audience": audience,
        })

    def lobbyist(self, lid: str, person_id: str, name: str, registrant_id: str, client_id: str | None = None) -> None:
        self.rows["in_identifiers"].append({
            "entity_kind": "person", "source_system": "lda_lobbyist", "source_identifier": lid,
            "person_id": person_id, "org_id": None, "is_primary": True, "valid_from": None, "valid_through": None,
        })
        self.rows["in_labels"].append({
            "entity_id": person_id, "label_kind": "canonical", "label": name,
            "entity_kind": "person", "valid_from": None, "valid_through": None,
        })
        self.rows["in_relationships"].append({
            "relationship_id": f"rel-lobat-{lid}-{registrant_id}",
            "relationship_key": f"lda_lobbyist:{lid}|lobbyist_at|lda_registrant:{registrant_id}",
            "relationship_type": "lobbyist_at",
            "subject_system": "lda_lobbyist", "subject_identifier": lid,
            "object_system": "lda_registrant", "object_identifier": registrant_id,
            "valid_from": date(2024, 1, 1), "valid_through": None, "role_detail": None,
            "evidence_locator": f'spicy-regs:lobbying_filings@sha256:filsha#{{"lobbyist_id":"{lid}"}}',
            "audience": "internal_evidence_only",
        })
        if client_id is not None:
            self.rows["in_relationships"].append({
                "relationship_id": f"rel-lobfor-{lid}-{client_id}",
                "relationship_key": f"lda_lobbyist:{lid}|lobbied_for|lda_client:{client_id}",
                "relationship_type": "lobbied_for",
                "subject_system": "lda_lobbyist", "subject_identifier": lid,
                "object_system": "lda_client", "object_identifier": client_id,
                "valid_from": date(2024, 1, 1), "valid_through": None, "role_detail": None,
                "evidence_locator": f'spicy-regs:lobbying_filings@sha256:filsha#{{"lobbyist_id":"{lid}"}}',
                "audience": "internal_evidence_only",
            })

    def run(
        self,
        *,
        hearing_mode: str = "all_testified_representing",
        match_mode: str = "exact",
        assert_disjoint_from_comments: bool = True,
    ) -> duckdb.DuckDBPyConnection:
        con = duckdb.connect()
        for name, cols in SCHEMAS.items():
            con.register(name, pa.Table.from_pylist(self.rows[name], schema=pa.schema(cols)))
        hl.reconcile(
            con,
            as_of=AS_OF,
            hearing_mode=hearing_mode,
            match_mode=match_mode,
            assert_disjoint_from_comments=assert_disjoint_from_comments,
        )
        return con


def rows(con: duckdb.DuckDBPyConnection, sql: str) -> list[dict[str, Any]]:
    cur = con.execute(sql)
    cols = [c[0] for c in cur.description]
    return [dict(zip(cols, row, strict=True)) for row in cur.fetchall()]


def decision(con: duckdb.DuckDBPyConnection, system: str, ident: str, *, public: bool = False) -> dict[str, Any]:
    table = "hl_public_decisions" if public else "hl_decisions"
    found, = rows(con, f"SELECT * FROM {table} WHERE source_system = '{system}' AND source_identifier = '{ident}'")
    return found


_ORG_ID_RE = re.compile(r"\borg:[A-Za-z0-9_-]+")
_PERSON_ID_RE = re.compile(r"\bperson:[A-Za-z0-9_-]+")


def _extract_matches(pattern: re.Pattern[str], value: Any) -> set[str]:
    if value is None:
        return set()
    if isinstance(value, str):
        return set(pattern.findall(value))
    if isinstance(value, (list, tuple, set)):
        out: set[str] = set()
        for item in value:
            out.update(_extract_matches(pattern, item))
        return out
    return set()


@pytest.fixture
def world() -> HearingWorld:
    """Rich synthetic hearing + lobbying world exercising every AC scenario."""
    w = HearingWorld()
    # One firm representing several distinct clients (including one hearing org).
    w.registrant("401108299", "DB3, LLC (FKA THE DASCHLE GROUP)", "DC")
    w.organization("org:hear1", "GREENJETS LTD", state="VA", hearing_witness_key="wit-001", in_focus=True)
    w.organization("org:hear2", "INVARY, INC.", state="KS", hearing_witness_key="wit-002", in_focus=True)
    w.client("76387", "401108299", "GREENJETS LTD", "VA", versions=(LATER,))
    w.client("76388", "401108299", "INVARY, INC.", "KS", versions=(LATER,))
    w.diff_client("76387")
    w.diff_client("76388")

    # Retained hearing org with multi-client firm + filing amendment + self-filer pair.
    w.registrant("70175", "MERCURY PUBLIC AFFAIRS, LLC", "DC")
    w.organization("org:nab", "NATIONAL ASSOCIATION OF BROADCASTERS", state="DC", hearing_witness_key="wit-003", in_focus=True)
    w.organization("org:lol", "LAND O LAKES INC", state="MN", hearing_witness_key="wit-004", in_focus=True)
    w.client("174940", "70175", "NATIONAL ASSOCIATION OF BROADCASTERS", "DC")
    w.client("129527", "70175", "LAND O LAKES INC", "MN")
    w.registrant("26650", "NATIONAL ASSOCIATION OF BROADCASTERS", "DC")
    w.client("134214", "26650", "NATIONAL ASSOCIATION OF BROADCASTERS", "DC", self_select=True)

    # Filings including registration, quarterly report, and amendment.
    w.filing("f-nab-reg", "70175", "174940", kind="Registration", posted="2024-01-10",
             client_name="NATIONAL ASSOCIATION OF BROADCASTERS", registrant_name="MERCURY PUBLIC AFFAIRS, LLC", year=2024)
    w.filing("f-nab-q1", "70175", "174940", kind="1st Quarter - Report", posted="2024-04-20",
             client_name="NATIONAL ASSOCIATION OF BROADCASTERS", registrant_name="MERCURY PUBLIC AFFAIRS, LLC", year=2024)
    w.filing("f-nab-q1a", "70175", "174940", kind="1st Quarter - Amendment", posted="2024-05-15",
             client_name="NATIONAL ASSOCIATION OF BROADCASTERS", registrant_name="MERCURY PUBLIC AFFAIRS, LLC", year=2024)
    w.filing("f-lol-q1", "70175", "129527", kind="1st Quarter - Report", posted="2024-04-21",
             client_name="LAND O LAKES INC", registrant_name="MERCURY PUBLIC AFFAIRS, LLC", year=2024)
    w.filing("f-nab-self", "26650", "134214", kind="3rd Quarter - Report", posted="2025-10-15",
             client_name="NATIONAL ASSOCIATION OF BROADCASTERS", registrant_name="NATIONAL ASSOCIATION OF BROADCASTERS", year=2025)

    # Disjoint ss-eych comment delta IDs.
    w.comment_delta("client", "76383")
    w.comment_delta("registrant", "401111510")
    return w


def test_firm_with_several_clients_stays_separate_from_clients(world: HearingWorld) -> None:
    """A lobbying firm with several clients keeps distinct decision IDs, roles, and zero firm-client merge."""
    world.diff_registrant("70175")  # include the firm directly in scope alongside its clients
    world.rows["in_relationships"].extend([
        {
            "relationship_id": "rel-lf-1", "relationship_key": "lda_registrant:70175|lobbies_for|lda_client:174940",
            "relationship_type": "lobbies_for", "subject_system": "lda_registrant", "subject_identifier": "70175",
            "object_system": "lda_client", "object_identifier": "174940",
            "valid_from": date(2024, 1, 1), "valid_through": None, "role_detail": None,
            "evidence_locator": 'spicy-regs:lobbying_filings@sha256:filsha#{"registrant_id":"70175","client_id":"174940"}',
            "audience": "internal_evidence_only",
        },
        {
            "relationship_id": "rel-lf-2", "relationship_key": "lda_registrant:70175|lobbies_for|lda_client:129527",
            "relationship_type": "lobbies_for", "subject_system": "lda_registrant", "subject_identifier": "70175",
            "object_system": "lda_client", "object_identifier": "129527",
            "valid_from": date(2024, 1, 1), "valid_through": None, "role_detail": None,
            "evidence_locator": 'spicy-regs:lobbying_filings@sha256:filsha#{"registrant_id":"70175","client_id":"129527"}',
            "audience": "internal_evidence_only",
        },
    ])
    con = world.run()
    firm = decision(con, "lda_registrant", "70175")
    nab_cli = decision(con, "lda_client", "174940")
    lol_cli = decision(con, "lda_client", "129527")

    assert len({firm["decision_id"], nab_cli["decision_id"], lol_cli["decision_id"]}) == 3
    assert len({firm["candidate_key"], nab_cli["candidate_key"], lol_cli["candidate_key"]}) == 3
    assert (firm["role"], nab_cli["role"], lol_cli["role"]) == ("registrant", "client", "client")
    assert (firm["counterparties"], firm["edges"]) == (2, 2)
    # Zero identity link between firm 70175 and its outside clients.
    assert not rows(con, "SELECT 1 FROM hl_links WHERE left_identifier = '70175' OR right_identifier = '70175'")
    assert not rows(con, "SELECT 1 FROM hl_proposed_judgements WHERE right_source_identifier = '70175'")


def test_change_of_name_preserves_decision_id_and_tracks_history(world: HearingWorld) -> None:
    """Client rename across versions and registrant rename across filings preserve decision_id; former org label stays held."""
    world.organization("org:ren1", "NEW HORIZON ENERGY COUNCIL", state="CO", hearing_witness_key="wit-ren1")
    world.label("org:ren1", "OLD HORIZON ENERGY COUNCIL", kind="former", valid_through=date(2023, 12, 31))
    world.client("55001", "70175", "Old Horizon Energy Council", "CO", later_name="New Horizon Energy Council")
    world.filing("f-ren-1", "70175", "55001", client_name="Old Horizon Energy Council",
                 registrant_name="Mercury Public Affairs, LLC", posted="2022-04-20", year=2022)
    world.diff_client("55001")

    # Separate client whose current name matches ONLY the organization's former label -> held_noncurrent_label.
    world.client("55002", "70175", "OLD HORIZON ENERGY COUNCIL", "CO")
    world.diff_client("55002")

    before = copy.deepcopy(world)
    before.rows["in_clients"] = [r for r in before.rows["in_clients"] if r["version"] == RETAINED]
    before.rows["in_registrants"] = [r for r in before.rows["in_registrants"] if r["version"] == RETAINED]

    old_dec = decision(before.run(), "lda_client", "55001")
    after_con = world.run()
    new_dec = decision(after_con, "lda_client", "55001")

    assert old_dec["decision_id"] == new_dec["decision_id"]
    assert (old_dec["current_name"], old_dec["renamed"]) == ("Old Horizon Energy Council", False)
    assert (new_dec["current_name"], new_dec["retained_name"], new_dec["other_names"], new_dec["renamed"]) == (
        "New Horizon Energy Council", "Old Horizon Energy Council", ["Old Horizon Energy Council"], True
    )
    hist = rows(after_con, "SELECT name, is_current, seen_in FROM hl_profile_names WHERE source_identifier = '55001' ORDER BY name")
    assert len(hist) == 2 and any(r["is_current"] for r in hist) and any(not r["is_current"] for r in hist)

    former_link, = rows(after_con, "SELECT decision FROM hl_links WHERE left_identifier = '55002' AND target_org_id = 'org:ren1'")
    assert former_link["decision"] == "held_noncurrent_label"
    assert not rows(after_con, "SELECT 1 FROM hl_public_links WHERE left_identifier IN ('55001', '55002')")


def test_similarly_named_organizations_and_name_only_matches_go_to_review(world: HearingWorld) -> None:
    """Ambiguous names, legal-suffix variants, separate legal kinds, and even exact name+state stay in review."""
    # Two publishable SAM orgs sharing DBA label ARCFIELD (mirrors client 76390).
    world.organization("org:arc1", "ANALEX CORPORATION", state="VA", anchor=("sam", "ARCFIELD0001"))
    world.label("org:arc1", "ARCFIELD", kind="dba")
    world.organization("org:arc2", "ANALEX CORPORATION", state="CO", anchor=("sam", "ARCFIELD0002"))
    world.label("org:arc2", "ARCFIELD", kind="dba")
    world.client("76390", "70175", "ARCFIELD", "VA", versions=(LATER,))
    world.diff_client("76390")

    # Loose suffix match (mirrors client 76395 CHESAPEAKE CONSERVANCY vs CHESAPEAKE CONSERVANCY, INC.).
    world.organization("org:ch1", "CHESAPEAKE CONSERVANCY, INC.", state="MD", anchor=("sam", "CHESA0000001"))
    world.client("76395", "70175", "CHESAPEAKE CONSERVANCY", "MD", versions=(LATER,))
    world.diff_client("76395")

    # Separate legal kind (PAC with same name as client -> held_separate_kind).
    world.organization("org:pac1", "DELTA GROWERS", kind="political_committee", state="TX", anchor=("fec_committee", "C00999999"))
    world.client("88001", "70175", "DELTA GROWERS", "TX")
    world.diff_client("88001")

    # Single exact name+state publishable hearing org (org:nab) -> review_name_state, NEVER auto-accepted!
    con = world.run()

    arc_links = {r["target_org_id"]: r["decision"] for r in rows(con, "SELECT target_org_id, decision FROM hl_links WHERE left_identifier = '76390'")}
    assert arc_links == {"org:arc1": "held_ambiguous_name", "org:arc2": "held_ambiguous_name"}

    ch_link, = rows(con, "SELECT target_org_id, decision FROM hl_links WHERE left_identifier = '76395'")
    assert ch_link == {"target_org_id": "org:ch1", "decision": "held_loose_name"}

    pac_link, = rows(con, "SELECT target_org_id, decision FROM hl_links WHERE left_identifier = '88001'")
    assert pac_link == {"target_org_id": "org:pac1", "decision": "held_separate_kind"}

    nab_link, = rows(con, "SELECT target_org_id, decision FROM hl_links WHERE left_identifier = '174940' AND link_kind = 'existing_org'")
    assert nab_link == {"target_org_id": "org:nab", "decision": "review_name_state"}

    # Name-only matches NEVER enter hl_public_links, hl_public_hearing_org_links, or hl_proposed_judgements as accepted org links.
    assert rows(con, "SELECT * FROM hl_public_links") == []
    assert rows(con, "SELECT * FROM hl_public_hearing_org_links") == []
    h_nab, = rows(con, "SELECT link_status, link_decision, audience FROM hl_hearing_org_links WHERE hearing_org_id = 'org:nab' AND source_identifier = '174940'")
    assert h_nab == {"link_status": "review_required", "link_decision": "review_name_state", "audience": "internal_evidence_only"}


def test_filing_amendment_adds_evidence_without_changing_decision(world: HearingWorld) -> None:
    """An amendment increments amendment counts and adds a reopenable filing locator without mutating decision_id/digest."""
    before = decision(world.run(), "lda_client", "174940")
    assert (before["filings"], before["amendments"], before["registrations"]) == (3, 1, 1)

    world.filing(
        "f-nab-q1a2", "70175", "174940", kind="1st Quarter - Amendment", posted="2024-06-01",
        client_name="NATIONAL ASSOCIATION OF BROADCASTERS", registrant_name="MERCURY PUBLIC AFFAIRS, LLC", year=2024,
    )
    after_con = world.run()
    after = decision(after_con, "lda_client", "174940")

    assert (after["filings"], after["amendments"], after["registrations"]) == (4, 2, 1)
    assert after["last_filing_uuid"] == "f-nab-q1a2"
    assert 'f-nab-q1a2' in after["last_filing_locator"]
    assert after["last_filing_locator"] in after["evidence_locators"]
    for field in ("decision_id", "decision_digest", "outcome", "candidate_key"):
        assert after[field] == before[field]
    assert len(rows(after_con, "SELECT 1 FROM hl_decisions WHERE source_identifier = '174940'")) == 1


def test_client_and_registrant_roles_strictly_separate_from_individual_lobbyists(world: HearingWorld) -> None:
    """Individual lobbyists are tracked in role_separation as excluded and never leak into org decisions or public views."""
    # Individual lobbyist working at firm 70175 for client 174940.
    world.lobbyist("L-100", "person:p100", "Rivera, Alex", "70175", "174940")
    # Individual lobbyist who is ALSO registered as a registrant under their own name (person hold!).
    world.registrant("99001", "PAT Q. EXAMPLE", "DC")
    world.client("99002", "99001", "Pat Q. Example", "DC", self_select=True)
    world.diff_registrant("99001")
    world.diff_client("99002")
    world.lobbyist("L-200", "person:p200", "Example, Pat Q.", "99001", "99002")

    con = world.run()
    sep = {r["role"]: r for r in rows(con, "SELECT * FROM hl_role_separation")}
    assert sep["client"]["included_in_org_reconciliation"] is True
    assert sep["registrant"]["included_in_org_reconciliation"] is True
    assert sep["individual_lobbyist"]["included_in_org_reconciliation"] is False
    assert sep["individual_lobbyist"]["scoped_profiles"] == 0
    assert sep["individual_lobbyist"]["excluded_individual_lobbyist_edges"] >= 3
    assert sep["individual_lobbyist"]["excluded_distinct_lobbyists"] == 2

    # Self-filer link for person-named registrant 99001 is held, never proposed.
    self_99002, = rows(con, "SELECT decision FROM hl_links WHERE left_identifier = '99002' AND link_kind = 'self_filer'")
    assert self_99002["decision"] == "held_registrant_named_as_person"
    assert decision(con, "lda_registrant", "99001")["named_as_own_lobbyist"] is True
    assert not rows(con, "SELECT 1 FROM hl_proposed_judgements WHERE left_source_identifier = '99002'")

    # Positive control: org self-filer 134214 / 26650 is still proposed E2.
    prop_nab, = rows(con, "SELECT * FROM hl_proposed_judgements WHERE left_source_identifier = '134214'")
    assert (prop_nab["right_source_identifier"], prop_nab["evidence_grade"], prop_nab["audience"]) == (
        "26650", "E2", "internal_evidence_only"
    )
    assert len(prop_nab["evidence_locators"]) >= 2

    # Zero person:* or lda_lobbyist anywhere in public tables or org decision tables.
    for table in ("hl_decisions", "hl_public_decisions", "hl_links", "hl_public_links", "hl_public_hearing_org_links"):
        for row in rows(con, f"SELECT * FROM {table}"):
            for col, val in row.items():
                assert not _extract_matches(_PERSON_ID_RE, val), f"{table}.{col} leaked person ID: {val!r}"
                assert val != "lda_lobbyist", f"{table}.{col} leaked lda_lobbyist"


def test_accepted_edge_opens_reopenable_evidence_and_respects_public_audience(world: HearingWorld) -> None:
    """Accepted publishable edges carry reopenable locators; internal_evidence_only orgs & negatives never leak publicly."""
    # 1. Accepted publishable hearing org link (already_owned in linked/entity-identifiers).
    world.identifier("lda_client", "174940", "org:nab")

    # 2. Internal-only org matched by exact name + state (must stay invisible in public views!).
    world.organization("org:secret_name", "PRIVATE TRUST INSTITUTE", state="NY", audience="internal_evidence_only", anchor=("sam", "SECRETNAME01"))
    world.client("60001", "70175", "PRIVATE TRUST INSTITUTE", "NY")
    world.diff_client("60001")

    # 3. Internal-only org that OWNS an LDA identifier (must be redacted in public views!).
    world.organization("org:secret_owner", "INTERNAL OWNED ENTITY", state="VA", audience="internal_evidence_only", anchor=("sam", "SECRETOWN001"))
    world.client("60002", "70175", "INTERNAL OWNED ENTITY", "VA")
    world.identifier("lda_client", "60002", "org:secret_owner")
    world.diff_client("60002")

    # 4. Internal-only hearing relationship must never enter hl_hearing_orgs or public hearing links.
    world.organization("org:secret_hear", "SECRET HEARING GROUP", state="DC", audience="internal_evidence_only",
                       hearing_witness_key="wit-sec1", hearing_audience="internal_evidence_only")
    world.client("60003", "70175", "SECRET HEARING GROUP", "DC")
    world.diff_client("60003")

    # 5. Internal negative judgement rejects a match internally and never leaks into public links.
    world.negative(("lda_client", "129527"), ("sam", "LOLXXXXXXXXX"), audience="internal_evidence_only")

    con = world.run()

    # Accepted publishable link for 174940 -> org:nab opens reopenable evidence locators.
    pub_links = rows(con, "SELECT * FROM hl_public_links")
    assert len(pub_links) == 1
    acc = pub_links[0]
    assert (acc["left_identifier"], acc["target_org_id"], acc["decision"], acc["audience"]) == (
        "174940", "org:nab", "accepted", "publishable"
    )
    assert any("spicy-regs:lobbying_clients@sha256:" in loc for loc in acc["evidence_locators"])
    assert any("spicy-regs:lobbying_filings@sha256:" in loc for loc in acc["evidence_locators"])
    assert any("spicyentities:entity-identifiers@sha256:" in loc for loc in acc["evidence_locators"])
    assert any("spicyentities:organizations@sha256:" in loc for loc in acc["evidence_locators"])
    # Redundant existing_org review row for 174940 -> org:nab is suppressed once accepted.
    assert len(rows(con, "SELECT * FROM hl_links WHERE left_identifier = '174940' AND target_org_id = 'org:nab'")) == 1

    # Public hearing org link for 174940 -> org:nab carries BOTH hearing and lobbying reopenable locators,
    # and unreviewed name-only hearing links (such as 22110/129527 -> org:lol) MUST NOT enter hl_public_hearing_org_links.
    all_pub_hearing = rows(con, "SELECT * FROM hl_public_hearing_org_links")
    assert len(all_pub_hearing) == 1
    pub_h_nab = all_pub_hearing[0]
    assert (pub_h_nab["hearing_org_id"], pub_h_nab["source_identifier"], pub_h_nab["link_status"], pub_h_nab["link_decision"]) == (
        "org:nab", "174940", "accepted", "accepted"
    )
    assert any("congressional-tech:witnesses@sha256:" in loc for loc in pub_h_nab["evidence_locators"])
    assert any("spicy-regs:lobbying_clients@sha256:" in loc for loc in pub_h_nab["evidence_locators"])

    # W-3: Confirm _verify_invariants fails loudly if a non-accepted row is injected into hl_public_hearing_org_links.
    con.execute("""INSERT INTO hl_public_hearing_org_links
        SELECT hearing_link_id, hearing_org_id, hearing_org_name, hearing_org_kind, hearing_org_state,
               hearing_anchor_system, hearing_anchor_identifier, in_focus_subcohort,
               witness_appearances, first_hearing_date, last_hearing_date,
               decision_id, source_system, source_identifier, role, cohort,
               profile_name, profile_state, in_retained, filings, amendments,
               first_filing_year, last_filing_year, first_posted, last_posted,
               link_id, link_kind, link_decision, link_status,
               'publishable' AS audience, evidence_locators
        FROM hl_hearing_org_links WHERE link_status = 'review_required' LIMIT 1""")
    with pytest.raises(ValueError, match="Public hearing-link violation"):
        hl._verify_invariants(con, assert_disjoint_from_comments=False)
    con.execute("DELETE FROM hl_public_hearing_org_links WHERE link_status <> 'accepted'")

    # Internal-only orgs NEVER appear in ANY hl_public_* table (not even in evidence_locators!).
    secret_ids = {"org:secret_name", "org:secret_owner", "org:secret_hear"}
    for pub_table in ("hl_public_decisions", "hl_public_links", "hl_public_hearing_org_links"):
        for row in rows(con, f"SELECT * FROM {pub_table}"):
            for col, val in row.items():
                found = _extract_matches(_ORG_ID_RE, val)
                assert not (found & secret_ids), f"{pub_table}.{col} leaked internal org ID: {found & secret_ids}"

    # Verify exact public redaction behavior on 60001 and 60002.
    pub_60001 = decision(con, "lda_client", "60001", public=True)
    assert (pub_60001["outcome"], pub_60001["public_review_links"], pub_60001["public_held_links"]) == (
        "unassigned_no_anchor", 0, 0
    )
    pub_60002 = decision(con, "lda_client", "60002", public=True)
    assert (pub_60002["outcome"], pub_60002["owner_org_id"], pub_60002["public_accepted_links"]) == (
        "withheld_internal_audience", None, 0
    )
    # Meanwhile internal tables still see org:secret_owner and the prior negative on 129527.
    int_60002 = decision(con, "lda_client", "60002", public=False)
    assert (int_60002["outcome"], int_60002["owner_org_id"], int_60002["owner_org_audience"]) == (
        "already_owned", "org:secret_owner", "internal_evidence_only"
    )
    neg_129527, = rows(con, "SELECT decision, prior_judgement_id FROM hl_links WHERE left_identifier = '129527' AND target_org_id = 'org:lol'")
    assert neg_129527 == {"decision": "rejected_prior_negative", "prior_judgement_id": "jdg-129527-LOLXXXXXXXXX"}
    assert not rows(con, "SELECT 1 FROM hl_public_hearing_org_links WHERE source_identifier = '129527'")


def test_difference_cohort_explains_later_additions_missing_records_and_enforces_disjointness() -> None:
    """Reproduces the 9+1 difference structure (8 later clients + 1 missing client + 1 later registrant) and enforces disjointness."""
    w = HearingWorld()
    w.registrant("48827", "OGR", "DC")
    w.registrant("401111517", "AVAILITY, L.L.C.", "FL", versions=(LATER,))
    w.organization("org:avail", "AVAILITY, L.L.C.", state="FL", anchor=("sam", "AVAIL0000001"))

    # 8 later-version clients + 1 missing client (73382) + 1 later-version registrant (401111517).
    w.diff_client("73382")
    for cid in ("76384", "76385", "76386", "76387", "76388", "76390", "76395"):
        w.client(cid, "48827", f"CLIENT {cid}", "TX", versions=(LATER,))
        w.diff_client(cid)
    w.client("76389", "401111517", "AVAILITY, L.L.C.", "FL", self_select=True, versions=(LATER,))
    w.diff_client("76389")
    w.diff_registrant("401111517")
    w.comment_delta("client", "76383")
    w.comment_delta("registrant", "401111510")

    con = w.run(hearing_mode="difference_only")
    diff_rows = rows(con, "SELECT * FROM hl_difference_cohort ORDER BY source_system, source_identifier")
    assert len(diff_rows) == 10
    by_key = {(r["source_system"], r["source_identifier"]): r for r in diff_rows}

    # Missing client 73382 -> missing_from_all_pinned_versions / held_no_source_record.
    c73382 = by_key[("lda_client", "73382")]
    assert (c73382["difference_classification"], c73382["outcome"], c73382["in_any_pinned_version"]) == (
        "missing_from_all_pinned_versions", "held_no_source_record", False
    )
    assert len(c73382["evidence_locators"]) == 1

    # Later self-filed pair 76389 / 401111517 -> held_source_version, self_filer held_source_version (NOT proposed!).
    c76389 = by_key[("lda_client", "76389")]
    r401111517 = by_key[("lda_registrant", "401111517")]
    assert (c76389["difference_classification"], c76389["outcome"], c76389["self_filer_link_decision"]) == (
        "later_source_version_addition", "held_source_version", "held_source_version"
    )
    assert (r401111517["difference_classification"], r401111517["outcome"], r401111517["self_filer_link_decision"]) == (
        "later_source_version_addition", "held_source_version", "held_source_version"
    )
    assert "org:avail:review_name_state:publishable" in c76389["existing_org_leads"]
    assert rows(con, "SELECT * FROM hl_proposed_judgements") == []

    # Population separation check passes with zero overlap, and refuses if overlap is injected.
    summ = hl.summary(con)
    assert summ["population_separation"]["client"]["disjoint"] is True
    assert summ["population_separation"]["registrant"]["disjoint"] is True

    overlapping = copy.deepcopy(w)
    overlapping.comment_delta("client", "76389")
    with pytest.raises(ValueError, match="Population-separation violation"):
        overlapping.run(hearing_mode="difference_only")


def test_replay_consistency_and_input_order_independence(world: HearingWorld, tmp_path: Path) -> None:
    """Replaying with identical or reversed input row order produces byte-identical CSV SHA-256 digests."""
    first = hl.export(world.run(), tmp_path / "run1")
    world.rows = {name: list(reversed(table)) for name, table in world.rows.items()}
    second = hl.export(world.run(), tmp_path / "run2")
    assert first == second
    assert set(first) == set(hl.OUTPUTS)
    for name in hl.OUTPUTS:
        assert (tmp_path / "run1" / f"{name}.parquet").is_file()


def test_zero_ledger_mutation_and_zero_unissued_org_ids(world: HearingWorld, monkeypatch: pytest.MonkeyPatch) -> None:
    """Never imports ledger, never emits unissued org IDs, and refuses if LDA becomes once_per_entity."""
    import ast
    import sys

    tree = ast.parse(Path(hl.__file__).read_text(encoding="utf-8"))
    imported: set[str] = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            imported.update(alias.name for alias in node.names)
        elif isinstance(node, ast.ImportFrom):
            mod = node.module or ""
            imported.add(mod)
            imported.update(f"{mod}.{alias.name}" for alias in node.names)
    assert not any("ledger" in name for name in imported), f"hearing_lobbying must not import ledger: {imported}"

    ledger_before = "spicyentities.ledger" in sys.modules
    con = world.run()
    assert ("spicyentities.ledger" in sys.modules) == ledger_before
    known_orgs = {r["org_id"] for r in world.rows["in_organizations"]}
    for output in hl.OUTPUTS:
        for row in rows(con, f"SELECT * FROM hl_{output}"):
            for col, val in row.items():
                found = _extract_matches(_ORG_ID_RE, val)
                assert not (found - known_orgs), f"hl_{output}.{col} emitted unissued org IDs: {found - known_orgs}"
                assert val != "spicyentities_org", f"hl_{output}.{col} emitted fabricated scheme"

    monkeypatch.setattr(lp, "system_multiplicity", lambda system: "once_per_entity")
    with pytest.raises(ValueError, match="no longer applies"):
        world.run()


def _write_csv(path: Path, fieldnames: list[str], data: list[dict[str, Any]]) -> dict[str, str]:
    with path.open("w", newline="", encoding="utf-8") as fh:
        w = csv.DictWriter(fh, fieldnames=fieldnames)
        w.writeheader()
        w.writerows(data)
    return {"path": str(path), "sha256": sha256_file(path)}


def _write_parquet(path: Path, schema: list[tuple[str, pa.DataType]], data: list[dict[str, Any]]) -> dict[str, str]:
    pq.write_table(pa.Table.from_pylist(data, schema=pa.schema(schema)), path)
    return {"path": str(path), "sha256": sha256_file(path)}


def _make_disk_inputs(tmp_path: Path) -> tuple[dict[str, Any], dict[str, dict[str, str]]]:
    """Build a complete self-contained on-disk pinned inputs package for end-to-end load_inputs/run/replay tests."""
    tmp_path.mkdir(parents=True, exist_ok=True)
    diff_c = _write_csv(
        tmp_path / "additional-client-ids.csv",
        ["client_id", "earliest", "latest", "filing_records"],
        [{"client_id": "73382", "earliest": 2026, "latest": 2026, "filing_records": 1},
         {"client_id": "76389", "earliest": 2026, "latest": 2026, "filing_records": 1}],
    )
    diff_r = _write_csv(
        tmp_path / "additional-registrant-ids.csv",
        ["registrant_id", "earliest", "latest", "filing_records"],
        [{"registrant_id": "401111517", "earliest": 2026, "latest": 2026, "filing_records": 1}],
    )
    comment_d = _write_csv(
        tmp_path / "comment-profile-delta.csv",
        ["channel", "ref"],
        [{"channel": "client", "ref": "76383"}, {"channel": "registrant", "ref": "401111510"}],
    )
    focus_csv = _write_csv(
        tmp_path / "witness-org-recipients.csv",
        ["org_id", "canonical_name", "uei"],
        [{"org_id": "org:nab", "canonical_name": "NATIONAL ASSOCIATION OF BROADCASTERS", "uei": "NAB000000001"}],
    )

    ret_dir, lat_dir = tmp_path / "ret", tmp_path / "lat"
    ret_dir.mkdir()
    lat_dir.mkdir()
    cli_schema = [
        ("client_id", S), ("registrant_id", S), ("registrant_client_number", S), ("name", S), ("state", S),
        ("client_self_select", B), ("client_government_entity", B), ("effective_date", D),
        ("captured_at", TS), ("captured_filing_uuid", S), ("source_sha256", S),
    ]
    reg_schema = [
        ("registrant_id", S), ("name", S), ("state", S), ("captured_at", TS),
        ("captured_filing_uuid", S), ("source_sha256", S),
    ]
    fil_schema = SCHEMAS["in_filings"]

    ret_clients = _write_parquet(ret_dir / "lobbying_clients.parquet", cli_schema, [
        {"client_id": "134214", "registrant_id": "26650", "registrant_client_number": "1",
         "name": "NATIONAL ASSOCIATION OF BROADCASTERS", "state": "DC", "client_self_select": True,
         "client_government_entity": False, "effective_date": date(2020, 1, 1),
         "captured_at": datetime(2026, 12, 4, 19, 0, 0), "captured_filing_uuid": "f-nab-1", "source_sha256": "sha256:aaa"},
    ])
    ret_regs = _write_parquet(ret_dir / "lobbying_registrants.parquet", reg_schema, [
        {"registrant_id": "26650", "name": "NATIONAL ASSOCIATION OF BROADCASTERS", "state": "DC",
         "captured_at": datetime(2026, 12, 4, 19, 0, 0), "captured_filing_uuid": "f-nab-1", "source_sha256": "sha256:aaa"},
    ])
    ret_fils = _write_parquet(ret_dir / "lobbying_filings.parquet", fil_schema, [
        {"filing_uuid": "f-nab-1", "filing_type_display": "3rd Quarter - Report", "filing_year": 2026,
         "dt_posted": datetime(2026, 10, 15, 12, 0, tzinfo=UTC), "registrant_id": "26650",
         "registrant_name": "NATIONAL ASSOCIATION OF BROADCASTERS", "client_id": "134214",
         "client_name": "NATIONAL ASSOCIATION OF BROADCASTERS", "termination_date": None},
    ])
    lat_clients = _write_parquet(lat_dir / "lobbying_clients.parquet", cli_schema, [
        {"client_id": "134214", "registrant_id": "26650", "registrant_client_number": "1",
         "name": "NATIONAL ASSOCIATION OF BROADCASTERS", "state": "DC", "client_self_select": True,
         "client_government_entity": False, "effective_date": date(2020, 1, 1),
         "captured_at": datetime(2026, 12, 4, 19, 0, 0), "captured_filing_uuid": "f-nab-1", "source_sha256": "sha256:aaa"},
        {"client_id": "76389", "registrant_id": "401111517", "registrant_client_number": "1",
         "name": "AVAILITY, L.L.C.", "state": "FL", "client_self_select": True,
         "client_government_entity": False, "effective_date": date(2026, 11, 6),
         "captured_at": datetime(2026, 12, 12, 19, 9, 6), "captured_filing_uuid": "f-av-1", "source_sha256": "sha256:bbb"},
    ])
    lat_regs = _write_parquet(lat_dir / "lobbying_registrants.parquet", reg_schema, [
        {"registrant_id": "26650", "name": "NATIONAL ASSOCIATION OF BROADCASTERS", "state": "DC",
         "captured_at": datetime(2026, 12, 4, 19, 0, 0), "captured_filing_uuid": "f-nab-1", "source_sha256": "sha256:aaa"},
        {"registrant_id": "401111517", "name": "AVAILITY, L.L.C.", "state": "FL",
         "captured_at": datetime(2026, 12, 12, 19, 9, 6), "captured_filing_uuid": "f-av-1", "source_sha256": "sha256:bbb"},
    ])

    cat_dir = tmp_path / "cat"
    cat_dir.mkdir()
    cat_tables: dict[str, dict[str, str]] = {}
    cat_data: dict[str, tuple[str, list[dict[str, Any]]]] = {
        "in_claims": ("source/bundle-identifier-claims", [
            {"claim_id": "clm-134214", "source_system": "lda_client", "source_identifier": "134214",
             "entity_kind": "organization", "claim_source": "ret", "upstream_status": None, "source_sha256": "b"},
            {"claim_id": "clm-26650", "source_system": "lda_registrant", "source_identifier": "26650",
             "entity_kind": "organization", "claim_source": "ret", "upstream_status": None, "source_sha256": "b"},
        ]),
        "in_identifiers": ("linked/entity-identifiers", [
            {"entity_kind": "organization", "source_system": "sam", "source_identifier": "NAB000000001",
             "person_id": None, "org_id": "org:nab", "is_primary": True, "valid_from": None, "valid_through": None},
        ]),
        "in_organizations": ("linked/organizations", [
            {"org_id": "org:nab", "canonical_name": "NATIONAL ASSOCIATION OF BROADCASTERS",
             "org_kind": "sam_registrant", "state": "DC", "status": "active", "audience": "publishable"},
        ]),
        "in_labels": ("linked/entity-labels", [
            {"entity_id": "org:nab", "label_kind": "canonical", "label": "NATIONAL ASSOCIATION OF BROADCASTERS",
             "entity_kind": "organization", "valid_from": None, "valid_through": None},
        ]),
        "in_judgements": ("linked/entity-judgements", []),
        "in_review_queue": ("linked/review-queue", []),
        "in_relationships": ("linked/entity-relationships", [
            {"relationship_id": "rel-w1", "relationship_key": "ct_witness_appearance:wit1|testified_representing|sam:NAB000000001",
             "relationship_type": "testified_representing", "subject_system": "ct_witness_appearance",
             "subject_identifier": "wit1", "object_system": "sam", "object_identifier": "NAB000000001",
             "valid_from": date(2025, 3, 1), "valid_through": date(2025, 3, 1), "role_detail": "CEO",
             "evidence_locator": 'congressional-tech:witnesses@sha256:wit1sha#{"witness_key":"wit1"}',
             "audience": "publishable"},
        ]),
        "in_projected_relationships": ("answers/projected-relationships", [
            {"relationship_key": "ct_witness_appearance:wit1|testified_representing|sam:NAB000000001",
             "relationship_type": "testified_representing", "subject_identifier": "wit1",
             "object_entity_id": "org:nab", "valid_from": date(2025, 3, 1),
             "valid_through": date(2025, 3, 1), "audience": "publishable"},
        ]),
    }
    for view_name, (ds_name, data) in cat_data.items():
        p = cat_dir / f"{view_name}.parquet"
        entry = _write_parquet(p, SCHEMAS[view_name], data)
        entry["dataset"] = ds_name
        cat_tables[view_name] = entry

    inputs = {
        "ticket": "ss-3o5f",
        "difference_scope": {
            "additional_clients": diff_c,
            "additional_registrants": diff_r,
            "comment_delta": comment_d,
        },
        "hearing_scope": {
            "topic": "test-hearing-topic",
            "mode": "csv",
            "match_mode": "exact",
            "orgs_csv": focus_csv,
        },
        "lda_versions": [
            {"version": RETAINED, "retained": True, "clients": ret_clients, "registrants": ret_regs, "filings": ret_fils},
            {"version": LATER, "retained": False, "clients": lat_clients, "registrants": lat_regs},
        ],
        "release": {
            "id": "urn:spicyentities:release:test:v1",
            "lock_sha256": "lock" + "0" * 60,
            "catalog": str(cat_dir),
            "as_of": AS_OF,
        },
    }
    return inputs, cat_tables


def test_disk_run_replay_and_tampering_refusals(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """End-to-end disk run + replay produces identical CSV digests; tampering, statutory-wall, and bad as_of refuse."""
    inputs, cat_tables = _make_disk_inputs(tmp_path)
    monkeypatch.setattr(hl, "_catalog_release_tables", lambda catalog_dir, lock, rel: (cat_tables, AS_OF))

    rep = hl.replay(inputs, tmp_path / "out1", tmp_path / "out2", traces=[("lda_client", "76389")])
    assert rep["deterministic"] is True
    assert set(rep["outputs_csv_sha256"]) == set(hl.OUTPUTS)
    summ = json.loads((tmp_path / "out1/summary.json").read_text(encoding="utf-8"))
    assert summ["summary"]["difference_cohort"]["total"] == 3
    assert "lda_client:76389" in summ["traces"]

    # Digest-pin tampering on difference CSV refuses immediately.
    bad_csv = copy.deepcopy(inputs)
    Path(bad_csv["difference_scope"]["additional_clients"]["path"]).write_text("client_id,earliest,latest,filing_records\n", encoding="utf-8")
    with pytest.raises(ValueError, match="differs from its pin"):
        hl.run(bad_csv, tmp_path / "out_bad_csv")

    # Restore valid inputs to test statutory wall and as_of mismatch.
    inputs2, cat_tables2 = _make_disk_inputs(tmp_path / "clean")
    monkeypatch.setattr(hl, "_catalog_release_tables", lambda catalog_dir, lock, rel: (cat_tables2, AS_OF))

    # Statutory wall: FEC contributions table refused.
    fec_file = tmp_path / "clean" / "fec_contributions.parquet"
    fec_file.write_bytes(b"not-allowed")
    bad_wall = copy.deepcopy(inputs2)
    bad_wall["lda_versions"][0]["filings"] = {"path": str(fec_file), "sha256": sha256_file(fec_file)}
    with pytest.raises(ValueError, match="Statutory wall"):
        hl.run(bad_wall, tmp_path / "out_bad_wall")

    # Mismatched release.as_of refuses.
    bad_as_of = copy.deepcopy(inputs2)
    bad_as_of["release"]["as_of"] = "2025-01-01"
    with pytest.raises(ValueError, match="differs from the verified catalog's observedAt date"):
        hl.run(bad_as_of, tmp_path / "out_bad_asof")

    # Never imported ledger during any run.
    assert "spicyentities.ledger" not in sys.modules or not hasattr(hl, "ledger")


def test_decision_id_reused_across_populations_and_negated_ownership_rejected(world: HearingWorld) -> None:
    """Decision IDs match lobbying_profiles by (source_system, source_identifier); negated ownership is never accepted."""
    # Negated ownership: org:nab owns 174940 in in_identifiers, but an active negative contradicts it.
    world.identifier("lda_client", "174940", "org:nab")
    world.negative(("lda_client", "174940"), ("sam", "NABXXXXXXXXX"), audience="internal_evidence_only")
    # Publishable + internal_evidence_only orgs sharing one exact name: internal org never leaks, publishable stays held.
    world.organization("org:twin_pub", "TWIN WATERS ALLIANCE", state="OR", audience="publishable", anchor=("sam", "TWINPUB00001"))
    world.organization("org:twin_int", "TWIN WATERS ALLIANCE", state="OR", audience="internal_evidence_only", anchor=("sam", "TWININT00001"))
    world.client("61001", "70175", "TWIN WATERS ALLIANCE", "OR")
    world.diff_client("61001")

    con = world.run()

    # Exact decision_id parity between lp_decisions (core rule) and hl_decisions (hearing population).
    lp_id, = rows(con, "SELECT decision_id FROM lp_decisions WHERE source_system = 'lda_client' AND source_identifier = '174940'")
    hl_id, = rows(con, "SELECT decision_id FROM hl_decisions WHERE source_system = 'lda_client' AND source_identifier = '174940'")
    assert lp_id == hl_id

    # Negated ownership is rejected internally and absent from hl_public_links / hl_public_decisions.owner_org_id.
    acc_row, = rows(con, "SELECT decision, prior_judgement_id FROM hl_links WHERE link_kind = 'accepted_identifier' AND left_identifier = '174940'")
    assert acc_row == {"decision": "rejected_prior_negative", "prior_judgement_id": "jdg-174940-NABXXXXXXXXX"}
    assert rows(con, "SELECT * FROM hl_public_links") == []
    pub_174940 = decision(con, "lda_client", "174940", public=True)
    assert pub_174940["owner_org_id"] is None and pub_174940["outcome"] == "unassigned_no_anchor"

    # Twin org: internal org never leaks into public views, and publishable twin stays held (never auto-accepted).
    pub_61001 = decision(con, "lda_client", "61001", public=True)
    assert (pub_61001["outcome"], pub_61001["public_accepted_links"], pub_61001["public_held_links"]) == (
        "existing_org_ambiguous", 0, 1
    )
    for pub_table in ("hl_public_decisions", "hl_public_links", "hl_public_hearing_org_links"):
        for row in rows(con, f"SELECT * FROM {pub_table}"):
            for val in row.values():
                assert "org:twin_int" not in str(val)

    # A mismatching comment_profile_check fails closed instead of silently recording False.
    with pytest.raises(ValueError, match="Population-separation mismatch"):
        hl.summary(
            con,
            comment_profile_check={"client": {"atlas": 999, "overlap": 0}, "registrant": {"atlas": 0, "overlap": 0}},
        )


def test_discrepancy_holds_exclude_challenged_filing_from_public_views(world: HearingWorld) -> None:
    """Explicit discrepancy holds exclude challenged (including middle) filings across all public views."""
    world.identifier("lda_client", "174940", "org:nab")
    world.organization("org:clean", "CLEAN ORG", state="VA", audience="publishable", anchor=("sam", "CLEANORG0001"))
    world.client("222001", "70175", "CLEAN ORG", "VA")
    world.filing("f-1-early", "70175", "222001", posted="2024-01-10", client_name="CLEAN ORG", registrant_name="R")
    world.filing("f-2-mid", "70175", "222001", posted="2024-06-10", client_name="CLEAN ORG", registrant_name="R")
    world.filing("f-3-late", "70175", "222001", posted="2024-12-10", client_name="CLEAN ORG", registrant_name="R")
    world.identifier("lda_client", "222001", "org:clean")
    world.diff_client("222001")
    world.organization("org:ok", "STILL PUBLIC ORG", state="MD", audience="publishable", anchor=("sam", "STILLPUB0001"))
    world.client("222003", "70175", "STILL PUBLIC ORG", "MD")
    world.filing("f-ok-222003", "70175", "222003", client_name="STILL PUBLIC ORG", registrant_name="R")
    world.identifier("lda_client", "222003", "org:ok")
    world.diff_client("222003")
    world.organization("org:lead", "LEAD ONLY ORG", state="NY", audience="publishable", anchor=("sam", "LEADONLY0001"))
    world.client("222002", "70175", "LEAD ONLY ORG", "NY")
    world.diff_client("222002")

    con = world.run()
    f_nab = rows(con, "SELECT first_filing_uuid FROM hl_decisions WHERE source_identifier = '174940'")[0]["first_filing_uuid"]
    assert {r["left_identifier"] for r in rows(con, "SELECT left_identifier FROM hl_public_links")} == {
        "174940", "222001", "222003"
    }

    hold_schema = pa.schema([
        ("pid", pa.int64()), ("filing_uuid", pa.string()), ("entry_index", pa.int64()),
        ("mapping_judgement_id", pa.string()), ("discrepancy_kind", pa.string()),
        ("recommended_action", pa.string()), ("recommended_target_org_id", pa.string()),
        ("rationale", pa.string()), ("evidence_locator", pa.string()),
    ])

    def set_holds(items: list[dict[str, Any]]) -> None:
        con.register("_test_holds_tbl", pa.Table.from_pylist(items, schema=hold_schema))
        con.execute("CREATE OR REPLACE TEMP VIEW in_discrepancy_holds AS SELECT * FROM _test_holds_tbl")
        hl._build_hearing_tables(con, as_of=AS_OF)
        hl._verify_invariants(con, assert_disjoint_from_comments=False)

    # Empty/whitespace filing_uuid must be a no-op (never wipes unrelated public links).
    set_holds([{
        "pid": 99, "filing_uuid": "", "entry_index": 0, "mapping_judgement_id": None,
        "discrepancy_kind": "wrong_affiliate_geography", "recommended_action": "hold",
        "recommended_target_org_id": None, "rationale": "Blank uuid", "evidence_locator": None,
    }, {
        "pid": 100, "filing_uuid": "   ", "entry_index": 0, "mapping_judgement_id": None,
        "discrepancy_kind": "wrong_affiliate_geography", "recommended_action": "hold",
        "recommended_target_org_id": None, "rationale": "Whitespace uuid", "evidence_locator": None,
    }])
    assert {r["left_identifier"] for r in rows(con, "SELECT left_identifier FROM hl_public_links")} == {
        "174940", "222001", "222003"
    }

    # Holding f_nab AND middle filing f-2-mid excludes both across ALL 3 public tables while keeping 222003.
    set_holds([
        {
            "pid": 1, "filing_uuid": f_nab, "entry_index": 0, "mapping_judgement_id": None,
            "discrepancy_kind": "wrong_affiliate_geography",
            "recommended_action": "hold_wrong_affiliate_and_reopen_filing",
            "recommended_target_org_id": None, "rationale": "Test hold", "evidence_locator": None,
        },
        {
            "pid": 2, "filing_uuid": "f-2-mid", "entry_index": 0, "mapping_judgement_id": None,
            "discrepancy_kind": "legal_form_state_mismatch",
            "recommended_action": "hold_legal_form_state_verification",
            "recommended_target_org_id": None, "rationale": "Middle filing hold", "evidence_locator": None,
        },
    ])
    assert {r["left_identifier"] for r in rows(con, "SELECT left_identifier FROM hl_public_links")} == {"222003"}
    assert {r["source_identifier"] for r in rows(con, "SELECT source_identifier FROM hl_public_hearing_org_links")} <= {"222003"}
    for held_id in ("174940", "222001"):
        pub_dec = decision(con, "lda_client", held_id, public=True)
        assert pub_dec["outcome"] == "held_identity_discrepancy"
        assert pub_dec["owner_org_id"] is None
        assert (pub_dec["public_accepted_links"], pub_dec["public_review_links"], pub_dec["public_held_links"]) == (0, 0, 0)
    assert decision(con, "lda_client", "222003", public=True)["owner_org_id"] == "org:ok"

    # Tampered public decision exposing owner_org_id on a held profile fails _verify_invariants.
    con.execute(
        "CREATE OR REPLACE TEMP TABLE hl_public_decisions AS SELECT * REPLACE "
        "(CASE WHEN source_identifier = '174940' THEN 'org:nab' ELSE owner_org_id END AS owner_org_id) "
        "FROM hl_public_decisions"
    )
    with pytest.raises(ValueError, match="Discrepancy-hold leak"):
        hl._verify_invariants(con, assert_disjoint_from_comments=False)

    # Restore clean public decisions, then verify tampered grade on existing_org fails closed.
    hl._build_hearing_tables(con, as_of=AS_OF)
    con.execute(
        "CREATE OR REPLACE TEMP TABLE hl_links AS SELECT * REPLACE "
        "(CASE WHEN link_kind = 'existing_org' THEN 'E3' ELSE evidence_grade END AS evidence_grade) FROM hl_links"
    )
    assert rows(con, "SELECT 1 FROM hl_links WHERE link_kind = 'existing_org'")
    with pytest.raises(ValueError, match="Disallowed lobbying merge basis"):
        hl._verify_invariants(con, assert_disjoint_from_comments=False)


def test_client_discrepancy_hold_preserves_external_registrant_and_holds_self_filer(world: HearingWorld) -> None:
    """Holding one client's filing must NOT suppress an external lobbying firm's own public identity
    across its unrelated clients, while a self-filer hold or explicit registrant hold still fails closed."""
    world.organization("org:firm", "EXTERNAL LOBBY FIRM LLC", state="DC", audience="publishable", anchor=("sam", "EXTFIRM00001"))
    world.identifier("lda_registrant", "70175", "org:firm")
    world.diff_registrant("70175")

    world.organization("org:badcli", "BAD CLIENT INC", state="VA", audience="publishable", anchor=("sam", "BADCLI000001"))
    world.client("223001", "70175", "BAD CLIENT INC", "VA", self_select=False)
    world.filing("f-bad-cli-first", "70175", "223001", posted="2020-01-10", client_name="BAD CLIENT INC", registrant_name="EXTERNAL LOBBY FIRM LLC")
    world.identifier("lda_client", "223001", "org:badcli")
    world.diff_client("223001")

    world.organization("org:goodcli", "GOOD CLIENT INC", state="MD", audience="publishable", anchor=("sam", "GOODCLI00001"))
    world.client("223002", "70175", "GOOD CLIENT INC", "MD", self_select=False)
    world.filing("f-good-cli", "70175", "223002", posted="2024-05-10", client_name="GOOD CLIENT INC", registrant_name="EXTERNAL LOBBY FIRM LLC")
    world.identifier("lda_client", "223002", "org:goodcli")
    world.diff_client("223002")

    # Self-filer pair: holding its filing MUST hold both lda_client and lda_registrant.
    world.organization("org:selfco", "SELF FILER CORP", state="NY", audience="publishable", anchor=("sam", "SELFCORP0001"))
    world.registrant("70199", "SELF FILER CORP", "NY")
    world.client("223099", "70199", "SELF FILER CORP", "NY", self_select=True)
    world.filing("f-self-held", "70199", "223099", posted="2024-06-01", client_name="SELF FILER CORP", registrant_name="SELF FILER CORP")
    world.identifier("lda_client", "223099", "org:selfco")
    world.identifier("lda_registrant", "70199", "org:selfco")
    world.diff_client("223099")
    world.diff_registrant("70199")

    con = world.run()
    # Baseline: firm 70175, both clients, and both sides of self-filer 223099/70199 are public.
    assert {(r["left_system"], r["left_identifier"]) for r in rows(con, "SELECT left_system, left_identifier FROM hl_public_links")} == {
        ("lda_registrant", "70175"), ("lda_client", "223001"), ("lda_client", "223002"),
        ("lda_client", "223099"), ("lda_registrant", "70199"),
    }

    hold_schema = pa.schema([
        ("pid", pa.int64()), ("filing_uuid", pa.string()), ("entry_index", pa.int64()),
        ("mapping_judgement_id", pa.string()), ("discrepancy_kind", pa.string()),
        ("recommended_action", pa.string()), ("recommended_target_org_id", pa.string()),
        ("rationale", pa.string()), ("evidence_locator", pa.string()), ("source_system", pa.string()),
    ])

    def apply_holds(items: list[dict[str, Any]]) -> None:
        con.register("_test_scoped_holds", pa.Table.from_pylist(items, schema=hold_schema))
        con.execute("CREATE OR REPLACE TEMP VIEW in_discrepancy_holds AS SELECT * FROM _test_scoped_holds")
        hl._build_hearing_tables(con, as_of=AS_OF)
        hl._verify_invariants(con, assert_disjoint_from_comments=False)

    # Hold client 223001's filing (even though it is firm 70175's earliest filing!) AND self-filer 223099's filing.
    apply_holds([
        {
            "pid": 1, "filing_uuid": "f-bad-cli-first", "entry_index": 0, "mapping_judgement_id": None,
            "discrepancy_kind": "wrong_affiliate_geography", "recommended_action": "hold",
            "recommended_target_org_id": None, "rationale": "Client-only hold", "evidence_locator": None,
            "source_system": None,
        },
        {
            "pid": 2, "filing_uuid": "f-self-held", "entry_index": 0, "mapping_judgement_id": None,
            "discrepancy_kind": "wrong_affiliate_geography", "recommended_action": "hold",
            "recommended_target_org_id": None, "rationale": "Self-filer hold", "evidence_locator": None,
            "source_system": None,
        },
    ])
    assert {(r["left_system"], r["left_identifier"]) for r in rows(con, "SELECT left_system, left_identifier FROM hl_public_links")} == {
        ("lda_registrant", "70175"), ("lda_client", "223002"),
    }
    assert decision(con, "lda_registrant", "70175", public=True)["owner_org_id"] == "org:firm"
    assert decision(con, "lda_client", "223002", public=True)["owner_org_id"] == "org:goodcli"
    for sys_name, ident in (("lda_client", "223001"), ("lda_client", "223099"), ("lda_registrant", "70199")):
        pub_dec = decision(con, sys_name, ident, public=True)
        assert pub_dec["outcome"] == "held_identity_discrepancy" and pub_dec["owner_org_id"] is None

    # Explicit source_system='lda_registrant' hold DOES suppress external registrant 70175 while keeping client 223002,
    # and uppercase 'LDA_REGISTRANT' normalizes cleanly; on a self-filer pair it symmetrically holds both sides!
    apply_holds([
        {
            "pid": 3, "filing_uuid": "f-bad-cli-first", "entry_index": 0, "mapping_judgement_id": None,
            "discrepancy_kind": "wrong_affiliate_geography", "recommended_action": "hold",
            "recommended_target_org_id": None, "rationale": "Explicit registrant hold", "evidence_locator": None,
            "source_system": "LDA_REGISTRANT",
        },
        {
            "pid": 4, "filing_uuid": "f-self-held", "entry_index": 0, "mapping_judgement_id": None,
            "discrepancy_kind": "wrong_affiliate_geography", "recommended_action": "hold",
            "recommended_target_org_id": None, "rationale": "Symmetric self-filer registrant hold", "evidence_locator": None,
            "source_system": "lda_registrant",
        },
    ])
    assert {(r["left_system"], r["left_identifier"]) for r in rows(con, "SELECT left_system, left_identifier FROM hl_public_links")} == {
        ("lda_client", "223001"), ("lda_client", "223002"),
    }
    assert decision(con, "lda_registrant", "70175", public=True)["outcome"] == "held_identity_discrepancy"
    assert decision(con, "lda_client", "223099", public=True)["outcome"] == "held_identity_discrepancy"
    assert decision(con, "lda_registrant", "70199", public=True)["outcome"] == "held_identity_discrepancy"

    # Invalid source_system values fail closed instead of silently dropping the hold.
    with pytest.raises(ValueError, match="Unsupported in_discrepancy_holds.source_system"):
        apply_holds([{
            "pid": 5, "filing_uuid": "f-bad-cli-first", "entry_index": 0, "mapping_judgement_id": None,
            "discrepancy_kind": "wrong_affiliate_geography", "recommended_action": "hold",
            "recommended_target_org_id": None, "rationale": "Bad system", "evidence_locator": None,
            "source_system": "client",
        }])


def test_disk_run_loads_pinned_discrepancy_holds(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """hearing_lobbying.run()/load_inputs() wire pinned discrepancy_holds CSV from disk."""
    inputs, cat_tables = _make_disk_inputs(tmp_path)
    monkeypatch.setattr(hl, "_catalog_release_tables", lambda catalog_dir, lock, rel: (cat_tables, AS_OF))
    holds_csv = tmp_path / "holds.csv"
    holds_csv.write_text(
        "pid,filing_uuid,entry_index,mapping_judgement_id,discrepancy_kind,recommended_action,recommended_target_org_id,rationale,evidence_locator\n"
        "1,f-nab-1,0,,wrong_affiliate_geography,hold_for_review,,Disk hold,\n",
        encoding="utf-8",
    )
    inputs["discrepancy_holds"] = {"path": str(holds_csv), "sha256": sha256_file(holds_csv)}
    res = hl.run(inputs, tmp_path / "out_holds")
    assert "discrepancy_holds" in res["inputs"]["files"]
    pub_decs = dict(
        duckdb.connect().execute(
            f"SELECT source_system || ':' || source_identifier, outcome "
            f"FROM '{tmp_path / 'out_holds' / 'public_decisions.parquet'}' "
            "WHERE source_identifier IN ('134214', '26650')"
        ).fetchall()
    )
    assert pub_decs == {
        "lda_client:134214": "held_identity_discrepancy",
        "lda_registrant:26650": "held_identity_discrepancy",
    }


