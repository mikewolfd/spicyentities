"""SAM registration reconciliation (ss-yfoh): one decision per UEI, comments and amounts kept apart, and a
replay that issues each proposal once on a scratch ledger and nothing on the shared one."""

from __future__ import annotations

import csv
import gzip
import json
import os
import sqlite3
from datetime import date
from hashlib import sha256
from pathlib import Path
from typing import Any

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from spicyentities import sam_reconcile
from spicyentities.ledger import head_path_for, issue, load_ledger
from spicyentities.sam_reconcile import (
    decide,
    file_sha256,
    identity_evidence,
    is_expired_as_of,
    load_inputs,
    main,
    recipient_role,
    reconcile,
    registration_row,
    registration_status,
    replay,
    reserved_identifiers,
    scan_originals,
    source_difference,
)

CLEAN, CAPTURED, DROPPED, SAME_NAME, OWNED, MISFIT, UNNAMED, CHILD, ABSENT, OTHER_STATE, ISSUED, RENAMED = (
    "AAAAAAAAAAA1", "BBBBBBBBBBB2", "CCCCCCCCCCC3", "DDDDDDDDDDD4", "EEEEEEEEEEE5", "ffffffffffff",
    "GGGGGGGGGGG7", "HHHHHHHHHHH8", "JJJJJJJJJJJ9", "KKKKKKKKKKK0", "LLLLLLLLLLL1", "MMMMMMMMMMM2")
PARENT = "PPPPPPPPPPP1"
PEER = {  # uei: (legal name, dba, state, structure code, first registered, expires)
    CLEAN: ("Clean Water Coalition Inc", None, "VT", "8H", "2010-03-01", "2027-01-15"),
    CAPTURED: ("National Tuber Council", "Tuber Council", "DC", "8H", "2018-07-27", "2027-04-07"),
    DROPPED: ("Prairie Gas Corporation", None, "AR", "2L", "2026-05-06", "2027-05-13"),
    SAME_NAME: ("Evergreen Academy, Inc.", None, "WA", "2L", "2012-02-02", "2027-02-02"),
    OWNED: ("Already Landed LLC", None, "TX", "2K", "2015-05-05", "2027-03-03"),
    MISFIT: ("Lowercase Value Co", None, "NY", "2L", "2011-01-01", "2027-01-01"),
    UNNAMED: ("  ", None, "NY", "2L", "2011-01-01", "2027-01-01"),
    CHILD: ("Subsidiary Works LLC", None, "OH", "2K", "2016-06-06", "2027-02-20"),
    OTHER_STATE: ("Harbor Health", None, "WA", "8H", "2009-09-09", "2027-01-20"),
    ISSUED: ("Ledger Anchor Co", None, "CA", "2L", "2014-04-04", "2027-02-14"),
    RENAMED: ("Old Name Associates", None, "PA", "2L", "2021-04-21", "2027-04-16"),
}
REVIEW = [*PEER, ABSENT]


def _write(path: Path, rows: list[dict[str, Any]], schema: dict[str, pa.DataType] | None = None) -> Path:
    fields = schema or {name: pa.string() for name in rows[0]}
    pq.write_table(pa.Table.from_pylist(rows, schema=pa.schema(list(fields.items()))), path)
    return path


def _original(path: Path, records: list[dict[str, str]], *, compress: bool = True,
              declared_total: int | None = None, truncate_trailing: bool = False) -> str:
    """One SAM extract in the publisher's pretty-printed shape, points of contact included."""
    total = len(records) if declared_total is None else declared_total
    body_text = json.dumps({"totalRecords": total, "entityData": [{
        "entityRegistration": {"samRegistered": "Yes", "ueiSAM": r["uei"], "legalBusinessName": r["name"],
                               "dbaName": None, "registrationStatus": r.get("status", "Active"),
                               "registrationDate": r["registered"], "lastUpdateDate": r["updated"],
                               "registrationExpirationDate": r["expires"], "publicDisplayFlag": "Y",
                               "ueiStatus": "Active", "exclusionStatusFlag": "N"},
        "coreData": {"physicalAddress": {"stateOrProvinceCode": r.get("state"), "city": "ANYTOWN", "countryCode": "USA"},
                     "generalInformation": {"entityStructureDesc": "Corporate Entity (Not Tax Exempt)"},
                     "entityInformation": {"entityStartDate": "2001-01-01"}},
        "pointsOfContact": {"governmentBusinessPOC": {"firstName": "PRIVATE", "lastName": "CONTACT"}},
    } for r in records]}, indent=2)
    if truncate_trailing:
        # Leave an unclosed trailing entity object at EOF after the closing brace of the last complete record.
        cut = body_text.rfind("  ]\n}")
        assert cut != -1
        prefix = body_text[:cut].rstrip()
        sep = ",\n" if records else "\n"
        body_text = prefix + sep + '    {\n      "entityRegistration": {\n        "ueiSAM": "TRUNCATED001"'
    body = body_text.encode()
    path.write_bytes(gzip.compress(body) if compress else body)
    return sha256(path.read_bytes()).hexdigest()


def _filler(year: str, updated: str) -> list[dict[str, str]]:
    return [{"uei": f"FILL{year}{n:04d}", "name": f"Filler {n}", "registered": f"{year}-02-0{n + 1}", "updated": updated,
             "expires": "2027-09-01"} for n in range(2)]


def _world(tmp_path: Path, *, amount: str = "100.00", world_dir: Path | None = None,
           extra_peer: list[dict[str, Any]] | None = None,
           extra_review: list[str] | None = None,
           extra_rl5_held: list[dict[str, str]] | None = None,
           originals_override: dict[str, tuple[list[dict[str, str]], dict[str, Any]]] | None = None,
           as_of: str = "2026-12-13") -> Path:
    """A small world holding one UEI per decision path; returns the pinned inputs file."""
    root = world_dir or (tmp_path / "world")
    root.mkdir(parents=True, exist_ok=True)
    review_ueis = [*REVIEW, *(extra_review or [])]
    with (root / "review.csv").open("w", newline="") as handle:
        writer = csv.writer(handle)
        writer.writerow(["uei", "key_hash", "name_rule", "legal_name", "exact_legal_name", "posts", "dockets", "agencies",
                         "additional_posts", "stated", "example_comment_id", "registration_status", "registration_date",
                         "registration_expiration_date", "same_name_uei_options", "in_bridge_registration_file"])
        for uei in review_ueis:
            options = "2" if uei == OTHER_STATE else "1"
            writer.writerow([uei, f"k-{uei}", "0", "true", "true", 1, 1, 1, 0, 1, f"X-{uei}", "Active", "", "", options, "false"])
        writer.writerow([CAPTURED, "k-dba", "0", "false", "false", 1, 1, 1, 0, 0, "X-dba", "Active", "", "", "1", "false"])
    peer = [{"uei": uei, "cage_code": "1ABC2", "legal_business_name": name, "dba_name": dba, "entity_structure_desc": code,
             "state": state, "city": "ANYTOWN", "registration_status": "Active", "registration_date": first,
             "registration_expiration_date": expires, "exclusion_status_flag": None}
            for uei, (name, dba, state, code, first, expires) in PEER.items()]
    if extra_peer:
        peer += extra_peer
    shared = [{"uei": f"SHARED00000{n}", "cage_code": None, "legal_business_name": f"Shared {n}", "dba_name": None,
               "entity_structure_desc": code, "state": "MD", "city": "X", "registration_status": "Active",
               "registration_date": "2026-07-04", "registration_expiration_date": "2027-06-01", "exclusion_status_flag": None}
              for n, code in enumerate(("2L", "8H", "2K", "2J"))]
    _write(root / "sam_peer.parquet", peer + shared)
    described = dict(zip(("2L", "8H", "2K", "2J"), ("Corporate Entity (Not Tax Exempt)", "Corporate Entity (Tax Exempt)",
                                                    "Partnership or Limited Liability Partnership", "Sole Proprietorship"), strict=True))
    _write(root / "sam_selected.parquet", [
        {"uei": row["uei"], "legal_business_name": row["legal_business_name"],
         "entity_structure_desc": described[row["entity_structure_desc"]], "registration_date": date(2026, 10, 13),
         "registration_expiration_date": date(2027, 10, 13)}
        for row in shared], {"uei": pa.string(), "legal_business_name": pa.string(), "entity_structure_desc": pa.string(),
                             "registration_date": pa.date32(), "registration_expiration_date": pa.date32()})
    recipients = [{"recipient_id": "r-1-R", "uei": CLEAN, "duns": None, "name": "CLEAN WATER COALITION INC",
                   "recipient_level": "R", "total_award_amount": amount},
                  {"recipient_id": "r-2-C", "uei": CHILD, "duns": None, "name": "SUBSIDIARY WORKS LLC",
                   "recipient_level": "C", "total_award_amount": amount}]
    _write(root / "recipients_peer.parquet", recipients[:1])
    _write(root / "recipients_selected.parquet", recipients)
    edge = {"subject_identifier": CHILD, "object_identifier": PARENT, "asserted_by": "usaspending:recipient-profile"}
    _write(root / "rl5_edges.parquet", [edge])
    held_edges = [{"subject_identifier": "ZZZZZZZZZZZ1", "object_identifier": "ZZZZZZZZZZZ2",
                   "asserted_by": "usaspending:recipient-profile", "hold": "held-same-name"},
                  *(extra_rl5_held or [])]
    _write(root / "rl5_held.parquet", held_edges)
    evidence = [{"key_hash": f"k-{uei}", "row_no": n, "docket_id": f"D-{n}", "comment_id": f"C-{n}", "agency_code": "EPA",
                 "channel": "organization", "rule": "0", "slot": 0, "role_hint": None}
                for n, uei in enumerate(review_ueis, 1)]
    evidence += [{"key_hash": f"k-{CLEAN}", "row_no": 101, "docket_id": "D-early", "comment_id": "C-101",
                  "agency_code": "FDA", "channel": "title", "rule": "0", "slot": 0, "role_hint": None},
                 {"key_hash": f"k-{CLEAN}", "row_no": 102, "docket_id": "D-held", "comment_id": "C-102",
                  "agency_code": "FDA", "channel": "title", "rule": "0", "slot": 0, "role_hint": None},
                 {"key_hash": "k-dba", "row_no": 103, "docket_id": "D-dba", "comment_id": "C-103", "agency_code": "FDA",
                  "channel": "title", "rule": "0", "slot": 0, "role_hint": None}]
    _write(root / "evidence.parquet", evidence, {"key_hash": pa.string(), "row_no": pa.int64(), "docket_id": pa.string(),
                                                 "comment_id": pa.string(), "agency_code": pa.string(), "channel": pa.string(),
                                                 "rule": pa.string(), "slot": pa.int32(), "role_hint": pa.string()})
    con = duckdb.connect(str(root / "comments.duckdb"))
    con.execute("create table coverage (row_no bigint, posted_date varchar, hold_reason varchar)")
    con.executemany("insert into coverage values (?, ?, ?)", [
        *[(n, "2020-06-01T04:00:00Z", None) for n in range(1, len(review_ueis) + 1)],
        (101, "2005-01-01T05:00:00Z", None), (102, "2021-01-01T05:00:00Z", "withdrawn"), (103, "2026-07-05T00:00:00Z", None)])
    con.close()
    catalogs = {}
    for version in ("v41", "v42"):
        base = root / version
        base.mkdir()
        organizations = [("org:00000000000000a6", "Sentinel Energy Corp.", "sec_registrant", None),
                         ("org:00000000000000e5", "Already Landed LLC", "sam_registrant", "TX"),
                         ("org:00000000000000d4", "Evergreen Academy Inc.", "postsecondary_system", None),
                         ("org:00000000000000k0", "HARBOR HEALTH", "sam_registrant", "OR"),
                         ("org:00000000000000p1", "Parent Holdings", "sam_registrant", "OH")]
        tables = {
            "identifiers": [{"entity_kind": "organization", "source_system": "sam", "source_identifier": value, "org_id": org}
                            for value, org in ((OWNED, "org:00000000000000e5"), (PARENT, "org:00000000000000p1"),
                                               ("OTHERSTATE01", "org:00000000000000k0"))],
            "organizations": [{"org_id": org, "canonical_name": name, "org_kind": kind, "state": state, "status": "active"}
                              for org, name, kind, state in organizations],
            "labels": [{"entity_id": org, "label_kind": "canonical", "label": name, "entity_kind": "organization",
                        "valid_through": None} for org, name, _, _ in organizations],
            "claims": [{"claim_id": "clm-1", "source_system": "sam", "source_identifier": OWNED}],
            "queue": [{"queue_id": "rq-1", "category": "relationship-source-conflict", "left_source_system": "sam",
                       "left_source_identifier": CHILD, "right_source_system": "sam", "right_source_identifier": PARENT}],
            "judgements": [{"judgement_id": "j-1", "left_source_system": "sec", "left_source_identifier": "0000000001",
                            "right_source_system": "lei", "right_source_identifier": "X"}],
        }
        catalogs[version] = {}
        for table, rows in tables.items():
            schema = {name: (pa.date32() if name == "valid_through" else pa.string()) for name in rows[0]}
            path = _write(base / f"{table}.parquet", rows, schema)
            catalogs[version][table] = {"path": str(path), "sha256": file_sha256(path)}
    raw = root / "raw"
    raw.mkdir()
    originals_spec: dict[str, tuple[list[dict[str, str]], dict[str, Any]]] = originals_override if originals_override is not None else {
        "y2018": (_filler("2018", "2026-09-25"), {"compress": False}),  # the read of 2018 no longer lists CAPTURED: SAM re-dated it
        "y2026a": ([*_filler("2026", "2026-09-23"),
                    {"uei": DROPPED, "name": "Prairie Gas Corporation", "registered": "2026-05-06", "updated": "2026-08-28",
                     "expires": "2027-07-31", "state": "AR"}], {"compress": True}),
        "y2026b": ([*_filler("2026", "2026-10-27"),
                    {"uei": CAPTURED, "name": "NATIONAL TUBER COUNCIL", "registered": "2026-04-07", "updated": "2026-10-16",
                     "expires": "2027-10-13", "state": "DC"},
                    {"uei": RENAMED, "name": "New Name Partners", "registered": "2026-03-26", "updated": "2026-10-22",
                     "expires": "2027-04-16", "state": "PA"}], {"compress": True}),
    }
    index = sqlite3.connect(root / "index.sqlite")
    index.execute("create table files (collection_id text, sha256 text, local_path text, status text, data text)")
    for name, (records, opts) in originals_spec.items():
        digest = _original(raw / name, records, **opts)
        index.execute("insert into files values ('family:sam-entities', ?, ?, 'held', '{\"encoding\": \"raw\"}')",
                      (f"sha256:{digest}", str(raw / name)))
    (raw / "notice").write_text("Extract File will be available for download")
    index.execute("insert into files values ('family:sam-entities', 'sha256:00', ?, 'held', '{}')", (str(raw / "notice"),))
    index.execute("insert into files values ('family:sam-entities', 'sha256:01', NULL, 'refused-source', '{}')")
    index.commit()
    index.close()
    scan_originals(root / "index.sqlite", root / "originals", workers=1)
    originals_manifest_path = root / "originals" / "originals.json"
    ledger = root / "ledger" / "entity-ids.jsonl"
    issue([("organization", "sam", OWNED), ("organization", "sam", ISSUED), ("organization", "sam", PARENT)], ledger,
          shard_lines=1000, store=root / "ledger-store")
    ledger_head = json.loads(head_path_for(ledger).read_text())
    files = {"review": root / "review.csv", "sam_peer": root / "sam_peer.parquet", "sam_selected": root / "sam_selected.parquet",
             "recipients_peer": root / "recipients_peer.parquet", "recipients_selected": root / "recipients_selected.parquet",
             "comment_evidence": root / "evidence.parquet", "comments_db": root / "comments.duckdb",
             "rl5_edges": root / "rl5_edges.parquet", "rl5_held": root / "rl5_held.parquet"}
    inputs = {
        "as_of": as_of,
        "files": {name: {"path": str(path), "sha256": file_sha256(path)} for name, path in files.items()},
        "catalogs": catalogs,
        "originals": {"path": str(originals_manifest_path), "sha256": file_sha256(originals_manifest_path)},
        "ledger": {"path": str(ledger), "head_seq": ledger_head["seq"], "head_sha256": ledger_head["sha256"]},
    }
    (root / "inputs.json").write_text(json.dumps(inputs))
    return root / "inputs.json"


@pytest.fixture
def world(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    monkeypatch.setattr(sam_reconcile, "YEAR_READ_MIN_RECORDS", 2)
    return _world(tmp_path)


def _registrations(out: Path) -> dict[str, dict[str, Any]]:
    return {row["uei"]: row for row in pq.read_table(out / "registrations.parquet").to_pylist()}


def test_every_review_uei_gets_one_decision_with_its_reason(world: Path, tmp_path: Path) -> None:
    summary = reconcile(world, tmp_path / "out")
    rows = _registrations(tmp_path / "out")
    assert sorted(rows) == sorted(REVIEW)
    decided = {uei: (row["decision"], json.loads(row["reasons"])) for uei, row in rows.items()}
    assert decided == {
        CLEAN: ("propose_new_id", []),
        CAPTURED: ("propose_new_id", []),
        DROPPED: ("propose_new_id", []),  # absence from a later read is unverified status, not an identity conflict
        SAME_NAME: ("hold", ["same-name-existing-organization"]),
        OWNED: ("existing_organization", ["owned-by:org:00000000000000e5", "anchor-already-issued"]),
        MISFIT: ("reject", ["grammar-misfit"]),
        UNNAMED: ("reject", ["blank-legal-name"]),
        CHILD: ("propose_new_id", []),
        ABSENT: ("reject", ["absent-from-peer-table"]),
        OTHER_STATE: ("propose_new_id", []),  # a same-name registrant in another state is its own registration
        ISSUED: ("existing_organization", ["anchor-already-issued"]),
        RENAMED: ("hold", ["renamed-in-original"]),
    }
    assert summary["decisions"] == {"propose_new_id": 5, "hold": 2, "existing_organization": 2, "reject": 3}
    assert summary["review_ueis"] == len(REVIEW)
    # Identity evidence and registration status are reported apart; only a retained original shows "active".
    assert {uei: rows[uei]["identity_evidence"] for uei in (CLEAN, CAPTURED, DROPPED, CHILD, OTHER_STATE)} == {
        CLEAN: "usaspending-corroborated", CAPTURED: "sam-original", DROPPED: "sam-original",
        CHILD: "usaspending-corroborated", OTHER_STATE: "peer-copy-only"}
    assert {uei: rows[uei]["registration_status"] for uei in (CLEAN, CAPTURED, DROPPED)} == {
        CLEAN: "not-listed-at-later-reads", CAPTURED: "active-at-last-retained-read",
        DROPPED: "not-listed-at-later-reads"}
    assert not rows[CAPTURED]["recheck_on_refresh"] and rows[CLEAN]["recheck_on_refresh"] and rows[DROPPED]["recheck_on_refresh"]
    assert rows[ABSENT]["recheck_on_refresh"] is True
    assert summary["recheck_on_refresh"] == sum(bool(row["recheck_on_refresh"]) for row in rows.values())
    assert summary["reasons"]["absent-from-peer-table"] == 1
    # Why the sources differ, by UEI.
    assert {uei: rows[uei]["difference"] for uei in (CLEAN, CAPTURED, DROPPED)} == {
        CLEAN: "not-listed-at-selected-year-read", CAPTURED: "reactivated-after-selected-read",
        DROPPED: "listed-then-not-listed"}
    assert "pending renewal or a lapse" in rows[DROPPED]["difference_explanation"]
    assert "None (0 rows)" not in rows[CLEAN]["difference_explanation"]
    assert summary["mechanism"]["latest_retained_read"]["through"] == "2026-10-27"
    assert "from 2018 to 2026" in rows[CAPTURED]["difference_explanation"]
    # A subsidiary names its parent and the parent's organization; it is not the parent.
    assert rows[CHILD]["recipient_role"] == "subsidiary"
    assert json.loads(rows[CHILD]["parent_ueis"]) == [PARENT]
    assert json.loads(rows[CHILD]["parent_org_ids"]) == ["org:00000000000000p1"]
    assert json.loads(rows[CHILD]["held_parent_ueis"]) == []
    assert json.loads(rows[CHILD]["held_parent_org_ids"]) == []
    assert json.loads(rows[CHILD]["prior_decisions"]) == []  # a parent-edge conflict is not an identity ruling
    assert json.loads(rows[CHILD]["parent_edge_reviews"]) == ["queue:rq-1:relationship-source-conflict"]
    assert rows[CLEAN]["recipient_role"] == "recipient" and rows[OTHER_STATE]["recipient_role"] == "not-listed"
    assert rows[CLEAN]["structure"] == "Corporate Entity (Tax Exempt)"  # learned from registrations both tables hold
    assert summary["as_of"] == "2026-12-13" and summary["expired_as_of"] == 0


def test_candidates_carry_the_best_retained_evidence(world: Path, tmp_path: Path) -> None:
    reconcile(world, tmp_path / "out")
    candidates = {row["source_identifier"]: row for row in pq.read_table(tmp_path / "out" / "candidates.parquet").to_pylist()}
    assert sorted(candidates) == sorted([CLEAN, CAPTURED, DROPPED, CHILD, OTHER_STATE])
    assert list(pq.read_schema(tmp_path / "out" / "candidates.parquet").names) == list(sam_reconcile.CANDIDATE_COLUMNS)
    captured = candidates[CAPTURED]
    assert captured["name"] == "NATIONAL TUBER COUNCIL" and captured["source_table"] == "sam.gov entity extract"
    assert captured["locator"].startswith("sam-entity-extract@sha256:") and '"record":2' in captured["locator"]
    assert candidates[CLEAN]["locator"] == f"civictechdc:sam_entities.parquet:uei={CLEAN}"
    assert json.loads(candidates[CLEAN]["attributes"])["state"] == "VT"
    assert all(row["provenance_version"].count("@") == 1 for row in candidates.values())


def test_peer_locator_is_namespaced_and_avoids_p4_claim_id_collision(world: Path, tmp_path: Path) -> None:
    from spicyentities import guards
    from spicyentities.bundles import BundleFile, Pins
    from spicyentities.landing_registrants import BULK_SYSTEMS, EIN_SOURCE, SOURCE, land_registrants

    reconcile(world, tmp_path / "out")
    peer_cand = pq.read_table(tmp_path / "out" / "candidates.parquet").to_pylist()
    clean_peer = next(row for row in peer_cand if row["source_identifier"] == CLEAN)
    assert clean_peer["locator"] == f"civictechdc:sam_entities.parquet:uei={CLEAN}"
    # Build an equivalent P4 selected-table candidate row for the same UEI and land both together.
    clean_p4 = {**clean_peer, "source_table": "spicy-regs sam_entities",
                "locator": f"sam_entities.parquet:uei={CLEAN}"}
    combined = tmp_path / "combined.parquet"
    _write(combined, [clean_peer, clean_p4], {name: pa.string() for name in sam_reconcile.CANDIDATE_COLUMNS})
    ein = tmp_path / "ein.parquet"
    pq.write_table(pa.table({name: pa.array([], pa.string()) for name in (
        "source_identifier", "name", "attributes", "flags", "locator")}), ein)
    pins = Pins({name: BundleFile(name, "ss-yfoh", path, file_sha256(path), path.stat().st_size, None, "")
                 for name, path in ((SOURCE, combined), (EIN_SOURCE, ein))}, (str(tmp_path), file_sha256(combined)))
    landing = land_registrants({s: guards.system_pattern(s) for s in BULK_SYSTEMS}, frozenset(), pins)
    claims = landing.claims.to_pylist()
    assert len(claims) == 2 and len({row["claim_id"] for row in claims}) == 2


def test_recipient_amounts_never_reach_a_decision(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(sam_reconcile, "YEAR_READ_MIN_RECORDS", 2)
    outputs = []
    for amount in ("100.00", "0", None):
        base = tmp_path / str(amount)
        base.mkdir()
        reconcile(_world(base, amount=amount), base / "out")
        rows = _registrations(base / "out")
        outputs.append({uei: (row["decision"], row["reasons"], row["identity_evidence"], row["recipient_role"])
                        for uei, row in rows.items()})
        for name in ("registrations.parquet", "candidates.parquet", "posts.parquet"):
            assert not [column for column in pq.read_schema(base / "out" / name).names if "amount" in column]
        with (base / "out" / "recipients.csv").open() as handle:
            assert next(csv.reader(handle)) == ["source", "uei", "recipient_id", "recipient_level", "name", "name_agrees"]
    assert outputs[0] == outputs[1] == outputs[2]


def test_comment_leads_stay_apart_from_registration_decisions(world: Path, tmp_path: Path) -> None:
    summary = reconcile(world, tmp_path / "out")
    posts = pq.read_table(tmp_path / "out" / "posts.parquet").to_pylist()
    # A lead names a registration by UEI and never an organization ID or a filer.
    assert not [name for name in posts[0] if name.endswith("_id") and name not in ("comment_id", "docket_id")]
    assert not [name for name in posts[0] if "filer" in name or "attribut" in name]
    by_post = {(row["row_no"], row["uei"]): row for row in posts}
    assert (102, CLEAN) not in by_post and summary["posts_held_and_excluded"] == 1  # a held post is never a lead
    assert by_post[(101, CLEAN)]["date_check"] == "before-recorded-registration"  # posted 2005, registered 2010
    assert by_post[(1, CLEAN)]["date_check"] == "after-recorded-registration"
    # Peer-missing rejected UEIs stay in decided, posts, and comment-leads with explicit rejection status.
    absent_row_no = REVIEW.index(ABSENT) + 1
    assert by_post[(absent_row_no, ABSENT)]["decision"] == "reject"
    assert by_post[(absent_row_no, ABSENT)]["lead_status"] == "no-lead-registration-rejected"
    assert by_post[(absent_row_no, ABSENT)]["date_check"] == "no-recorded-registration"
    # Posted 2026-07-05 at midnight UTC, one day after the peer snapshot: the publisher's date stands whatever
    # the machine's time zone (a timestamp cast in New York would read 2026-07-04 and miss the boundary).
    assert by_post[(103, CAPTURED)]["posted_on"] == date(2026, 7, 5)
    assert by_post[(103, CAPTURED)]["date_check"] == "after-peer-snapshot"
    with (tmp_path / "out" / "comment-leads.csv").open() as handle:
        leads = {(row["uei"], row["key_hash"]): row for row in csv.DictReader(handle)}
    assert leads[(CLEAN, f"k-{CLEAN}")]["lead_status"] == "single-registration-lead"
    assert leads[(CLEAN, f"k-{CLEAN}")]["posts_before_recorded_registration"] == "1"
    assert leads[(CAPTURED, "k-dba")]["lead_status"] == "dba-only-lead"
    assert leads[(OTHER_STATE, f"k-{OTHER_STATE}")]["lead_status"] == "ambiguous-name"  # two registrations, one name
    assert leads[(SAME_NAME, f"k-{SAME_NAME}")]["lead_status"] == "registration-held"
    assert leads[(MISFIT, f"k-{MISFIT}")]["lead_status"] == "no-lead-registration-rejected"
    assert leads[(ABSENT, f"k-{ABSENT}")]["lead_status"] == "no-lead-registration-rejected"
    assert summary["by_decision"]["propose_new_id"] == {"posts": 7, "dockets": 7, "organizations": 5}
    assert summary["by_decision"]["reject"] == {"posts": 3, "dockets": 3, "organizations": 3}
    # DROPPED's recorded registrationDate is 2026 and its only post is from 2020: the record cannot date that match.
    assert leads[(DROPPED, f"k-{DROPPED}")]["lead_status"] == "all-posts-predate-recorded-registration"
    assert summary["by_lead_status"]["single-registration-lead"]["organizations"] == 3


def test_replay_issues_each_proposal_once_and_leaves_the_shared_ledger_alone(world: Path, tmp_path: Path) -> None:
    summary = reconcile(world, tmp_path / "out")
    inputs = json.loads(world.read_text())
    ledger = Path(inputs["ledger"]["path"])
    head = head_path_for(ledger).read_bytes()
    issued = dict(load_ledger(ledger).by_anchor)
    reserved = reserved_identifiers(Path(inputs["catalogs"]["v42"]["identifiers"]["path"]))
    result = replay(tmp_path / "out" / "candidates.parquet", reserved, ledger,
                    originals_pin=inputs["originals"], ledger_pin=inputs["ledger"])
    assert result["ok"] and result["first_pass_ids_issued"] == result["candidate_records"] == 5
    assert result["second_pass_ids_issued"] == 0 and result["ids_issued_twice"] == 0
    assert result == replay(tmp_path / "out" / "candidates.parquet", reserved, ledger,
                            originals_pin=inputs["originals"], ledger_pin=inputs["ledger"])
    assert head_path_for(ledger).read_bytes() == head and dict(load_ledger(ledger).by_anchor) == issued
    # Both summary.json and replay.json echo the pinned originals manifest and ledger head.
    assert summary["originals_manifest"]["sha256"] == inputs["originals"]["sha256"]
    assert result["originals_manifest"]["sha256"] == inputs["originals"]["sha256"]
    assert summary["ledger"]["head_seq"] == result["ledger"]["head_seq"] == inputs["ledger"]["head_seq"]
    assert summary["ledger"]["head_sha256"] == result["ledger"]["head_sha256"] == inputs["ledger"]["head_sha256"]
    # CLI replay writes replay.json echoing the same pins.
    replay_json = tmp_path / "out" / "replay.json"
    assert main(["replay", "--inputs", str(world), "--candidates", str(tmp_path / "out" / "candidates.parquet"),
                 "--out", str(replay_json)]) == 0
    cli_replay = json.loads(replay_json.read_text())
    assert cli_replay["ok"] and cli_replay["originals_manifest"]["sha256"] == inputs["originals"]["sha256"]
    assert cli_replay["ledger"]["head_seq"] == inputs["ledger"]["head_seq"]
    assert cli_replay["ledger"]["head_sha256"] == inputs["ledger"]["head_sha256"]
    # A candidate an organization already owns must fail the replay instead of landing twice.
    owned = replay(tmp_path / "out" / "candidates.parquet", reserved | {("sam", CLEAN)}, ledger)
    assert not owned["ok"] and owned["entities_landed"] == 4


def test_replay_never_writes_the_shared_shard_store(world: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """A store override names the shared store. The scratch copy must rotate its shards under itself."""
    from spicyentities.ledger import STORE_ENV

    reconcile(world, tmp_path / "out")
    shared_store = tmp_path / "shared-store"
    ledger = tmp_path / "shared-ledger" / "entity-ids.jsonl"
    issue([("organization", "sam", PARENT), ("organization", "sam", OWNED), ("organization", "sam", ISSUED)], ledger,
          shard_lines=4, store=shared_store)
    monkeypatch.setenv(STORE_ENV, str(shared_store))
    before = sorted(path.name for path in shared_store.rglob("*"))
    result = replay(tmp_path / "out" / "candidates.parquet", frozenset(), ledger, tmp_path / "scratch")
    assert result["ok"] and result["scratch_ledger_ids"] == 8  # eight lines at four per shard: the copy rotated
    assert sorted(path.name for path in (tmp_path / "scratch" / "ledger" / "store" / "shards").iterdir())
    assert sorted(path.name for path in shared_store.rglob("*")) == before
    assert os.environ[STORE_ENV] == str(shared_store) and len(load_ledger(ledger).by_anchor) == 3


def test_a_changed_or_missing_input_refuses(world: Path, tmp_path: Path) -> None:
    inputs = json.loads(world.read_text())
    # Unpinned plain strings for originals or ledger must be refused.
    bad_orig = tmp_path / "unpinned-originals.json"
    bad_orig.write_text(json.dumps({**inputs, "originals": inputs["originals"]["path"]}))
    with pytest.raises(ValueError, match="Input originals must be a digest-pinned mapping"):
        load_inputs(bad_orig)
    bad_ledger = tmp_path / "unpinned-ledger.json"
    bad_ledger.write_text(json.dumps({**inputs, "ledger": inputs["ledger"]["path"]}))
    with pytest.raises(ValueError, match="Input ledger must be a pinned mapping"):
        load_inputs(bad_ledger)
    # Tampered originals.json refuses.
    originals_path = Path(inputs["originals"]["path"])
    originals_backup = originals_path.read_bytes()
    originals_path.write_bytes(originals_backup + b"\n")
    with pytest.raises(ValueError, match="originals differs from its pin"):
        load_inputs(world)
    originals_path.write_bytes(originals_backup)
    # A ledger whose head advanced past its pin refuses.
    ledger_path = Path(inputs["ledger"]["path"])
    head_path = head_path_for(ledger_path)
    head_backup = head_path.read_bytes()
    head_path.write_text(json.dumps({"seq": inputs["ledger"]["head_seq"] + 1, "sha256": "0" * 64}))
    with pytest.raises(ValueError, match="ledger head differs from its pin"):
        load_inputs(world)
    head_path.write_bytes(head_backup)
    # Changed or missing review file refuses.
    review = Path(inputs["files"]["review"]["path"])
    review.write_text(review.read_text() + "\n")
    with pytest.raises(ValueError, match="review differs from its pin"):
        load_inputs(world)
    review.unlink()
    with pytest.raises(ValueError, match="review is missing"):
        reconcile(world, tmp_path / "out")


def test_original_reader_keeps_registration_facts_and_no_contact(world: Path) -> None:
    manifest = json.loads(Path(json.loads(world.read_text())["originals"]["path"]).read_text())
    assert len(manifest["originals"]) == 3
    assert manifest["not_read"] == {"held-not-an-entity-extract": 1, "refused-source": 1}
    for original in manifest["originals"]:
        table = pq.read_table(original["table"])
        assert original["declared_total"] == original["records"] == table.num_rows
        assert original["truncated_at_eof"] is False
        assert original["count_status"] == "exact" and original["complete_for_year_read"] is True
        assert table.column_names == list(sam_reconcile.ORIGINAL_COLUMNS)
        assert "PRIVATE" not in json.dumps(table.to_pylist())
    row = registration_row(0, 4, {"entityRegistration": {"ueiSAM": CLEAN}, "pointsOfContact": {"x": {"firstName": "P"}}})
    assert row["ueiSAM"] == CLEAN and "pointsOfContact" not in row and "firstName" not in json.dumps(row)


def test_a_tampered_original_refuses(world: Path, tmp_path: Path) -> None:
    root = world.parent
    (root / "raw" / "y2018").write_bytes((root / "raw" / "y2018").read_bytes() + b"\n")
    # Cold scan refuses.
    with pytest.raises(ValueError, match="catalogued as"):
        scan_originals(root / "index.sqlite", tmp_path / "again", workers=1)
    # Resumed scan against the already-populated originals directory must also refuse (never skip digest check).
    with pytest.raises(ValueError, match="catalogued as"):
        scan_originals(root / "index.sqlite", root / "originals", workers=1)


def test_held_parent_edge_stays_separate_from_accepted_subsidiary(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(sam_reconcile, "YEAR_READ_MIN_RECORDS", 2)
    held_child = "HELDCHILD001"
    inputs = _world(
        tmp_path,
        extra_peer=[{"uei": held_child, "cage_code": "2DEF3", "legal_business_name": "Held Edge Works LLC",
                     "dba_name": None, "entity_structure_desc": "2K", "state": "OH", "city": "ANYTOWN",
                     "registration_status": "Active", "registration_date": "2017-01-01",
                     "registration_expiration_date": "2027-06-01", "exclusion_status_flag": None}],
        extra_review=[held_child],
        extra_rl5_held=[{"subject_identifier": held_child, "object_identifier": PARENT,
                         "asserted_by": "usaspending:recipient-profile", "hold": "route-gov-bodies"}],
    )
    reconcile(inputs, tmp_path / "out")
    rows = _registrations(tmp_path / "out")
    assert rows[CHILD]["recipient_role"] == "subsidiary"
    assert json.loads(rows[CHILD]["parent_ueis"]) == [PARENT]
    assert json.loads(rows[CHILD]["held_parent_ueis"]) == []
    # A UEI whose only parent link is held is never labelled `subsidiary` and keeps accepted parent_ueis empty.
    assert rows[held_child]["recipient_role"] == "subsidiary-held-edge"
    assert json.loads(rows[held_child]["parent_ueis"]) == []
    assert json.loads(rows[held_child]["parent_org_ids"]) == []
    assert json.loads(rows[held_child]["held_parent_ueis"]) == [PARENT]
    assert json.loads(rows[held_child]["held_parent_org_ids"]) == ["org:00000000000000p1"]
    assert json.loads(rows[held_child]["held_parent_reasons"]) == ["route-gov-bodies"]


def test_truncated_and_shortfall_originals_are_excluded_from_year_read(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(sam_reconcile, "YEAR_READ_MIN_RECORDS", 2)
    # y2026a lists DROPPED and is complete; y2026b_trunc omits DROPPED but ends mid-record;
    # y2026c_short omits DROPPED and falls short of its declared_total. Neither incomplete read
    # may serve as absence evidence against DROPPED. y2018_over exceeds declared_total (pagination drift)
    # and stays eligible.
    originals_spec = {
        "y2018_over": (_filler("2018", "2026-09-25"), {"compress": False, "declared_total": 1}),
        "y2026a": ([*_filler("2026", "2026-09-23"),
                    {"uei": DROPPED, "name": "Prairie Gas Corporation", "registered": "2026-05-06", "updated": "2026-08-28",
                     "expires": "2027-07-31", "state": "AR"}], {"compress": True}),
        "y2026b_trunc": (_filler("2026", "2026-10-27"), {"compress": False, "truncate_trailing": True}),
        "y2026c_short": (_filler("2026", "2026-10-28"), {"compress": True, "declared_total": 10}),
    }
    inputs = _world(tmp_path, originals_override=originals_spec)
    summary = reconcile(inputs, tmp_path / "out")
    rows = _registrations(tmp_path / "out")
    # DROPPED was seen in complete y2026a and only omitted by truncated/shortfall later reads -> still active.
    assert rows[DROPPED]["later_captures_without"] == 0
    assert rows[DROPPED]["registration_status"] == "active-at-last-retained-read"
    assert rows[DROPPED]["recheck_on_refresh"] is False
    assert summary["originals_incomplete"] == 2
    with (tmp_path / "out" / "captures.csv").open() as handle:
        captures = {row["count_status"]: row for row in csv.DictReader(handle)}
    assert captures["truncated-at-eof"]["truncated_at_eof"] == "true"
    assert captures["truncated-at-eof"]["eligible_year_read"] == "false"
    assert captures["short-of-declared"]["declared_total"] == "10" and captures["short-of-declared"]["records"] == "2"
    assert captures["short-of-declared"]["eligible_year_read"] == "false"
    assert captures["exceeds-declared"]["declared_total"] == "1" and captures["exceeds-declared"]["records"] == "2"
    assert captures["exceeds-declared"]["eligible_year_read"] == "true"
    assert captures["exact"]["eligible_year_read"] == "true"


def test_same_state_same_name_review_batch_holds_all_order_independently(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(sam_reconcile, "YEAR_READ_MIN_RECORDS", 2)
    boulder_a, boulder_b = "BOULDER00001", "BOULDER00002"
    cu_vt, cu_ca = "CREDUNION001", "CREDUNION002"
    extra_peer = [
        {"uei": boulder_a, "cage_code": "1AAA1", "legal_business_name": "CITY OF BOULDER CITY", "dba_name": None,
         "entity_structure_desc": "2L", "state": "NV", "city": "BOULDER CITY", "registration_status": "Active",
         "registration_date": "2020-01-01", "registration_expiration_date": "2027-06-01", "exclusion_status_flag": None},
        {"uei": boulder_b, "cage_code": "1AAA2", "legal_business_name": "City of Boulder City,", "dba_name": None,
         "entity_structure_desc": "2L", "state": "NV", "city": "BOULDER CITY", "registration_status": "Active",
         "registration_date": "2021-01-01", "registration_expiration_date": "2027-06-01", "exclusion_status_flag": None},
        {"uei": cu_vt, "cage_code": "1BBB1", "legal_business_name": "MEMBERS 1ST CREDIT UNION", "dba_name": None,
         "entity_structure_desc": "2L", "state": "VT", "city": "MONTPELIER", "registration_status": "Active",
         "registration_date": "2020-01-01", "registration_expiration_date": "2027-06-01", "exclusion_status_flag": None},
        {"uei": cu_ca, "cage_code": "1BBB2", "legal_business_name": "MEMBERS 1ST CREDIT UNION", "dba_name": None,
         "entity_structure_desc": "2L", "state": "CA", "city": "REDDING", "registration_status": "Active",
         "registration_date": "2020-01-01", "registration_expiration_date": "2027-06-01", "exclusion_status_flag": None},
    ]
    inputs_ab = _world(tmp_path / "ab", extra_peer=extra_peer, extra_review=[boulder_a, boulder_b, cu_vt, cu_ca])
    inputs_ba = _world(tmp_path / "ba", extra_peer=list(reversed(extra_peer)),
                       extra_review=[boulder_b, boulder_a, cu_ca, cu_vt])
    reconcile(inputs_ab, tmp_path / "out_ab")
    reconcile(inputs_ba, tmp_path / "out_ba")
    rows_ab = _registrations(tmp_path / "out_ab")
    rows_ba = _registrations(tmp_path / "out_ba")
    for rows in (rows_ab, rows_ba):
        # Same-state same-name review UEIs are BOTH held regardless of order.
        assert rows[boulder_a]["decision"] == "hold"
        assert json.loads(rows[boulder_a]["reasons"]) == ["same-name-in-review-batch"]
        assert json.loads(rows[boulder_a]["same_name_review_ueis"]) == [boulder_b]
        assert rows[boulder_b]["decision"] == "hold"
        assert json.loads(rows[boulder_b]["reasons"]) == ["same-name-in-review-batch"]
        assert json.loads(rows[boulder_b]["same_name_review_ueis"]) == [boulder_a]
        # Same-name review UEIs in different states are not held.
        assert rows[cu_vt]["decision"] == "propose_new_id" and json.loads(rows[cu_vt]["same_name_review_ueis"]) == []
        assert rows[cu_ca]["decision"] == "propose_new_id" and json.loads(rows[cu_ca]["same_name_review_ueis"]) == []
    cand_ueis = {row["source_identifier"] for row in pq.read_table(tmp_path / "out_ab" / "candidates.parquet").to_pylist()}
    assert boulder_a not in cand_ueis and boulder_b not in cand_ueis and cu_vt in cand_ueis and cu_ca in cand_ueis


def test_expired_and_inactive_registrations_stay_beside_identity_decision(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(sam_reconcile, "YEAR_READ_MIN_RECORDS", 2)
    expired_uei, inactive_uei = "EXPIRED00001", "INACTIVE0001"
    extra_peer = [
        {"uei": expired_uei, "cage_code": "9EXP1", "legal_business_name": "Lapsed Horizon Corp", "dba_name": None,
         "entity_structure_desc": "2L", "state": "CO", "city": "DENVER", "registration_status": "Expired",
         "registration_date": "2020-05-01", "registration_expiration_date": "2026-06-01", "exclusion_status_flag": None},
        {"uei": inactive_uei, "cage_code": "9INA1", "legal_business_name": "Quiet Foundry LLC", "dba_name": None,
         "entity_structure_desc": "2K", "state": "MI", "city": "DETROIT", "registration_status": "Active",
         "registration_date": "2026-04-01", "registration_expiration_date": "2027-04-01", "exclusion_status_flag": None},
    ]
    originals_spec = {
        "y2018": (_filler("2018", "2026-09-25"), {"compress": False}),
        "y2026b": ([*_filler("2026", "2026-10-27"),
                    {"uei": CAPTURED, "name": "NATIONAL TUBER COUNCIL", "registered": "2026-04-07", "updated": "2026-10-16",
                     "expires": "2027-10-13", "state": "DC"},
                    {"uei": inactive_uei, "name": "QUIET FOUNDRY LLC", "registered": "2026-04-01", "updated": "2026-10-20",
                     "expires": "2027-04-01", "state": "MI", "status": "Inactive"}], {"compress": True}),
    }
    inputs = _world(tmp_path, extra_peer=extra_peer, extra_review=[expired_uei, inactive_uei],
                    originals_override=originals_spec, as_of="2026-12-13")
    summary = reconcile(inputs, tmp_path / "out")
    rows = _registrations(tmp_path / "out")
    # Peer-labelled Expired record: identity decision stays propose_new_id; expired status sits beside it.
    assert rows[expired_uei]["decision"] == "propose_new_id"
    assert rows[expired_uei]["status_label"] == "Expired"
    assert rows[expired_uei]["expired_as_of"] is True
    assert rows[expired_uei]["registration_status"] == "not-listed-at-later-reads"
    assert rows[expired_uei]["recheck_on_refresh"] is True
    # Original lists Inactive record: distinct status `listed-not-active-at-last-retained-read`, still propose_new_id.
    assert rows[inactive_uei]["decision"] == "propose_new_id"
    assert rows[inactive_uei]["original_status"] == "Inactive"
    assert rows[inactive_uei]["identity_evidence"] == "sam-original"
    assert rows[inactive_uei]["registration_status"] == "listed-not-active-at-last-retained-read"
    assert rows[inactive_uei]["expired_as_of"] is False
    assert rows[inactive_uei]["recheck_on_refresh"] is True
    assert summary["expired_as_of"] == 1
    assert summary["registration_status_of_proposals"]["listed-not-active-at-last-retained-read"] == 1
    # Advancing as_of changes expired_as_of on Jan 2027 expirations without changing any identity decision.
    later = reconcile(inputs, tmp_path / "out-later", as_of="2027-02-01")
    later_rows = _registrations(tmp_path / "out-later")
    assert later["as_of"] == "2027-02-01" and later["expired_as_of"] > summary["expired_as_of"]
    assert later_rows[CLEAN]["expired_as_of"] is True and later_rows[CLEAN]["decision"] == "propose_new_id"
    assert {u: r["decision"] for u, r in later_rows.items()} == {u: r["decision"] for u, r in rows.items()}


def test_exclusion_flag_and_multi_eft_registrations(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(sam_reconcile, "YEAR_READ_MIN_RECORDS", 2)
    excluded_uei, multi_ok, multi_diff = "EXCLUDED0001", "MULTIEFT0001", "MULTIEFT0002"
    extra_peer = [
        {"uei": excluded_uei, "cage_code": "5EXC1", "legal_business_name": "Debarred Example LLC", "dba_name": None,
         "entity_structure_desc": "2L", "state": "FL", "city": "TAMPA", "registration_status": "Active",
         "registration_date": "2019-01-01", "registration_expiration_date": "2027-06-01", "exclusion_status_flag": "Y"},
        # Multi-EFT with matching normalized legal names: allowed, flagged as multi_eft_registrations.
        {"uei": multi_ok, "cage_code": "5EFT1", "legal_business_name": "Multi Account Labs LLC", "dba_name": None,
         "entity_structure_desc": "2L", "state": "NC", "city": "RALEIGH", "registration_status": "Active",
         "registration_date": "2019-01-01", "registration_expiration_date": "2027-06-01", "exclusion_status_flag": None},
        {"uei": multi_ok, "cage_code": "5EFT2", "legal_business_name": "MULTI ACCOUNT LABS, LLC.", "dba_name": None,
         "entity_structure_desc": "2L", "state": "NC", "city": "RALEIGH", "registration_status": "Active",
         "registration_date": "2019-01-01", "registration_expiration_date": "2027-03-01", "exclusion_status_flag": None},
        # Multi-EFT with disagreeing legal names: held.
        {"uei": multi_diff, "cage_code": "5DIF1", "legal_business_name": "First Legal Name LLC", "dba_name": None,
         "entity_structure_desc": "2L", "state": "GA", "city": "ATLANTA", "registration_status": "Active",
         "registration_date": "2019-01-01", "registration_expiration_date": "2027-06-01", "exclusion_status_flag": None},
        {"uei": multi_diff, "cage_code": "5DIF2", "legal_business_name": "Different Legal Name LLC", "dba_name": None,
         "entity_structure_desc": "2L", "state": "GA", "city": "ATLANTA", "registration_status": "Active",
         "registration_date": "2019-01-01", "registration_expiration_date": "2027-03-01", "exclusion_status_flag": None},
    ]
    inputs = _world(tmp_path, extra_peer=extra_peer, extra_review=[excluded_uei, multi_ok, multi_diff])
    reconcile(inputs, tmp_path / "out")
    rows = _registrations(tmp_path / "out")
    candidates = {row["source_identifier"]: row for row in pq.read_table(tmp_path / "out" / "candidates.parquet").to_pylist()}
    assert rows[excluded_uei]["decision"] == "propose_new_id" and rows[excluded_uei]["exclusion_flag"] == "Y"
    assert rows[multi_ok]["decision"] == "propose_new_id" and rows[multi_ok]["peer_rows"] == 2
    assert rows[multi_ok]["peer_names_disagree"] is False
    assert candidates[multi_ok]["flags"] == "multi_eft_registrations"
    assert json.loads(candidates[multi_ok]["attributes"])["registrations"] == 2
    assert rows[multi_diff]["decision"] == "hold"
    assert json.loads(rows[multi_diff]["reasons"]) == ["peer-legal-names-disagree"]
    assert multi_diff not in candidates


def test_sql_paths_with_quotes_and_64_hex_parent_dir(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(sam_reconcile, "YEAR_READ_MIN_RECORDS", 2)
    decoy_hex = "a" * 64
    base = tmp_path / decoy_hex / "o'hara"
    inputs = _world(tmp_path, world_dir=base / "world")
    out = base / "out's"
    summary = reconcile(inputs, out)
    assert summary["decisions"]["propose_new_id"] == 5
    with (out / "captures.csv").open() as handle:
        shas = {row["original_sha256"] for row in csv.DictReader(handle)}
    assert len(shas) == 3 and decoy_hex not in shas


BASE = {"owners": [], "ledger_id": None, "grammar_ok": True, "legal_name": "Name", "peer_rows": 1,
        "peer_distinct_legal_names": 1, "peer_names_disagree": False,
        "original_name_differs": False, "exclusion_flag": None, "same_name_organizations": [],
        "same_name_review_ueis": [], "prior_decisions": [],
        "original_captures": 0, "later_captures_without": 0, "original_status": None, "recipient_name_agrees": False}


@pytest.mark.parametrize(("change", "expected"), [
    ({}, ("propose_new_id", [])),
    ({"owners": ["org:1"]}, ("existing_organization", ["owned-by:org:1"])),
    ({"grammar_ok": False, "legal_name": None}, ("reject", ["grammar-misfit"])),
    ({"exclusion_flag": "Y", "peer_rows": 2, "peer_distinct_legal_names": 1}, ("propose_new_id", [])),
    ({"peer_rows": 2, "peer_names_disagree": True}, ("hold", ["peer-legal-names-disagree"])),
    ({"same_name_review_ueis": ["OTHER0000001"]}, ("hold", ["same-name-in-review-batch"])),
    ({"prior_decisions": ["judgement:j-9"]}, ("hold", ["prior-decision-names-uei"])),
    ({"same_name_organizations": ["org:2|sec_issuer|"], "original_name_differs": True},
     ("hold", ["renamed-in-original", "same-name-existing-organization"])),
])
def test_decision_order(change: dict[str, Any], expected: tuple[str, list[str]]) -> None:
    assert decide({**BASE, **change}) == expected


def test_identity_evidence_status_and_recipient_role() -> None:
    assert (identity_evidence(BASE), registration_status(BASE)) == ("peer-copy-only", "not-listed-at-later-reads")
    assert identity_evidence({**BASE, "recipient_name_agrees": True}) == "usaspending-corroborated"
    seen = {**BASE, "original_captures": 1, "original_status": "Active"}
    assert (identity_evidence(seen), registration_status(seen)) == ("sam-original", "active-at-last-retained-read")
    inactive = {**BASE, "original_captures": 1, "original_status": "Inactive"}
    assert (identity_evidence(inactive), registration_status(inactive)) == (
        "sam-original", "listed-not-active-at-last-retained-read")
    gone = {**seen, "later_captures_without": 1}
    assert (identity_evidence(gone), registration_status(gone)) == ("sam-original", "not-listed-at-later-reads")
    assert identity_evidence({**seen, "original_name_differs": True}) == "peer-copy-only"
    assert is_expired_as_of({"expires_on": date(2026, 12, 13)}, date(2026, 12, 13)) is True
    assert is_expired_as_of({"expires_on": date(2026, 12, 14)}, date(2026, 12, 13)) is False
    assert is_expired_as_of(
        {"expires_on": date(2026, 8, 1), "peer_through": date(2026, 7, 4),
         "original_expires_on": "2027-08-01", "original_through": "2026-10-27"},
        date(2026, 12, 13),
    ) is False
    assert [recipient_role(levels, parents, children, held_parents) for levels, parents, children, held_parents in (
        ([], [], 0, []), (["R"], [], 0, []), (["C", "P"], [], 0, []), (["C"], [], 0, []), (["P"], [], 0, []),
        (["C", "P"], ["X"], 0, []), ([], [], 3, []), (["C"], [], 0, ["H"]), ([], [], 0, ["H"]))] == [
        "not-listed", "recipient", "own-parent", "child-parent-not-retained", "parent", "subsidiary",
        "parent", "subsidiary-held-edge", "subsidiary-held-edge"]


def test_source_difference_names_what_the_retained_files_cannot_tell() -> None:
    row = {"peer_through": date(2026, 7, 4), "status_label": "Active", "registered_on": date(2010, 3, 1),
           "expires_on": date(2027, 1, 15), "original_captures": 0, "year_reads_without": 1,
           "year_read_through": "2026-09-30", "selected_year_rows": 20298, "selected_through": date(2026, 10, 13),
           "selected_year_read_on": date(2026, 9, 30), "latest_read_through": "2026-10-27"}
    kind, why = source_difference(row)
    assert kind == "not-listed-at-retained-year-read" and "cannot tell which" in why and "2026-10-27" in why
    kind, why = source_difference({**row, "year_reads_without": 0})
    assert kind == "not-listed-at-selected-year-read" and "on about 2026-09-30 (20298 rows)" in why
    assert "pending renewal or a lapse" in why and "expired" not in why
    # Zero rows in sam_selected for that year must never print "on about None (0 rows)".
    kind, why = source_difference({**row, "year_reads_without": 0, "selected_year_rows": 0, "selected_year_read_on": None})
    assert kind == "not-listed-at-selected-year-read" and "None (0 rows)" not in why and "holds no rows" in why
    # A same-year re-date must name full dates instead of "from 2026 to 2026".
    same_year = {
        **row, "registered_on": date(2026, 1, 10), "original_captures": 1, "later_captures_without": 0,
        "original_through": "2026-10-27", "original_status": "Active",
        "original_registered_on": "2026-08-15", "original_updated_on": "2026-08-20",
        "original_expires_on": "2027-08-15",
    }
    kind, why = source_difference(same_year)
    assert kind == "reactivated-after-selected-read"
    assert "from 2026-01-10 to 2026-08-15" in why and "from 2026 to 2026" not in why


@pytest.mark.skipif(not os.environ.get("SPICYENTITIES_SAM_RECONCILE_RUN"),
                    reason="set SPICYENTITIES_SAM_RECONCILE_RUN to a retained ss-yfoh output directory")
def test_retained_run_reconciles_all_311_ueis() -> None:
    """The retained full run: every review UEI decided once, none owned, candidates equal to the proposals."""
    out = Path(os.environ["SPICYENTITIES_SAM_RECONCILE_RUN"])
    summary = json.loads((out / "summary.json").read_text())
    rows = pq.read_table(out / "registrations.parquet").to_pylist()
    assert len(rows) == len({row["uei"] for row in rows}) == summary["review_ueis"] == 311
    assert sum(summary["decisions"].values()) == 311 and set(summary["decisions"]) <= set(sam_reconcile.DECISIONS)
    assert summary["in_selected_table"] == 0 and not any(json.loads(row["owners"]) for row in rows)
    proposals = {row["uei"] for row in rows if row["decision"] == "propose_new_id"}
    candidates = pq.read_table(out / "candidates.parquet").to_pylist()
    assert {row["source_identifier"] for row in candidates} == proposals and len(candidates) == len(proposals)
    assert file_sha256(out / "candidates.parquet") == summary["candidates"]["sha256"]
    assert all(row["reasons"] != "[]" for row in rows if row["decision"] in ("hold", "reject"))
    assert summary["comment_scope"]["posts"] + summary["posts_held_and_excluded"] == 1472
    replayed = json.loads((out / "replay.json").read_text())
    assert replayed["ok"] and replayed["first_pass_ids_issued"] == len(proposals) and replayed["second_pass_ids_issued"] == 0


def test_issuer_check_recognizes_the_same_legal_form_without_joining_by_name(tmp_path, monkeypatch):
    monkeypatch.setattr(sam_reconcile, "YEAR_READ_MIN_RECORDS", 2)
    sample = {"cage_code": "1AAA1", "dba_name": None, "entity_structure_desc": "2L", "state": "MO",
              "city": "SAINT LOUIS", "registration_status": "Active", "registration_date": "2007-01-01",
              "registration_expiration_date": "2027-01-01", "exclusion_status_flag": None}
    extra = [dict(sample, uei="ABCDEFGH1234", legal_business_name="Sentinel Energy CORPORATION  "),
             dict(sample, uei="ABCDEFGH1235", legal_business_name="Sentinel Energy LLC")]
    inputs = _world(tmp_path, extra_peer=extra, extra_review=[r["uei"] for r in extra])
    reconcile(inputs, tmp_path / "out")
    rows = _registrations(tmp_path / "out")
    assert rows["ABCDEFGH1234"]["decision"] == "hold"
    assert json.loads(rows["ABCDEFGH1234"]["same_name_organizations"]) == ["org:00000000000000a6|sec_registrant|"]
    assert rows["ABCDEFGH1235"]["decision"] == "propose_new_id"
