"""Form 990 nonprofit identity and conflict review (nonprofit_review.py, ss-yf98).

The fixture is synthetic: every organization, tax number and ID below is invented. One group is shaped
like the Center for Biological Diversity regression case (an own number, a one-digit near miss, an
unknown number and a blank), and the full-run test checks the real case when its record is present.
"""

from __future__ import annotations

import hashlib
import json
import os
from datetime import date
from pathlib import Path
from typing import Any

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from spicyentities import nonprofit_review as review
from spicyentities.paths import REPO_ROOT

LOCATOR = json.dumps({"archive": {"request_url": "https://example.invalid/990/2023.zip"},
                      "archive_sha256": "sha256:" + "a" * 64, "member_name": "m_public.xml",
                      "member_sha256": "sha256:" + "b" * 64})
ORG_SUPPORTED, ORG_VARIANT, ORG_COMMITTEE = "org:aaaaaaaaaaaaaaa1", "org:aaaaaaaaaaaaaaa2", "org:aaaaaaaaaaaaaaa3"
ORG_UNIVERSITY, ORG_ABROAD, ORG_NEGATED = "org:aaaaaaaaaaaaaaa4", "org:aaaaaaaaaaaaaaa5", "org:aaaaaaaaaaaaaaa6"

# name -> own tax number; the returns each filer made are in RETURNS.
GROUPS = {
    "River Valley Conservation League": "111111111",
    "Center for Marsh Ecology": "222222222",
    "Harbor Arts Alliance": "333333333",
    "Prairie Health Coalition": "666666666",
    "Lakeshore Transit Riders Union": "777777777",
    "Grain Processors Association": "888888888",
    "Food Makers Alliance": "888888888",
    "Mountain Rescue Association": "121212121",
    "Coastal Fisheries Council": "131313131",
    "Citizens for Clean Rivers": "141414141",
    "Summit University Foundation": "151515151",
    "Animal Care Institute": "171717171",
    "Delta Farm Bureau": "181818181",
}
# (ein, name, tax year, amended)
RETURNS = [
    ("111111111", "RIVER VALLEY CONSERVATION LEAGUE INC", 2021, False),
    ("111111111", "RIVER VALLEY CONSERVATION LEAGUE INC", 2022, False),
    ("111111111", "RIVER VALLEY CONSERVATION LEAGUE INC", 2022, True),
    ("222222222", "CENTER FOR MARSH ECOLOGY INC", 2022, False),
    ("333333333", "Harbor Arts Alliance", 2022, False),
    ("444444441", "HARBOR ARTS ALLIANCE FOUNDATION", 2022, False),
    ("555555550", "CIVIC FISCAL SPONSORS INC", 2022, False),
    ("666666666", "PRAIRIE HEALTH COALITION", 2022, False),
    ("777777777", "LAKESHORE TRANSIT RIDERS UNION", 2022, False),
    ("888888888", "GRAIN PROCESSORS ASSOCIATION", 2019, False),
    ("888888888", "GRAIN PROCESSORS ASSOCIATION", 2020, False),
    ("888888888", "Food Makers Alliance", 2021, False),
    ("888888888", "Food Makers Alliance", 2022, False),
    ("121212121", "MOUNTAIN RESCUE ASSOCIATION", 2022, False),
    ("131313131", "COASTAL FISHERIES COUNCIL INC", 2022, False),
    ("141414141", "CITIZENS FOR CLEAN RIVERS", 2022, False),
    ("151515151", "SUMMIT UNIVERSITY FOUNDATION", 2022, False),
    ("171717171", "ANIMAL CARE INSTITUTE", 2022, False),
    ("181818181", "DELTA FARM BUREAU", 2022, False),
    ("900000001", "FIRST GRANTMAKER FUND", 2022, False),
    ("900000002", "SECOND GRANTMAKER FUND", 2022, True),
]
# (grantor ein, recipient name, recipient number, state, purpose)
GRANTS = [
    ("900000001", "River Valley Conservation League", "111111111", "OR", "GENERAL SUPPORT"),
    ("900000001", "River Valley Conservation League Inc", "111111111", "OR", "GENERAL SUPPORT"),
    ("900000002", "RIVER VALLEY CONSERVATION LEAGUE", "111111111", "OR", "GENERAL SUPPORT"),
    ("900000001", "Center for Marsh Ecology", "222222222", "AZ", "HABITAT"),
    ("900000002", "CENTER FOR MARSH ECOLOGY INC", "222222222", "AZ", "HABITAT"),
    ("900000001", "Center for Marsh Ecology", "222222223", "AZ", "HABITAT"),
    ("900000002", "Center for Marsh Ecology", "850420285", "AZ", "HABITAT"),
    ("900000002", "The Center for Marsh Ecology", "850420285", "AZ", "HABITAT"),
    ("900000001", "Center for Marsh Ecology", None, "AZ", "HABITAT"),
    ("900000001", "Harbor Arts Alliance", "333333333", "ME", "ARTS"),
    ("900000001", "Harbor Arts Alliance", "444444441", "ME", "ARTS"),
    ("900000002", "Harbor Arts Alliance", "555555550", "ME", "FISCAL SPONSOR FOR HARBOR ARTS"),
    ("900000002", "Tidewater Youth Project c/o Harbor Arts Alliance", "333333333", "ME", "YOUTH"),
    ("900000001", "Prairie Health Coalition", " ", "KS", "HEALTH"),
    ("900000001", "Food Makers Alliance", "888888888", "IL", "TRADE"),
    ("900000001", "Mountain Rescue Association", "121212121", "CO", "RESCUE"),
    ("900000001", "Coastal Fisheries Council", "131313131", "NC", "FISHERIES"),
    ("900000001", "Citizens for Clean Rivers", "141414141", "PA", "RIVERS"),
    ("900000001", "Summit University Foundation", "151515151", "UT", "SCHOLARSHIPS"),
    ("900000002", "Summit University Foundation", "161616161", "UT", "SCHOLARSHIPS"),
    ("900000001", "Delta Farm Bureau", "181818181", "MS", "FARMS"),
]


def _write(path: Path, rows: list[dict[str, Any]], schema: pa.Schema | None = None) -> dict[str, str]:
    path.parent.mkdir(parents=True, exist_ok=True)
    pq.write_table(pa.Table.from_pylist(rows, schema=schema), path)
    return {"path": str(path), "sha256": review.file_sha256(path)}


def _entry(tag: str, text: str) -> dict[str, Any]:
    return {"attributes": {}, "children": [], "source_xpath": "/x", "tag": "{http://www.irs.gov/efile}" + tag,
            "tail": "\n    ", "text": text}


def _catalog(root: Path, *, with_orgs: bool = True) -> dict[str, Any]:
    orgs = [
        (ORG_SUPPORTED, "MOUNTAIN RESCUE ASSOCIATION", "sam_registrant", "CO"),
        (ORG_VARIANT, "COASTAL FISHERIES COUNCIL LLC", "sam_registrant", "NC"),
        (ORG_COMMITTEE, "CITIZENS FOR CLEAN RIVERS", "political_committee", "PA"),
        (ORG_UNIVERSITY, "Summit University", "postsecondary_institution", "UT"),
        (ORG_ABROAD, "ANIMAL CARE INSTITUTE (ACI)", "sam_registrant", "OROMIA"),
        (ORG_NEGATED, "DELTA FARM BUREAU", "sam_registrant", "MS"),
    ] if with_orgs else []
    text = pa.string()
    tables = {
        "linked/organizations": _write(root / "organizations.parquet", [
            {"org_id": org, "canonical_name": name, "org_kind": kind, "parent_org_id": None, "state": state,
             "country": "US", "status": "active", "audience": "publishable"} for org, name, kind, state in orgs],
            pa.schema([(n, text) for n in ("org_id", "canonical_name", "org_kind", "parent_org_id", "state", "country",
                                           "status", "audience")])),
        "linked/entity-labels": _write(root / "labels.parquet", [
            {"entity_id": org, "label_kind": "canonical", "label": name, "entity_kind": "organization",
             "valid_from": None, "valid_through": None} for org, name, _, _ in orgs],
            pa.schema([("entity_id", text), ("label_kind", text), ("label", text), ("entity_kind", text),
                       ("valid_from", pa.date32()), ("valid_through", pa.date32())])),
        "linked/entity-identifiers": _write(root / "identifiers.parquet", [
            {"entity_kind": "organization", "source_system": system, "source_identifier": value, "org_id": org,
             "valid_from": None, "valid_through": None}
            for system, value, org in [("ein", "161616161", ORG_UNIVERSITY), ("sam", "UEIABROAD001", ORG_ABROAD),
                                       ("sam", "UEINEGATED01", ORG_NEGATED), ("sam", "UEISUPPORT01", ORG_SUPPORTED)]
            if with_orgs],
            pa.schema([("entity_kind", text), ("source_system", text), ("source_identifier", text), ("org_id", text),
                       ("valid_from", pa.date32()), ("valid_through", pa.date32())])),
        "linked/entity-judgements": _write(root / "judgements.parquet", [
            {"judgement_id": f"ej-{n}", "entity_kind": "organization", "left_source_system": "org_mention",
             "left_source_identifier": mention, "right_source_system": "sam", "right_source_identifier": uei,
             "judgement": judgement, "method_version": "mention-name-exact@1", "retracted_at": None}
            for n, (mention, uei, judgement) in enumerate([("mention:aci", "UEIABROAD001", "positive"),
                                                          ("mention:dfb", "UEINEGATED01", "negative")])
            if with_orgs],
            pa.schema([(n, text) for n in ("judgement_id", "entity_kind", "left_source_system", "left_source_identifier",
                                           "right_source_system", "right_source_identifier", "judgement",
                                           "method_version")] + [("retracted_at", pa.timestamp("us", tz="UTC"))])),
        "linked/review-queue": _write(root / "queue.parquet", [
            {"queue_id": "rq-1", "category": "connected-org-name-match", "reason": "one-word", "disposition": "held",
             "ruling": "e3-s2-d-one-word-held", "left_source_system": "org_mention", "left_source_identifier": "mention:dfb",
             "right_source_system": "sam", "right_source_identifier": "UEINEGATED01"}] if with_orgs else [],
            pa.schema([(n, text) for n in ("queue_id", "category", "reason", "disposition", "ruling", "left_source_system",
                                           "left_source_identifier", "right_source_system", "right_source_identifier")])),
        "source/relationship-mentions": _write(root / "mentions.parquet", [
            {"mention_system": "org_mention", "mention_identifier": mention, "mention_text": name,
             "normalized_text": name.lower()}
            for mention, name in [("mention:aci", "ANIMAL CARE INSTITUTE"), ("mention:dfb", "DELTA FARM BUREAU")]],
            pa.schema([(n, text) for n in ("mention_system", "mention_identifier", "mention_text", "normalized_text")])),
        "source/bundle-identifier-claims": _write(root / "claims.parquet", [
            {"claim_id": "claim-1", "source_system": "lda_registrant", "source_identifier": "4001"}],
            pa.schema([(n, text) for n in ("claim_id", "source_system", "source_identifier")])),
    }
    return {"release": f"urn:test:release:{root.name}", "effective_date": "2026-11-22", "tables": tables}


def build_inputs(root: Path, *, compared: dict[str, list[str]] | None = None) -> Path:
    """Write the synthetic pinned inputs and return the manifest path."""
    numbers: dict[str, set[str]] = {name: set() for name in GROUPS}
    for _, recipient, number, _, _ in GRANTS:
        for name in GROUPS:
            if review.legal_core(review.bridge_key(recipient)) == review.legal_core(review.bridge_key(name)) and (
                    number or "").strip():
                numbers[name].add(number)
    names_on_returns: dict[str, list[str]] = {}
    for ein, name, _, _ in RETURNS:
        names_on_returns.setdefault(ein, []).append(name)
    groups = [{"key_hash": review.key_hash(name), "posts": 10, "dockets": 2, "agencies": 1, "ein": ein,
               "names_on_returns": sorted(set(names_on_returns[ein])),
               "grant_numbers": (compared or {}).get(name, sorted(numbers[name])) or None,
               "review_status": "from-comparison"} for name, ein in GROUPS.items()]
    filing_ids: dict[tuple[str, int, bool], str] = {}
    filings = []
    for n, (ein, name, year, amended) in enumerate(RETURNS):
        filing_ids[(ein, year, amended)] = filing_id = f"F{n:04d}"
        filings.append({"filing_id": filing_id, "ein": ein, "organization_name": name, "return_type": "990",
                        "return_version": f"{year}v5.0", "tax_year": str(year), "tax_period_begin": f"{year}-01-01",
                        "tax_period_end": f"{year}-12-31", "amended_status": "reported" if amended else "absent",
                        "submission_year": year + 1, "source_locator_json": LOCATOR})
    grants = []
    for n, (grantor, recipient, number, state, purpose) in enumerate(GRANTS):
        amended = grantor == "900000002"
        grants.append({"filing_id": filing_ids[(grantor, 2022, amended)], "ein": grantor, "source_xpath": f"/g[{n}]",
                       "recipient_ein": number, "recipient_name": recipient, "purpose": purpose, "cash_usd": 1000,
                       "noncash_usd": 0, "entry_ordinal": n, "source_locator_json": LOCATOR,
                       # Compact separators, as the retained partitions serialize the native entry.
                       "native_entry_json": json.dumps({"children": [_entry("CityNm", "ANYTOWN"),
                                                                      _entry("StateAbbreviationCd", state)]},
                                                       separators=(",", ":"))})
    half = len(grants) // 2
    manifest = {
        "groups": _write(root / "groups.parquet", groups, pa.schema([
            ("key_hash", pa.string()), ("posts", pa.int64()), ("dockets", pa.int64()), ("agencies", pa.int64()),
            ("ein", pa.string()), ("names_on_returns", pa.list_(pa.string())), ("grant_numbers", pa.list_(pa.string())),
            ("review_status", pa.string())])),
        "filings": [_write(root / "filings.parquet", filings)],
        "grants": [_write(root / "grants-a.parquet", grants[:half]), _write(root / "grants-b.parquet", grants[half:])],
        "lobbying_clients": _write(root / "clients.parquet", [
            {"client_id": "9001", "registrant_id": "4001", "name": "ANIMAL CARE INSTITUTE", "state": "DC",
             "effective_date": date(2020, 1, 1), "client_self_select": True, "url": "u", "source_sha256": "s"}]),
        "lobbying_registrants": _write(root / "registrants.parquet", [
            {"registrant_id": "4001", "name": "Animal Care Institute", "state": "DC", "url": "u", "source_sha256": "s"}]),
        "catalog": _catalog(root / "v-new"),
        "prior_catalog": _catalog(root / "v-old"),
        "expected": {"groups": len(GROUPS)},
    }
    path = root / "inputs.json"
    path.write_text(json.dumps(manifest, indent=2, default=str))
    return path


@pytest.fixture(scope="module")
def record(tmp_path_factory: pytest.TempPathFactory) -> dict[str, Any]:
    root = tmp_path_factory.mktemp("nonprofit-review")
    manifest = build_inputs(root / "inputs")
    summary = review.run(review.load_inputs(manifest), root / "out", work=root / "work.duckdb")
    decisions = {row["name_key"]: row for row in pq.read_table(root / "out/decisions.parquet").to_pylist()}
    return {"root": root, "manifest": manifest, "out": root / "out", "summary": summary, "decisions": decisions}


def _table(record: dict[str, Any], name: str) -> list[dict[str, Any]]:
    return pq.read_table(record["out"] / f"{name}.parquet").to_pylist()


def test_every_group_gets_exactly_one_decision_from_the_closed_list(record: dict[str, Any]) -> None:
    decisions = record["decisions"]
    assert len(decisions) == len(GROUPS) == record["summary"]["groups"]
    assert {row["decision"] for row in decisions.values()} <= set(review.DECISIONS)
    assert {row["grant_class"] for row in decisions.values()} <= set(review.GRANT_CLASSES)
    assert record["summary"]["grant_classes"] == {"conflict": 3, "consistent": 6, "no_usable_number": 4}
    assert all(row["rule_version"] == review.RULE for row in decisions.values())


def test_three_numbers_under_one_name_stay_three_numbers(record: dict[str, Any]) -> None:
    """The regression shape: an own number, a one-digit near miss, an unknown number and a blank."""
    marsh = record["decisions"]["center for marsh ecology"]
    assert marsh["own_ein"] == "222222222"
    assert marsh["reported_numbers"] == ["222222222", "222222223", "850420285"]
    assert marsh["competing_numbers"] == ["222222223", "850420285"]
    assert marsh["competing_number_findings"] == ["near_miss_unverified", "unknown_number_roster_needed"]
    assert (marsh["grant_rows_own_number"], marsh["grant_rows_other_numbers"], marsh["grant_rows_blank_number"]) == (2, 3, 1)
    assert (marsh["decision"], marsh["conflict_status"]) == ("hold_conflicting_numbers", "roster_needed")
    assert marsh["supported_org_id"] is None and marsh["new_id_basis"] == review.NEW_ID_BASIS_NONE
    numbers = {row["number"]: row for row in _table(record, "reported-numbers") if row["key_hash"] == marsh["key_hash"]}
    assert {number: row["number_class"] for number, row in numbers.items()} == {
        "222222222": "own", "222222223": "other", "850420285": "other", None: "blank"}
    assert numbers["850420285"]["grant_rows"] == 2 and numbers["850420285"]["number_use"] == "only_this_name"
    asked = {(row["number"], row["question"]) for row in _table(record, "roster-dependencies")
             if row["key_hash"] == marsh["key_hash"]}
    assert asked == {("222222222", "own_number_roster_row"), ("222222223", "identify_reported_number"),
                     ("850420285", "identify_reported_number")}
    # The grantmakers' rows are kept one by one, each with its own filing and amendment flag.
    rows = [row for row in _table(record, "grant-reports") if row["key_hash"] == marsh["key_hash"]]
    assert len(rows) == 6 and {row["grantor_return_amended"] for row in rows} == {True, False}


def test_a_fiscal_sponsor_and_an_affiliate_are_recorded_as_different_filers(record: dict[str, Any]) -> None:
    harbor = record["decisions"]["harbor arts alliance"]
    assert harbor["competing_number_findings"] == ["distinct_filer_related_name", "distinct_filer_other_name"]
    assert (harbor["decision"], harbor["conflict_status"]) == ("hold_conflicting_numbers", "other_numbers_identified")
    negatives = {row["other_number"]: row for row in _table(record, "negative-candidates")
                 if row["key_hash"] == harbor["key_hash"]}
    assert negatives["444444441"]["other_filer_names"] == ["HARBOR ARTS ALLIANCE FOUNDATION"]
    assert negatives["555555550"]["other_filer_names"] == ["CIVIC FISCAL SPONSORS INC"]
    # A sponsored project paid under the own number keeps its own name; it never becomes a name of the sponsor.
    project, = (row for row in _table(record, "own-number-names")
                if row["key_hash"] == harbor["key_hash"] and row["name_relation"] == "extends_group_name")
    assert project["fiscal_sponsor_signal"] and "Tidewater Youth Project" in project["example_spelling"]
    candidate, = (row for row in _table(record, "candidates") if row["own_ein"] == "333333333")
    assert [name["name"] for name in candidate["dated_names"]] == ["Harbor Arts Alliance"]


def test_an_amended_return_is_kept_beside_the_original(record: dict[str, Any]) -> None:
    league = record["decisions"]["river valley conservation league"]
    assert (league["own_filings"], league["own_amended_filings"]) == (3, 1)
    returns = [row for row in _table(record, "own-returns") if row["key_hash"] == league["key_hash"]]
    assert sorted((row["tax_year"], row["amended"], row["filings_for_period"]) for row in returns) == [
        ("2021", False, 1), ("2022", False, 2), ("2022", True, 2)]
    assert all(row["member_sha256"] and row["archive_url"] for row in returns)
    assert (league["grant_class"], league["decision"], league["evidence_level"]) == (
        "consistent", "candidate_record_no_id_basis", "own_returns_and_grantmakers_agree")


def test_missing_recipient_numbers_are_separated_from_missing_recipients(record: dict[str, Any]) -> None:
    prairie, lakeshore = record["decisions"]["prairie health coalition"], record["decisions"]["lakeshore transit riders union"]
    assert (prairie["grant_class"], prairie["no_number_reason"], prairie["grant_rows_blank_number"]) == (
        "no_usable_number", "recipient_named_without_number", 1)
    assert (lakeshore["grant_class"], lakeshore["no_number_reason"]) == ("no_usable_number", "no_matching_recipient")
    assert prairie["decision"] == lakeshore["decision"] == "candidate_record_no_id_basis"
    assert any("no grantmaker report" in item for item in prairie["missing_evidence"])


def test_a_rename_is_one_candidate_with_dated_names(record: dict[str, Any]) -> None:
    old, new = record["decisions"]["grain processors association"], record["decisions"]["food makers alliance"]
    assert old["candidate_key"] == new["candidate_key"] == "candidate:irs-ein:888888888"
    assert (old["name_status"], str(old["name_last_used_period_end"])) == ("earlier_returns_only", "2020-12-31")
    assert (new["name_status"], new["name_last_used_period_end"]) == ("on_latest_return", None)
    candidate, = (row for row in _table(record, "candidates") if row["own_ein"] == "888888888")
    assert len(candidate["key_hashes"]) == 2 and candidate["entity_id"] is None
    assert [(n["name"], str(n["first_period_begin"]), str(n["last_period_end"])) for n in candidate["dated_names"]] == [
        ("GRAIN PROCESSORS ASSOCIATION", "2019-01-01", "2020-12-31"), ("Food Makers Alliance", "2021-01-01", "2022-12-31")]


def test_an_existing_id_is_supported_only_by_accepted_evidence_in_the_same_state(record: dict[str, Any]) -> None:
    decisions = record["decisions"]
    rescue = decisions["mountain rescue association"]
    assert (rescue["decision"], rescue["supported_org_id"], rescue["new_id_basis"]) == (
        "propose_existing_id_alias", ORG_SUPPORTED, "not_needed")
    history, = (row for row in _table(record, "existing-id-history") if row["org_id"] == ORG_SUPPORTED)
    assert history["in_prior_release"] and history["identifiers"] == ["sam:UEISUPPORT01"]
    # A legal-suffix variant (Inc on the return, LLC in the catalog) may be a different legal organization.
    fisheries = decisions["coastal fisheries council"]
    assert (fisheries["decision"], fisheries["possible_org_ids"], fisheries["supported_org_id"]) == (
        "hold_existing_id_unverified", [ORG_VARIANT], None)
    # A political committee of the same name is a namesake, never the nonprofit.
    rivers = decisions["citizens for clean rivers"]
    assert (rivers["decision"], rivers["same_name_committee_org_ids"]) == ("candidate_record_no_id_basis", [ORG_COMMITTEE])
    # An earlier judgement that points to a same-named organization in another state does not carry over.
    care = decisions["animal care institute"]
    assert (care["decision"], care["judged_organization_in_another_state"]) == ("hold_existing_id_unverified", True)
    assert care["lda_registrant_ids"] == ["4001"] and care["lda_client_ids"] == ["9001"]
    # A prior negative on the same name blocks the label match and is reported with the queue ruling.
    bureau = decisions["delta farm bureau"]
    assert (bureau["decision"], bureau["negative_org_ids"]) == ("hold_existing_id_unverified", [ORG_NEGATED])
    assert bureau["prior_queue_rulings"] == ["e3-s2-d-one-word-held (held)"]


def test_a_number_the_catalog_already_owns_never_merges(record: dict[str, Any]) -> None:
    summit = record["decisions"]["summit university foundation"]
    assert summit["competing_number_findings"] == ["catalog_owned_other_organization"]
    assert (summit["decision"], summit["supported_org_id"]) == ("hold_conflicting_numbers", None)
    negative, = (row for row in _table(record, "negative-candidates") if row["key_hash"] == summit["key_hash"])
    assert negative["other_catalog_org_id"] == ORG_UNIVERSITY


def test_no_group_is_assigned_an_id_and_every_unsupported_group_lacks_a_new_id_basis(record: dict[str, Any]) -> None:
    for row in record["decisions"].values():
        if row["decision"] == "propose_existing_id_alias":
            continue
        assert row["new_id_basis"] == review.NEW_ID_BASIS_NONE and row["supported_org_id"] is None or (
            row["decision"] == "hold_conflicting_numbers")
        assert review.MISSING_ANCHOR in row["missing_evidence"]
    candidates = _table(record, "candidates")
    assert len(candidates) == len(set(GROUPS.values()))
    assert all(row["entity_id"] is None and row["candidate_key"].startswith(review.CANDIDATE_PREFIX) for row in candidates)
    supported = _table(record, "supported-decisions")
    assert {row["name_key"] for row in supported} == {
        name for name, row in record["decisions"].items() if row["grant_class"] == "consistent"}


def _ledger_digest() -> str:
    digest = hashlib.sha256()
    for path in sorted((REPO_ROOT / "ledger").iterdir()):
        digest.update(path.name.encode() + review.file_sha256(path).encode())
    return digest.hexdigest()


def test_replay_gives_the_same_bytes_and_leaves_the_ledger_alone(record: dict[str, Any], tmp_path: Path) -> None:
    before = _ledger_digest()
    inputs = review.load_inputs(record["manifest"])
    again = review.run(inputs, tmp_path / "again")  # no work database: a full rebuild
    resumed = review.run(inputs, tmp_path / "resumed", work=record["root"] / "work.duckdb")  # from the checkpoint
    assert resumed["scan_reused_from_checkpoint"] and not again["scan_reused_from_checkpoint"]
    first = {name: item["sha256"] for name, item in record["summary"]["outputs"].items()}
    assert first == {name: item["sha256"] for name, item in again["outputs"].items()}
    assert first == {name: item["sha256"] for name, item in resumed["outputs"].items()}
    assert _ledger_digest() == before
    source = (REPO_ROOT / "src/spicyentities/nonprofit_review.py").read_text()
    assert "spicyentities.ledger" not in source and "import ledger" not in source


def test_the_recount_without_sql_agrees_and_catches_a_changed_record(record: dict[str, Any], tmp_path: Path) -> None:
    inputs = review.load_inputs(record["manifest"])
    result = review.verify(inputs, record["out"])
    assert result["failures"] == [] and result["grant_rows_read"] == len(GRANTS)
    assert result["groups_checked"] == len(GROUPS)
    tampered = tmp_path / "tampered"
    tampered.mkdir()
    for path in record["out"].glob("*.parquet"):
        (tampered / path.name).write_bytes(path.read_bytes())
    rows = pq.read_table(tampered / "decisions.parquet").to_pylist()
    for row in rows:
        if row["name_key"] == "center for marsh ecology":
            row["decision"], row["competing_numbers"] = "candidate_record_no_id_basis", ["222222223"]
    pq.write_table(pa.Table.from_pylist(rows, schema=pq.read_schema(tampered / "decisions.parquet")),
                   tampered / "decisions.parquet")
    failures = review.verify(inputs, tampered)["failures"]
    assert any("decision" in failure for failure in failures) and any("recount class" in failure for failure in failures)


def test_a_changed_or_missing_input_and_a_differing_comparison_refuse(tmp_path: Path) -> None:
    manifest = build_inputs(tmp_path / "inputs")
    body = json.loads(manifest.read_text())
    grants = Path(body["grants"][0]["path"])
    original = grants.read_bytes()
    grants.write_bytes(original + b" ")
    with pytest.raises(ValueError, match="Pinned input changed"):
        review.load_inputs(manifest)
    grants.unlink()
    with pytest.raises(FileNotFoundError, match="Pinned input is missing"):
        review.load_inputs(manifest)
    # The comparison said one number; the raw rows hold three: the run refuses rather than pick a side.
    other = build_inputs(tmp_path / "other", compared={"Center for Marsh Ecology": ["222222222"]})
    with pytest.raises(ValueError, match="Reported numbers differ from the comparison"):
        review.run(review.load_inputs(other), tmp_path / "out")


def test_the_python_rules_are_the_twins_of_the_sql() -> None:
    names = ["The Surety & Fidelity Association of America, Inc.", "AT&amp;T  Foundation", "Société Générale Co",
             "O'Neil-Smith L.L.C.", "  Plain Name  ", "Ünïted_Way"]
    con = duckdb.connect()
    con.execute(review._BRIDGE_MACROS)
    for name in names:
        key, core = con.execute("SELECT bridge_key(?), legal_core(bridge_key(?))", [name, name]).fetchone()
        assert (review.bridge_key(name), review.legal_core(review.bridge_key(name))) == (key, core)
    assert review.bridge_key(names[0]) == "the surety and fidelity association of america inc"
    assert review.legal_core(review.bridge_key(names[0])) == "surety and fidelity association of america"
    own = "042535767"
    assert review.near_miss("042535768", own) and review.near_miss("045235767", own)  # one digit, one swap
    assert review.near_miss("425357670", own) and not review.near_miss("850420285", own)  # dropped leading zero
    base = {"own": own, "grantor_only": False, "catalog_owned": False, "filer": False, "related_name": False}
    assert review.number_finding(number="555555555", **{**base, "filer": True}) == "placeholder_number"
    assert review.number_finding(number="042535768", **{**base, "grantor_only": True}) == "grantor_own_number"
    assert review.number_finding(number="042535768", **{**base, "catalog_owned": True, "filer": True}) == (
        "catalog_owned_other_organization")
    assert review.number_finding(number="042535768", **{**base, "filer": True, "related_name": True}) == (
        "distinct_filer_related_name")
    assert review.number_finding(number="042535768", **{**base, "filer": True}) == "distinct_filer_other_name"
    assert review.number_finding(number="042535768", **base) == "near_miss_unverified"
    assert review.number_finding(number="850420285", **base) == "unknown_number_roster_needed"
    assert set(review.ROSTER_FINDINGS) | set(review.DISTINCT_FINDINGS) < set(review.NUMBER_FINDINGS)
    assert review.decide(grant_class="conflict", existing_id_tier="supported") == "hold_conflicting_numbers"
    assert review.decide(grant_class="consistent", existing_id_tier="supported") == "propose_existing_id_alias"
    assert review.decide(grant_class="no_usable_number", existing_id_tier="possible") == "hold_existing_id_unverified"
    assert review.decide(grant_class="consistent", existing_id_tier="none") == "candidate_record_no_id_basis"


FULL_RECORD = os.environ.get("SPICYENTITIES_NONPROFIT_REVIEW_DIR")


@pytest.mark.skipif(not FULL_RECORD, reason="set SPICYENTITIES_NONPROFIT_REVIEW_DIR to the full private record")
def test_the_full_record_accounts_for_every_group_and_keeps_the_regression_case_apart() -> None:
    """The December 13 frame: 1,927 groups; 653 consistent, 184 conflicting, 1,090 without a usable number."""
    out = Path(FULL_RECORD)
    summary = json.loads((out / "summary.json").read_text())
    assert summary["groups"] == 1927
    assert summary["grant_classes"] == {"conflict": 184, "consistent": 653, "no_usable_number": 1090}
    assert {row["no_number_reason"]: row["name_groups"] for row in summary["no_number_reasons"]} == {
        "no_matching_recipient": 1080, "recipient_named_without_number": 10}
    assert summary["candidates"]["entity_ids_assigned"] == 0 and summary["namesake_filers"]["pairs"] == 0
    decisions = pq.read_table(out / "decisions.parquet").to_pylist()
    assert len({row["key_hash"] for row in decisions}) == 1927
    assert all(row["decision"] == "hold_conflicting_numbers" for row in decisions if row["grant_class"] == "conflict")
    assert all(row["decision"] in review.DECISIONS for row in decisions)
    case = review.regression_case(out, "Center for Biological Diversity")
    decision = case["decision"]
    assert decision["own_ein"] == "273943866" and decision["reported_numbers"] == ["273943066", "273943866", "850420285"]
    assert decision["competing_number_findings"] == ["near_miss_unverified", "unknown_number_roster_needed"]
    assert (decision["decision"], decision["conflict_status"]) == ("hold_conflicting_numbers", "roster_needed")
    assert decision["supported_org_id"] is None and decision["possible_org_ids"] == []
    assert decision["new_id_basis"] == review.NEW_ID_BASIS_NONE
    rows = {row["number"]: row["grant_rows"] for row in case["reported_numbers"]}
    assert rows == {"273943866": 240, "850420285": 11, "273943066": 1, None: 5}
    assert {row["organization_name"] for row in case["own_returns"]} == {"CENTER FOR BIOLOGICAL DIVERSITY INC"}
    assert sum(row["amended"] for row in case["own_returns"]) == 1 and len(case["own_returns"]) == 9
