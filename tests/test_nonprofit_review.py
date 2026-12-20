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
from spicyentities.names import normalize_name
from spicyentities.paths import REPO_ROOT

LOCATOR = json.dumps({"archive": {"request_url": "https://example.invalid/990/2023.zip"},
                      "archive_sha256": "sha256:" + "a" * 64, "member_name": "m_public.xml",
                      "member_sha256": "sha256:" + "b" * 64})
ORG_SUPPORTED, ORG_VARIANT, ORG_COMMITTEE = "org:aaaaaaaaaaaaaaa1", "org:aaaaaaaaaaaaaaa2", "org:aaaaaaaaaaaaaaa3"
ORG_UNIVERSITY, ORG_ABROAD, ORG_NEGATED = "org:aaaaaaaaaaaaaaa4", "org:aaaaaaaaaaaaaaa5", "org:aaaaaaaaaaaaaaa6"
ORG_CONFLICT_SUPPORTED = "org:aaaaaaaaaaaaaaa7"
ORG_LDA_ONLY = "org:aaaaaaaaaaaaaaa8"
ORG_EIN_OWNER = "org:aaaaaaaaaaaaaaa9"
ORG_AMP_NEGATED = "org:aaaaaaaaaaaaaa10"
ORG_ENDED_JUDGEMENT = "org:aaaaaaaaaaaaaa11"
ORG_ACTIVE_TWIN, ORG_INACTIVE_TWIN = "org:aaaaaaaaaaaaaa12", "org:aaaaaaaaaaaaaa13"
ORG_DUP_1, ORG_DUP_2 = "org:aaaaaaaaaaaaaa14", "org:aaaaaaaaaaaaaa15"
ORG_FILER = "org:aaaaaaaaaaaaaa19"
ORG_SINGLE_WORD = "org:aaaaaaaaaaaaaa16"
ORG_PUBLIC_TWIN, ORG_INTERNAL_TWIN = "org:aaaaaaaaaaaaaa17", "org:aaaaaaaaaaaaaa18"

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
    "Midwest Corn Growers Council": "191919191",
    "Pest Management Guild": "202020202",
    "Cedar River Watershed Trust": "212121212",
    "Oak & Pine Institute": "232323232",
    "Redwood Trail Society": "242424242",
    "Valley Orchard Growers": "252525252",
    "Timberline Trail Club": "262626262",
    "Northern Plains Alliance": "272727272",
    "Greenworks": "282828282",
    "Pinecrest Civic Forum": "292929292",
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
    ("191919191", "MIDWEST CORN GROWERS COUNCIL", 2022, False),
    ("202020202", "PEST MANAGEMENT GUILD", 2022, False),
    ("212121212", "CEDAR RIVER WATERSHED TRUST", 2022, False),
    ("232323232", "OAK AND PINE INSTITUTE", 2021, False),
    ("232323232", "Oak & Pine Institute", 2022, False),
    ("242424242", "REDWOOD TRAIL SOCIETY", 2022, False),
    ("252525252", "VALLEY ORCHARD GROWERS", 2022, False),
    ("262626262", "TIMBERLINE TRAIL CLUB", 2022, False),
    ("272727272", "NORTHERN PLAINS ALLIANCE", 2022, False),
    ("282828282", "GREENWORKS", 2022, False),
    ("292929292", "PINECREST CIVIC FORUM", 2022, False),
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
    ("900000001", "Midwest Corn Growers Council", "191919191", "MO", "CROPS"),
    ("900000002", "Midwest Corn Growers Council", "850420299", "MO", "CROPS"),
    ("900000001", "Cedar River Watershed Trust", "212121212", "WA", "WATERSHED"),
    ("900000001", "Oak & Pine Institute", "232323232", "WA", "FORESTRY"),
    ("900000001", "Redwood Trail Society", "242424242", "CA", "TRAILS"),
    ("900000001", "Valley Orchard Growers", "252525252", "OR", "ORCHARDS"),
    ("900000001", "Timberline Trail Club", "262626262", "MT", "TRAILS"),
    ("900000001", "Timberline Trail Club", "999999999", "MT", "TRAILS"),
    ("900000001", "Timberline Trail Club", "900000001", "MT", "TRAILS"),
    ("900000001", "Northern Plains Alliance", "272727272", "ND", "PLAINS"),
    ("900000001", "Greenworks", "282828282", "VT", "ENVIRONMENT"),
    ("900000001", "Pinecrest Civic Forum", "292929292", "ME", "CIVIC"),
]


def _write(path: Path, rows: list[dict[str, Any]], schema: pa.Schema | None = None) -> dict[str, str]:
    path.parent.mkdir(parents=True, exist_ok=True)
    pq.write_table(pa.Table.from_pylist(rows, schema=schema), path)
    return {"path": str(path), "sha256": review.file_sha256(path)}


def _entry(tag: str, text: str) -> dict[str, Any]:
    return {"attributes": {}, "children": [], "source_xpath": "/x", "tag": "{http://www.irs.gov/efile}" + tag,
            "tail": "\n    ", "text": text}


def _catalog(root: Path, *, with_orgs: bool = True) -> dict[str, Any]:
    # (org_id, canonical_name, org_kind, state, status, audience)
    orgs = [
        (ORG_SUPPORTED, "MOUNTAIN RESCUE ASSOCIATION", "sam_registrant", "CO", "active", "publishable"),
        (ORG_VARIANT, "COASTAL FISHERIES COUNCIL LLC", "sam_registrant", "NC", "active", "publishable"),
        (ORG_FILER, "CITIZENS FOR CLEAN RIVERS", "fec_noncommittee_filer", "PA", "active", "publishable"),
        (ORG_COMMITTEE, "CITIZENS FOR CLEAN RIVERS", "political_committee", "PA", "active", "publishable"),
        (ORG_UNIVERSITY, "Summit University", "postsecondary_institution", "UT", "active", "publishable"),
        (ORG_ABROAD, "ANIMAL CARE INSTITUTE (ACI)", "sam_registrant", "OROMIA", "active", "publishable"),
        (ORG_NEGATED, "DELTA FARM BUREAU", "sam_registrant", "MS", "active", "publishable"),
        (ORG_CONFLICT_SUPPORTED, "MIDWEST CORN GROWERS COUNCIL", "sam_registrant", "MO", "active", "publishable"),
        (ORG_LDA_ONLY, "PEST MANAGEMENT GUILD", "sam_registrant", "VA", "active", "publishable"),
        (ORG_EIN_OWNER, "CEDAR WATERSHED CONSERVANCY", "sam_registrant", "WA", "active", "publishable"),
        (ORG_AMP_NEGATED, "Oak & Pine Institute", "sam_registrant", "WA", "active", "publishable"),
        (ORG_ENDED_JUDGEMENT, "REDWOOD TRAIL SOCIETY OF AMERICA", "sam_registrant", "CA", "active", "publishable"),
        (ORG_ACTIVE_TWIN, "VALLEY ORCHARD GROWERS", "sam_registrant", "OR", "active", "publishable"),
        (ORG_INACTIVE_TWIN, "VALLEY ORCHARD GROWERS", "sam_registrant", "WA", "inactive", "publishable"),
        (ORG_DUP_1, "NORTHERN PLAINS ALLIANCE", "sam_registrant", "ND", "active", "publishable"),
        (ORG_DUP_2, "NORTHERN PLAINS ALLIANCE", "sam_registrant", "SD", "active", "publishable"),
        (ORG_SINGLE_WORD, "GREENWORKS", "sam_registrant", "VT", "active", "publishable"),
        (ORG_PUBLIC_TWIN, "PINECREST CIVIC FORUM", "sam_registrant", "ME", "active", "publishable"),
        (ORG_INTERNAL_TWIN, "PINECREST CIVIC FORUM", "sam_registrant", "NH", "active", "internal_evidence_only"),
    ] if with_orgs else []
    text = pa.string()
    identifiers = [
        ("ein", "161616161", ORG_UNIVERSITY, None),
        ("ein", "212121212", ORG_EIN_OWNER, None),
        ("sam", "UEIABROAD001", ORG_ABROAD, None),
        ("sam", "UEINEGATED01", ORG_NEGATED, None),
        ("sam", "UEISUPPORT01", ORG_SUPPORTED, None),
        ("sam", "UEICONFLCT01", ORG_CONFLICT_SUPPORTED, None),
        ("sam", "UEILDAONLY01", ORG_LDA_ONLY, None),
        ("sam", "UEIAMPNEG001", ORG_AMP_NEGATED, None),
        ("sam", "UEIENDED0001", ORG_ENDED_JUDGEMENT, date(2025, 12, 31)),
    ] if with_orgs else []
    judgements = [
        ("mention:aci", "UEIABROAD001", "positive"),
        ("mention:dfb", "UEINEGATED01", "negative"),
        ("mention:oak-pine", "UEIAMPNEG001", "negative"),
        ("mention:rts", "UEIENDED0001", "positive"),
    ] if with_orgs else []
    mentions = [
        ("mention:aci", "ANIMAL CARE INSTITUTE"),
        ("mention:dfb", "DELTA FARM BUREAU"),
        ("mention:oak-pine", "Oak & Pine Institute"),
        ("mention:rts", "REDWOOD TRAIL SOCIETY"),
    ]
    tables = {
        "linked/organizations": _write(root / "organizations.parquet", [
            {"org_id": org, "canonical_name": name, "org_kind": kind, "parent_org_id": None, "state": state,
             "country": "US", "status": status, "audience": audience}
            for org, name, kind, state, status, audience in orgs],
            pa.schema([(n, text) for n in ("org_id", "canonical_name", "org_kind", "parent_org_id", "state", "country",
                                           "status", "audience")])),
        "linked/entity-labels": _write(root / "labels.parquet", [
            {"entity_id": org, "label_kind": "canonical", "label": name, "entity_kind": "organization",
             "valid_from": None, "valid_through": None} for org, name, _, _, _, _ in orgs],
            pa.schema([("entity_id", text), ("label_kind", text), ("label", text), ("entity_kind", text),
                       ("valid_from", pa.date32()), ("valid_through", pa.date32())])),
        "linked/entity-identifiers": _write(root / "identifiers.parquet", [
            {"entity_kind": "organization", "source_system": system, "source_identifier": value, "org_id": org,
             "valid_from": None, "valid_through": valid_through}
            for system, value, org, valid_through in identifiers],
            pa.schema([("entity_kind", text), ("source_system", text), ("source_identifier", text), ("org_id", text),
                       ("valid_from", pa.date32()), ("valid_through", pa.date32())])),
        "linked/entity-judgements": _write(root / "judgements.parquet", [
            {"judgement_id": f"ej-{n}", "entity_kind": "organization", "left_source_system": "org_mention",
             "left_source_identifier": mention, "right_source_system": "sam", "right_source_identifier": uei,
             "judgement": judgement, "method_version": "mention-name-exact@1", "retracted_at": None}
            for n, (mention, uei, judgement) in enumerate(judgements)],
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
             "normalized_text": normalize_name(name)}
            for mention, name in mentions],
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
            {"registrant_id": "4001", "name": "Animal Care Institute", "state": "DC", "url": "u", "source_sha256": "s"},
            {"registrant_id": "4002", "name": "Pest Management Guild", "state": "VA", "url": "u", "source_sha256": "s"}]),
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
    assert record["summary"]["grant_classes"] == {"conflict": 5, "consistent": 13, "no_usable_number": 5}
    assert review.RULE == "nonprofit-review@2"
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
    assert (marsh["supported_org_id"], marsh["held_supported_org_id"], marsh["new_id_basis"]) == (
        None, None, review.NEW_ID_BASIS_HELD_CONFLICT)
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
    assert rivers["same_name_noncommittee_filer_org_ids"] == [ORG_FILER]
    assert not rivers["possible_org_ids"] and rivers["supported_org_id"] is None
    # An earlier judgement that points to a same-named organization in another state does not carry over.
    care = decisions["animal care institute"]
    assert (care["decision"], care["judged_organization_in_another_state"]) == ("hold_existing_id_unverified", True)
    assert care["lda_registrant_ids"] == ["4001"] and care["lda_client_ids"] == ["9001"]
    # A prior negative on the same name blocks the label match and is reported with the queue ruling.
    bureau = decisions["delta farm bureau"]
    assert (bureau["decision"], bureau["negative_org_ids"]) == ("hold_existing_id_unverified", [ORG_NEGATED])
    assert bureau["prior_queue_rulings"] == ["e3-s2-d-one-word-held (held)"]
    # Finding 1: a held conflict never leaks supported_org_id into decisions or candidates; support stays in held_supported_org_id.
    corn = decisions["midwest corn growers council"]
    assert (corn["decision"], corn["existing_id_tier"], corn["supported_org_id"], corn["held_supported_org_id"]) == (
        "hold_conflicting_numbers", "supported", None, ORG_CONFLICT_SUPPORTED)
    corn_cand, = (row for row in _table(record, "candidates") if row["own_ein"] == "191919191")
    assert corn_cand["supported_org_ids"] == []
    # Finding 2: a lobbying-only state with no own_number_state cannot corroborate an alias proposal.
    pest = decisions["pest management guild"]
    assert (pest["decision"], pest["existing_id_tier"], pest["supported_org_id"], pest["own_number_state"]) == (
        "hold_existing_id_unverified", "possible", None, None)
    assert review.NO_FILER_LINKED_LOCATION in pest["missing_evidence"]
    # Finding 4: an own EIN already owned by a catalog org is held, never routed to candidate_record_no_id_basis.
    cedar = decisions["cedar river watershed trust"]
    assert (cedar["decision"], cedar["existing_id_tier"], cedar["supported_org_id"]) == (
        "hold_existing_id_unverified", "possible", None)
    assert cedar["possible_org_ids"] == [ORG_EIN_OWNER] and cedar["existing_id_routes"] == ["ein_owner"]
    assert cedar["new_id_basis"] == review.NEW_ID_BASIS_HELD_UNVERIFIED
    # Finding 7: `&` spellings are looked up via normalize_name across every distinct return spelling, not min(text).
    oak = decisions["oak and pine institute"]
    assert (oak["decision"], oak["supported_org_id"], oak["negative_org_ids"]) == (
        "hold_existing_id_unverified", None, [ORG_AMP_NEGATED])
    # Finding 8: ended judged identifier is not current_at_as_of; inactive or internal current exact-name twins block uniqueness.
    redwood = decisions["redwood trail society"]
    assert (redwood["decision"], redwood["supported_org_id"]) == ("hold_existing_id_unverified", None)
    orchard = decisions["valley orchard growers"]
    assert (orchard["decision"], orchard["supported_org_id"]) == ("hold_existing_id_unverified", None)
    assert orchard["possible_org_ids"] == sorted([ORG_ACTIVE_TWIN, ORG_INACTIVE_TWIN])
    pinecrest = decisions["pinecrest civic forum"]
    assert (pinecrest["decision"], pinecrest["supported_org_id"]) == ("hold_existing_id_unverified", None)
    # Finding 9: two eligible exact orgs and single-word exact labels stay held.
    plains = decisions["northern plains alliance"]
    assert (plains["decision"], plains["supported_org_id"]) == ("hold_existing_id_unverified", None)
    assert plains["possible_org_ids"] == [ORG_DUP_1, ORG_DUP_2]
    greenworks = decisions["greenworks"]
    assert (greenworks["decision"], greenworks["supported_org_id"]) == ("hold_existing_id_unverified", None)


def test_placeholder_and_grantor_own_numbers_execute_in_sql(record: dict[str, Any]) -> None:
    timber = record["decisions"]["timberline trail club"]
    assert (timber["grant_class"], timber["decision"], timber["conflict_status"]) == (
        "conflict", "hold_conflicting_numbers", "other_numbers_identified")
    assert timber["competing_numbers"] == ["900000001", "999999999"]
    assert timber["competing_number_findings"] == ["grantor_own_number", "placeholder_number"]
    assert timber["supported_org_id"] is None and timber["new_id_basis"] == review.NEW_ID_BASIS_HELD_CONFLICT


def test_a_number_the_catalog_already_owns_never_merges(record: dict[str, Any]) -> None:
    summit = record["decisions"]["summit university foundation"]
    assert summit["competing_number_findings"] == ["catalog_owned_other_organization"]
    assert (summit["decision"], summit["supported_org_id"]) == ("hold_conflicting_numbers", None)
    negative, = (row for row in _table(record, "negative-candidates") if row["key_hash"] == summit["key_hash"])
    assert negative["other_catalog_org_id"] == ORG_UNIVERSITY


def test_no_group_is_assigned_an_id_and_policy_basis_matches_decision(record: dict[str, Any]) -> None:
    proposed_by_ein: dict[str, set[str]] = {}
    for row in record["decisions"].values():
        assert row["new_id_basis"] == review.new_id_basis_for(row["decision"])
        if row["decision"] == "propose_existing_id_alias":
            assert row["supported_org_id"] is not None and row["held_supported_org_id"] is None
            assert row["new_id_basis"] == review.NEW_ID_BASIS_NOT_NEEDED
            assert review.ANCHOR_PRECONDITION not in row["missing_evidence"]
            proposed_by_ein.setdefault(row["own_ein"], set()).add(row["supported_org_id"])
        else:
            # Every hold and candidate row MUST have supported_org_id IS NULL.
            assert row["supported_org_id"] is None
            if row["decision"] == "candidate_record_no_id_basis":
                assert row["new_id_basis"] == review.NEW_ID_BASIS_APPROVED
                assert review.ANCHOR_PRECONDITION in row["missing_evidence"]
            else:
                assert row["new_id_basis"] in (review.NEW_ID_BASIS_HELD_CONFLICT, review.NEW_ID_BASIS_HELD_UNVERIFIED)
                assert review.ANCHOR_PRECONDITION not in row["missing_evidence"]
    candidates = _table(record, "candidates")
    assert len(candidates) == len(set(GROUPS.values()))
    assert all(row["entity_id"] is None and row["candidate_key"].startswith(review.CANDIDATE_PREFIX) for row in candidates)
    for cand in candidates:
        assert sorted(cand["supported_org_ids"]) == sorted(proposed_by_ein.get(cand["own_ein"], ()))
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


def test_sql_changes_invalidate_stale_work_checkpoint(record: dict[str, Any], tmp_path: Path,
                                                      monkeypatch: pytest.MonkeyPatch) -> None:
    inputs = review.load_inputs(record["manifest"])
    work = tmp_path / "work.duckdb"
    first = review.run(inputs, tmp_path / "run1", work=work)
    reused = review.run(inputs, tmp_path / "run2", work=work)
    assert not first["scan_reused_from_checkpoint"] and reused["scan_reused_from_checkpoint"]
    monkeypatch.setattr(review, "_SCAN", review._SCAN + "\n-- stale scan test\n")
    rescanned_scan = review.run(inputs, tmp_path / "run3", work=work)
    assert not rescanned_scan["scan_reused_from_checkpoint"]
    assert rescanned_scan["inputs_stamp"] != first["inputs_stamp"]
    monkeypatch.setattr(review, "_BRIDGE_MACROS", review._BRIDGE_MACROS + "\n-- stale macro test\n")
    rescanned_macro = review.run(inputs, tmp_path / "run4", work=work)
    assert not rescanned_macro["scan_reused_from_checkpoint"]
    assert rescanned_macro["inputs_stamp"] != rescanned_scan["inputs_stamp"]


def _copy_record(src: Path, dst: Path) -> Path:
    dst.mkdir(parents=True, exist_ok=True)
    for path in src.glob("*.parquet"):
        (dst / path.name).write_bytes(path.read_bytes())
    return dst


def _tamper_parquet(path: Path, mutate) -> None:
    schema = pq.read_schema(path)
    rows = pq.read_table(path).to_pylist()
    mutate(rows)
    pq.write_table(pa.Table.from_pylist(rows, schema=schema), path)


def test_the_recount_without_sql_agrees_and_catches_a_changed_record(record: dict[str, Any], tmp_path: Path) -> None:
    inputs = review.load_inputs(record["manifest"])
    result = review.verify(inputs, record["out"])
    assert result["failures"] == [] and result["grant_rows_read"] == len(GRANTS)
    assert result["groups_checked"] == len(GROUPS)
    # 1. Tampered decision & competing_numbers.
    t1 = _copy_record(record["out"], tmp_path / "t1")
    _tamper_parquet(t1 / "decisions.parquet", lambda rows: [
        row.update({"decision": "candidate_record_no_id_basis", "competing_numbers": ["222222223"]})
        for row in rows if row["name_key"] == "center for marsh ecology"])
    f1 = review.verify(inputs, t1)["failures"]
    assert any("decision" in f for f in f1) and any("recount class" in f for f in f1)
    # 2. Tampered per-(group, number) row count without changing the EIN set.
    t2 = _copy_record(record["out"], tmp_path / "t2")
    _tamper_parquet(t2 / "reported-numbers.parquet", lambda rows: [
        row.update({"grant_rows": row["grant_rows"] + 1})
        for row in rows if row["number"] == "850420285"])
    f2 = review.verify(inputs, t2)["failures"]
    assert any("per-number row counts" in f for f in f2)
    # 3. Tampered filer status and catalog ownership in reported-numbers.parquet.
    t3 = _copy_record(record["out"], tmp_path / "t3")
    _tamper_parquet(t3 / "reported-numbers.parquet", lambda rows: [
        row.update({"filer_filings": 0, "finding": "unknown_number_roster_needed"})
        if row["number"] == "444444441" else
        row.update({"catalog_org_id": None, "finding": "unknown_number_roster_needed"})
        if row["number"] == "161616161" else None for row in rows])
    f3 = review.verify(inputs, t3)["failures"]
    assert any("filer_filings" in f for f in f3) and any("catalog_org_id" in f for f in f3)
    # 4. Tampered existing_id_tier, supported_org_id, and bidirectional new_id_basis.
    t4 = _copy_record(record["out"], tmp_path / "t4")
    _tamper_parquet(t4 / "decisions.parquet", lambda rows: [
        row.update({"existing_id_tier": "supported", "decision": "propose_existing_id_alias",
                    "supported_org_id": ORG_LDA_ONLY, "new_id_basis": review.NEW_ID_BASIS_NOT_NEEDED})
        if row["name_key"] == "pest management guild" else
        row.update({"new_id_basis": review.NEW_ID_BASIS_APPROVED})
        if row["name_key"] == "mountain rescue association" else None for row in rows])
    f4 = review.verify(inputs, t4)["failures"]
    assert any("recomputed existing_id_tier" in f for f in f4) and any("new_id_basis" in f for f in f4)
    # 5. Tampered key_hash != sha256(name_key) and leaked supported_org_ids in candidates.parquet.
    t5 = _copy_record(record["out"], tmp_path / "t5")
    _tamper_parquet(t5 / "decisions.parquet", lambda rows: [
        row.update({"name_key": "tampered name key"}) for row in rows if row["name_key"] == "greenworks"])
    _tamper_parquet(t5 / "candidates.parquet", lambda rows: [
        row.update({"supported_org_ids": [ORG_CONFLICT_SUPPORTED]})
        for row in rows if row["own_ein"] == "191919191"])
    f5 = review.verify(inputs, t5)["failures"]
    assert any("sha256(name_key)" in f for f in f5) and any("supported_org_ids" in f for f in f5)


def test_frame_checks_refuse_expected_count_unkeyed_and_missing_returns(tmp_path: Path) -> None:
    manifest = build_inputs(tmp_path / "base")
    body = json.loads(manifest.read_text())
    # Expected-count mismatch refuses.
    bad_count = tmp_path / "bad-count.json"
    bad_count.write_text(json.dumps({**body, "expected": {"groups": len(GROUPS) + 1}}))
    with pytest.raises(ValueError, match="the manifest expects"):
        review.run(review.load_inputs(bad_count), tmp_path / "out-count")
    # Unkeyed group (no return name hashes to key_hash) refuses.
    groups_path = tmp_path / "unkeyed-groups.parquet"
    rows = pq.read_table(body["groups"]["path"]).to_pylist()
    rows[0]["names_on_returns"] = ["TOTALLY DIFFERENT NAME"]
    unkeyed_entry = _write(groups_path, rows, pq.read_schema(body["groups"]["path"]))
    bad_key = tmp_path / "bad-key.json"
    bad_key.write_text(json.dumps({**body, "groups": unkeyed_entry}))
    with pytest.raises(ValueError, match="no return name that hashes to their key"):
        review.run(review.load_inputs(bad_key), tmp_path / "out-key")
    # Group with no retained return under its own EIN refuses.
    filings_path = tmp_path / "short-filings.parquet"
    f_rows = [r for r in pq.read_table(body["filings"][0]["path"]).to_pylist() if r["ein"] != "282828282"]
    short_entry = _write(filings_path, f_rows, pq.read_schema(body["filings"][0]["path"]))
    bad_ret = tmp_path / "bad-ret.json"
    bad_ret.write_text(json.dumps({**body, "filings": [short_entry]}))
    with pytest.raises(ValueError, match="no retained return under their own number"):
        review.run(review.load_inputs(bad_ret), tmp_path / "out-ret")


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
    assert all(row["supported_org_id"] is None for row in decisions if row["decision"] != "propose_existing_id_alias")
    assert all(row["new_id_basis"] == review.new_id_basis_for(row["decision"]) for row in decisions)
    assert sum(row["new_id_basis"] == review.NEW_ID_BASIS_APPROVED for row in decisions) <= review.APPROVED_ANCHOR_FRAME_CAP
    case = review.regression_case(out, "Center for Biological Diversity")
    decision = case["decision"]
    assert decision["own_ein"] == "273943866" and decision["reported_numbers"] == ["273943066", "273943866", "850420285"]
    assert decision["competing_number_findings"] == ["near_miss_unverified", "unknown_number_roster_needed"]
    assert (decision["decision"], decision["conflict_status"]) == ("hold_conflicting_numbers", "roster_needed")
    assert decision["supported_org_id"] is None and decision["possible_org_ids"] == []
    assert decision["new_id_basis"] == review.NEW_ID_BASIS_HELD_CONFLICT
    rows = {row["number"]: row["grant_rows"] for row in case["reported_numbers"]}
    assert rows == {"273943866": 240, "850420285": 11, "273943066": 1, None: 5}
    assert {row["organization_name"] for row in case["own_returns"]} == {"CENTER FOR BIOLOGICAL DIVERSITY INC"}
    assert sum(row["amended"] for row in case["own_returns"]) == 1 and len(case["own_returns"]) == 9


def test_internal_only_namesake_is_held_not_routed_to_new_id_basis(tmp_path: Path) -> None:
    """Post-merge W1: a group whose ONLY catalog exact-name match is internal_evidence_only stays held."""
    manifest = build_inputs(tmp_path / "base")
    body = json.loads(manifest.read_text())
    # Add an internal_evidence_only org matching "River Valley Conservation League" (which otherwise has no catalog match).
    org_path = Path(body["catalog"]["tables"]["linked/organizations"]["path"])
    lbl_path = Path(body["catalog"]["tables"]["linked/entity-labels"]["path"])
    orgs = pq.read_table(org_path).to_pylist()
    orgs.append({
        "org_id": "org:internalonly0001", "canonical_name": "RIVER VALLEY CONSERVATION LEAGUE",
        "org_kind": "sam_registrant", "parent_org_id": None, "state": "OR", "country": "US",
        "status": "active", "audience": "internal_evidence_only",
    })
    labels = pq.read_table(lbl_path).to_pylist()
    labels.append({
        "entity_id": "org:internalonly0001", "label_kind": "canonical", "label": "RIVER VALLEY CONSERVATION LEAGUE",
        "entity_kind": "organization", "valid_from": None, "valid_through": None,
    })
    body["catalog"]["tables"]["linked/organizations"] = _write(org_path, orgs, pq.read_schema(org_path))
    body["catalog"]["tables"]["linked/entity-labels"] = _write(lbl_path, labels, pq.read_schema(lbl_path))
    updated_manifest = tmp_path / "internal-only.json"
    updated_manifest.write_text(json.dumps(body))

    inputs = review.load_inputs(updated_manifest)
    out = tmp_path / "out"
    review.run(inputs, out)
    decisions = {row["name_key"]: row for row in pq.read_table(out / "decisions.parquet").to_pylist()}
    rv = decisions["river valley conservation league"]
    assert (rv["existing_id_tier"], rv["decision"], rv["supported_org_id"], rv["new_id_basis"]) == (
        "possible", "hold_existing_id_unverified", None, review.NEW_ID_BASIS_HELD_UNVERIFIED,
    )
    assert rv["possible_org_ids"] == ["org:internalonly0001"]
    assert review.verify(inputs, out)["failures"] == []
