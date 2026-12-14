"""Grant-recipient EIN reconciliation & IRS EO BMF roster recheck tests (ss-nxg9).

The fixture is entirely synthetic: every organization, EIN, docket, and catalog ID is invented.
When `SPICYENTITIES_GRANT_RECONCILE_DIR` is set, the full-record regression test also asserts the
real 428,571-EIN + 1,927-group reconciliation and Center for Biological Diversity case.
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

from spicyentities import grant_recipient_reconcile as rec
from spicyentities import nonprofit_review as review
from spicyentities.names import normalize_name
from spicyentities.paths import REPO_ROOT

LOCATOR = json.dumps(
    {
        "archive": {"request_url": "https://example.invalid/990/2024.zip"},
        "archive_sha256": "sha256:" + "a" * 64,
        "member_name": "m_public.xml",
        "member_sha256": "sha256:" + "b" * 64,
    }
)
BMF_DATE = date(2026, 12, 8)
BMF_URL = "https://example.invalid/eo1.csv"
BMF_SHA = "sha256:" + "c" * 64
DIR_URL = "https://example.invalid/eo-bmf"
DIR_SHA = "sha256:" + "d" * 64

ORG_ALIAS_OK = "org:bbbbbbbbbbbbbbb1"
ORG_ALIAS_DEMOTE = "org:bbbbbbbbbbbbbbb2"
ORG_UNVERIFIED = "org:bbbbbbbbbbbbbbb3"
ORG_INTERNAL_ONLY = "org:bbbbbbbbbbbbbbb4"
ORG_CAT_PUBLIC_UNIV = "org:bbbbbbbbbbbbbbb5"
ORG_CAT_PLACEHOLDER = "org:bbbbbbbbbbbbbbb6"
ORG_CAT_CONFLICT = "org:bbbbbbbbbbbbbbb7"


def _write(path: Path, rows: list[dict[str, Any]], schema: pa.Schema | None = None) -> dict[str, str]:
    path.parent.mkdir(parents=True, exist_ok=True)
    pq.write_table(pa.Table.from_pylist(rows, schema=schema), path)
    return {"path": str(path), "sha256": rec.file_sha256(path)}


def _entry(tag: str, text: str) -> dict[str, Any]:
    return {
        "attributes": {},
        "children": [],
        "source_xpath": "/x",
        "tag": "{http://www.irs.gov/efile}" + tag,
        "tail": "\n    ",
        "text": text,
    }


def _bmf_row(
    ein: str,
    name: str,
    state: str | None,
    *,
    region: str = "eo1",
    row_num: int = 2,
    sort_name: str | None = None,
    subsection: str = "03",
    status: str = "01",
    ntee: str | None = "C30",
    gen: str = "0000",
) -> dict[str, Any]:
    return {
        "snapshot_date": BMF_DATE,
        "ein": ein,
        "name": name,
        "in_care_of_name": None,
        "street": "100 MAIN ST",
        "city": "ANYTOWN",
        "state": state,
        "zip_code": "01001",
        "group_exemption_number": gen,
        "subsection_code": subsection,
        "affiliation_code": "3",
        "classification_codes": "1000",
        "ruling_month": "201111",
        "deductibility_code": "1",
        "foundation_code": "15",
        "activity_codes": "000000000",
        "organization_code": "1",
        "exempt_status_code": status,
        "tax_period": "202512",
        "asset_code": "5",
        "income_code": "5",
        "filing_requirement_code": "01",
        "pf_filing_requirement_code": "00",
        "accounting_period_month": "12",
        "ntee_code": ntee,
        "sort_name": sort_name,
        "asset_amount": 100000,
        "income_amount": 50000,
        "revenue_amount": 50000,
        "source_region": region,
        "source_row_number": row_num,
        "source_url": BMF_URL,
        "source_sha256": BMF_SHA,
    }


def _bmf_schema() -> pa.Schema:
    return pa.schema(
        [
            ("snapshot_date", pa.date32()),
            ("ein", pa.string()),
            ("name", pa.string()),
            ("in_care_of_name", pa.string()),
            ("street", pa.string()),
            ("city", pa.string()),
            ("state", pa.string()),
            ("zip_code", pa.string()),
            ("group_exemption_number", pa.string()),
            ("subsection_code", pa.string()),
            ("affiliation_code", pa.string()),
            ("classification_codes", pa.string()),
            ("ruling_month", pa.string()),
            ("deductibility_code", pa.string()),
            ("foundation_code", pa.string()),
            ("activity_codes", pa.string()),
            ("organization_code", pa.string()),
            ("exempt_status_code", pa.string()),
            ("tax_period", pa.string()),
            ("asset_code", pa.string()),
            ("income_code", pa.string()),
            ("filing_requirement_code", pa.string()),
            ("pf_filing_requirement_code", pa.string()),
            ("accounting_period_month", pa.string()),
            ("ntee_code", pa.string()),
            ("sort_name", pa.string()),
            ("asset_amount", pa.int64()),
            ("income_amount", pa.int64()),
            ("revenue_amount", pa.int64()),
            ("source_region", pa.string()),
            ("source_row_number", pa.int64()),
            ("source_url", pa.string()),
            ("source_sha256", pa.string()),
        ]
    )


def _bmf_regions_schema() -> pa.Schema:
    return pa.schema(
        [
            ("snapshot_date", pa.date32()),
            ("source_region", pa.string()),
            ("region_label", pa.string()),
            ("stated_states", pa.list_(pa.string())),
            ("source_url", pa.string()),
            ("source_sha256", pa.string()),
            ("byte_size", pa.int64()),
            ("observed_at", pa.string()),
            ("last_modified", pa.string()),
            ("records", pa.int64()),
            ("directory_url", pa.string()),
            ("directory_sha256", pa.string()),
            ("declared_record_count", pa.int64()),
            ("snapshot_record_count", pa.int64()),
            ("record_count_determination", pa.string()),
        ]
    )


def build_synthetic_inputs(root: Path, *, mutate_bmf: str | None = None) -> Path:
    """Build a rich synthetic fixture covering every Population A & B scenario."""
    # Queue groups (Population B)
    groups_map = {
        # Clean confirmed exact + state agrees
        "River Valley Conservation League": "111111112",
        # Clean confirmed truncated BMF name
        "American Association of Prairie Botanists": "111111113",
        # Clean confirmed via historical rename on own returns
        "Grain Processors Association": "111111114",
        # Clean held for BMF state mismatch (OR grant vs WA BMF)
        "Cascade Trail Alliance": "111111115",
        # Clean held for BMF name discrepancy (401k trust / different legal name)
        "Solutia Civic Group": "111111116",
        # Clean held for non-active exempt status code (12)
        "Meadow Charitable Trust": "111111117",
        # Clean held because absent from BMF snapshot
        "Former Trade Coalition": "111111118",
        # Clean in nonprofit-review@2 ONLY because its exact-name catalog match is internal_evidence_only!
        "Quiet Harbor Institute": "111111119",
        # CBD-shaped regression case (own EIN confirmed in BMF; near-miss + unknown absent from BMF; blank row; amended return)
        "Center for Biological Diversity": "273943866",
        # Same-EIN sibling spelling of CBD with zero direct competing grants -> MUST inherit hold_conflicting_numbers (W-2)!
        "Biological Diversity Center": "273943866",
        # Conflict whose competing near-miss & unknown EINs BOTH resolve in BMF -> other_numbers_identified, STILL held!
        "Nationwide Marsh Hospital": "311036372",
        # Conflict partially resolved (one in BMF under unrelated org, one still absent) -> partially_resolved_still_unknown
        "Harbor Arts Alliance": "333333334",
        # Existing-ID alias proposal confirmed by BMF
        "Mountain Rescue Association": "121212122",
        # Existing-ID alias proposal DEMOTED by BMF state mismatch
        "Timberline Search League": "121212123",
        # Existing-ID unverified stays held
        "Coastal Fisheries Council": "131313132",
    }

    # Retained Form 990 filings: (ein, org_name, tax_year, amended)
    returns = [
        ("111111112", "RIVER VALLEY CONSERVATION LEAGUE INC", 2022, False),
        ("111111112", "RIVER VALLEY CONSERVATION LEAGUE INC", 2022, True),
        ("111111113", "AMERICAN ASSOCIATION OF PRAIRIE BOTANISTS", 2023, False),
        ("111111114", "GRAIN PROCESSORS ASSOCIATION", 2020, False),
        ("111111114", "FOOD MAKERS ALLIANCE", 2023, False),
        ("111111115", "CASCADE TRAIL ALLIANCE", 2023, False),
        ("111111116", "SOLUTIA CIVIC GROUP", 2023, False),
        ("111111117", "MEADOW CHARITABLE TRUST", 2023, False),
        ("111111118", "FORMER TRADE COALITION", 2021, False),
        ("111111119", "QUIET HARBOR INSTITUTE", 2023, False),
        ("273943866", "CENTER FOR BIOLOGICAL DIVERSITY INC", 2022, False),
        ("273943866", "CENTER FOR BIOLOGICAL DIVERSITY INC", 2022, True),
        ("273943866", "BIOLOGICAL DIVERSITY CENTER", 2019, False),
        ("311036372", "NATIONWIDE MARSH HOSPITAL", 2023, False),
        ("333333334", "HARBOR ARTS ALLIANCE", 2023, False),
        ("121212122", "MOUNTAIN RESCUE ASSOCIATION", 2023, False),
        ("121212123", "TIMBERLINE SEARCH LEAGUE", 2023, False),
        ("131313132", "COASTAL FISHERIES COUNCIL", 2023, False),
        # Non-queue filer absent from BMF with conflicting recipient name
        ("444444445", "OLD VALLEY SOCIETY", 2021, False),
        # Grantmakers (one unamended, one amended)
        ("900000001", "FIRST GRANTMAKER FUND", 2023, False),
        ("900000002", "SECOND GRANTMAKER FUND", 2023, True),
    ]

    # Grant rows: (grantor_ein, recipient_name, recipient_ein, state, purpose, irc_section)
    grants_spec = [
        # Queue groups own-number & competing rows
        ("900000001", "River Valley Conservation League", "111111112", "OR", "GENERAL SUPPORT", "501(c)(3)"),
        ("900000002", "RIVER VALLEY CONSERVATION LEAGUE INC", "111111112", "OR", "WATERSHED", "501(c)(3)"),
        ("900000001", "American Association of Prairie Botanists", "111111113", "KS", "SCIENCE", "501(c)(3)"),
        # Historical/renamed: grantmaker wrote old name "Grain Processors Association", BMF has "FOOD MAKERS ALLIANCE INC"
        ("900000001", "Grain Processors Association", "111111114", "IL", "AGRI", "501(c)(6)"),
        # Clean state mismatch (OR on grant vs WA in BMF)
        ("900000001", "Cascade Trail Alliance", "111111115", "OR", "TRAILS", "501(c)(3)"),
        # Clean name mismatch
        ("900000001", "Solutia Civic Group", "111111116", "TN", "CIVIC", "501(c)(9)"),
        # Clean non-active exempt status 12
        ("900000001", "Meadow Charitable Trust", "111111117", "VT", "TRUST", "4947(a)(2)"),
        # Clean absent from BMF (also exercises historical_or_renamed in Population A because it's a former filer!)
        ("900000001", "Former Trade Coalition", "111111118", "DC", "TRADE", "501(c)(6)"),
        # Clean internal_evidence_only catalog match
        ("900000001", "Quiet Harbor Institute", "111111119", "ME", "RESEARCH", "501(c)(3)"),
        # CBD regression case: own 273943866, competing 850420285 (absent), near-miss 273943066 (absent), blank
        ("900000001", "Center for Biological Diversity", "273943866", "AZ", "WILDLIFE", "501(c)(3)"),
        ("900000002", "Center for Biological Diversity Inc", "273943866", "AZ", "CLIMATE", "501(c)(3)"),
        ("900000001", "Center for Biological Diversity", "850420285", "AZ", "HABITAT", "501(c)(3)"),
        ("900000002", "Center for Biological Diversity", "273943066", "AZ", "HABITAT", "501(c)(3)"),
        ("900000001", "Center for Biological Diversity", None, "AZ", "GENERAL", "501(c)(3)"),
        # Nationwide Marsh Hospital: own 311036372, near-miss 311036370 (IN BMF same name!), unknown 314379441 (IN BMF related name!)
        ("900000001", "Nationwide Marsh Hospital", "311036372", "OH", "HEALTH", "501(c)(3)"),
        ("900000001", "Nationwide Marsh Hospital", "311036370", "OH", "HEALTH", "501(c)(3)"),
        ("900000002", "Nationwide Marsh Hospital", "314379441", "OH", "HOMECARE", "501(c)(3)"),
        # Harbor Arts Alliance: own 333333334, unknown 555555551 (IN BMF other org w/ fiscal sponsor signal!), unknown 555555552 (absent)
        ("900000001", "Harbor Arts Alliance", "333333334", "ME", "ARTS", "501(c)(3)"),
        ("900000002", "Harbor Arts Alliance", "555555551", "ME", "FISCAL SPONSOR FOR HARBOR ARTS", "501(c)(3)"),
        ("900000001", "Harbor Arts Alliance", "555555552", "ME", "ARTS", "501(c)(3)"),
        # Alias OK + Alias demote + Unverified
        ("900000001", "Mountain Rescue Association", "121212122", "CO", "RESCUE", "501(c)(3)"),
        ("900000001", "Timberline Search League", "121212123", "CO", "RESCUE", "501(c)(3)"),
        ("900000001", "Coastal Fisheries Council", "131313132", "NC", "FISH", "501(c)(3)"),
        # Population A extra cases (all outside filers & catalog unless specified):
        # A1: Missing-baseline consistent_roster_match (2 rows, also linked to a new comment lead!)
        ("900000001", "Pine Creek Land Trust", "600000001", "MT", "CONSERVATION", "501(c)(3)"),
        ("900000002", "PINE CREEK LAND TRUST INC", "600000001", "MT", "LAND", "501(c)(3)"),
        # A2: Missing-baseline consistent_roster_match via BMF sort_name + fiscal sponsor c/o wording
        ("900000001", "Youth Film Lab c/o Civic Fiscal Sponsors", "600000002", "NY", "YOUTH ARTS", "501(c)(3)"),
        # A3: Missing-baseline conflicting_roster_name (group exemption parent)
        ("900000001", "St Jude Parish Pantry", "600000003", "DC", "FOOD", "501(c)(3)"),
        ("900000002", "United Parish Conference", "600000003", "DC", "ADMIN", "501(c)(3)"),
        # A4: Missing-baseline conflicting_roster_name (all incompatible + fiscal sponsor purpose)
        ("900000001", "Maple Street Gardens", "600000004", "CA", "FISCAL SPONSOR FOR GARDENS", "501(c)(3)"),
        # A5: Missing-baseline unknown_absent_from_roster (public university IRC 115)
        ("900000001", "State University Regents", "600000005", "TX", "EDUCATION", "115"),
        # A6: Placeholder (missing baseline) AND placeholder owned in catalog (000000000)
        ("900000001", "Some Grantee", "999999999", "NY", "SUPPORT", None),
        ("900000002", "Another Grantee", "000000000", "CA", "SUPPORT", None),
        # A7: Malformed recipient EINs + whitespace blank
        ("900000001", "Malformed One", "12-34567", "OH", "SUPPORT", None),
        ("900000002", "Blank Whitespace Grantee", "   ", "OH", "SUPPORT", None),
        # A8: Grantor-own-number (grantor wrote its own EIN on every row carrying 900000001)
        ("900000001", "First Grantmaker Fund", "900000001", "NY", "INTERNAL", "501(c)(3)"),
        # A9: Cross-filed catalog-only (consistent name vs catalog org) & conflicting filer/catalog name
        ("900000001", "State Public University", "700000001", "UT", "RESEARCH", "115"),
        ("900000001", "Totally Unrelated Name", "700000002", "UT", "RESEARCH", "115"),
        ("900000001", "Completely Different Charity", "444444445", "NY", "SUPPORT", "501(c)(3)"),
    ]

    # IRS EO BMF rows
    bmf_rows = [
        _bmf_row("111111112", "RIVER VALLEY CONSERVATION LEAGUE INC", "OR", region="eo3", row_num=10),
        _bmf_row("111111113", "AMERICAN ASSOCIATION OF PRAIRIE BOTAN", "KS", region="eo2", row_num=11),
        _bmf_row("111111114", "FOOD MAKERS ALLIANCE INC", "IL", region="eo2", row_num=12, subsection="06"),
        _bmf_row("111111115", "CASCADE TRAIL ALLIANCE", "WA", region="eo3", row_num=13),  # state mismatch vs OR!
        _bmf_row("111111116", "SOLUTIA CIVIC GROUP 401 K", "TN", region="eo2", row_num=14, subsection="09"),  # name_family_contains -> held!
        _bmf_row("111111117", "MEADOW CHARITABLE TRUST", "VT", region="eo1", row_num=15, status="12"),  # non-active status -> held!
        _bmf_row("111111119", "QUIET HARBOR INSTITUTE", "ME", region="eo1", row_num=16),
        _bmf_row("273943866", "CENTER FOR BIOLOGICAL DIVERSITY INC", "AZ", region="eo3", row_num=120457, ntee="D20"),
        _bmf_row("311036372", "NATIONWIDE MARSH HOSPITAL", "OH", region="eo2", row_num=20),
        _bmf_row("311036370", "NATIONWIDE MARSH HOSPITAL INC", "OH", region="eo2", row_num=21),
        _bmf_row("314379441", "NATIONWIDE MARSH HOSPITAL HOMECARE", "OH", region="eo2", row_num=22),
        _bmf_row("333333334", "HARBOR ARTS ALLIANCE", "ME", region="eo1", row_num=23),
        _bmf_row("555555551", "NEW ENGLAND FISCAL SPONSORS INC", "ME", region="eo1", row_num=24),
        _bmf_row("121212122", "MOUNTAIN RESCUE ASSOCIATION", "CO", region="eo3", row_num=25),
        _bmf_row("121212123", "TIMBERLINE SEARCH LEAGUE", "WY", region="eo3", row_num=26),  # state mismatch vs CO!
        _bmf_row("131313132", "COASTAL FISHERIES COUNCIL", "NC", region="eo2", row_num=27),
        _bmf_row("600000001", "PINE CREEK LAND TRUST INC", "MT", region="eo3", row_num=30),
        _bmf_row("600000002", "CIVIC FISCAL SPONSORS", "NY", region="eo1", row_num=31),
        _bmf_row("600000003", "UNITED PARISH CONFERENCE", "DC", region="eo1", row_num=32, gen="0928"),
        _bmf_row("600000004", "BAY AREA SPONSOR NETWORK INC", "CA", region="eo3", row_num=33),
        _bmf_row("900000001", "FIRST GRANTMAKER FUND", "NY", region="eo1", row_num=40),
        _bmf_row("900000002", "SECOND GRANTMAKER FUND", "NY", region="eo1", row_num=41),
    ]
    if mutate_bmf == "duplicate_ein":
        bmf_rows.append(dict(bmf_rows[0], source_row_number=999))

    region_counts = {r: sum(1 for row in bmf_rows if row["source_region"] == r) for r in ("eo1", "eo2", "eo3")}
    if mutate_bmf == "region_count_mismatch":
        region_counts["eo1"] += 5
    bmf_region_rows = [
        {
            "snapshot_date": BMF_DATE,
            "source_region": r,
            "region_label": f"Region {r}",
            "stated_states": ["NY"] if r == "eo1" else (["OH"] if r == "eo2" else ["AZ"]),
            "source_url": BMF_URL,
            "source_sha256": BMF_SHA,
            "byte_size": 1000,
            "observed_at": "2026-12-13T00:00:00Z",
            "last_modified": "2026-12-08T00:00:00Z",
            "records": cnt,
            "directory_url": DIR_URL,
            "directory_sha256": DIR_SHA,
            "declared_record_count": sum(region_counts.values()),
            "snapshot_record_count": sum(region_counts.values()),
            "record_count_determination": "exact match",
        }
        for r, cnt in sorted(region_counts.items())
    ]

    # Build groups table (matching reassessed.parquet schema)
    numbers_by_group: dict[str, set[str]] = {name: set() for name in groups_map}
    for _, recipient, number, _, _, _ in grants_spec:
        clean_num = (number or "").strip()
        if not clean_num or not rec._EIN_RE.fullmatch(clean_num):
            continue
        for name in groups_map:
            if review.legal_core(review.bridge_key(recipient)) == review.legal_core(review.bridge_key(name)):
                numbers_by_group[name].add(clean_num)
    names_on_returns: dict[str, set[str]] = {}
    for ein, org_name, _, _ in returns:
        names_on_returns.setdefault(ein, set()).add(org_name)

    groups_rows = [
        {
            "key_hash": review.key_hash(name),
            "posts": 15,
            "dockets": 3,
            "agencies": 1,
            "ein": ein,
            "names_on_returns": sorted(names_on_returns[ein]),
            "grant_numbers": sorted(numbers_by_group[name]) or None,
            "review_status": "from-comparison",
        }
        for name, ein in groups_map.items()
    ]

    filing_ids: dict[tuple[str, int, bool], str] = {}
    filings_rows = []
    for idx, (ein, org_name, year, amended) in enumerate(returns):
        fid = f"F{idx:04d}"
        filing_ids[(ein, year, amended)] = fid
        filings_rows.append(
            {
                "filing_id": fid,
                "ein": ein,
                "organization_name": org_name,
                "return_type": "990",
                "return_version": f"{year}v5.0",
                "tax_year": str(year),
                "tax_period_begin": f"{year}-01-01",
                "tax_period_end": f"{year}-12-31",
                "amended_status": "reported" if amended else "absent",
                "submission_year": year + 1,
                "source_locator_json": LOCATOR,
            }
        )

    grants_rows = []
    for idx, (grantor, recipient, number, state, purpose, irc_sec) in enumerate(grants_spec):
        amended = grantor == "900000002"
        children = [_entry("CityNm", "ANYTOWN"), _entry("StateAbbreviationCd", state)]
        if irc_sec:
            children.append(_entry("IRCSectionDesc", irc_sec))
        grants_rows.append(
            {
                "filing_id": filing_ids[(grantor, 2023, amended)],
                "ein": grantor,
                "source_xpath": f"/g[{idx}]",
                "recipient_ein": number,
                "recipient_name": recipient,
                "purpose": purpose,
                "cash_usd": 2500,
                "noncash_usd": 0,
                "entry_ordinal": idx,
                "submission_year": 2024,
                "source_locator_json": LOCATOR,
                "native_entry_json": json.dumps({"children": children}, separators=(",", ":")),
            }
        )

    # Synthetic catalog
    text = pa.string()
    orgs = [
        (ORG_ALIAS_OK, "MOUNTAIN RESCUE ASSOCIATION", "sam_registrant", "CO", "active", "publishable"),
        (ORG_ALIAS_DEMOTE, "TIMBERLINE SEARCH LEAGUE", "sam_registrant", "CO", "active", "publishable"),
        (ORG_UNVERIFIED, "COASTAL FISHERIES COUNCIL LLC", "sam_registrant", "NC", "active", "publishable"),
        (ORG_INTERNAL_ONLY, "QUIET HARBOR INSTITUTE", "sam_registrant", "ME", "active", "internal_evidence_only"),
        (ORG_CAT_PUBLIC_UNIV, "STATE PUBLIC UNIVERSITY", "postsecondary_institution", "UT", "active", "publishable"),
        (ORG_CAT_PLACEHOLDER, "SYNTHETIC PLACEHOLDER COLLEGE", "postsecondary_institution", "CA", "active", "publishable"),
        (ORG_CAT_CONFLICT, "OTHER CATALOG COLLEGE", "postsecondary_institution", "UT", "active", "publishable"),
    ]
    identifiers = [
        ("sam", "UEIALIAS0001", ORG_ALIAS_OK, None),
        ("sam", "UEIDEMOTE001", ORG_ALIAS_DEMOTE, None),
        ("ein", "700000001", ORG_CAT_PUBLIC_UNIV, None),
        ("ein", "000000000", ORG_CAT_PLACEHOLDER, None),
        ("ein", "700000002", ORG_CAT_CONFLICT, None),
    ]
    cat_root = root / "catalog"
    catalog = {
        "release": "urn:test:release:synth-v42",
        "effective_date": "2026-11-22",
        "tables": {
            "linked/organizations": _write(
                cat_root / "organizations.parquet",
                [
                    {
                        "org_id": oid,
                        "canonical_name": cname,
                        "org_kind": okind,
                        "parent_org_id": None,
                        "state": st,
                        "country": "US",
                        "status": status,
                        "audience": aud,
                    }
                    for oid, cname, okind, st, status, aud in orgs
                ],
                pa.schema([(n, text) for n in ("org_id", "canonical_name", "org_kind", "parent_org_id", "state", "country", "status", "audience")]),
            ),
            "linked/entity-labels": _write(
                cat_root / "labels.parquet",
                [
                    {
                        "entity_id": oid,
                        "label_kind": "canonical",
                        "label": cname,
                        "entity_kind": "organization",
                        "valid_from": None,
                        "valid_through": None,
                    }
                    for oid, cname, _, _, _, _ in orgs
                ],
                pa.schema([("entity_id", text), ("label_kind", text), ("label", text), ("entity_kind", text), ("valid_from", pa.date32()), ("valid_through", pa.date32())]),
            ),
            "linked/entity-identifiers": _write(
                cat_root / "identifiers.parquet",
                [
                    {
                        "entity_kind": "organization",
                        "source_system": sys_name,
                        "source_identifier": val,
                        "org_id": oid,
                        "valid_from": None,
                        "valid_through": vt,
                    }
                    for sys_name, val, oid, vt in identifiers
                ],
                pa.schema([("entity_kind", text), ("source_system", text), ("source_identifier", text), ("org_id", text), ("valid_from", pa.date32()), ("valid_through", pa.date32())]),
            ),
            "linked/entity-judgements": _write(
                cat_root / "judgements.parquet",
                [],
                pa.schema(
                    [(n, text) for n in ("judgement_id", "entity_kind", "left_source_system", "left_source_identifier", "right_source_system", "right_source_identifier", "judgement", "method_version")]
                    + [("retracted_at", pa.timestamp("us", tz="UTC"))]
                ),
            ),
            "linked/review-queue": _write(
                cat_root / "queue.parquet",
                [],
                pa.schema([(n, text) for n in ("queue_id", "category", "reason", "disposition", "ruling", "left_source_system", "left_source_identifier", "right_source_system", "right_source_identifier")]),
            ),
            "source/relationship-mentions": _write(
                cat_root / "mentions.parquet",
                [{"mention_system": "org_mention", "mention_identifier": "m:quiet", "mention_text": "Quiet Harbor Institute", "normalized_text": normalize_name("Quiet Harbor Institute")}],
                pa.schema([(n, text) for n in ("mention_system", "mention_identifier", "mention_text", "normalized_text")]),
            ),
            "source/bundle-identifier-claims": _write(
                cat_root / "claims.parquet",
                [{"claim_id": "claim-1", "source_system": "lda_registrant", "source_identifier": "4001"}],
                pa.schema([(n, text) for n in ("claim_id", "source_system", "source_identifier")]),
            ),
        },
    }

    # Comment bridge references + evidence (for newly-supported-comment-leads)
    lead_single_key = review.key_hash("Pine Creek Land Trust")
    lead_multi_key = review.key_hash("Youth Film Lab")
    refs_rows = [
        {"key_hash": lead_single_key, "source_name": "b_grants", "sys": "ein", "id": "600000001", "rule": 0, "version_flag": None, "org_id": None, "eligible": None},
        {"key_hash": lead_multi_key, "source_name": "b_grants", "sys": "ein", "id": "600000002", "rule": 0, "version_flag": None, "org_id": None, "eligible": None},
        {"key_hash": lead_multi_key, "source_name": "b_grants", "sys": "ein", "id": "600000005", "rule": 0, "version_flag": None, "org_id": None, "eligible": None},
    ]
    ev_rows = [
        {"key_hash": lead_single_key, "row_no": 101, "docket_id": "EPA-2025-0001", "comment_id": "EPA-2025-0001-0010", "agency_code": "EPA", "channel": "organization", "rule": "exact", "slot": "org", "role_hint": "filer_lead"},
        {"key_hash": lead_single_key, "row_no": 102, "docket_id": "DOI-2025-0002", "comment_id": "DOI-2025-0002-0004", "agency_code": "DOI", "channel": "organization", "rule": "exact", "slot": "org", "role_hint": "filer_lead"},
        {"key_hash": lead_multi_key, "row_no": 103, "docket_id": "FCC-2025-0003", "comment_id": "FCC-2025-0003-0001", "agency_code": "FCC", "channel": "organization", "rule": "exact", "slot": "org", "role_hint": "filer_lead"},
        {"key_hash": review.key_hash("River Valley Conservation League"), "row_no": 201, "docket_id": "EPA-2025-0001", "comment_id": "EPA-2025-0001-0099", "agency_code": "EPA", "channel": "organization", "rule": "exact", "slot": "org", "role_hint": "filer_lead"},
    ]

    half = len(grants_rows) // 2
    manifest = {
        "bmf": _write(root / "irs_eo_bmf.parquet", bmf_rows, _bmf_schema()),
        "bmf_regions": _write(root / "irs_eo_bmf_region_files.parquet", bmf_region_rows, _bmf_regions_schema()),
        "groups": _write(
            root / "groups.parquet",
            groups_rows,
            pa.schema(
                [
                    ("key_hash", pa.string()),
                    ("posts", pa.int64()),
                    ("dockets", pa.int64()),
                    ("agencies", pa.int64()),
                    ("ein", pa.string()),
                    ("names_on_returns", pa.list_(pa.string())),
                    ("grant_numbers", pa.list_(pa.string())),
                    ("review_status", pa.string()),
                ]
            ),
        ),
        "filings": [_write(root / "filings.parquet", filings_rows)],
        "grants": [
            _write(root / "grants-a.parquet", grants_rows[:half]),
            _write(root / "grants-b.parquet", grants_rows[half:]),
        ],
        "lobbying_clients": _write(
            root / "clients.parquet",
            [{"client_id": "9001", "registrant_id": "4001", "name": "COASTAL FISHERIES COUNCIL", "state": "NC", "effective_date": date(2022, 1, 1), "client_self_select": True, "url": "u", "source_sha256": "s"}],
        ),
        "lobbying_registrants": _write(
            root / "registrants.parquet",
            [{"registrant_id": "4001", "name": "Coastal Fisheries Council", "state": "NC", "url": "u", "source_sha256": "s"}],
        ),
        "name_references": _write(
            root / "references.parquet",
            refs_rows,
            pa.schema([("key_hash", text), ("source_name", text), ("sys", text), ("id", text), ("rule", pa.int64()), ("version_flag", text), ("org_id", text), ("eligible", pa.bool_())]),
        ),
        "comment_evidence": _write(
            root / "evidence.parquet",
            ev_rows,
            pa.schema([("key_hash", text), ("row_no", pa.int64()), ("docket_id", text), ("comment_id", text), ("agency_code", text), ("channel", text), ("rule", text), ("slot", text), ("role_hint", text)]),
        ),
        "catalog": catalog,
        "expected": {
            "bmf_regions": ["eo1", "eo2", "eo3"],
            "bmf_rows": len(bmf_rows),
            "reported_grants": len(grants_rows),
            "queue_groups": len(groups_map),
        },
    }
    manifest_path = root / "inputs.json"
    manifest_path.write_text(json.dumps(manifest, indent=2, default=str), encoding="utf-8")
    return manifest_path


@pytest.fixture(scope="module")
def synth_run(tmp_path_factory: pytest.TempPathFactory) -> dict[str, Any]:
    root = tmp_path_factory.mktemp("grant-reconcile")
    manifest = build_synthetic_inputs(root / "inputs")
    out = root / "out"
    inputs = rec.load_inputs(manifest)
    summary = rec.run(inputs, out, work=root / "work.duckdb", threads=2, memory_limit="2GB")
    verification = rec.verify(inputs, out)
    return {
        "root": root,
        "manifest": manifest,
        "inputs": inputs,
        "out": out,
        "summary": summary,
        "verification": verification,
    }


def _by_key(out: Path, filename: str, key_col: str) -> dict[Any, dict[str, Any]]:
    return {row[key_col]: row for row in pq.read_table(out / filename).to_pylist()}


def test_population_a_closed_categories_and_separation(synth_run: dict[str, Any]) -> None:
    out = synth_run["out"]
    assert synth_run["verification"]["failures"] == []

    # Row-level accounting separates blank, malformed, placeholder, grantor-own, and valid EINs.
    row_classes = _by_key(out, "grant-row-classes.parquet", "row_value_class")
    assert row_classes["blank"]["grant_rows"] == 2
    assert row_classes["blank"]["amended_grant_rows"] == 1
    assert row_classes["malformed"]["grant_rows"] == 1
    assert row_classes["placeholder"]["grant_rows"] == 2
    assert row_classes["grantor_own_number"]["grant_rows"] == 1
    assert sum(r["grant_rows"] for r in row_classes.values()) == synth_run["summary"]["grant_scope"]["reported_grants"]

    # Blank rows are tracked in blank-recipient-summary and never invented as EINs in recipient-numbers.
    blanks = pq.read_table(out / "blank-recipient-summary.parquet").to_pylist()
    assert sum(row["grant_rows"] for row in blanks) == 2

    nums = _by_key(out, "recipient-numbers.parquet", "reported_value")
    assert all(row["reconciliation_class"] in rec.RECONCILIATION_CLASSES for row in nums.values())
    assert all(row["entity_id"] is None for row in nums.values())

    # Consistent roster match (missing baseline)
    assert nums["600000001"]["in_missing_baseline"] is True
    assert nums["600000001"]["reconciliation_class"] == "consistent_roster_match"
    assert nums["600000001"]["grant_rows"] == 2
    assert nums["600000001"]["grant_rows_from_amended_filings"] == 1
    assert nums["600000001"]["bmf_source_region"] == "eo3"
    assert nums["600000001"]["bmf_source_row_number"] == 30

    # Fiscal sponsor c/o wording stays flagged while sponsor EIN stays distinct
    assert nums["600000002"]["reconciliation_class"] == "consistent_roster_match"
    assert nums["600000002"]["grant_rows_with_fiscal_sponsor_signal"] == 1

    # Group exemption parent & fiscal sponsor incompatible names stay conflicting_roster_name
    assert nums["600000003"]["reconciliation_class"] == "conflicting_roster_name"
    assert nums["600000003"]["roster_name_conflict_kind"] == "mixed_agree_and_conflict"
    assert nums["600000003"]["bmf_group_exemption_number"] == "0928"

    assert nums["600000004"]["reconciliation_class"] == "conflicting_roster_name"
    assert nums["600000004"]["roster_name_conflict_kind"] == "all_incompatible"
    assert nums["600000004"]["grant_rows_with_fiscal_sponsor_signal"] == 1

    # Unknown absent from roster, filers, catalog
    assert nums["600000005"]["in_missing_baseline"] is True
    assert nums["600000005"]["reconciliation_class"] == "unknown_absent_from_roster"

    # Placeholders take precedence even over catalog ownership (000000000)
    assert nums["999999999"]["reconciliation_class"] == "placeholder_number"
    assert nums["000000000"]["reconciliation_class"] == "placeholder_number"
    assert nums["000000000"]["in_catalog_ein_index"] is True

    # Malformed & grantor-own
    assert nums["12-34567"]["reconciliation_class"] == "malformed_number"
    assert nums["12-34567"]["is_nine_digit"] is False
    assert nums["900000001"]["reconciliation_class"] == "grantor_own_number"

    # Historical / renamed (both renamed-in-BMF and former-filer-absent-from-BMF)
    assert nums["111111114"]["reconciliation_class"] == "historical_or_renamed"
    assert nums["111111118"]["reconciliation_class"] == "historical_or_renamed"

    # Cross-filed catalog-only & conflicting filer/catalog name
    assert nums["700000001"]["reconciliation_class"] == "cross_filed_catalog_only"
    assert nums["700000002"]["reconciliation_class"] == "conflicting_filer_or_catalog_name"
    assert nums["444444445"]["reconciliation_class"] == "conflicting_filer_or_catalog_name"


def test_population_b_clean_anchor_and_discrepancies(synth_run: dict[str, Any]) -> None:
    out = synth_run["out"]
    q = _by_key(out, "queue-recheck.parquet", "key_hash")
    assert all(row["entity_id"] is None for row in q.values())
    assert all(row["post_roster_decision"] in rec.POST_ROSTER_DECISIONS for row in q.values())

    # Confirmed: exact + state agrees, truncated BMF name, and own-return history match
    rv = q[review.key_hash("River Valley Conservation League")]
    assert rv["post_roster_decision"] == "roster_confirmed_anchor_eligible"
    assert rv["post_roster_new_id_basis"] == "ein_bmf_990_roster_confirmed"
    assert rv["own_roster_name_status"] == "exact_or_core_match"
    assert rv["own_roster_state_status"] == "state_agrees"
    assert rv["own_amended_filings"] == 1
    assert rv["decision_changed"] is True

    bot = q[review.key_hash("American Association of Prairie Botanists")]
    assert bot["post_roster_decision"] == "roster_confirmed_anchor_eligible"
    assert bot["own_roster_name_status"] == "bmf_truncated_name"

    grain = q[review.key_hash("Grain Processors Association")]
    assert grain["post_roster_decision"] == "roster_confirmed_anchor_eligible"
    assert grain["own_roster_name_status"] == "own_return_history_match"

    # Held for roster state mismatch
    cascade = q[review.key_hash("Cascade Trail Alliance")]
    assert cascade["prior_decision"] == "candidate_record_no_id_basis"
    assert cascade["post_roster_decision"] == "hold_roster_discrepancy"
    assert cascade["post_roster_new_id_basis"] == "held_roster_discrepancy"
    assert cascade["own_roster_state_status"] == "state_mismatch"
    assert "state_mismatch" in cascade["discrepancy_reasons"]

    # Held for roster name discrepancy (401k trust contains_core must NOT confirm!)
    solutia = q[review.key_hash("Solutia Civic Group")]
    assert solutia["post_roster_decision"] == "hold_roster_discrepancy"
    assert solutia["own_roster_name_status"] == "name_family_contains"
    assert "name_discrepancy" in solutia["discrepancy_reasons"]

    # Held for non-active exempt status code (12)
    meadow = q[review.key_hash("Meadow Charitable Trust")]
    assert meadow["post_roster_decision"] == "hold_roster_discrepancy"
    assert meadow["own_bmf_exempt_status_code"] == "12"
    assert "non_active_exempt_status" in meadow["discrepancy_reasons"]

    # Held for absence from BMF
    former = q[review.key_hash("Former Trade Coalition")]
    assert former["post_roster_decision"] == "hold_absent_from_roster"
    assert former["post_roster_new_id_basis"] == "held_absent_from_roster"
    assert former["own_in_roster"] is False

    # Both nonprofit_review (upstream W1 fix) and grant_recipient_reconcile (defense-in-depth)
    # hold an exact-name match whose ONLY catalog record is internal_evidence_only.
    quiet = q[review.key_hash("Quiet Harbor Institute")]
    assert quiet["prior_decision"] == "hold_existing_id_unverified"
    assert quiet["has_internal_catalog_match"] is True
    assert quiet["internal_catalog_org_ids"] == [ORG_INTERNAL_ONLY]
    assert quiet["post_roster_decision"] == "hold_existing_id_unverified"
    assert quiet["post_roster_new_id_basis"] == "held_existing_id_unverified"
    assert quiet["supported_org_id"] is None
    assert synth_run["summary"]["population_b_clean_internal_catalog_matches"] == 0

    # W-2: Same-EIN sibling spelling ("Biological Diversity Center", EIN 273943866) has clean prior_decision
    # and matching BMF history, but MUST inherit hold_conflicting_numbers because sibling "Center for Biological Diversity"
    # is conflict-held on the same own_ein!
    bdc = q[review.key_hash("Biological Diversity Center")]
    assert bdc["prior_decision"] == "candidate_record_no_id_basis"
    assert bdc["ein_has_sibling_conflict_hold"] is True
    assert bdc["post_roster_decision"] == "hold_conflicting_numbers"
    assert bdc["post_roster_new_id_basis"] == "held_conflicting_numbers"
    assert bdc["decision_changed"] is True

    # Nit 1: Direct unit test on post_roster_decide covering the defense-in-depth internal_evidence_only
    # and sibling-EIN hold guards even if handed a pre-fix candidate_record_no_id_basis row.
    dec_int, reason_int = rec.post_roster_decide(
        prior_decision="candidate_record_no_id_basis",
        own_in_roster=True,
        name_status="exact_or_core_match",
        state_status="state_agrees",
        exempt_status_code="01",
        prior_conflict_status=None,
        new_conflict_status=None,
        has_internal_catalog_match=True,
    )
    assert dec_int == "hold_existing_id_unverified"
    assert "non-publishable" in reason_int

    dec_sib, reason_sib = rec.post_roster_decide(
        prior_decision="candidate_record_no_id_basis",
        own_in_roster=True,
        name_status="exact_or_core_match",
        state_status="state_agrees",
        exempt_status_code="01",
        prior_conflict_status=None,
        new_conflict_status=None,
        sibling_ein_conflict_held=True,
    )
    assert dec_sib == "hold_conflicting_numbers"
    assert "sibling" in reason_sib

    dec_sib_ex, reason_sib_ex = rec.post_roster_decide(
        prior_decision="candidate_record_no_id_basis",
        own_in_roster=True,
        name_status="exact_or_core_match",
        state_status="state_agrees",
        exempt_status_code="01",
        prior_conflict_status=None,
        new_conflict_status=None,
        sibling_ein_existing_id_held=True,
    )
    assert dec_sib_ex == "hold_existing_id_unverified"
    assert "sibling" in reason_sib_ex

    # Alias confirmed vs alias demoted on BMF state mismatch vs unverified stays held
    mtn = q[review.key_hash("Mountain Rescue Association")]
    assert mtn["post_roster_decision"] == "propose_existing_id_alias"
    assert mtn["supported_org_id"] == ORG_ALIAS_OK
    assert mtn["held_supported_org_id"] is None

    timb = q[review.key_hash("Timberline Search League")]
    assert timb["prior_decision"] == "propose_existing_id_alias"
    assert timb["post_roster_decision"] == "hold_existing_id_unverified"
    assert timb["supported_org_id"] is None
    assert timb["held_supported_org_id"] == ORG_ALIAS_DEMOTE

    coastal = q[review.key_hash("Coastal Fisheries Council")]
    assert coastal["post_roster_decision"] == "hold_existing_id_unverified"
    assert coastal["supported_org_id"] is None


def test_conflicts_cbd_shape_and_roster_resolved_competing_eins(synth_run: dict[str, Any]) -> None:
    out = synth_run["out"]
    q = _by_key(out, "queue-recheck.parquet", "key_hash")
    comp = {
        (row["key_hash"], row["number"]): row
        for row in pq.read_table(out / "queue-competing-numbers-recheck.parquet").to_pylist()
    }

    # CBD regression case
    cbd_key = review.key_hash("Center for Biological Diversity")
    cbd = q[cbd_key]
    assert cbd["own_ein"] == "273943866"
    assert cbd["own_in_roster"] is True
    assert cbd["own_roster_name_status"] == "exact_or_core_match"
    assert cbd["own_roster_state_status"] == "state_agrees"
    assert cbd["own_bmf_ntee_code"] == "D20"
    assert cbd["own_bmf_source_region"] == "eo3"
    assert cbd["own_bmf_source_row_number"] == 120457
    assert cbd["post_roster_decision"] == "hold_conflicting_numbers"
    assert cbd["post_roster_conflict_status"] == "still_absent_from_roster"
    assert cbd["supported_org_id"] is None
    assert comp[(cbd_key, "273943066")]["post_roster_finding"] == "near_miss_absent_from_roster"
    assert comp[(cbd_key, "850420285")]["post_roster_finding"] == "unknown_absent_from_roster"

    case = rec.regression_case(out, "Center for Biological Diversity")
    assert case["decision"]["own_ein"] == "273943866"
    assert len(case["competing_numbers"]) == 2
    assert len(case["own_returns"]) == 3

    # Nationwide Marsh Hospital: near-miss 311036370 + unknown 314379441 BOTH resolve in BMF, group STAYS held!
    nmh_key = review.key_hash("Nationwide Marsh Hospital")
    nmh = q[nmh_key]
    assert nmh["prior_conflict_status"] == "roster_needed"
    assert nmh["post_roster_conflict_status"] == "other_numbers_identified"
    assert nmh["post_roster_decision"] == "hold_conflicting_numbers"
    assert nmh["decision_changed"] is True
    assert comp[(nmh_key, "311036370")]["prior_finding"] == "near_miss_unverified"
    assert comp[(nmh_key, "311036370")]["post_roster_finding"] == "roster_distinct_org_same_name"
    assert comp[(nmh_key, "314379441")]["post_roster_finding"] == "roster_distinct_org_related_name"

    # Harbor Arts Alliance: fiscal sponsor EIN resolves to other org in BMF, second stays absent -> partially resolved
    haa_key = review.key_hash("Harbor Arts Alliance")
    haa = q[haa_key]
    assert haa["post_roster_decision"] == "hold_conflicting_numbers"
    assert haa["post_roster_conflict_status"] == "partially_resolved_still_unknown"
    assert comp[(haa_key, "555555551")]["post_roster_finding"] == "roster_distinct_org_other_name"
    assert comp[(haa_key, "555555551")]["roster_relationship_hint"] == "fiscal_sponsor_signal"
    assert comp[(haa_key, "555555552")]["post_roster_finding"] == "unknown_absent_from_roster"


def test_comment_leads_reopenable_examples_and_non_inference(synth_run: dict[str, Any]) -> None:
    out = synth_run["out"]
    leads = _by_key(out, "newly-supported-comment-leads.parquet", "key_hash")
    assert leads[review.key_hash("Pine Creek Land Trust")]["lead_status"] == "single_ein_consistent_roster_lead"
    assert leads[review.key_hash("Pine Creek Land Trust")]["dockets"] == 2
    assert leads[review.key_hash("Youth Film Lab")]["lead_status"] == "multi_ein_held_with_roster_lead"
    assert all(row["entity_id"] is None for row in leads.values())
    assert all("do NOT establish or imply" in row["non_inference_notice"] for row in leads.values())

    examples = _by_key(out, "reopenable-examples.parquet", "example_kind")
    assert "missing_baseline_consistent_roster" in examples
    assert "cbd_own_number_grant" in examples
    assert "cbd_own_amended_return" in examples
    assert "queue_competing_resolved_near_miss" in examples
    ex_cons = examples["missing_baseline_consistent_roster"]
    assert ex_cons["grantor_filing_id"] and ex_cons["grant_source_xpath"] and ex_cons["grant_archive_sha256"]
    assert ex_cons["roster_source_region"] == "eo3" and ex_cons["roster_source_row_number"] == 30
    assert all(row["entity_id"] is None for row in examples.values())


def test_replay_determinism_checkpoint_and_ledger_untouched(synth_run: dict[str, Any], tmp_path: Path) -> None:
    # Static guard: module never imports spicyentities.ledger
    src = (REPO_ROOT / "src" / "spicyentities" / "grant_recipient_reconcile.py").read_text(encoding="utf-8")
    assert "spicyentities.ledger" not in src
    assert "import ledger" not in src

    def ledger_digests() -> dict[str, str]:
        return {
            p.name: hashlib.sha256(p.read_bytes()).hexdigest()
            for p in sorted((REPO_ROOT / "ledger").iterdir())
            if p.is_file()
        }

    before = ledger_digests()
    # Second full run from scratch -> byte-identical outputs
    replay_out = tmp_path / "replay"
    replay_summary = rec.run(synth_run["inputs"], replay_out, threads=2, memory_limit="2GB")
    assert replay_summary["outputs"] == synth_run["summary"]["outputs"]

    # Third run reusing the work DuckDB checkpoint -> scan skipped, byte-identical outputs
    ckpt_out = tmp_path / "ckpt"
    ckpt_summary = rec.run(
        synth_run["inputs"], ckpt_out, work=synth_run["root"] / "work.duckdb", threads=2, memory_limit="2GB"
    )
    assert ckpt_summary["scan_reused_from_checkpoint"] is True
    assert ckpt_summary["outputs"] == synth_run["summary"]["outputs"]
    assert ledger_digests() == before


def test_refusals_digest_corrupt_bmf_and_repo_out(tmp_path: Path) -> None:
    # 1. Refuses --out inside REPO_ROOT
    manifest = build_synthetic_inputs(tmp_path / "ok")
    with pytest.raises(ValueError, match="repository root"):
        rec.run(rec.load_inputs(manifest), REPO_ROOT / "private-should-refuse")

    # 2. Refuses tampered pinned input bytes
    bad_manifest = build_synthetic_inputs(tmp_path / "tampered")
    bmf_path = Path(json.loads(bad_manifest.read_text())["bmf"]["path"])
    bmf_path.write_bytes(bmf_path.read_bytes() + b"x")
    with pytest.raises(ValueError, match="Pinned input changed"):
        rec.load_inputs(bad_manifest)

    # 3. Refuses duplicate EIN in BMF
    dup_manifest = build_synthetic_inputs(tmp_path / "dup", mutate_bmf="duplicate_ein")
    with pytest.raises(ValueError, match="Corrupt IRS EO BMF"):
        rec.run(rec.load_inputs(dup_manifest), tmp_path / "dup-out", threads=1)

    # 4. Refuses region count mismatch in BMF
    cnt_manifest = build_synthetic_inputs(tmp_path / "cnt", mutate_bmf="region_count_mismatch")
    with pytest.raises(ValueError, match="per-region row counts"):
        rec.run(rec.load_inputs(cnt_manifest), tmp_path / "cnt-out", threads=1)


def test_independent_verify_catches_tampering(synth_run: dict[str, Any], tmp_path: Path) -> None:
    # Copy outputs to a mutable scratch directory and tamper with each critical artifact
    import shutil

    def copy_out(name: str) -> Path:
        dst = tmp_path / name
        shutil.copytree(synth_run["out"], dst)
        return dst

    def resync_digest(out_dir: Path, table_key: str) -> None:
        # Even if an attacker ALSO rewrites summary.json digests, verify() must catch semantic tampering!
        sp = out_dir / "summary.json"
        s = json.loads(sp.read_text(encoding="utf-8"))
        fname = s["outputs"][table_key]["file"]
        s["outputs"][table_key]["sha256"] = rec.file_sha256(out_dir / fname)
        sp.write_text(json.dumps(s, indent=2), encoding="utf-8")

    # Attack 1: tamper reconciliation_class in recipient-numbers.parquet
    d1 = copy_out("t1")
    tbl = pq.read_table(d1 / "recipient-numbers.parquet")
    rows = tbl.to_pylist()
    for r in rows:
        if r["reported_value"] == "600000005":
            r["reconciliation_class"] = "consistent_roster_match"
    pq.write_table(pa.Table.from_pylist(rows, schema=tbl.schema), d1 / "recipient-numbers.parquet")
    resync_digest(d1, "recipient-numbers")
    v1 = rec.verify(synth_run["inputs"], d1)
    assert any("recipient-numbers[600000005]" in f for f in v1["failures"])

    # Attack 2: tamper queue-recheck.parquet to approve a state-mismatched group + leak entity_id
    d2 = copy_out("t2")
    qtbl = pq.read_table(d2 / "queue-recheck.parquet")
    qrows = qtbl.to_pylist()
    for r in qrows:
        if r["key_hash"] == review.key_hash("Cascade Trail Alliance"):
            r["post_roster_decision"] = "roster_confirmed_anchor_eligible"
            r["post_roster_new_id_basis"] = "ein_bmf_990_roster_confirmed"
            r["entity_id"] = "org:deadbeef00000001"
    pq.write_table(pa.Table.from_pylist(qrows, schema=qtbl.schema), d2 / "queue-recheck.parquet")
    resync_digest(d2, "queue-recheck")
    v2 = rec.verify(synth_run["inputs"], d2)
    assert any("non-null entity_id" in f for f in v2["failures"])
    assert any("queue-recheck[" in f and "mismatch" in f for f in v2["failures"])

    # Attack 3: tamper queue-recheck.parquet to ignore an internal_evidence_only catalog match!
    d3 = copy_out("t3")
    qtbl3 = pq.read_table(d3 / "queue-recheck.parquet")
    qrows3 = qtbl3.to_pylist()
    for r in qrows3:
        if r["key_hash"] == review.key_hash("Quiet Harbor Institute"):
            r["has_internal_catalog_match"] = False
            r["internal_catalog_org_ids"] = []
            r["post_roster_decision"] = "roster_confirmed_anchor_eligible"
            r["post_roster_new_id_basis"] = "ein_bmf_990_roster_confirmed"
    pq.write_table(pa.Table.from_pylist(qrows3, schema=qtbl3.schema), d3 / "queue-recheck.parquet")
    resync_digest(d3, "queue-recheck")
    v3 = rec.verify(synth_run["inputs"], d3)
    assert any(review.key_hash("Quiet Harbor Institute") in f for f in v3["failures"])

    # Attack 4: tamper queue-competing-numbers-recheck.parquet
    d4 = copy_out("t4")
    ctbl = pq.read_table(d4 / "queue-competing-numbers-recheck.parquet")
    crows = ctbl.to_pylist()
    crows[0]["post_roster_finding"] = "unknown_absent_from_roster"
    pq.write_table(pa.Table.from_pylist(crows, schema=ctbl.schema), d4 / "queue-competing-numbers-recheck.parquet")
    resync_digest(d4, "queue-competing-numbers-recheck")
    v4 = rec.verify(synth_run["inputs"], d4)
    assert any("queue-competing-numbers[" in f for f in v4["failures"])

    # Attack 5: raw digest tamper without resyncing summary.json
    d5 = copy_out("t5")
    gtbl = pq.read_table(d5 / "grant-row-classes.parquet")
    grows = gtbl.to_pylist()
    grows[0]["grant_rows"] += 1
    pq.write_table(pa.Table.from_pylist(grows, schema=gtbl.schema), d5 / "grant-row-classes.parquet")
    v5 = rec.verify(synth_run["inputs"], d5)
    assert any("digest mismatch" in f for f in v5["failures"])
    assert any("grant-row-classes[" in f for f in v5["failures"])


def test_sql_python_twin_parity() -> None:
    con = duckdb.connect(":memory:")
    con.execute(review._BRIDGE_MACROS)
    con.execute(rec._RECONCILE_MACROS)
    try:
        for val in ("000000000", "999999999", "123456789", "012345678", "273943866", "12-34567", None):
            sql_res = con.execute("SELECT is_placeholder_ein(?)", [val]).fetchone()[0]
            assert bool(sql_res) is rec.is_placeholder_ein(val)

        pairs = [
            ("Pine Creek Land Trust", "PINE CREEK LAND TRUST INC"),
            ("Youth Film Lab c/o Civic Fiscal Sponsors", "CIVIC FISCAL SPONSORS"),
            ("Center for Biological Diversity", "CENTER FOR BIOLOGICAL DIVERSITY"),
            ("American Bakers Association", "AMERICAN BAKERS ASSOC"),
            ("St Jude Parish", "UNITED STATES CATHOLIC CONFERENCE"),
            ("Art", "ART INSTITUTE"),
            ("", "SOMETHING"),
        ]
        for a, b in pairs:
            sql_c = con.execute(
                "SELECT name_compatible(bridge_key(?), legal_core(bridge_key(?)), bridge_key(?), legal_core(bridge_key(?)))",
                [a, a, b, b],
            ).fetchone()[0]
            assert bool(sql_c) is rec.name_compatible(a, b)
            sql_s = con.execute(
                "SELECT sort_name_compatible(bridge_key(?), legal_core(bridge_key(?)), bridge_key(?), legal_core(bridge_key(?)))",
                [a, a, b, b],
            ).fetchone()[0]
            assert bool(sql_s) is rec.sort_name_compatible(a, b)
    finally:
        con.close()


def test_post_roster_decide_uses_dynamic_snapshot_date() -> None:
    dec, reason = rec.post_roster_decide(
        prior_decision="candidate_record_no_id_basis",
        own_in_roster=False,
        name_status="absent_from_roster",
        state_status="absent_from_roster",
        exempt_status_code=None,
        prior_conflict_status=None,
        new_conflict_status=None,
        snapshot_date="2027-01-12",
    )
    assert dec == "hold_absent_from_roster"
    assert "2027-01-12" in reason and "2026-12-08" not in reason


@pytest.mark.skipif(
    not os.environ.get("SPICYENTITIES_GRANT_RECONCILE_DIR"),
    reason="set SPICYENTITIES_GRANT_RECONCILE_DIR to check the full private reconciliation output",
)
def test_full_real_record() -> None:
    out = Path(os.environ["SPICYENTITIES_GRANT_RECONCILE_DIR"])
    summary = json.loads((out / "summary.json").read_text(encoding="utf-8"))
    verification = json.loads((out / "verification.json").read_text(encoding="utf-8"))
    assert verification["failures"] == []
    assert summary["entity_ids_issued"] == 0
    assert summary["grant_scope"]["reported_grants"] == 5_385_429
    assert summary["grant_scope"]["nine_digit_recipient_eins"] == 659_428
    assert summary["grant_scope"]["missing_from_filers"] == 430_356
    assert summary["grant_scope"]["missing_from_filers_and_catalog"] == 428_571
    assert summary["grant_scope"]["missing_in_bmf_roster"] == 175_213
    assert summary["grant_scope"]["missing_absent_from_bmf_roster"] == 253_358
    assert summary["population_b_queue_groups"] == 1927
    assert summary["population_b_clean_internal_catalog_matches"] == 0

    cbd = rec.regression_case(out, "Center for Biological Diversity")
    assert cbd["decision"]["own_ein"] == "273943866"
    assert cbd["decision"]["own_in_roster"] is True
    assert cbd["decision"]["own_bmf_source_region"] == "eo3"
    assert cbd["decision"]["own_bmf_source_row_number"] == 120457
    assert cbd["decision"]["post_roster_decision"] == "hold_conflicting_numbers"
    assert cbd["decision"]["post_roster_conflict_status"] == "still_absent_from_roster"
    assert {c["number"]: c["post_roster_finding"] for c in cbd["competing_numbers"]} == {
        "273943066": "near_miss_absent_from_roster",
        "850420285": "unknown_absent_from_roster",
    }
