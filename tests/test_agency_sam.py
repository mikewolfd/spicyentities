"""ss-2rfc. SAM government type, office scope and organizational identity are separate facts."""

from __future__ import annotations

import json
from collections import Counter
from datetime import date
from hashlib import sha256
from pathlib import Path

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from spicyentities import _seed_data as seed, agencies, agency_sam as sam, guards
from spicyentities.bundles import BundleFile, Pins, load_pins
from spicyentities.ledger import EntityClaim, Ledger

from _artifacts import empty_unit_tables, require_phase2_bundles

EAC_ID = "org:349dce251495e1f9"
FORMER_ID = "org:594fb6245eb12632"
EAC_NAME = "Election Assistance Commission"
UNIT = "J82MNKEBUQK3"
LOCAL = "QTD7J6JMYGH3"
ARS = "agricultural-research-service"
VA = "veterans-affairs-department"


def _pins(tmp_path, *, fail=None):
    files = {}

    def add(name, rows):
        p = tmp_path / name
        if isinstance(rows, list):
            pq.write_table(pa.Table.from_pylist(rows), p)
        else:
            p.write_text(json.dumps(rows))
        files[name] = BundleFile(name, "P4", p, sha256(p.read_bytes()).hexdigest(), p.stat().st_size, None, "")

    raw = []
    for uei, name, dba, kind in (
        (sam.EAC_UEI, EAC_NAME, None, "US Federal Government"),
        (UNIT, "Agricultural Research Service", "Northeast Area", "U.S Federal Government"),
        (LOCAL, "Veterans Affairs Department", None, "US Local Government"),
    ):
        raw.append(
            dict(
                uei=uei,
                entity_structure_desc="U.S. Government Entity",
                entity_type_desc=kind,
                legal_business_name=name.upper(),
                dba_name=dba,
                entity_url="https://www.eac.gov/",
                city="Washington",
                state="DC",
                zip_code="20001",
                registration_status="Active",
                registration_expiration_date=date(2027, 6, 11),
            )
        )
    if fail == "site":
        raw[0]["entity_url"] = None
    if fail == "level":
        raw[1]["entity_type_desc"] = "US State Government"
    add(sam.SAM, raw)
    add(
        sam.CANDIDATES,
        [
            dict(
                source_identifier=row["uei"],
                source_system="sam",
                name=row["legal_business_name"],
                attributes=json.dumps(
                    {"state": "DC", "registrations": 1, "dba_names": [row["dba_name"]] if row["dba_name"] else []}
                ),
                provenance_sha256=files[sam.SAM].sha256,
            )
            for row in raw
        ],
    )
    review = {sam.EAC: {sam.EAC_UEI: "same"}, ARS: {UNIT: "unit"}, VA: {LOCAL: "hold"}}
    if fail == "omit":
        review.pop(ARS)
    if fail == "escalate":
        review[VA][LOCAL] = "same"
    add(
        sam.REVIEW,
        dict(
            review=review,
            reviewed_at="2026-12-20T16:19:00Z",
            previous_public_eac_ids={sam.EAC: EAC_ID, sam.EAC_UEI: FORMER_ID},
            decisions={"same": "Compared the EAC registration to agency evidence."},
            sam_sha256=files[sam.SAM].sha256 if fail != "repin" else "0" * 64,
            candidates_sha256=files[sam.CANDIDATES].sha256,
        ),
    )
    return Pins(files, (str(tmp_path), files[sam.REVIEW].sha256))


def _agencies():
    return [
        seed._org(
            ("federal_agencies", slug),
            name,
            "federal_agency",
            identifiers=[("federal_agencies", slug)],
            audience="publishable",
        )
        for slug, name in [
            (sam.EAC, EAC_NAME),
            (ARS, "Agricultural Research Service"),
            (VA, "Veterans Affairs Department"),
        ]
    ]


@pytest.mark.parametrize(
    ("fail", "reason"),
    [
        ("site", "headquarters"),
        ("level", "government type"),
        ("omit", "Unreviewed exact-name"),
        ("escalate", "Only the reviewed EAC"),
        ("repin", "reviewed registration export"),
    ],
)
def test_review_refuses_unverified_associations(tmp_path, fail, reason):
    with pytest.raises(ValueError, match=reason):
        sam.add_registrations(_agencies(), _pins(tmp_path, fail=fail))


def test_sole_register_owner_and_regional_units_retain_issued_ids(tmp_path):
    pins = _pins(tmp_path)
    specs = _agencies()
    sam.add_registrations(specs, pins)
    by_anchor = {s["anchor"]: s for s in specs}
    assert ("sam", LOCAL) not in by_anchor
    assert by_anchor["sam", UNIT]["parent"] == ("federal_agencies", ARS)
    assert by_anchor["sam", UNIT]["labels"][-1] == ("dba", "Northeast Area", None, None)
    assert by_anchor[sam.EAC_SAM]["identifiers"] == []
    assert by_anchor[sam.EAC_ANCHOR]["identifiers"][-1] == ("sam", sam.EAC_UEI, False, None, None)
    old = {s["anchor"]: f"org:{i:016x}" for i, s in enumerate(specs)}
    old.update({sam.EAC_ANCHOR: EAC_ID, sam.EAC_SAM: FORMER_ID})
    ledger = Ledger(tmp_path, {("organization", *k): v for k, v in old.items()}, "")
    claims = [EntityClaim("organization", s["anchor"], tuple(i[:2] for i in s["identifiers"])) for s in specs]
    assert ledger.resolve(claims, recovery_systems=guards.anchor_recovery_systems()) == (old, [])
    evidence = {"claims": [], "judgements": []}
    sam.record_evidence(evidence, old, pins)
    assert len(evidence["judgements"]) == 1
    with pytest.raises(ValueError, match="public IDs"):
        sam.record_evidence(evidence, old | {sam.EAC_SAM: "org:eeeeeeeeeeeeeeee"}, pins)
    with duckdb.connect() as c:
        orgs = pa.Table.from_pylist(
            [dict(org_id=old[s["anchor"]], parent_org_id=old.get(s["parent"]), **s["row"]) for s in specs]
        )
        ids = pa.Table.from_pylist(
            [
                dict(source_system=sys, source_identifier=val, org_id=old[s["anchor"]])
                for s in specs
                for sys, val, *_ in s["identifiers"]
            ]
        )
        c.register("organizations", orgs)
        c.register("entity_identifiers", ids)
        c.register("bundle_identifier_claims", pa.Table.from_pylist(evidence["claims"]))
        rule = next(
            r["query"] for r in guards.entity_resolution_guards() if r["name"] == "guard:sam-federal-registrations"
        )
        assert c.execute(rule).fetchone() == (0,)
        c.execute("CREATE TABLE broken AS SELECT * FROM organizations")
        c.execute(
            "UPDATE broken SET org_kind='sam_registrant', parent_org_id=NULL WHERE org_kind='federal_agency_unit'"
        )
        assert c.execute(rule.replace("FROM organizations", "FROM broken")).fetchone() == (1,)
        c.execute(
            "UPDATE broken SET org_kind='federal_agency_unit', parent_org_id=? WHERE org_kind='sam_registrant'",
            [EAC_ID],
        )
        assert c.execute(rule.replace("FROM organizations", "FROM broken")).fetchone() == (1,)
        c.execute("CREATE TABLE people(person_id VARCHAR, status VARCHAR, audience VARCHAR)")
        retired = by_anchor[sam.EAC_SAM]
        target, reason, since = retired["redirect"]
        c.register("entity_redirects", pa.table({"superseded_id": [FORMER_ID], "current_id": [old[target]]}))
        c.register(
            "entity_lifecycle_events",
            pa.table(
                {
                    "entity_id": [FORMER_ID],
                    "event_kind": [reason],
                    "related_entity_id": [old[target]],
                    "effective_on": [since],
                }
            ),
        )
        empty_unit_tables(c)
        sql = Path("datamap/answers/sql/entity_resolution.sql").read_text()
        assert c.execute(
            f"SELECT current_entity_id, audience FROM ({sql}) WHERE entity_id=$old",
            {"as_of": "2026-11-22", "old": FORMER_ID},
        ).fetchone() == (EAC_ID, "publishable")


def test_retained_sam_review_keeps_one_identity_per_uei_and_recorded_scope():
    require_phase2_bundles()
    pins = load_pins()
    _, records = sam.registrations(pins)
    assert Counter(row["decision"] for row in records.values()) == {
        "same": 1,
        "unit": 36,
        "registration": 28,
        "hold": 16,
        "unlinked": 424,
    }
    rows = agencies.seed_agencies(agencies.load_agency_view())
    by_fr = {r["id"]: r for r in rows}
    specs = [seed._agency_spec(r, by_fr, {}) for r in rows if r["successor_id"] is None]
    sam.add_registrations(specs, pins)
    assert all(sum(i[0] == "sam" for i in s["identifiers"]) <= 1 for s in specs)
    owners = [i[1] for s in specs for i in s["identifiers"] if i[0] == "sam"]
    assert len(owners) == len(set(owners)) == 489
    assert owners.count("CTNUMYSL3TJ5") == 1  # three Smithsonian EFT rows
    assert LOCAL not in owners
    assert sum(s["parent"] == ("federal_agencies", ARS) for s in specs if s["anchor"][0] == "sam") == 7
