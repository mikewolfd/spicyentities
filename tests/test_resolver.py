"""The same path builds, seals and queries a small audited public snapshot."""

from datetime import date
import json
import sqlite3

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from spicyentities.resolver import DATABASE, PackError, Resolver, digest
from spicyentities.resolver_pack import build, challenge

DAY = date(2026, 12, 1)


def export(root, *, private=False, dangling=False, unit_error=None):
    orgs = [
        ("org:a", "Hart InterCivic, Inc.", "vendor", "TX", "org:a"),
        ("org:b", "Commission", "agency", None, "org:b"),
        ("org:c", "Commission", "registrant", "DC", "org:c"),
        ("org:d", "Old Hart", "vendor", "TX", "org:a"),
    ]
    people = [("person:a", "Charles M. Example Jr.", "legislator", None, "person:a")]
    entities = orgs + people
    tables = {
        "people": [dict(person_id=i, canonical_name=n, primary_role=r, audience="publishable")
                   for i, n, r, _, _ in people],
        "organizations": [dict(org_id=i, canonical_name=n, org_kind=r, state=s,
                                audience="internal_evidence_only" if private else "publishable")
                          for i, n, r, s, _ in orgs],
        "entity_resolution": [dict(entity_id=i, entity_kind="person" if i.startswith("person") else "organization",
                                   status="active" if i == target else "merged", audience="publishable", as_of=DAY,
                                   current_entity_id=target, current_successor_entity_ids=target if i != target else None)
                              for i, _, _, _, target in entities],
        "entity_redirects": [dict(superseded_id="org:d", current_id="org:a")],
        "entity_labels": [dict(entity_id=i, entity_kind="person" if i.startswith("person") else "organization",
                               label=n, label_kind="canonical", tenure=0, valid_from=DAY, valid_through=None)
                          for i, n, *_ in entities] + [
            dict(entity_id="org:private" if dangling else "org:b", entity_kind="organization", label="Commission X",
                 label_kind="short", tenure=1, valid_from=None, valid_through=DAY),
            dict(entity_id="org:b", entity_kind="organization", label="Expired", label_kind="former",
                 tenure=0, valid_from=None, valid_through=date(2025, 1, 1))],
        "entity_identifiers": [
            dict(entity_kind="person", person_id="person:a", org_id=None, source_system="lis",
                 source_identifier="S1", valid_from=DAY, valid_through=None),
            dict(entity_kind="organization", person_id=None, org_id="org:c", source_system="sam",
                 source_identifier="EXPIRED", valid_from=None, valid_through=date(2025, 1, 1)),
            dict(entity_kind="organization", person_id=None, org_id="org:b", source_system="sam",
                 source_identifier="ACTIVE", valid_from=None, valid_through=DAY)],
    }
    if unit_error:
        unit = "gov_unit:a"
        tables["government_units"] = [dict(gov_unit_id=unit, canonical_name="Vermont",
                                           unit_kind="state", audience="publishable")]
        tables["government_unit_codes"] = [dict(gov_unit_id=unit, source_system="census_state_fips",
                                                source_identifier="50", valid_from=DAY, valid_through=None,
                                                audience="publishable")]
        resolution = dict(entity_id=unit, entity_kind="gov_unit", status="active", audience="publishable",
                          as_of=DAY, current_entity_id=unit, current_successor_entity_ids=unit)
        tables["entity_resolution"].append(resolution)
        if unit_error == "nonunit":
            tables["entity_resolution"][0]["current_successor_entity_ids"] = unit
        else:
            resolution[unit_error] = "person:a"
    root.mkdir()
    m = {"schemaVersion": "spicyentities.publication.v1", "privacyAudit": {"passed": True},
         "prefix": "snapshot", "releaseId": "test", "tables": {}}
    (root / "snapshot").mkdir()
    for name, rows in tables.items():
        f = root / "snapshot" / (name + ".parquet")
        pq.write_table(pa.Table.from_pylist(rows), f)
        m["tables"][name] = dict(rows=len(rows), audience="publishable", bytes=f.stat().st_size,
                                 path=f.relative_to(root).as_posix(), sha256=digest(f))
    pointer = root / "publication.v1.json"
    pointer.write_text(json.dumps(m))
    return digest(pointer)


@pytest.fixture
def packed(tmp_path):
    root = tmp_path / "public"
    pin = export(root)
    target = tmp_path / "pack"
    result = build(root, target, publication_sha256=pin)
    return target, result["sealSha256"]


def test_bound_reader_and_filters(packed):
    path, seal = packed
    with Resolver(path, seal_sha256=seal) as r:
        assert r.resolve(" HART  InterCivic ")["entity_id"] == "org:a"
        assert r.resolve("Hart InterCivic LLC")["verdict"] == "ABSTAIN"
        assert r.resolve("Commission", limit=1)["verdict"] == "AMBIGUOUS"
        assert r.resolve("Commission", state="dc")["entity_id"] == "org:c"
        assert r.resolve("Commission", role="agency")["entity_id"] == "org:b"
        assert r.resolve("Commission X", as_of_date=DAY.isoformat())["tenure"] == 1
        assert r.resolve("Expired")["verdict"] == "ABSTAIN"
        assert r.resolve(source_system="sam", source_identifier="EXPIRED")["verdict"] == "ABSTAIN"
        assert r.resolve("Old Hart", source_system="sam", source_identifier="ACTIVE")["verdict"] == "ABSTAIN"
        assert r.resolve(source_system="org_mention", source_identifier="lda-affiliated-org:0123456789abcdef") == {
            "release_id": r.release_id, "as_of_date": r.as_of.isoformat(),
            "verdict": "ABSTAIN", "entity_id": None, "reason": "mention_key_not_assignable",
        }
        assert r.resolve(source_system="person_mention", source_identifier="witness:0123456789abcdef")["reason"] == "mention_key_not_assignable"
        assert r.resolve(source_system="sam", source_identifier="ACTIVE")["entity_id"] == "org:b"
        redirect = r.resolve(source_system="entity_id", source_identifier="org:d")
        assert redirect["entity_id"] == "org:d"
        assert redirect["current_entity_id"] == "org:a"
        former = r.resolve("Old Hart")
        assert former["entity_id"] == former["current_entity_id"] == "org:a"
        assert former["matched_entity_id"] == "org:d" and former["label"] == "Old Hart"
        assert former["canonical_name"] == "Hart InterCivic, Inc."
        assert redirect["current_successor_entity_ids"] == ["org:a"]
        assert r.resolve("Sen. Chuck Example", role="legislator")["entity_id"] == "person:a"
        for query in ("Judge Charles Example", "Charles K. Example", "Charles M. Example Sr.",
                      "Robert Example", "Example", "x' OR 1=1 --", '"* OR rowid:1'):
            assert r.resolve(query)["verdict"] == "ABSTAIN", query
        with pytest.raises(ValueError):
            r.resolve("Commission", as_of_date="2000-01-01")
        with pytest.raises(ValueError):
            r.resolve("Commission", source_identifier="s")
        with pytest.raises(TimeoutError):
            r.resolve("Commission", timeout=0)
        with pytest.raises(sqlite3.OperationalError, match="readonly"):
            r._con.execute("DELETE FROM entity")
        same = {"expected": "different", "entity_kind": "organization", "item_id": "forced",
                "left": {"system": "entity_id", "id": "org:a"}, "right": {"system": "entity_id", "id": "org:d"}}
        with pytest.raises(ValueError, match="Challenge violation"):
            challenge(r, [same])


def test_reproducible_seal_and_mutation_refusal(packed, tmp_path):
    path, seal = packed
    root = tmp_path / "public"
    second = tmp_path / "other"
    assert build(root, second, publication_sha256=digest(root / "publication.v1.json"))["sealSha256"] == seal
    with pytest.raises(FileExistsError):
        build(root, path, publication_sha256="0"*64)
    with pytest.raises(PackError, match="seal"):
        Resolver(path, seal_sha256="0"*64)
    with Resolver(path, seal_sha256=seal) as r:
        (path / "extra").touch()
        with pytest.raises(PackError, match="closed"):
            r.resolve("Hart InterCivic")
        (path / "extra").unlink()
        with (path / DATABASE).open("ab") as f:
            f.write(b"changed")
        with pytest.raises(PackError, match="changed"):
            r.resolve("Hart InterCivic")
    with pytest.raises(PackError, match="disagree"):
        Resolver(path, seal_sha256=seal)


@pytest.mark.parametrize("case", ["private", "dangling", "altered", "wrong_pin"])
def test_fails_closed_before_sealing(tmp_path, case):
    root, target = tmp_path / "input", tmp_path / "new"
    pin = export(root, private=case == "private", dangling=case == "dangling")
    if case == "altered":
        (root / "snapshot" / "people.parquet").write_bytes(b"other")
    with pytest.raises((ValueError, sqlite3.IntegrityError)):
        build(root, target, publication_sha256=pin if case != "wrong_pin" else "0"*64)
    assert not target.exists()


@pytest.mark.parametrize("field", ["current_entity_id", "current_successor_entity_ids", "nonunit"])
def test_government_successors_cannot_cross_identity_domains(tmp_path, field):
    root, target = tmp_path / "input", tmp_path / "new"
    pin = export(root, unit_error=field)
    with pytest.raises(ValueError, match="successor"):
        build(root, target, publication_sha256=pin)
    assert not target.exists()


def test_v42_local_acceptance():
    """Exercise the published consumer with examples from the eavs_clc companion modules."""
    import os
    from statistics import median, quantiles
    from time import perf_counter_ns
    from pathlib import Path

    if not os.environ.get("TEST_SPICYENTITIES_V42_PACK"):
        pytest.skip("set TEST_SPICYENTITIES_V42_PACK and TEST_SPICYENTITIES_V42_SEAL for public release checks")
    cases = [
        # companions/finance/vendor_checkbooks.py, companions/federal/fedreg.py
        ("Hart InterCivic", {}, "org:fdcc7b9553db5024"),
        ("Election Systems  and  Software", {}, "org:d579e50453e7429c"),
        ("Election Assistance Commission", {"role": "federal_agency"}, "org:349dce251495e1f9"),
        # companions/odcs.py, tests/test_benchmarks_turnout.py
        ("Bernie Sanders", {"role": "legislator"}, "person:4418e1ccd370a193"),
        ("Mitch McConnell", {"role": "legislator"}, "person:98c794acb948c063"),
        ("Amy Klobuchar", {"role": "legislator"}, "person:24bf912d779ebf59"),
        ("BIDEN, JOSEPH R. JR", {"role": "legislator"}, "person:b25d1426f45fa4b1"),
    ]
    start = perf_counter_ns()
    with Resolver(Path(os.environ["TEST_SPICYENTITIES_V42_PACK"]),
                  seal_sha256=os.environ["TEST_SPICYENTITIES_V42_SEAL"]) as r:
        assert r.release_id == "urn:spicyentities:release:seed-v42:36da6c6042b0"
        print(f"open and verify {(perf_counter_ns()-start)/1e6:.2f} ms")
        for name, kwargs, entity_id in cases:
            timings = []
            for _ in range(101):
                start = perf_counter_ns()
                hit = r.resolve(name, **kwargs)
                timings.append((perf_counter_ns() - start) / 1e6)
                assert hit["verdict"] == "MATCH" and hit["entity_id"] == entity_id
            p95 = quantiles(timings[1:], n=20)[18]
            print(f"{name}: first {timings[0]:.3f}, warm p50 {median(timings[1:]):.3f}, p95 {p95:.3f} ms")
            assert p95 < 10
        assert r.resolve("Election Assistance Commission")["verdict"] == "AMBIGUOUS"
        assert r.resolve("Jason Scism")["verdict"] == "AMBIGUOUS"
        for name in ("ES&S", "Nancy Pelosi Jr.", "Judge Nancy Pelosi", "Hart InterCivic LLC",
                     "Imaginary Voting Machines 9945", "Senator Unlistedtest Xyz"):
            assert r.resolve(name)["verdict"] == "ABSTAIN", name
