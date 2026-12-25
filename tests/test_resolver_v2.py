"""Comprehensive tests for Ring-1 compact resolver v2, real-BM25 search, MHER guard, Ring-2 fallback, and zstd."""

from __future__ import annotations

from datetime import date
import json
import math
from pathlib import Path
import sqlite3

import backports.zstd as bzstd
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from spicyentities.resolver import (
    DATABASE,
    FORMAT_V1,
    FORMAT_V2,
    SEAL,
    SUPPORTED_FORMATS,
    ParquetRing2ExactIdLookup,
    Resolver,
    digest,
    pack_date,
    pack_entity_id,
    unpack_date,
    unpack_entity_id,
)
from spicyentities.resolver_pack import build, challenge

DAY = date(2026, 12, 24)


def _write_publication(
    root: Path,
    tables: dict[str, list[dict]],
    *,
    version: int = 1,
    partition_identifiers_by_kind: bool = False,
) -> str:
    root.mkdir(parents=True, exist_ok=True)
    prefix = "releases/test-v73"
    rel_dir = root / prefix
    rel_dir.mkdir(parents=True, exist_ok=True)
    manifest: dict = {
        "schemaVersion": f"spicyentities.publication.v{version}",
        "privacyAudit": {"passed": True},
        "prefix": prefix,
        "releaseId": "urn:spicyentities:release:test-v73:0001",
        "lockSha256": "a" * 64,
        "publishedAt": "2026-12-24T00:00:00Z",
        "tables": {},
    }

    for name, rows in tables.items():
        tbl = pa.Table.from_pylist(rows)
        if version == 1:
            p = rel_dir / f"{name}.parquet"
            pq.write_table(tbl, p)
            manifest["tables"][name] = {
                "rows": len(rows),
                "audience": "publishable",
                "bytes": p.stat().st_size,
                "path": p.relative_to(root).as_posix(),
                "sha256": digest(p),
            }
        else:
            if partition_identifiers_by_kind and name == "entity_identifiers":
                by_kind: dict[str, list[dict]] = {}
                for row in rows:
                    by_kind.setdefault(row["entity_kind"], []).append(row)
                parts = []
                total_bytes = 0
                total_rows = 0
                for ek in sorted(by_kind):
                    sub = by_kind[ek]
                    p_dir = rel_dir / name / f"entity_kind={ek}"
                    p_dir.mkdir(parents=True, exist_ok=True)
                    p = p_dir / "part-00.parquet"
                    pq.write_table(pa.Table.from_pylist(sub), p)
                    sz = p.stat().st_size
                    total_bytes += sz
                    total_rows += len(sub)
                    parts.append(
                        {
                            "partId": f"entity_kind={ek}",
                            "partitionValues": {"entity_kind": ek},
                            "path": p.relative_to(root).as_posix(),
                            "sha256": digest(p),
                            "bytes": sz,
                            "rows": len(sub),
                        }
                    )
                manifest["tables"][name] = {
                    "audience": "publishable",
                    "rows": total_rows,
                    "bytes": total_bytes,
                    "partitionKeys": ["entity_kind"],
                    "parts": parts,
                }
            else:
                p = rel_dir / f"{name}.parquet"
                pq.write_table(tbl, p)
                sz = p.stat().st_size
                sha = digest(p)
                manifest["tables"][name] = {
                    "audience": "publishable",
                    "rows": len(rows),
                    "bytes": sz,
                    "partitionKeys": [],
                    "parts": [
                        {
                            "partId": "single",
                            "partitionValues": {},
                            "path": p.relative_to(root).as_posix(),
                            "sha256": sha,
                            "bytes": sz,
                            "rows": len(rows),
                        }
                    ],
                }

    pointer = root / f"publication.v{version}.json"
    pointer.write_text(json.dumps(manifest, sort_keys=True), encoding="utf-8")
    return digest(pointer)


def _rich_v2_tables() -> dict[str, list[dict]]:
    """Rich synthetic release exercising Ring-1 vs Ring-2 split, redirect closure, duplicate PK labels,
    authority rank, MHER homonyms, legal-form conflicts, and CT Ring-2 challenge items."""
    orgs = [
        # Ring-1 Tier-1 ledger orgs (hex16 IDs -> 9-byte packed BLOB)
        ("org:0000000000000001", "Hart InterCivic, Inc.", "vendor", "TX", "org:0000000000000001"),
        ("org:0000000000000002", "Alpha & Beta Holdings LLC", "corporation", "DE", "org:0000000000000002"),
        # Homonym pair: exact same normalized name, very different authority_rank!
        ("org:0000000000000003", "Summit Health Group", "nonprofit", "CA", "org:0000000000000003"),
        ("org:0000000000000004", "Summit Health Group", "corporation", "NY", "org:0000000000000004"),
        # Multi-word search targets with different authority_rank (high-authority vs low-authority LLC)
        ("org:0000000000000005", "Election Assistance Commission", "federal_agency", "DC", "org:0000000000000005"),
        ("org:0000000000000006", "Election Assistance Advisory Group", "corporation", "WY", "org:0000000000000006"),
        ("org:0000000000000007", "Federal Election Commission", "federal_agency", "DC", "org:0000000000000007"),
        # Ring-1 ref_org via non-state_charter identifier (EIN)
        ("ref_org:1000000000000001", "Beacon Research Institute", "nonprofit", "MA", "ref_org:1000000000000001"),
        # Ring-1 ref_org via projected_relationships degree >= 1 (even though only state_charter ID!)
        ("ref_org:1000000000000002", "Graph Linked Charter LLC", "state_registered_entity", "CT", "ref_org:1000000000000002"),
        # Ring-1 via redirect closure: merged ref_org pointing to Ring-1 org:*
        ("ref_org:1000000000000003", "Legacy Hart Systems", "state_registered_entity", "TX", "org:0000000000000001"),
        # Ring-2 cold state_charter-only degree==0 ref_orgs (excluded from SQLite v2, resolved via ParquetRing2ExactIdLookup!)
        ("ref_org:2000000000000001", "Cold Charter One LLC", "state_registered_entity", "CT", "ref_org:2000000000000001"),
        ("ref_org:2000000000000002", "Cold Charter Two LLC", "state_registered_entity", "CT", "ref_org:2000000000000002"),
        ("ref_org:2000000000000003", "Cold Charter Delaware LLC", "state_registered_entity", "DE", "ref_org:2000000000000003"),
    ]
    # Add 40 background filler orgs so BM25 IDF behaves realistically (not tiny N=5).
    for i in range(100, 140):
        orgs.append(
            (f"org:000000000000{i:04x}", f"Northwind Logistics Group {i} Corp", "corporation", "OH", f"org:000000000000{i:04x}")
        )

    people = [
        ("person:0000000000000001", "Charles M. Example Jr.", "legislator", "person:0000000000000001"),
        ("person:0000000000000002", "Maria Elena Rivera", "lobbyist", "person:0000000000000002"),
    ]
    gov_units = [
        ("gov_unit:0000000000000001", "State of Vermont", "state", "gov_unit:0000000000000001"),
    ]

    org_rows = [
        dict(org_id=eid, canonical_name=name, org_kind=role, state=st, audience="publishable")
        for eid, name, role, st, _ in orgs
    ]
    person_rows = [
        dict(person_id=eid, canonical_name=name, primary_role=role, audience="publishable")
        for eid, name, role, _ in people
    ]
    gov_rows = [
        dict(gov_unit_id=eid, canonical_name=name, unit_kind=role, audience="publishable")
        for eid, name, role, _ in gov_units
    ]
    gov_code_rows = [
        dict(
            gov_unit_id="gov_unit:0000000000000001",
            source_system="census_state_fips",
            source_identifier="50",
            valid_from=DAY,
            valid_through=None,
            audience="publishable",
        )
    ]

    er_rows = []
    for eid, _, _, _, cur in orgs:
        er_rows.append(
            dict(
                entity_id=eid,
                entity_kind="organization",
                status="active" if eid == cur else "merged",
                audience="publishable",
                as_of=DAY,
                current_entity_id=cur,
                current_successor_entity_ids=cur if eid != cur else None,
            )
        )
    for eid, _, _, cur in people:
        er_rows.append(
            dict(
                entity_id=eid,
                entity_kind="person",
                status="active",
                audience="publishable",
                as_of=DAY,
                current_entity_id=cur,
                current_successor_entity_ids=None,
            )
        )
    for eid, _, _, cur in gov_units:
        er_rows.append(
            dict(
                entity_id=eid,
                entity_kind="gov_unit",
                status="active",
                audience="publishable",
                as_of=DAY,
                current_entity_id=cur,
                current_successor_entity_ids=cur,
            )
        )

    redirect_rows = [
        dict(superseded_id="ref_org:1000000000000003", current_id="org:0000000000000001"),
    ]

    label_rows = []
    for eid, name, _, _, _ in orgs:
        label_rows.append(
            dict(entity_id=eid, entity_kind="organization", label=name, label_kind="canonical", tenure=0, valid_from=DAY, valid_through=None)
        )
    for eid, name, _, _ in people:
        label_rows.append(
            dict(entity_id=eid, entity_kind="person", label=name, label_kind="canonical", tenure=0, valid_from=DAY, valid_through=None)
        )

    # Critical Live Edge Case #3: punctuation-collapsed PK duplicates for the SAME (k, owner, label_kind, tenure)
    # including NULL tenure -> TENURE_NULL_SENTINEL (-1) collisions!
    label_rows.extend(
        [
            dict(
                entity_id="org:0000000000000002",
                entity_kind="organization",
                label="Alpha and Beta Holdings, L.L.C.",
                label_kind="canonical",
                tenure=0,
                valid_from=date(2020, 1, 1),
                valid_through=None,
            ),
            dict(
                entity_id="org:0000000000000002",
                entity_kind="organization",
                label="ALPHA & BETA HOLDINGS LLC!",
                label_kind="alias",
                tenure=None,
                valid_from=date(2022, 1, 1),
                valid_through=date(2026, 12, 31),
            ),
            dict(
                entity_id="org:0000000000000002",
                entity_kind="organization",
                label="Alpha and Beta Holdings LLC",
                label_kind="alias",
                tenure=None,
                valid_from=date(2021, 1, 1),
                valid_through=None,
            ),
            # matching_alias must be excluded from resolver labels
            dict(
                entity_id="org:0000000000000001",
                entity_kind="organization",
                label="Secret Internal Matching Alias",
                label_kind="matching_alias",
                tenure=0,
                valid_from=DAY,
                valid_through=None,
            ),
            # Person alias for O(log N) person_label hydration test
            dict(
                entity_id="person:0000000000000002",
                entity_kind="person",
                label="Maria Rivera",
                label_kind="alias",
                tenure=None,
                valid_from=DAY,
                valid_through=None,
            ),
        ]
    )

    ident_rows = [
        dict(entity_kind="person", person_id="person:0000000000000001", org_id=None, source_system="lis", source_identifier="S1", valid_from=DAY, valid_through=None),
        # High authority_rank for Summit Health Group CA (org:3): 4 distinct source_systems
        dict(entity_kind="organization", person_id=None, org_id="org:0000000000000003", source_system="ein", source_identifier="111111111", valid_from=DAY, valid_through=None),
        dict(entity_kind="organization", person_id=None, org_id="org:0000000000000003", source_system="sam", source_identifier="SAM000000003", valid_from=DAY, valid_through=None),
        dict(entity_kind="organization", person_id=None, org_id="org:0000000000000003", source_system="lei", source_identifier="549300SUMMIT00000003", valid_from=DAY, valid_through=None),
        dict(entity_kind="organization", person_id=None, org_id="org:0000000000000003", source_system="sec", source_identifier="0000000003", valid_from=DAY, valid_through=None),
        # Low authority_rank for Summit Health Group NY (org:4): only 1 source_system
        dict(entity_kind="organization", person_id=None, org_id="org:0000000000000004", source_system="state_charter", source_identifier="US-NY|0004", valid_from=DAY, valid_through=None),
        # High authority_rank for Election Assistance Commission (org:5)
        dict(entity_kind="organization", person_id=None, org_id="org:0000000000000005", source_system="federal_agencies", source_identifier="EAC", valid_from=DAY, valid_through=None),
        dict(entity_kind="organization", person_id=None, org_id="org:0000000000000005", source_system="sam", source_identifier="EAC000000005", valid_from=DAY, valid_through=None),
        dict(entity_kind="organization", person_id=None, org_id="org:0000000000000005", source_system="lei", source_identifier="549300EAC00000000005", valid_from=DAY, valid_through=None),
        # Ring-1 ref_org via EIN
        dict(entity_kind="organization", person_id=None, org_id="ref_org:1000000000000001", source_system="ein", source_identifier="222222222", valid_from=DAY, valid_through=None),
        # Ring-1 ref_org via projected_relationships (state_charter only)
        dict(entity_kind="organization", person_id=None, org_id="ref_org:1000000000000002", source_system="state_charter", source_identifier="US-CT|7777777", valid_from=DAY, valid_through=None),
        # Ring-2 cold state_charter-only ref_orgs matching CT challenge items ch-eb0b186af5b7 & ch-ab9e1e6faea1!
        dict(entity_kind="organization", person_id=None, org_id="ref_org:2000000000000001", source_system="state_charter", source_identifier="US-CT|0009001", valid_from=DAY, valid_through=None),
        dict(entity_kind="organization", person_id=None, org_id="ref_org:2000000000000002", source_system="state_charter", source_identifier="US-CT|0009002", valid_from=DAY, valid_through=None),
        dict(entity_kind="organization", person_id=None, org_id="ref_org:2000000000000001", source_system="state_charter", source_identifier="US-CT|0009101", valid_from=DAY, valid_through=None),
        dict(entity_kind="organization", person_id=None, org_id="ref_org:2000000000000003", source_system="state_charter", source_identifier="US-DE|0009102", valid_from=DAY, valid_through=None),
    ]

    proj_rows = [
        # Connects ref_org:1000000000000002 to Ring-1 via degree >= 1
        dict(
            subject_entity_id="ref_org:1000000000000002",
            object_entity_id="org:0000000000000001",
            relationship_type="subsidiary_of",
            audience="publishable",
        ),
        # Multi-family edges for org:5 (3 distinct families) vs single-family spam for org:6 (50 same-family edges)
        dict(
            subject_entity_id="org:0000000000000005",
            object_entity_id="org:0000000000000001",
            relationship_type="lobbied_agency",
            audience="publishable",
        ),
        dict(
            subject_entity_id="person:0000000000000001",
            object_entity_id="org:0000000000000005",
            relationship_type="appointed_to",
            audience="publishable",
        ),
        dict(
            subject_entity_id="org:0000000000000005",
            object_entity_id="org:0000000000000002",
            relationship_type="excluded_by_agency",
            audience="publishable",
        ),
    ] + [
        # Spam 50 edges in a single family (ownership_control) onto org:6 to prove authority_rank is spam-immune!
        dict(
            subject_entity_id="org:0000000000000006",
            object_entity_id=f"org:000000000000{100 + (i % 40):04x}",
            relationship_type="granted_to",
            audience="publishable",
        )
        for i in range(50)
    ]

    return {
        "organizations": org_rows,
        "people": person_rows,
        "government_units": gov_rows,
        "government_unit_codes": gov_code_rows,
        "entity_resolution": er_rows,
        "entity_redirects": redirect_rows,
        "entity_labels": label_rows,
        "entity_identifiers": ident_rows,
        "projected_relationships": proj_rows,
    }


def test_pack_unpack_entity_id_and_dates() -> None:
    """9-byte BLOB packing for canonical hex16 IDs + 0xFF escape for arbitrary test IDs + YYYYMMDD dates."""
    for eid in (
        "org:0123456789abcdef",
        "person:fedcba9876543210",
        "gov_unit:0000000000000001",
        "ref_org:a1b2c3d4e5f60718",
        "ref_person:0011223344556677",
    ):
        blob = pack_entity_id(eid)
        assert len(blob) == 9
        assert unpack_entity_id(blob) == eid

    for synthetic in ("org:a", "person:short", "org:UPPERHEX12345678", "custom:123"):
        blob = pack_entity_id(synthetic)
        assert blob[0] == 0xFF
        assert unpack_entity_id(blob) == synthetic

    assert pack_date(date(2026, 12, 24)) == 20261224
    assert pack_date("2026-12-24") == 20261224
    assert pack_date(None) is None
    assert unpack_date(20261224) == "2026-12-24"
    assert unpack_date(None) is None


def test_v2_schema_ring1_split_dedup_labels_and_authority_rank(tmp_path: Path) -> None:
    """Verify v2 DDL, Ring-1 exclusion of cold state_charter ref_orgs, PK label dedup, and spam-immune authority_rank."""
    pub_dir = tmp_path / "pub_v2"
    pin = _write_publication(pub_dir, _rich_v2_tables(), version=2, partition_identifiers_by_kind=True)
    pack_dir = tmp_path / "pack_v2"
    zst_file = tmp_path / "pack_v2.sqlite3.zst"

    receipt = build(pub_dir, pack_dir, publication_sha256=pin, emit_zst=True, zst_path=zst_file)
    assert receipt["format"] == FORMAT_V2
    assert receipt["compressed"]["codec"] == "zstd"
    assert receipt["compressed"]["path"] == zst_file.name
    assert receipt["zstSha256"] == receipt["compressed"]["sha256"] == digest(zst_file)
    assert zst_file.is_file()
    # Closed {SEAL, DATABASE} directory invariant strictly preserved even with emit_zst=True!
    assert set(p.name for p in pack_dir.iterdir()) == {SEAL, DATABASE}
    # Decompressing zst sidecar yields byte-identical SQLite database!
    assert bzstd.decompress(zst_file.read_bytes()) == (pack_dir / DATABASE).read_bytes()

    # Inspect raw SQLite v2 DDL & contents
    con = sqlite3.connect((pack_dir / DATABASE).as_uri() + "?mode=ro", uri=True)
    try:
        tables = {r[0]: r[1] for r in con.execute("SELECT name, sql FROM sqlite_master WHERE type='table'").fetchall()}
        for required in (
            "snapshot",
            "kind_dict",
            "status_dict",
            "system_dict",
            "role_dict",
            "label_kind_dict",
            "entity",
            "identifier",
            "label",
            "person_label",
            "person_name",
            "org_name",
        ):
            assert required in tables, f"Missing v2 table: {required}"
        assert "WITHOUT ROWID" in tables["label"].upper()
        assert "WITHOUT ROWID" in tables["person_label"].upper()
        assert "WITHOUT ROWID" in tables["identifier"].upper()
        assert "detail=full" in tables["org_name"]
        assert "detail=column" not in tables["org_name"]
        assert "columnsize=0" not in tables["org_name"]

        # Verify Ring-1 entity membership: cold state_charter-only degree==0 ref_orgs are excluded!
        stored_ids = {unpack_entity_id(r[0]) for r in con.execute("SELECT id FROM entity").fetchall()}
        assert "ref_org:1000000000000001" in stored_ids  # EIN -> Ring 1
        assert "ref_org:1000000000000002" in stored_ids  # projected_relationships degree>=1 -> Ring 1
        assert "ref_org:1000000000000003" in stored_ids  # redirect closure -> Ring 1
        assert "ref_org:2000000000000001" not in stored_ids  # Ring 2 excluded
        assert "ref_org:2000000000000002" not in stored_ids  # Ring 2 excluded
        assert "ref_org:2000000000000003" not in stored_ids  # Ring 2 excluded

        # Verify 9-byte BLOB storage for hex16 entity IDs
        lens = {len(r[0]) for r in con.execute("SELECT id FROM entity").fetchall()}
        assert lens == {9}

        # Verify matching_alias excluded from label
        lk_names = {r[0] for r in con.execute("SELECT name FROM label_kind_dict").fetchall()}
        assert "matching_alias" not in lk_names

        # Verify spam-immune authority_rank: org:5 (3 systems + 3 families = 6 -> ln(7))
        # strictly beats org:6 (0 systems + 50 edges in 1 family = 1 -> ln(2))!
        auth_by_id = {
            unpack_entity_id(r[0]): float(r[1])
            for r in con.execute("SELECT id, authority_rank FROM entity").fetchall()
        }
        assert math.isclose(auth_by_id["org:0000000000000005"], math.log(1 + 6), rel_tol=1e-6)
        assert math.isclose(auth_by_id["org:0000000000000006"], math.log(1 + 1), rel_tol=1e-6)
        assert auth_by_id["org:0000000000000005"] > auth_by_id["org:0000000000000006"]
    finally:
        con.close()

    # Verify Resolver opens v2 pack cleanly and resolves deduped labels, redirects, people, gov_units
    with Resolver(pack_dir, seal_sha256=receipt["sealSha256"]) as r:
        assert r.format == FORMAT_V2
        assert r.compressed == receipt["compressed"]
        # Punctuation-collapsed deduped label resolves cleanly without IntegrityError
        hit_ab = r.resolve("Alpha & Beta Holdings LLC")
        assert hit_ab["verdict"] == "MATCH" and hit_ab["entity_id"] == "org:0000000000000002"
        # Legal-form suffix preservation: conflicting LLC vs Inc MUST still ABSTAIN
        assert r.resolve("Hart InterCivic LLC")["verdict"] == "ABSTAIN"
        assert r.resolve("Hart InterCivic")["entity_id"] == "org:0000000000000001"
        # Redirect closure: merged ref_org resolves to Ring-1 active org:*
        redir = r.resolve("Legacy Hart Systems")
        assert redir["verdict"] == "MATCH"
        assert redir["entity_id"] == "org:0000000000000001"
        assert redir["matched_entity_id"] == "ref_org:1000000000000003"
        # matching_alias must NOT be searchable
        assert r.resolve("Secret Internal Matching Alias")["verdict"] == "ABSTAIN"
        # Person alias hydrated via slim person_label
        assert r.resolve("Sen. Chuck Example", role="legislator")["entity_id"] == "person:0000000000000001"
        assert r.resolve("Maria Rivera")["entity_id"] == "person:0000000000000002"
        # Gov unit exact lookup
        assert r.resolve("State of Vermont", entity_kind="gov_unit")["entity_id"] == "gov_unit:0000000000000001"
        assert r.resolve(source_system="census_state_fips", source_identifier="50")["entity_id"] == "gov_unit:0000000000000001"


def test_mher_homonym_guard_never_auto_picks_via_authority(tmp_path: Path) -> None:
    """MHER guard: >= 2 active entities sharing exact normalized name without context MUST return AMBIGUOUS."""
    pub_dir = tmp_path / "pub"
    pin = _write_publication(pub_dir, _rich_v2_tables(), version=2)
    pack_dir = tmp_path / "pack"
    receipt = build(pub_dir, pack_dir, publication_sha256=pin)

    with Resolver(pack_dir, seal_sha256=receipt["sealSha256"]) as r:
        # org:3 has 4 registries (high authority_rank) vs org:4 with 1 state_charter (low authority_rank).
        # Without state/role context, resolve() MUST return AMBIGUOUS (never auto-pick org:3!),
        # while ordering candidates with highest authority_rank first.
        res = r.resolve("Summit Health Group")
        assert res["verdict"] == "AMBIGUOUS"
        assert res["entity_id"] is None
        assert res["candidate_count"] == 2
        assert [c["entity_id"] for c in res["candidates"]] == [
            "org:0000000000000003",
            "org:0000000000000004",
        ]
        # With disambiguating context (state or role), resolves cleanly!
        assert r.resolve("Summit Health Group", state="NY")["entity_id"] == "org:0000000000000004"
        assert r.resolve("Summit Health Group", role="nonprofit")["entity_id"] == "org:0000000000000003"
        # search() also flags ambiguous=True on homonym collision!
        sres = r.search("Summit Health Group")
        assert sres["verdict"] == "AMBIGUOUS"
        assert sres["ambiguous"] is True
        assert sres["results"][0]["entity_id"] == "org:0000000000000003"


def test_real_bm25_search_ranking_and_zero_50_ood_nonsense(tmp_path: Path) -> None:
    """Real-BM25 org FTS5 returns non-zero scores, pins Stage-0 exact, preserves raw_bm25, and scores 0/50 OOD FPs."""
    pub_dir = tmp_path / "pub"
    pin = _write_publication(pub_dir, _rich_v2_tables(), version=2)
    pack_dir = tmp_path / "pack"
    receipt = build(pub_dir, pack_dir, publication_sha256=pin)

    with Resolver(pack_dir, seal_sha256=receipt["sealSha256"]) as r:
        # 1. Multi-token exact-token AND BM25: "Election Assistance" matches BOTH org:5 (high authority)
        #    and org:6 (low authority); real non-zero raw_bm25 is preserved unmodified and authority_rank lifts org:5!
        s1 = r.search("Election Assistance", entity_kind="organization", limit=5)
        assert s1["verdict"] == "MATCH"
        assert len(s1["results"]) == 2
        assert s1["results"][0]["entity_id"] == "org:0000000000000005"
        assert s1["results"][1]["entity_id"] == "org:0000000000000006"
        for hit in s1["results"]:
            assert hit["match_stage"] == "bm25_and"
            assert hit["raw_bm25"] is not None and hit["raw_bm25"] < -0.5
            expected_combined = (-hit["raw_bm25"]) + 0.25 * hit["authority_rank"]
            assert math.isclose(hit["combined_score"], expected_combined, rel_tol=1e-9)

        # 2. Stage-0 exact match pinned strictly above Stage-1 BM25 hits
        s2 = r.search("Election Assistance Commission", entity_kind="organization", limit=5)
        assert s2["results"][0]["entity_id"] == "org:0000000000000005"
        assert s2["results"][0]["match_stage"] == "exact"

        # 3. 4-token partial min-should-match >= ceil(0.75 * 4) = 3: matches 3-of-4 tokens cleanly
        s3 = r.search("Election Assistance Federal Commission", entity_kind="organization", limit=5)
        assert s3["verdict"] == "MATCH"
        found_ids = {hit["entity_id"] for hit in s3["results"]}
        assert "org:0000000000000005" in found_ids
        assert "org:0000000000000007" in found_ids
        assert all(hit["match_stage"] == "bm25_partial" for hit in s3["results"])
        assert all(hit["raw_bm25"] < -0.5 for hit in s3["results"])

        # 4. Legal-form conflict guard in search(): "Hart InterCivic LLC" must NOT return "Hart InterCivic, Inc."!
        s_conflict = r.search("Hart InterCivic LLC", entity_kind="organization")
        assert s_conflict["verdict"] == "ABSTAIN"
        assert s_conflict["results"] == []

        # 5. Dead-End #26 pre-withholding guard: exact match withheld by wrong state must NOT fall through to BM25!
        s_withheld = r.search("Election Assistance Commission", entity_kind="organization", state="WY")
        assert s_withheld["verdict"] == "ABSTAIN"
        assert s_withheld["results"] == []

        # 6. Dead-End #31 raw-score OOD gate: high beta/authority_rank CANNOT rescue a hit failing ood_raw_bm25_max!
        s_strict_ood = r.search(
            "Election Assistance",
            entity_kind="organization",
            beta=100.0,
            ood_raw_bm25_max=-1000.0,
        )
        assert s_strict_ood["verdict"] == "ABSTAIN"
        assert s_strict_ood["results"] == []

        # 7. 50 OOD nonsense / adversarial queries MUST produce 0/50 false positives on BOTH resolve() and search()!
        ood_queries = [
            f"Qzxv Nonsense Token{i} Xylophone{i * 17}" for i in range(30)
        ] + [
            "Zzzqx Xqzxfake Holdings",
            "Not A Real Civic Office 4812",
            "Blargleflorp Consortium",
            "Plumbus Manufacturing Syndicate",
            "Vogon Constructor Fleet Authority",
            "Tatooine Moisture Farmers Cooperative",
            "Weyland Yutani Bioengineering",
            "Soylent Oceanic Resources",
            "Krypton Planetary Council",
            "Mordor Infrastructure Commission",
            "Cyberdyne Defense Systems",
            "Umbrella Virology Institute",
            "Stark Arc Reactor Foundation",
            "Oscorp Synthetic Genetics",
            "Initech TPS Consulting",
            "Globex Hammock District",
            "Dunder Mifflin Sabre Paper",
            'x\' OR 1=1 --',
            '"* OR rowid:1',
            "NOT NEAR/2 ^foo",
        ]
        assert len(ood_queries) == 50
        for q in ood_queries:
            assert r.resolve(q)["verdict"] == "ABSTAIN", f"resolve() FP on OOD: {q!r}"
            assert r.search(q)["verdict"] == "ABSTAIN", f"search() FP on OOD: {q!r}"


def test_ring2_parquet_fallback_preserves_ct_charter_challenge_items(tmp_path: Path) -> None:
    """External ParquetRing2ExactIdLookup resolves Ring-2 CT/DE charters so challenge() preserves 100% coverage."""
    pub_dir = tmp_path / "pub_v2"
    pin = _write_publication(pub_dir, _rich_v2_tables(), version=2, partition_identifiers_by_kind=True)
    pack_dir = tmp_path / "pack_v2"
    receipt = build(pub_dir, pack_dir, publication_sha256=pin)

    ct_items = [
        {
            "item_id": "ch-eb0b186af5b7",
            "entity_kind": "organization",
            "expected": "different",
            "left": {"system": "state_charter", "id": "US-CT|0009001"},
            "right": {"system": "state_charter", "id": "US-CT|0009002"},
        },
        {
            "item_id": "ch-ab9e1e6faea1",
            "entity_kind": "organization",
            "expected": "different",
            "left": {"system": "state_charter", "id": "US-CT|0009101"},
            "right": {"system": "state_charter", "id": "US-DE|0009102"},
        },
    ]

    with Resolver(pack_dir, seal_sha256=receipt["sealSha256"]) as r:
        # Without Ring-2 fallback, cold state_charter-only entities are unavailable in Ring-1 SQLite v2
        no_fb = challenge(r, ct_items)
        assert no_fb == {"unavailable": 2}

        # With external ParquetRing2ExactIdLookup (outside Resolver's closed dir), BOTH items resolve cleanly!
        with ParquetRing2ExactIdLookup(pub_dir, publication_sha256=pin, verify_files=True) as ring2:
            with_fb = challenge(r, ct_items, ring2_lookup=ring2)
            assert with_fb == {"different": 2}
            # Direct entity_id lookup on Ring-2 also works
            direct = ring2.resolve_exact_id(
                source_system="entity_id", source_identifier="ref_org:2000000000000001"
            )
            assert direct["verdict"] == "MATCH"
            assert direct["entity_id"] == "ref_org:2000000000000001"
            assert direct["ring"] == 2
            # Mention systems are still refused fail-closed
            assert (
                ring2.resolve_exact_id(
                    source_system="org_mention", source_identifier="test:0001"
                )["reason"]
                == "mention_key_not_assignable"
            )


def test_v1_and_v2_dual_format_compatibility_and_full_universe_validation(tmp_path: Path) -> None:
    """Resolver opens both FORMAT_V1 and FORMAT_V2; v2 still validates Ring-2 corruption before slicing."""
    pub_dir = tmp_path / "pub_v1"
    tables = _rich_v2_tables()
    pin = _write_publication(pub_dir, tables, version=1)

    pack_v1 = tmp_path / "pack_v1"
    pack_v2 = tmp_path / "pack_v2"
    rec_v1 = build(pub_dir, pack_v1, publication_sha256=pin, format_version=FORMAT_V1)
    rec_v2 = build(pub_dir, pack_v2, publication_sha256=pin, format_version=FORMAT_V2)

    assert rec_v1["format"] == FORMAT_V1
    assert rec_v2["format"] == FORMAT_V2
    assert {rec_v1["format"], rec_v2["format"]} == SUPPORTED_FORMATS

    with Resolver(pack_v1, seal_sha256=rec_v1["sealSha256"]) as r1, Resolver(
        pack_v2, seal_sha256=rec_v2["sealSha256"]
    ) as r2:
        assert r1.format == FORMAT_V1
        assert r2.format == FORMAT_V2
        for args, kwargs in (
            (("Hart InterCivic",), {}),
            (("Hart InterCivic LLC",), {}),
            (("Summit Health Group",), {}),
            (("Summit Health Group",), {"state": "DC"}),
            (("Sen. Chuck Example",), {"role": "legislator"}),
            ((), {"source_system": "lis", "source_identifier": "S1"}),
            ((), {"source_system": "entity_id", "source_identifier": "ref_org:1000000000000003"}),
        ):
            h1 = r1.resolve(*args, **kwargs)
            h2 = r2.resolve(*args, **kwargs)
            assert h1["verdict"] == h2["verdict"]
            assert h1.get("entity_id") == h2.get("entity_id")
            assert h1.get("current_entity_id") == h2.get("current_entity_id")
        # v1 search() gracefully falls back to Stage-0 exact + person_name
        s_v1 = r1.search("Hart InterCivic")
        assert s_v1["verdict"] == "MATCH" and s_v1["results"][0]["entity_id"] == "org:0000000000000001"

    # Full-universe validation BEFORE Ring-1 slicing: a corrupt Ring-2 entity_labels row MUST fail build()!
    corrupt_tables = _rich_v2_tables()
    corrupt_tables["entity_labels"].append(
        dict(
            entity_id="ref_org:9999999999999999",  # non-existent Ring-2 dangling owner
            entity_kind="organization",
            label="Orphan Ring-2 Label",
            label_kind="canonical",
            tenure=0,
            valid_from=DAY,
            valid_through=None,
        )
    )
    corrupt_pub = tmp_path / "pub_corrupt"
    corrupt_pin = _write_publication(corrupt_pub, corrupt_tables, version=2)
    with pytest.raises(ValueError, match="Dangling entity_labels"):
        build(corrupt_pub, tmp_path / "pack_corrupt", publication_sha256=corrupt_pin)
    assert not (tmp_path / "pack_corrupt").exists()
