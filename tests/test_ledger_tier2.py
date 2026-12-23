"""Tests for verified `ledger_index.parquet` cache and Tier-2 reference IDs / lazy promotion."""

from __future__ import annotations

import json
import os
from datetime import UTC, datetime
from hashlib import sha256
from pathlib import Path

import pyarrow.parquet as pq
import pytest

from spicyentities.guards import anchor_recovery_systems
from spicyentities.ledger import (
    GENESIS,
    REFERENCE_ID_PATTERN,
    TIER2_PROMOTION_REASON,
    EntityClaim,
    PromotionRedirect,
    build_ledger_index_cache,
    entity_kind_for_id,
    head_path_for,
    index_checksum_path_for,
    is_canonical_id,
    is_reference_id,
    issue,
    load_ledger,
    load_ledger_index,
    lookup_ledger_anchors,
    mint_reference_id,
    promote_reference_id,
    read_manifest,
)


def _fresh_sharded(tmp_path: Path, n: int, shard_lines: int = 10) -> tuple[Path, list[str]]:
    path = tmp_path / "ledger" / "entity-ids.jsonl"
    anchors = [("person", "bioguide", f"X{i:06d}") for i in range(n)]
    ids = issue(
        anchors,
        path,
        shard_lines=shard_lines,
        store=tmp_path / "store",
        now=datetime(2026, 12, 4, tzinfo=UTC),
    )
    return path, ids


# --- Part 1: Verified ledger_index.parquet cache --------------------------------------


def test_build_and_load_ledger_index_cache_hit_and_schema_metadata(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.delenv("SPICYENTITIES_LEDGER_STORE", raising=False)
    monkeypatch.delenv("SPICYENTITIES_LEDGER_INDEX_CACHE", raising=False)

    path, ids = _fresh_sharded(tmp_path, 35, shard_lines=10)
    full = load_ledger(path)
    cache_path = tmp_path / "cache" / "ledger_index.parquet"

    built = build_ledger_index_cache(path, cache_path=cache_path)
    assert built.from_cache is False
    assert built.read_only_fallback is False
    assert built.cache_path == cache_path
    assert len(built) == 35
    assert built.head_seq == 35
    assert built.head_sha256 == full.head_sha256
    assert cache_path.is_file()
    assert index_checksum_path_for(cache_path).is_file()

    # Parquet schema metadata strictly pins (head_seq, head_sha256).
    pf = pq.ParquetFile(cache_path)
    meta = pf.schema_arrow.metadata
    assert meta is not None
    assert meta[b"spicyentities.ledger_index.head_seq"] == b"35"
    assert meta[b"spicyentities.ledger_index.head_sha256"] == full.head_sha256.encode("utf-8")
    assert pf.metadata.num_rows == 35

    # Warm cache hit uses columnar lookup with 100% parity.
    cached = load_ledger_index(path, cache_path=cache_path)
    assert cached.from_cache is True
    assert cached.read_only_fallback is False
    assert cached.head_seq == 35
    assert cached.head_sha256 == full.head_sha256

    sample_anchors = [("person", "bioguide", f"X{i:06d}") for i in (0, 9, 10, 29, 34)]
    expected = {a: full.by_anchor[a] for a in sample_anchors}
    assert cached.lookup(sample_anchors) == expected
    assert lookup_ledger_anchors(sample_anchors, path, cache_path=cache_path) == expected
    assert lookup_ledger_anchors(sample_anchors, index=cached) == expected
    assert cached.get("person", "bioguide", "X000017") == ids[17]
    assert cached.get("person", "bioguide", "X999999") is None
    assert cached.id_for("person", "bioguide", "X000000") == ids[0]
    with pytest.raises(KeyError, match="issue-seed"):
        cached.id_for("person", "bioguide", "X999999")

    reverse = cached.lookup_by_entity_ids([ids[0], ids[34], "person:0000000000000000"])
    assert reverse == {
        ids[0]: ("person", "bioguide", "X000000"),
        ids[34]: ("person", "bioguide", "X000034"),
    }


def test_ledger_index_cache_rebuilds_on_head_advance(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.delenv("SPICYENTITIES_LEDGER_STORE", raising=False)
    monkeypatch.delenv("SPICYENTITIES_LEDGER_INDEX_CACHE", raising=False)

    path, ids_initial = _fresh_sharded(tmp_path, 25, shard_lines=10)
    cache_path = tmp_path / "cache" / "ledger_index.parquet"
    idx1 = load_ledger_index(path, cache_path=cache_path)
    assert idx1.from_cache is False
    assert len(idx1) == 25
    assert load_ledger_index(path, cache_path=cache_path).from_cache is True

    # Append 7 more IDs (also triggers shard rotation at line 30).
    ids_more = issue(
        [("person", "bioguide", f"X{i:06d}") for i in range(25, 32)],
        path,
        now=datetime(2026, 12, 5, tzinfo=UTC),
    )
    assert len(ids_more) == 7

    # Stale cache MUST be rejected and rebuilt against new head.json.
    idx2 = load_ledger_index(path, cache_path=cache_path)
    assert idx2.from_cache is False
    assert idx2.head_seq == 32
    assert idx2.head_sha256 != idx1.head_sha256
    assert idx2.id_for("person", "bioguide", "X000031") == ids_more[-1]
    assert idx2.id_for("person", "bioguide", "X000000") == ids_initial[0]

    # Subsequent load hits the freshly rebuilt cache.
    idx3 = load_ledger_index(path, cache_path=cache_path)
    assert idx3.from_cache is True
    assert idx3.head_seq == 32


def test_ledger_index_cache_rejects_tampered_parquet_metadata_or_sidecar(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.delenv("SPICYENTITIES_LEDGER_STORE", raising=False)
    monkeypatch.delenv("SPICYENTITIES_LEDGER_INDEX_CACHE", raising=False)

    path, ids = _fresh_sharded(tmp_path, 23, shard_lines=10)
    cache_path = tmp_path / "cache" / "ledger_index.parquet"
    checksum_path = index_checksum_path_for(cache_path)
    build_ledger_index_cache(path, cache_path=cache_path)

    # 1. Corrupt bytes inside ledger_index.parquet -> fails checksum check -> rebuilds cleanly.
    raw = bytearray(cache_path.read_bytes())
    raw[len(raw) // 2] ^= 0xFF
    cache_path.write_bytes(bytes(raw))
    rebuilt1 = load_ledger_index(path, cache_path=cache_path)
    assert rebuilt1.from_cache is False
    assert rebuilt1.id_for("person", "bioguide", "X000005") == ids[5]
    assert load_ledger_index(path, cache_path=cache_path).from_cache is True

    # 2. Tamper sidecar head_sha256 -> fails -> rebuilds cleanly.
    sidecar = json.loads(checksum_path.read_bytes())
    sidecar["head_sha256"] = "0" * 64
    checksum_path.write_text(json.dumps(sidecar), encoding="utf-8")
    rebuilt2 = load_ledger_index(path, cache_path=cache_path)
    assert rebuilt2.from_cache is False

    # 3. Missing sidecar -> fails -> rebuilds cleanly.
    checksum_path.unlink()
    rebuilt3 = load_ledger_index(path, cache_path=cache_path)
    assert rebuilt3.from_cache is False
    assert checksum_path.is_file()

    # 4. Rewrite Parquet with mismatched schema metadata AND update sidecar checksum to match tampered file:
    #    Parquet metadata mismatch against head.json MUST fail closed and rebuild!
    tbl = pq.read_table(cache_path)
    bad_meta = dict(tbl.schema.metadata or {})
    bad_meta[b"spicyentities.ledger_index.head_sha256"] = b"f" * 64
    pq.write_table(tbl.replace_schema_metadata(bad_meta), cache_path)
    bad_bytes = cache_path.read_bytes()
    sidecar = json.loads(checksum_path.read_bytes())
    sidecar["parquet_bytes"] = len(bad_bytes)
    sidecar["parquet_sha256"] = sha256(bad_bytes).hexdigest()
    checksum_path.write_text(json.dumps(sidecar), encoding="utf-8")
    rebuilt4 = load_ledger_index(path, cache_path=cache_path)
    assert rebuilt4.from_cache is False
    assert rebuilt4.id_for("person", "bioguide", "X000022") == ids[22]


def test_ledger_index_refuses_corrupt_ledger_never_serves_stale_cache(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.delenv("SPICYENTITIES_LEDGER_STORE", raising=False)
    monkeypatch.delenv("SPICYENTITIES_LEDGER_INDEX_CACHE", raising=False)

    path, ids = _fresh_sharded(tmp_path, 23, shard_lines=10)
    cache_path = tmp_path / "cache" / "ledger_index.parquet"
    build_ledger_index_cache(path, cache_path=cache_path)

    # 1. Tamper entity-ids.jsonl tail -> tail_sha256 changes -> full verify refuses!
    orig_tail = path.read_bytes()
    lines = orig_tail.splitlines(keepends=True)
    rec = json.loads(lines[0])
    rec["entity_id"] = "person:" + "0" * 16
    path.write_bytes((json.dumps(rec, sort_keys=True) + "\n").encode("utf-8") + b"".join(lines[1:]))
    with pytest.raises(ValueError, match="chain broken"):
        load_ledger_index(path, cache_path=cache_path)
    path.write_bytes(orig_tail)

    # 2. Tamper sealed shard in place (same byte size) -> verify_shards=True refuses!
    shard = read_manifest(path).shards[0]
    shard_file = tmp_path / "store/shards" / shard.file_name
    orig_shard = shard_file.read_bytes()
    shard_file.write_bytes(orig_shard.replace(b"X000003", b"X000009"))
    with pytest.raises(ValueError, match="differs from its manifest digest"):
        load_ledger_index(path, cache_path=cache_path, verify_shards=True)
    # Deleting cache also refuses on default load (full verify runs).
    cache_path.unlink()
    with pytest.raises(ValueError, match="differs from its manifest digest"):
        load_ledger_index(path, cache_path=cache_path)
    shard_file.write_bytes(orig_shard)

    # 3. Missing sealed shard refuses even when cache is warm!
    build_ledger_index_cache(path, cache_path=cache_path)
    shard_file.unlink()
    with pytest.raises(ValueError, match="is missing"):
        load_ledger_index(path, cache_path=cache_path)
    shard_file.write_bytes(orig_shard)

    # 4. Duplicate entity_id in unpinned suffix refuses WITHOUT mutating head.json or writing cache.
    head_before = head_path_for(path).read_bytes()
    prev = json.loads(head_before)["sha256"]
    dup_line = (
        json.dumps(
            {
                "seq": 24,
                "entity_id": ids[0],
                "entity_kind": "person",
                "anchor": {"source_system": "bioguide", "source_identifier": "X999900"},
                "issued_at": "2026-12-04T00:00:00Z",
                "prev_sha256": prev,
            },
            sort_keys=True,
        )
        + "\n"
    ).encode("utf-8")
    path.write_bytes(orig_tail + dup_line)
    with pytest.raises(ValueError, match="reissues an ID or anchor"):
        load_ledger_index(path, cache_path=cache_path)
    assert head_path_for(path).read_bytes() == head_before


def test_ledger_index_readonly_cache_path_falls_back_cleanly(
    tmp_path: Path,
    caplog: pytest.LogCaptureFixture,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.delenv("SPICYENTITIES_LEDGER_STORE", raising=False)
    monkeypatch.delenv("SPICYENTITIES_LEDGER_INDEX_CACHE", raising=False)

    path, ids = _fresh_sharded(tmp_path, 23, shard_lines=10)
    ro_dir = tmp_path / "readonly_cache"
    ro_dir.mkdir()
    ro_cache = ro_dir / "ledger_index.parquet"
    os.chmod(ro_dir, 0o555)
    try:
        # Explicit build_ledger_index_cache fails when destination is unwritable.
        with pytest.raises(OSError):
            build_ledger_index_cache(path, cache_path=ro_cache)

        # load_ledger_index verifies chain and falls back cleanly to verified in-memory Arrow table.
        with caplog.at_level("WARNING"):
            idx = load_ledger_index(path, cache_path=ro_cache)
        assert idx.from_cache is False
        assert idx.read_only_fallback is True
        assert idx.cache_path is None
        assert len(idx) == 23
        assert "not writable" in caplog.text
        assert idx.id_for("person", "bioguide", "X000000") == ids[0]
        assert idx.id_for("person", "bioguide", "X000022") == ids[22]
        assert idx.lookup([("person", "bioguide", "X000010"), ("person", "bioguide", "MISSING")]) == {
            ("person", "bioguide", "X000010"): ids[10],
        }
    finally:
        os.chmod(ro_dir, 0o755)


def test_ledger_index_empty_and_large_duckdb_batch_and_resolve_parity(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.delenv("SPICYENTITIES_LEDGER_STORE", raising=False)
    monkeypatch.delenv("SPICYENTITIES_LEDGER_INDEX_CACHE", raising=False)

    # 1. Empty ledger (0 lines).
    empty_path = tmp_path / "empty" / "entity-ids.jsonl"
    empty_path.parent.mkdir(parents=True)
    empty_cache = tmp_path / "empty" / "ledger_index.parquet"
    empty_idx = load_ledger_index(empty_path, cache_path=empty_cache)
    assert len(empty_idx) == 0
    assert empty_idx.head_sha256 == GENESIS
    assert empty_idx.lookup([("person", "bioguide", "X000001")]) == {}
    assert load_ledger_index(empty_path, cache_path=empty_cache).from_cache is True

    # 2. Large batch (> 2,048 anchors) exercises both pruned Arrow lookup and DuckDB join path with 100% parity.
    path = tmp_path / "big" / "entity-ids.jsonl"
    anchors = [("person", "lda_lobbyist", str(10_000 + i)) for i in range(2_500)]
    ids = issue(anchors, path, shard_lines=1_000, store=tmp_path / "big_store", now=datetime(2026, 12, 4, tzinfo=UTC))
    cache_path = tmp_path / "big_cache" / "ledger_index.parquet"
    build_ledger_index_cache(path, cache_path=cache_path)
    idx = load_ledger_index(path, cache_path=cache_path)
    assert idx.from_cache is True

    full = load_ledger(path)
    # DuckDB batch path (> 2,048 anchors)
    assert idx.lookup(anchors) == full.by_anchor
    # Pruned Arrow path (<= 2,048 anchors)
    subset = anchors[::5]
    assert idx.lookup(subset) == {a: full.by_anchor[a] for a in subset}

    # 3. Resolve parity including recovery_systems and multi-ID conflict refusal.
    claims = [
        EntityClaim("person", ("lda_lobbyist", "10000"), (("lda_lobbyist", "10000"),)),
        EntityClaim("person", ("lda_lobbyist", "9999"), (("lda_lobbyist", "9999"), ("lda_lobbyist", "10001"))),
        EntityClaim("person", ("lda_lobbyist", "8888"), (("lda_lobbyist", "8888"),)),
    ]
    assert idx.resolve(claims, recovery_systems=anchor_recovery_systems()) == full.resolve(
        claims, recovery_systems=anchor_recovery_systems()
    )
    conflict = [EntityClaim("person", ("lda_lobbyist", "1"), (("lda_lobbyist", "10000"), ("lda_lobbyist", "10001")))]
    with pytest.raises(ValueError, match="matches several issued IDs"):
        idx.resolve(conflict, recovery_systems=anchor_recovery_systems())


def test_ledger_index_repairs_interrupted_issuance_and_caches(
    tmp_path: Path,
    caplog: pytest.LogCaptureFixture,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.delenv("SPICYENTITIES_LEDGER_STORE", raising=False)
    monkeypatch.delenv("SPICYENTITIES_LEDGER_INDEX_CACHE", raising=False)

    path, _ = _fresh_sharded(tmp_path, 12, shard_lines=10)
    head = head_path_for(path)
    pinned = head.read_bytes()
    added = issue([("person", "bioguide", "R000001"), ("person", "bioguide", "R000002")], path)
    head.write_bytes(pinned)  # simulate interrupted issuance

    cache_path = tmp_path / "cache" / "ledger_index.parquet"
    with caplog.at_level("WARNING"):
        idx = load_ledger_index(path, cache_path=cache_path)
    assert idx.head_seq == 14
    assert idx.id_for("person", "bioguide", "R000002") == added[1]
    assert "repaired head pin from line 12 to 14" in caplog.text
    assert json.loads(head.read_bytes())["seq"] == 14
    assert load_ledger_index(path, cache_path=cache_path).from_cache is True


# --- Part 2: Tier-2 deterministic reference IDs & lazy promotion ----------------------


def test_is_canonical_id_and_is_reference_id_predicates() -> None:
    for cid, kind in (
        ("org:0123456789abcdef", "organization"),
        ("person:fedcba9876543210", "person"),
        ("gov_unit:0000000000000001", "gov_unit"),
    ):
        assert is_canonical_id(cid) is True
        assert is_reference_id(cid) is False
        assert entity_kind_for_id(cid) == kind

    for rid, kind in (
        ("ref_org:0123456789abcdef", "organization"),
        ("ref_person:fedcba9876543210", "person"),
    ):
        assert is_reference_id(rid) is True
        assert is_canonical_id(rid) is False
        assert entity_kind_for_id(rid) == kind

    for bad in (
        "ref_gov_unit:0123456789abcdef",
        "org:0123456789ABCDEF",
        "ref_org:0123456789abcde",
        "ref_org:0123456789abcdef0",
        "candidate:irs-ein:410417775",
        "",
        None,
        123,
    ):
        assert is_canonical_id(bad) is False
        assert is_reference_id(bad) is False
        with pytest.raises(ValueError):
            entity_kind_for_id(bad)  # type: ignore[arg-type]


def test_mint_reference_id_deterministic_domain_separated_and_ledger_free(tmp_path: Path) -> None:
    # Deterministic across repeated calls for Tier-2 reference sources (IRS EO BMF, Exhibit 21, state charters).
    bmf_1 = mint_reference_id("organization", "irs_eo_bmf", "410417775")
    bmf_2 = mint_reference_id("organization", "irs_eo_bmf", "410417775")
    assert bmf_1 == bmf_2
    assert REFERENCE_ID_PATTERN.fullmatch(bmf_1)
    assert is_reference_id(bmf_1) and not is_canonical_id(bmf_1)
    assert bmf_1.startswith("ref_org:")
    assert "410417775" not in bmf_1  # opaque

    ex21 = mint_reference_id("organization", "sec_exhibit21", "0000066740:3m-medical-llc:de")
    charter = mint_reference_id("organization", "state_charter_de", "DE-1234567")
    ref_p = mint_reference_id("person", "state_lobbyist_reg", "CA-998877")
    assert ex21.startswith("ref_org:")
    assert charter.startswith("ref_org:")
    assert ref_p.startswith("ref_person:")
    assert len({bmf_1, ex21, charter, ref_p}) == 4

    # Length-prefixed domain separation prevents concatenation/boundary collisions.
    assert mint_reference_id("organization", "aa_bb", "cc") != mint_reference_id("organization", "aa", "bb_cc")
    assert mint_reference_id("organization", "state_reg", "12345") != mint_reference_id("person", "state_reg", "12345")
    # Same numeric value in two distinct source rosters produces distinct reference IDs (never auto-merged).
    assert mint_reference_id("organization", "irs_eo_bmf", "410417775") != mint_reference_id(
        "organization", "state_charter_ny", "410417775"
    )
    # Tier-2 minting never touches or creates any JSONL ledger files.
    assert list(tmp_path.iterdir()) == []


def test_mint_reference_id_enforces_ein_non_merge_key_and_refspec_invariants() -> None:
    # EIN != merge key: bare "ein" is strictly refused.
    with pytest.raises(ValueError, match="EIN != merge key"):
        mint_reference_id("organization", "ein", "410417775")

    # Mention systems cannot mint reference IDs.
    with pytest.raises(ValueError, match="mention system"):
        mint_reference_id("organization", "org_mention", "foo:0123456789abcdef")
    with pytest.raises(ValueError, match="mention system"):
        mint_reference_id("person", "person_mention", "foo:0123456789abcdef")

    # RefSpec single-kind invariant for registered systems.
    with pytest.raises(ValueError, match="keys 'organization'"):
        mint_reference_id("person", "sam", "YLQMY5SGNE55")
    with pytest.raises(ValueError, match="keys 'person'"):
        mint_reference_id("organization", "bioguide", "A000001")

    # RefSpec identifier grammar enforced for registered systems.
    with pytest.raises(ValueError, match="RefSpec grammar"):
        mint_reference_id("organization", "sec", "not-a-cik")
    valid_sec_ref = mint_reference_id("organization", "sec", "0000066740")
    assert valid_sec_ref.startswith("ref_org:")

    # RefSpec snake_case source_system naming and clean source_identifier invariants.
    for bad_sys in ("", "IRS_EO_BMF", "irs-eo-bmf", "123_sys", "bad:sys", "a"):
        with pytest.raises(ValueError, match="invalid source_system"):
            mint_reference_id("organization", bad_sys, "410417775")
    for bad_id in ("", "   ", " 410417775", "410417775\n", "4104\x0017775"):
        with pytest.raises(ValueError, match="source_identifier"):
            mint_reference_id("organization", "irs_eo_bmf", bad_id)
    for bad_kind in ("gov_unit", "org", "company"):
        with pytest.raises(ValueError, match="unsupported entity_kind"):
            mint_reference_id(bad_kind, "irs_eo_bmf", "410417775")


def test_promote_reference_id_creates_tier1_ledger_entry_and_structured_redirect(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.delenv("SPICYENTITIES_LEDGER_STORE", raising=False)
    monkeypatch.delenv("SPICYENTITIES_LEDGER_INDEX_CACHE", raising=False)

    path, _ = _fresh_sharded(tmp_path, 5, shard_lines=10)
    ref_org = mint_reference_id("organization", "irs_eo_bmf", "410417775")

    res = promote_reference_id(
        ref_org,
        entity_kind="organization",
        source_system="sam",
        source_identifier="YLQMY5SGNE55",
        reference_source_system="irs_eo_bmf",
        reference_source_identifier="410417775",
        path=path,
        now=datetime(2026, 12, 23, 12, 0, 0, tzinfo=UTC),
        evidence="corroborated via SAM UEI + Form 990",
    )
    assert res.newly_issued is True
    assert res.reference_id == ref_org
    assert is_canonical_id(res.canonical_id)
    assert res.canonical_id.startswith("org:")
    assert res.anchor == ("organization", "sam", "YLQMY5SGNE55")

    # Canonical Tier-1 entry is durably written to the hash-chained JSONL ledger and indexed by Parquet cache.
    loaded = load_ledger(path)
    assert loaded.id_for("organization", "sam", "YLQMY5SGNE55") == res.canonical_id
    cache_path = tmp_path / "cache" / "ledger_index.parquet"
    idx = load_ledger_index(path, cache_path=cache_path)
    assert idx.id_for("organization", "sam", "YLQMY5SGNE55") == res.canonical_id
    assert len(idx) == 6

    # Structured promotion-redirect record matches contract.
    rd = res.redirect
    assert rd.from_id == ref_org
    assert rd.to_id == res.canonical_id
    assert rd.reason == TIER2_PROMOTION_REASON == "tier2_promotion"
    assert rd.entity_kind == "organization"
    assert rd.as_dict()["from_id"] == ref_org
    assert rd.as_dict()["to_id"] == res.canonical_id
    assert rd.as_dict()["reason"] == "tier2_promotion"
    row = rd.as_entity_redirect_row()
    assert row["superseded_id"] == ref_org
    assert row["current_id"] == res.canonical_id
    assert row["reason"] == "tier2_promotion"
    assert row["entity_kind"] == "organization"

    # Promoting a second Tier-2 reference ID (e.g. Exhibit 21) onto the SAME canonical anchor reuses the ID without bloating ledger!
    ref_ex21 = mint_reference_id("organization", "sec_exhibit21", "0000066740:3m-company:de")
    res2 = promote_reference_id(
        ref_ex21,
        entity_kind="organization",
        source_system="sam",
        source_identifier="YLQMY5SGNE55",
        reference_source_system="sec_exhibit21",
        reference_source_identifier="0000066740:3m-company:de",
        path=path,
        now=datetime(2026, 12, 23, 12, 5, 0, tzinfo=UTC),
    )
    assert res2.newly_issued is False
    assert res2.canonical_id == res.canonical_id
    assert res2.redirect.from_id == ref_ex21
    assert res2.redirect.to_id == res.canonical_id
    assert len(load_ledger(path).by_anchor) == 6

    # Person promotion (`ref_person:` -> `person:`).
    ref_person = mint_reference_id("person", "state_lobbyist_reg", "CA-445566")
    res_p = promote_reference_id(
        ref_person,
        entity_kind="person",
        source_system="bioguide",
        source_identifier="Z000001",
        path=path,
        now=datetime(2026, 12, 23, 12, 10, 0, tzinfo=UTC),
    )
    assert res_p.newly_issued is True
    assert res_p.canonical_id.startswith("person:")
    assert res_p.redirect.from_id == ref_person
    assert res_p.redirect.to_id == res_p.canonical_id
    assert res_p.redirect.reason == "tier2_promotion"


def test_promote_reference_id_and_redirect_fail_closed(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.delenv("SPICYENTITIES_LEDGER_STORE", raising=False)
    path, _ = _fresh_sharded(tmp_path, 3, shard_lines=10)
    ref_org = mint_reference_id("organization", "irs_eo_bmf", "410417775")
    ref_person = mint_reference_id("person", "state_lobbyist_reg", "CA-12345")

    # 1. Refuses canonical ID as reference_id.
    with pytest.raises(ValueError, match="Tier-2 reference ID"):
        promote_reference_id(
            "org:0123456789abcdef",
            entity_kind="organization",
            source_system="sam",
            source_identifier="YLQMY5SGNE55",
            path=path,
        )

    # 2. Refuses cross-kind promotion.
    with pytest.raises(ValueError, match="disagrees with entity_kind"):
        promote_reference_id(
            ref_org,
            entity_kind="person",
            source_system="bioguide",
            source_identifier="Z000002",
            path=path,
        )

    # 3. Refuses mismatched Tier-2 provenance (prevents forged promotion redirects).
    with pytest.raises(ValueError, match="does not match deterministic Tier-2 ID"):
        promote_reference_id(
            ref_org,
            entity_kind="organization",
            source_system="sam",
            source_identifier="YLQMY5SGNE55",
            reference_source_system="irs_eo_bmf",
            reference_source_identifier="999999999",
            path=path,
        )

    # 4. Refuses bare EIN as canonical promotion anchor (EIN != merge key).
    with pytest.raises(ValueError, match="EIN != merge key"):
        promote_reference_id(
            ref_org,
            entity_kind="organization",
            source_system="ein",
            source_identifier="410417775",
            path=path,
        )

    # 5. Refuses malformed RefSpec grammar on canonical anchor.
    with pytest.raises(ValueError, match="RefSpec grammar"):
        promote_reference_id(
            ref_org,
            entity_kind="organization",
            source_system="sec",
            source_identifier="BAD_CIK",
            path=path,
        )

    # 6. PromotionRedirect dataclass itself fails closed on invalid fields.
    with pytest.raises(ValueError, match="reason"):
        PromotionRedirect(
            from_id=ref_org,
            to_id="org:0123456789abcdef",
            entity_kind="organization",
            source_system="sam",
            source_identifier="YLQMY5SGNE55",
            reason="merged",
        )
    with pytest.raises(ValueError, match="disagrees with entity_kind"):
        PromotionRedirect(
            from_id=ref_person,
            to_id="org:0123456789abcdef",
            entity_kind="person",
            source_system="bioguide",
            source_identifier="Z000002",
        )
    with pytest.raises(ValueError, match="Tier-1 canonical ID"):
        PromotionRedirect(
            from_id=ref_org,
            to_id=mint_reference_id("organization", "state_charter_de", "DE-1"),
            entity_kind="organization",
            source_system="sam",
            source_identifier="YLQMY5SGNE55",
        )


def test_promotion_redirect_direct_construction_enforces_ein_and_refspec_invariants() -> None:
    """P2-2: Direct PromotionRedirect construction validates source_system/source_identifier invariants."""
    ref_org = mint_reference_id("organization", "irs_eo_bmf", "410417775")
    canon_org = "org:0123456789abcdef"

    with pytest.raises(ValueError, match="EIN != merge key"):
        PromotionRedirect(
            from_id=ref_org,
            to_id=canon_org,
            entity_kind="organization",
            source_system="ein",
            source_identifier="410417775",
        )
    with pytest.raises(ValueError, match="keys 'person'"):
        PromotionRedirect(
            from_id=ref_org,
            to_id=canon_org,
            entity_kind="organization",
            source_system="bioguide",
            source_identifier="A000001",
        )
    with pytest.raises(ValueError, match="RefSpec grammar"):
        PromotionRedirect(
            from_id=ref_org,
            to_id=canon_org,
            entity_kind="organization",
            source_system="sec",
            source_identifier="NOT-A-CIK",
        )
    with pytest.raises(ValueError, match="invalid source_system"):
        PromotionRedirect(
            from_id=ref_org,
            to_id=canon_org,
            entity_kind="organization",
            source_system="BAD-SYS",
            source_identifier="12345",
        )


def test_concurrent_multithreaded_cache_builds_never_collide_or_clobber_newer(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """P1-1: Concurrent cache builders/readers serialize cleanly with unique temp files and never clobber newer heads."""
    from concurrent.futures import ThreadPoolExecutor

    import spicyentities.ledger as ledger_mod

    monkeypatch.delenv("SPICYENTITIES_LEDGER_STORE", raising=False)
    monkeypatch.delenv("SPICYENTITIES_LEDGER_INDEX_CACHE", raising=False)

    path, ids = _fresh_sharded(tmp_path, 35, shard_lines=10)
    cache_path = tmp_path / "cache" / "ledger_index.parquet"

    def _worker(i: int) -> tuple[int, str]:
        if i % 2 == 0:
            idx = build_ledger_index_cache(path, cache_path=cache_path)
        else:
            idx = load_ledger_index(path, cache_path=cache_path)
        return len(idx), idx.id_for("person", "bioguide", f"X{i % 35:06d}")

    with ThreadPoolExecutor(max_workers=8) as pool:
        results = list(pool.map(_worker, range(16)))

    for i, (count, got_id) in enumerate(results):
        assert count == 35
        assert got_id == ids[i % 35]

    # Zero stale temp files remain in the cache directory.
    leftovers = [p.name for p in cache_path.parent.iterdir() if p.name.endswith(".tmp")]
    assert leftovers == []
    assert load_ledger_index(path, cache_path=cache_path).from_cache is True

    # Stale-overwrite protection: an older snapshot (seq=20) MUST NOT clobber the strictly newer
    # verified on-disk cache (seq=35 matching current head.json).
    stale_table = pq.read_table(cache_path).slice(0, 20)
    parquet_sha, skipped_newer = ledger_mod._write_verified_index_parquet(
        path,
        stale_table,
        cache_path,
        head_seq=20,
        head_sha256="a" * 64,
        manifest_sha256="",
        tail_size=0,
        tail_sha256="",
    )
    assert skipped_newer is True
    assert parquet_sha is None
    still_new = load_ledger_index(path, cache_path=cache_path)
    assert still_new.from_cache is True
    assert still_new.head_seq == 35


def test_ledger_index_sidecar_rejects_boolean_int_subclasses(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """P2-3: Sidecar JSON boolean `true`/`false` values (int subclasses) fail closed on row_count and tail_size."""
    monkeypatch.delenv("SPICYENTITIES_LEDGER_STORE", raising=False)
    monkeypatch.delenv("SPICYENTITIES_LEDGER_INDEX_CACHE", raising=False)

    # 1. row_count=True on a 1-row ledger (True == 1 in Python) MUST be rejected.
    path1, ids1 = _fresh_sharded(tmp_path / "one", 1, shard_lines=10)
    cache1 = tmp_path / "one" / "cache" / "ledger_index.parquet"
    build_ledger_index_cache(path1, cache_path=cache1)
    sc1 = index_checksum_path_for(cache1)
    doc1 = json.loads(sc1.read_bytes())
    doc1["row_count"] = True
    sc1.write_text(json.dumps(doc1), encoding="utf-8")
    rebuilt1 = load_ledger_index(path1, cache_path=cache1)
    assert rebuilt1.from_cache is False
    assert rebuilt1.id_for("person", "bioguide", "X000000") == ids1[0]
    assert type(json.loads(sc1.read_bytes())["row_count"]) is int

    # 2. tail_size=False on a 0-byte tail (False == 0 in Python) MUST be rejected.
    empty_path = tmp_path / "empty" / "entity-ids.jsonl"
    empty_path.parent.mkdir(parents=True)
    cache0 = tmp_path / "empty" / "cache" / "ledger_index.parquet"
    build_ledger_index_cache(empty_path, cache_path=cache0)
    sc0 = index_checksum_path_for(cache0)
    doc0 = json.loads(sc0.read_bytes())
    doc0["tail_size"] = False
    sc0.write_text(json.dumps(doc0), encoding="utf-8")
    rebuilt0 = load_ledger_index(empty_path, cache_path=cache0)
    assert rebuilt0.from_cache is False
    assert type(json.loads(sc0.read_bytes())["tail_size"]) is int


def test_ledger_index_glob_metacharacters_in_cache_path(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """P2-3: DuckDB Parquet queries treat cache_path literally and never expand `[]*?` glob metacharacters."""
    import pyarrow as pa

    monkeypatch.delenv("SPICYENTITIES_LEDGER_STORE", raising=False)
    monkeypatch.delenv("SPICYENTITIES_LEDGER_INDEX_CACHE", raising=False)

    path, ids = _fresh_sharded(tmp_path, 25, shard_lines=10)
    cache_dir = tmp_path / "glob[dir]"
    cache_dir.mkdir()
    cache_path = cache_dir / "cache[1]*?.parquet"
    # Write a colliding sibling Parquet file that DuckDB's glob expansion of `cache[1]*?.parquet` would otherwise hit!
    decoy_path = cache_dir / "cache1xx.parquet"
    pq.write_table(
        pa.table({
            "entity_kind": pa.array(["person"], type=pa.string()),
            "source_system": pa.array(["bioguide"], type=pa.string()),
            "source_identifier": pa.array(["X000000"], type=pa.string()),
            "entity_id": pa.array(["person:0000000000000000"], type=pa.string()),
            "seq": pa.array([1], type=pa.int64()),
        }),
        decoy_path,
    )

    build_ledger_index_cache(path, cache_path=cache_path)
    idx = load_ledger_index(path, cache_path=cache_path)
    assert idx.from_cache is True

    # Exercise BOTH DuckDB lookup paths directly (forward join + reverse ID lookup).
    all_anchors = [("person", "bioguide", f"X{i:06d}") for i in range(25)]
    duckdb_forward = idx._lookup_duckdb(all_anchors)
    assert duckdb_forward[("person", "bioguide", "X000000")] == ids[0]
    assert len(duckdb_forward) == 25

    reverse = idx.lookup_by_entity_ids([ids[0], ids[24]])
    assert reverse == {
        ids[0]: ("person", "bioguide", "X000000"),
        ids[24]: ("person", "bioguide", "X000024"),
    }
