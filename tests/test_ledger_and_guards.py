"""The ID ledger issues opaque IDs once; the guards read multiplicity from RefSpec's definitions."""

from __future__ import annotations

import json
from datetime import UTC, datetime
from pathlib import Path

import pytest

from spicyentities._seed_data import seed_claims
from spicyentities.agencies import load_agency_view, seed_agencies
from spicyentities.build import seed_entity_anchors
from spicyentities.guards import (
    NON_MERGE_KEY_SYSTEMS,
    SYSTEM_DEFINITIONS,
    anchor_recovery_systems,
    definition_multiplicity,
    once_per_entity_systems,
)
from spicyentities.ledger import (
    ID_PATTERN,
    LEDGER_PATH,
    EntityClaim,
    copy_ledger,
    head_path_for,
    issue,
    load_ledger,
    manifest_path_for,
    read_manifest,
)

from _artifacts import require_ledger_shards, require_phase2_bundles


def _copy_ledger(tmp_path: Path) -> Path:
    return copy_ledger(tmp_path / "ledger")


def _seed_claims(agencies=None):
    return seed_claims(agencies or seed_agencies(load_agency_view()), "YLQMY5SGNE55", "3M COMPANY")


def test_committed_ledger_issues_every_seed_anchor_an_opaque_id() -> None:
    from spicyentities.guards import anchor_recovery_systems

    require_phase2_bundles()
    require_ledger_shards()
    ledger = load_ledger()
    assert seed_entity_anchors() == []
    claims = _seed_claims()
    resolved, missing = ledger.resolve(claims, recovery_systems=anchor_recovery_systems())
    assert missing == []
    ids = [resolved[claim.anchor] for claim in claims]
    assert len(set(ids)) == len(ids) == len(ledger.by_anchor)
    assert all(ID_PATTERN.fullmatch(entity_id) for entity_id in ids)
    # Opaque: no ID carries an identifier it was issued for. (Short values such as a 2-digit FDIC cert
    # turn up in 16 random hex digits by chance across ~0.9M IDs; from 8 characters that is < 1%.)
    for claim, entity_id in zip(claims, ids, strict=True):
        identifier = claim.anchor[1]
        assert len(identifier) < 8 or identifier.lower() not in entity_id


def test_issue_appends_once_and_the_chain_refuses_edits(tmp_path: Path) -> None:
    require_ledger_shards()
    path = _copy_ledger(tmp_path)
    before = path.read_bytes()
    existing = next(iter(load_ledger(path).by_anchor))
    assert issue([existing], path) == []
    assert path.read_bytes() == before
    new, = issue([("person", "bioguide", "X999993")], path, now=datetime(2026, 12, 4, tzinfo=UTC))
    assert path.read_bytes().startswith(before)
    assert load_ledger(path).id_for("person", "bioguide", "X999993") == new

    lines = path.read_bytes().splitlines(keepends=True)
    first = json.loads(lines[0])["seq"]  # the active tail continues the sealed shards
    record = json.loads(lines[0])
    record["entity_id"] = record["entity_id"].split(":")[0] + ":" + "0" * 16
    path.write_bytes((json.dumps(record, sort_keys=True) + "\n").encode() + b"".join(lines[1:]))
    with pytest.raises(ValueError, match=f"chain broken at line {first + 1} "):
        load_ledger(path)
    path.write_bytes(b"".join(lines[:3] + lines[4:]))
    with pytest.raises(ValueError, match=f"chain broken at line {first + 3} "):
        load_ledger(path)


def test_shortened_ledger_is_refused_against_its_pinned_head(tmp_path: Path) -> None:
    require_ledger_shards()
    path = _copy_ledger(tmp_path)
    lines = path.read_bytes().splitlines(keepends=True)
    total = json.loads(head_path_for(path).read_bytes())["seq"]
    path.write_bytes(b"".join(lines[:-1]))
    with pytest.raises(ValueError, match=f"pinned head is line {total} "):
        load_ledger(path)
    with pytest.raises(ValueError, match="pinned head"):
        issue([("person", "bioguide", "X999993")], path)


def test_a_later_rename_keeps_the_issued_entity_id(tmp_path: Path) -> None:
    """Simulate CMS renamed after the seed: the new slug resolves to CMS's issued ID, nothing is minted."""
    require_phase2_bundles()
    require_ledger_shards()
    ledger = load_ledger()
    agencies = seed_agencies(load_agency_view())
    cms_id = ledger.id_for("organization", "federal_agencies", "centers-for-medicare-medicaid-services")
    cms = next(row for row in agencies if row["short_name"] == "CMS")
    renamed = {**cms, "id": 9045, "slug": "medicare-and-medicaid-administration",
               "name": "Medicare and Medicaid Administration", "short_name": "MMA", "regulations_gov_code": "MMA"}
    cms.update(successor_id=9045, succession_event_id="test#event:cms-rename", succession_date="2030-01-01")
    claims = _seed_claims([*agencies, renamed])
    resolved, missing = ledger.resolve(claims, recovery_systems=anchor_recovery_systems())
    assert missing == []
    assert resolved[("federal_agencies", "medicare-and-medicaid-administration")] == cms_id
    assert ("federal_agencies", "centers-for-medicare-medicaid-services") not in resolved
    path = _copy_ledger(tmp_path)
    assert issue([(claim.kind, *claim.anchor) for claim in missing], path) == []


def test_missing_anchor_points_at_issuance() -> None:
    require_ledger_shards()
    with pytest.raises(KeyError, match="issue-seed"):
        load_ledger().id_for("person", "bioguide", "X000000")


def test_once_per_entity_systems_follow_the_refspec_multiplicity() -> None:
    # E3 sections 6 and 14 (owner contract change 2026-12-05) + J0-3/J0-8 (2026-12-24):
    # opeid, regulations_gov_agency, sec_adv_file (801-/802- adviser transitions), and npi
    # (Type-2 org hospital subparts; clinician nppes remains once_per_entity) are multiple here
    # although RefSpec says once_per_entity (guards.MULTIPLICITY_OVERRIDES).
    from spicyentities.guards import MULTIPLICITY_OVERRIDES

    assert {s: definition_multiplicity(SYSTEM_DEFINITIONS[s]) for s in MULTIPLICITY_OVERRIDES} == dict.fromkeys(
        MULTIPLICITY_OVERRIDES, "once_per_entity")
    assert dict(MULTIPLICITY_OVERRIDES) == {
        "opeid": "multiple",
        "regulations_gov_agency": "multiple",
        "sec_adv_file": "multiple",
        "npi": "multiple",
    }
    assert once_per_entity_systems() == (
        "bioguide", "bonica_rid", "cms_pac_id", "congressional_institution", "courtlistener_court",
        "courtlistener_person", "cspan", "faca_committee_id", "fara_reg", "fcc_frn", "fdic_cert",
        "fec_committee", "fed_rssd", "ferc_cid", "fjc", "google_entity_id", "govtrack", "ipeds_unitid",
        "lei", "lis", "maplight", "ncua_charter", "nppes", "ocd_organization", "ocd_person", "ofac_uid",
        "opensecrets", "pacer_pcl_court", "pcaob_firm_id", "permid", "pictorial", "ror", "sam",
        "scdb_justice", "sec", "sec_crd", "sec_person", "state_charter", "thomas", "thomas_committee",
        "votesmart", "wikidata", "wikidata_org",
    )
    # lda_registrant is multiple since RefSpec 10b0cf84 (ss-cx8b: upstream collisions); page titles,
    # re-issued bioguides, ICPSR codes, fund series, LDA lobbyists, SAM exclusions, Senate nominations,
    # and the 8 v73 site/facility/filing/plan codes never merge.
    multiple = ("ballotpedia", "bic", "bioguide_previous", "cage", "cms_ccn", "dol_ebsa_ein_pn",
                "dotgov_domain", "duns", "ein", "epa_frs", "epa_tri_facility", "faa_n_number",
                "fcc_facility_id", "fec_candidate", "gleif_ra_entity", "house_history", "icpsr",
                "lda_client", "lda_lobbyist", "lda_registrant", "mic", "nrc_docket", "olms_file_num",
                "qcc", "sam_exclusion_id", "sec_series", "senate_nomination", "wikipedia")
    assert {system: definition_multiplicity(SYSTEM_DEFINITIONS[system]) for system in multiple} == dict.fromkeys(
        multiple, "multiple")
    assert NON_MERGE_KEY_SYSTEMS == (
        "ein", "cms_ccn", "dotgov_domain", "epa_frs", "epa_tri_facility",
        "cage", "duns", "qcc", "nrc_docket", "faa_n_number", "fcc_facility_id", "olms_file_num",
        "dol_ebsa_ein_pn",
    )
    assert "never a merge key" in json.dumps(json.loads(
        (Path(__file__).parents[1] / "datamap/definitions/ein.json").read_bytes()))


def test_a_shared_ein_never_recovers_another_entitys_id() -> None:
    """A new SEC registrant carrying the sponsor's EIN, with the sponsor absent: it needs a new ID."""
    require_ledger_shards()
    claim = EntityClaim("organization", ("sec", "9999999977"), (("sec", "9999999977"), ("ein", "999999902")))
    resolved, missing = load_ledger().resolve([claim], recovery_systems=anchor_recovery_systems())
    assert (resolved, missing) == ({}, [claim])
    assert "ein" not in anchor_recovery_systems() and "opeid" not in anchor_recovery_systems()


def test_a_witness_whose_component_gains_a_lower_lobbyist_id_keeps_its_issued_id() -> None:
    """Owner ruling 5, 2026-12-06 (ss-37fx): lda_lobbyist and ct_witness_appearance recover issued IDs (one entity per
    value) while staying `multiple`. A minted witness anchored on its lowest lobbyist ID gains a numerically lower one:
    the new anchor is unissued, and the claim recovers the same person through the lobbyist ID it was issued for."""
    from spicyentities.guards import RECOVERY_OVERRIDES, system_multiplicity

    assert set(RECOVERY_OVERRIDES) == {
        "lda_lobbyist", "ct_witness_appearance", "senate_nomination", "fec_candidate", "lda_registrant",
        "opm_plum_appointee",
    } <= set(anchor_recovery_systems())
    # None becomes once_per_entity: RefSpec systems stay `multiple`, local grammars stay None.
    assert {s: system_multiplicity(s) for s in RECOVERY_OVERRIDES} == {
        "lda_lobbyist": "multiple",
        "ct_witness_appearance": "multiple",
        "senate_nomination": "multiple",
        "fec_candidate": "multiple",
        "lda_registrant": "multiple",
        "opm_plum_appointee": None,
    }
    assert not set(RECOVERY_OVERRIDES) & set(once_per_entity_systems())
    require_ledger_shards()
    ledger = load_ledger()
    (_, _, lobbyist), person = min(((a, i) for a, i in ledger.by_anchor.items() if a[:2] == ("person", "lda_lobbyist")),
                                   key=lambda item: int(item[0][2]))
    lower = str(int(lobbyist) - 1)
    assert ("person", "lda_lobbyist", lower) not in ledger.by_anchor
    claim = EntityClaim("person", ("lda_lobbyist", lower), (("lda_lobbyist", lower), ("lda_lobbyist", lobbyist),
                                                            ("ct_witness_appearance", "0123456789abcdef")))
    assert ledger.resolve([claim], recovery_systems=anchor_recovery_systems()) == ({("lda_lobbyist", lower): person}, [])
    # Without the ruling the same claim strands: no route, a new ID would be needed.
    assert ledger.resolve([claim], recovery_systems=once_per_entity_systems()) == ({}, [claim])


def test_two_minted_witnesses_in_one_claim_still_refuse() -> None:
    """Recovery never merges: a component that now spans two minted witnesses' anchors names two issued IDs and
    refuses (the owner rules a merge through redirects, never through the ledger)."""
    require_ledger_shards()
    ledger = load_ledger()
    two = sorted((a[2] for a in ledger.by_anchor if a[:2] == ("person", "lda_lobbyist")), key=int)[:2]
    claim = EntityClaim("person", ("lda_lobbyist", "0"), (("lda_lobbyist", "0"), *(("lda_lobbyist", v) for v in two)))
    with pytest.raises(ValueError, match="matches several issued IDs"):
        ledger.resolve([claim], recovery_systems=anchor_recovery_systems())


def test_interrupted_issuance_recovers_single_and_multi_line_batches(tmp_path: Path, caplog, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("SPICYENTITIES_LEDGER_STORE", raising=False)
    path, _ = _fresh(tmp_path, 12, shard_lines=10)  # 1 sealed shard (1..10) + 2 tail lines (11..12)
    head = head_path_for(path)
    pinned = head.read_bytes()
    n = json.loads(pinned)["seq"]
    assert n == 12

    # 1. Single-line interrupted issuance repairs pin from n -> n + 1
    issue([("person", "bioguide", "X999993")], path)
    head.write_bytes(pinned)  # crash window: line synced, pin not replaced
    with caplog.at_level("WARNING"):
        assert load_ledger(path).id_for("person", "bioguide", "X999993")
    assert f"repaired head pin from line {n} to {n + 1}" in caplog.text
    assert json.loads(head.read_bytes())["seq"] == n + 1

    # 2. Repair-then-append during issue()
    head.write_bytes(pinned)
    issue([("person", "bioguide", "X999994")], path)
    assert json.loads(head.read_bytes())["seq"] == n + 2

    # 3. Multi-line interrupted batch issuance (5 complete, hash-chained lines beyond head.json) recovers cleanly
    caplog.clear()
    pinned_before_batch = head.read_bytes()
    n_batch = json.loads(pinned_before_batch)["seq"]
    batch_anchors = [("person", "bioguide", f"B9999{i}") for i in range(5)]
    batch_ids = issue(batch_anchors, path)
    assert len(batch_ids) == 5
    head.write_bytes(pinned_before_batch)  # crash window after batch fsync, before _write_pin
    with caplog.at_level("WARNING"):
        recovered = load_ledger(path)
    assert [recovered.id_for(*anc) for anc in batch_anchors] == batch_ids
    assert f"repaired head pin from line {n_batch} to {n_batch + 5}" in caplog.text
    assert json.loads(head.read_bytes())["seq"] == n_batch + 5


def test_interrupted_batch_recovery_refuses_corruption_truncation_and_tampering(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    from hashlib import sha256 as _sha256

    monkeypatch.delenv("SPICYENTITIES_LEDGER_STORE", raising=False)

    def _assert_refuses_without_mutation(path: Path, head: Path, match: str) -> None:
        before_tail = path.read_bytes()
        before_head = head.read_bytes()
        with pytest.raises(ValueError, match=match):
            load_ledger(path)
        assert path.read_bytes() == before_tail
        assert head.read_bytes() == before_head

    # 1. Truncated trailing line (missing newline) MUST refuse even when earlier suffix lines are valid
    path1, _ = _fresh(tmp_path / "c1", 12, shard_lines=10)
    head1 = head_path_for(path1)
    pinned1 = head1.read_bytes()
    issue([("person", "bioguide", "T000001"), ("person", "bioguide", "T000002")], path1)
    head1.write_bytes(pinned1)
    raw1 = path1.read_bytes()
    assert raw1.endswith(b"\n")
    path1.write_bytes(raw1[:-1])  # drop final newline
    _assert_refuses_without_mutation(path1, head1, "missing a trailing newline")

    # 2. Malformed partial JSON on trailing line MUST refuse
    path2, _ = _fresh(tmp_path / "c2", 12, shard_lines=10)
    head2 = head_path_for(path2)
    pinned2 = head2.read_bytes()
    issue([("person", "bioguide", "T000003")], path2)
    head2.write_bytes(pinned2)
    path2.write_bytes(path2.read_bytes() + b'{"seq": 14, "truncated":\n')
    _assert_refuses_without_mutation(path2, head2, "malformed JSON")

    # 3. Broken hash chain inside trailing suffix MUST refuse
    path3, _ = _fresh(tmp_path / "c3", 12, shard_lines=10)
    head3 = head_path_for(path3)
    pinned3 = head3.read_bytes()
    issue([("person", "bioguide", "T000004"), ("person", "bioguide", "T000005")], path3)
    head3.write_bytes(pinned3)
    lines3 = path3.read_bytes().splitlines(keepends=True)
    rec = json.loads(lines3[-1])
    rec["prev_sha256"] = "f" * 64
    lines3[-1] = (json.dumps(rec, sort_keys=True) + "\n").encode("utf-8")
    path3.write_bytes(b"".join(lines3))
    _assert_refuses_without_mutation(path3, head3, "chain broken")

    # 4. Tampered head.json digest (wrong sha256 at pin seq) MUST refuse
    path4, _ = _fresh(tmp_path / "c4", 12, shard_lines=10)
    head4 = head_path_for(path4)
    issue([("person", "bioguide", "T000006"), ("person", "bioguide", "T000007")], path4)
    head4.write_text(json.dumps({"seq": 12, "sha256": "a" * 64}) + "\n", encoding="utf-8")
    _assert_refuses_without_mutation(path4, head4, "pinned head is line 12")

    # 5. head.json behind manifest.sealed MUST refuse (never recover across already-sealed shards)
    path5, _ = _fresh(tmp_path / "c5", 12, shard_lines=10)
    head5 = head_path_for(path5)
    shard0_lines = (tmp_path / "c5/store/shards" / read_manifest(path5).shards[0].file_name).read_bytes().splitlines(keepends=True)
    head5.write_text(json.dumps({"seq": 5, "sha256": _sha256(shard0_lines[4]).hexdigest()}) + "\n", encoding="utf-8")
    _assert_refuses_without_mutation(path5, head5, "pinned head is line 5")

    # 6. Duplicate entity_id in hash-chained unpinned suffix MUST refuse without mutating files
    path6, ids6 = _fresh(tmp_path / "c6", 12, shard_lines=10)
    head6 = head_path_for(path6)
    prev6 = json.loads(head6.read_bytes())["sha256"]
    dup_id_line = (
        json.dumps(
            {
                "seq": 13,
                "entity_id": ids6[0],
                "entity_kind": "person",
                "anchor": {"source_system": "bioguide", "source_identifier": "T000098"},
                "issued_at": "2026-12-04T00:00:00Z",
                "prev_sha256": prev6,
            },
            sort_keys=True,
        )
        + "\n"
    ).encode("utf-8")
    path6.write_bytes(path6.read_bytes() + dup_id_line)
    _assert_refuses_without_mutation(path6, head6, "reissues an ID or anchor")

    # 7. Duplicate anchor in hash-chained unpinned suffix MUST refuse without mutating files
    path7, _ = _fresh(tmp_path / "c7", 12, shard_lines=10)
    head7 = head_path_for(path7)
    prev7 = json.loads(head7.read_bytes())["sha256"]
    dup_anchor_line = (
        json.dumps(
            {
                "seq": 13,
                "entity_id": "person:deadbeefcafebabe",
                "entity_kind": "person",
                "anchor": {"source_system": "bioguide", "source_identifier": "X000000"},
                "issued_at": "2026-12-04T00:00:00Z",
                "prev_sha256": prev7,
            },
            sort_keys=True,
        )
        + "\n"
    ).encode("utf-8")
    path7.write_bytes(path7.read_bytes() + dup_anchor_line)
    _assert_refuses_without_mutation(path7, head7, "reissues an ID or anchor")

    # 8. Boolean `"seq": true` on line 1 MUST be rejected (bool is a Python int subclass where True == 1)
    path8 = tmp_path / "c8" / "ledger" / "entity-ids.jsonl"
    path8.parent.mkdir(parents=True)
    bool_line = (
        json.dumps(
            {
                "seq": True,
                "entity_id": "person:0123456789abcdef",
                "entity_kind": "person",
                "anchor": {"source_system": "bioguide", "source_identifier": "B000001"},
                "issued_at": "2026-12-04T00:00:00Z",
                "prev_sha256": "0" * 64,
            },
            sort_keys=True,
        )
        + "\n"
    ).encode("utf-8")
    path8.write_bytes(bool_line)
    head8 = head_path_for(path8)
    head8.write_text(json.dumps({"seq": 1, "sha256": _sha256(bool_line).hexdigest()}) + "\n", encoding="utf-8")
    _assert_refuses_without_mutation(path8, head8, "chain broken at line 1")


def test_streamed_ledger_parity_and_single_read_issue(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Streamed shard verification matches full-chain expectations and issue() does not call load_ledger() twice."""
    from hashlib import sha256 as _sha256

    import spicyentities.ledger as ledger_mod

    monkeypatch.delenv("SPICYENTITIES_LEDGER_STORE", raising=False)
    path, ids = _fresh(tmp_path, 35, shard_lines=10)  # 3 sealed shards (1..30) + 5 tail lines (31..35)
    manifest = read_manifest(path)
    assert [(s.first, s.last) for s in manifest.shards] == [(1, 10), (11, 20), (21, 30)]

    # Independently concatenate all shards + tail and verify exact parity
    all_lines: list[bytes] = []
    for shard in manifest.shards:
        all_lines.extend((tmp_path / "store/shards" / shard.file_name).read_bytes().splitlines(keepends=True))
    all_lines.extend(path.read_bytes().splitlines(keepends=True))
    assert len(all_lines) == 35
    loaded = load_ledger(path)
    assert loaded.head_sha256 == _sha256(all_lines[-1]).hexdigest()
    assert len(loaded.by_anchor) == 35
    assert [loaded.id_for("person", "bioguide", f"X{i:06d}") for i in range(35)] == ids

    # Verify issue() never triggers a duplicate load_ledger() call
    load_calls = 0
    real_load = ledger_mod.load_ledger

    def _spy_load(*args, **kwargs):
        nonlocal load_calls
        load_calls += 1
        return real_load(*args, **kwargs)

    monkeypatch.setattr(ledger_mod, "load_ledger", _spy_load)
    new_ids = issue([("person", "bioguide", "X000035"), ("person", "bioguide", "X000036")], path)
    assert len(new_ids) == 2
    assert load_calls == 0
    assert real_load(path).id_for("person", "bioguide", "X000036") == new_ids[1]


def _fresh(tmp_path: Path, n: int, shard_lines: int) -> tuple[Path, list[str]]:
    path = tmp_path / "ledger" / "entity-ids.jsonl"
    ids = issue([("person", "bioguide", f"X{i:06d}") for i in range(n)], path, shard_lines=shard_lines,
                store=tmp_path / "store", now=datetime(2026, 12, 4, tzinfo=UTC))
    return path, ids


def test_the_tail_rotates_into_shards_and_the_chain_spans_them(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("SPICYENTITIES_LEDGER_STORE", raising=False)
    path, ids = _fresh(tmp_path, 23, shard_lines=10)
    manifest = read_manifest(path)
    assert [(s.first, s.last) for s in manifest.shards] == [(1, 10), (11, 20)]
    assert len(path.read_bytes().splitlines()) == 3  # the active tail keeps < shard_lines lines
    shard_files = sorted((tmp_path / "store/shards").iterdir())
    assert [f.name for f in shard_files] == [s.file_name for s in manifest.shards]
    for shard, shard_file in zip(manifest.shards, shard_files, strict=True):
        body = shard_file.read_bytes()
        assert shard.sha256 in shard_file.name and len(body) == shard.byte_size
    # Each shard's first line chains to the prior shard's last line.
    second_first = json.loads(shard_files[1].read_bytes().splitlines()[0])
    assert second_first["prev_sha256"] == manifest.shards[0].head_sha256
    assert json.loads(path.read_bytes().splitlines()[0])["prev_sha256"] == manifest.shards[1].head_sha256
    ledger = load_ledger(path)
    assert [ledger.id_for("person", "bioguide", f"X{i:06d}") for i in range(23)] == ids
    more = issue([("person", "bioguide", f"X{i:06d}") for i in range(23, 31)], path)
    assert len(more) == 8 and read_manifest(path).sealed == 30 and len(path.read_bytes().splitlines()) == 1
    assert len(load_ledger(path).by_anchor) == 31


def test_a_missing_or_tampered_shard_refuses(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("SPICYENTITIES_LEDGER_STORE", raising=False)
    path, _ = _fresh(tmp_path, 23, shard_lines=10)
    shard = read_manifest(path).shards[0]
    shard_file = tmp_path / "store/shards" / shard.file_name
    body = shard_file.read_bytes()
    shard_file.write_bytes(body.replace(b"X000003", b"X000009"))
    with pytest.raises(ValueError, match="differs from its manifest digest"):
        load_ledger(path)
    with pytest.raises(ValueError, match="differs from its manifest digest"):
        issue([("person", "bioguide", "X999999")], path)
    shard_file.unlink()
    with pytest.raises(ValueError, match="is missing"):
        load_ledger(path)
    shard_file.write_bytes(body)
    # A manifest edited to match a substituted shard still breaks the chain into the next shard.
    lines = body.splitlines(keepends=True)
    record = json.loads(lines[-1])
    record["entity_id"] = "person:" + "0" * 16
    forged = b"".join(lines[:-1]) + (json.dumps(record, sort_keys=True) + "\n").encode()
    manifest = json.loads(manifest_path_for(path).read_bytes())
    from hashlib import sha256

    forged_name = shard.file_name.replace(shard.sha256, sha256(forged).hexdigest())
    (tmp_path / "store/shards" / forged_name).write_bytes(forged)
    manifest["shards"][0].update(sha256=sha256(forged).hexdigest(), bytes=len(forged),
                                 headSha256=sha256(forged.splitlines(keepends=True)[-1]).hexdigest(),
                                 file=forged_name)
    manifest_path_for(path).write_text(json.dumps(manifest))
    with pytest.raises(ValueError, match="chain broken at line 11 "):
        load_ledger(path)


def test_an_interrupted_rotation_is_repaired_once_and_logged(tmp_path: Path, caplog, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("SPICYENTITIES_LEDGER_STORE", raising=False)
    path, _ = _fresh(tmp_path, 9, shard_lines=10)
    issue([("person", "bioguide", "X000009"), ("person", "bioguide", "X000010")], path)
    assert read_manifest(path).sealed == 10
    # Crash window: the manifest names the new shard, the tail was not yet rewritten.
    sealed = (tmp_path / "store/shards" / read_manifest(path).shards[0].file_name).read_bytes()
    path.write_bytes(sealed + path.read_bytes())
    with caplog.at_level("WARNING"):
        assert len(load_ledger(path).by_anchor) == 11
    assert "dropped 10 tail lines shard-sealed before an interrupted rotation" in caplog.text
    assert len(path.read_bytes().splitlines()) == 1
    # A tail that disagrees with a sealed line refuses.
    path.write_bytes(sealed.replace(b"X000002", b"X000099") + path.read_bytes())
    with pytest.raises(ValueError, match="rewrites lines the shards sealed"):
        load_ledger(path)


def test_the_committed_ledger_is_sharded_from_the_accepted_history() -> None:
    """Shard 0 is the ledger as committed before sharding (2936054), byte for byte."""
    manifest = read_manifest(LEDGER_PATH)
    assert manifest.shard_lines == 100_000
    assert manifest.shards[0].first == 1
    assert manifest.shards[0].sha256 == "35e5625199381d357db74c789787067c0c990f79b58083e85603a7c5e822d4c9"
    assert all(s.last - s.first < manifest.shard_lines for s in manifest.shards)
    assert len(LEDGER_PATH.read_bytes().splitlines()) < manifest.shard_lines


def test_upload_shards_keys_by_digest_and_verifies_by_listing(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("SPICYENTITIES_LEDGER_STORE", raising=False)
    boto3 = pytest.importorskip("boto3")
    moto = pytest.importorskip("moto")
    from spicyentities.ledger import upload_shards

    path, _ = _fresh(tmp_path, 23, shard_lines=10)
    with moto.mock_aws():
        client = boto3.client("s3", region_name="us-east-1")
        client.create_bucket(Bucket="private-backup")
        keys = upload_shards(path, client=client, bucket="private-backup")
        manifest = read_manifest(path)
        assert keys == [f"spicyentities-ledger/sha256/{s.sha256}" for s in manifest.shards]
        assert upload_shards(path, client=client, bucket="private-backup") == []  # idempotent
        stored = client.get_object(Bucket="private-backup", Key=keys[0])["Body"].read()
        assert stored == (tmp_path / "store/shards" / manifest.shards[0].file_name).read_bytes()
        # A changed local shard refuses before anything is sent.
        shard_file = tmp_path / "store/shards" / manifest.shards[1].file_name
        shard_file.write_bytes(shard_file.read_bytes().replace(b"X000013", b"X000099"))
        with pytest.raises(ValueError, match="differs from its manifest digest"):
            upload_shards(path, client=client, bucket="private-backup")


def test_r2_client_configures_s3v4_and_when_required_checksums(monkeypatch: pytest.MonkeyPatch) -> None:
    """Cloudflare R2 hangs on boto3 1.44+ default trailing checksums unless when_required + s3v4 are configured."""
    pytest.importorskip("boto3")
    from spicyentities.ledger import r2_client

    monkeypatch.setenv("TEST_R2_KEY_ID", "fake-key-id")
    monkeypatch.setenv("TEST_R2_SECRET", "fake-secret")
    client = r2_client("https://example.r2.cloudflarestorage.com", "TEST_R2_KEY_ID", "TEST_R2_SECRET")
    cfg = client._client_config
    assert cfg.signature_version == "s3v4"
    assert cfg.request_checksum_calculation == "when_required"
    assert cfg.response_checksum_validation == "when_required"
    assert client.meta.endpoint_url == "https://example.r2.cloudflarestorage.com"
    assert client.meta.region_name == "auto"


def test_generation_pruning_keeps_the_newest_three_and_the_selected_one(tmp_path: Path) -> None:
    import os

    from spicyentities.build import GENERATIONS_KEPT, _prune_generations

    generations = tmp_path / ".cat.generations"
    names = [f"gen{i}" for i in range(6)]
    for age, name in enumerate(reversed(names)):  # gen5 newest
        (generations / name / "data").mkdir(parents=True)
        os.utime(generations / name, ns=(10**9 * (100 - age), 10**9 * (100 - age)))
    selector = generations / "current"
    selector.symlink_to("gen1", target_is_directory=True)  # an older generation stays selected
    (generations / ".gen9.selecting").symlink_to("gen0", target_is_directory=True)
    pruned = _prune_generations(generations, selector)
    assert GENERATIONS_KEPT == 3
    assert sorted(p.name for p in pruned) == ["gen0", "gen2"]
    assert sorted(p.name for p in generations.iterdir()) == [".gen9.selecting", "current", "gen1", "gen3", "gen4", "gen5"]


def test_person_primary_roles_closed_list_guard_accepts_valid_and_refuses_unknown() -> None:
    """ss-oiux Pillar 1: people.primary_role is enforced as a closed list in guards.CLOSED_LISTS."""
    import duckdb
    import pyarrow as pa

    from spicyentities.guards import CLOSED_LISTS, PERSON_PRIMARY_ROLES, entity_resolution_guards

    assert ("people", "primary_role", PERSON_PRIMARY_ROLES) in CLOSED_LISTS
    for required in (
        "legislator",
        "judge",
        "non_article_iii_judge",
        "executive_official",
        "lobbyist",
        "federal_candidate",
        "witness",
        "hearing_witness",
        "clinician",
        "candidate",
        "sec_insider",
    ):
        assert required in PERSON_PRIMARY_ROLES

    rule, = (r for r in entity_resolution_guards() if r["name"] == "guard:closed-list:people")
    assert rule["mustBe"] == 0

    con = duckdb.connect(":memory:")
    n_valid = len(PERSON_PRIMARY_ROLES)
    valid_tbl = pa.table({
        "primary_role": pa.array(list(PERSON_PRIMARY_ROLES), type=pa.string()),
        "status": pa.array(["active"] * n_valid, type=pa.string()),
        "audience": pa.array(["publishable"] * n_valid, type=pa.string()),
    })
    con.register("people", valid_tbl)
    assert con.execute(rule["query"]).fetchone()[0] == 0

    invalid_tbl = pa.table({
        "primary_role": pa.array(["legislator", "rogue_role", "", None], type=pa.string()),
        "status": pa.array(["active"] * 4, type=pa.string()),
        "audience": pa.array(["publishable"] * 4, type=pa.string()),
    })
    con.register("people", invalid_tbl)
    assert con.execute(rule["query"]).fetchone()[0] == 3


def test_index_once_per_entity_enforces_interval_disjointness_for_end_dated_values() -> None:
    """Wave 2A: Index.attach rejects overlapping end-dated once_per_entity intervals while permitting disjoint tenures."""
    from datetime import date
    from spicyentities.landing import Index, Landing

    queued: list[tuple] = []
    landing = Landing()
    idx = Index(landing, lambda *args: queued.append(args))
    anchor = ("bioguide", "H000001")
    idx.add_entity({
        "kind": "person",
        "anchor": anchor,
        "identifiers": [("bioguide", "H000001", True, None, None)],
        "labels": [],
        "row": {"audience": "publishable"},
    })
    # Disjoint end-dated SCDB tenures (Hughes 1910-1916 and 1930-1941) both attach cleanly.
    assert idx.attach("person", anchor, ("scdb_justice", "63"), source="s", method="m@1", locator="l1",
                      valid_from=date(1910, 10, 10), valid_through=date(1916, 6, 10))
    assert idx.attach("person", anchor, ("scdb_justice", "75"), source="s", method="m@1", locator="l2",
                      valid_from=date(1930, 2, 24), valid_through=date(1941, 6, 30))
    assert queued == []
    # Overlapping end-dated value (1915-01-01..1920-01-01 overlaps 1910..1916) must be queued and refused.
    assert not idx.attach("person", anchor, ("scdb_justice", "64"), source="s", method="m@1", locator="l3",
                          valid_from=date(1915, 1, 1), valid_through=date(1920, 1, 1))
    assert len(queued) == 1
    # Inclusive boundary touch (1916-06-10..1917-01-01) also overlaps and refuses.
    assert not idx.attach("person", anchor, ("scdb_justice", "65"), source="s", method="m@1", locator="l4",
                          valid_from=date(1916, 6, 10), valid_through=date(1917, 1, 1))
    assert len(queued) == 2


def test_col_helper_supports_array_properties() -> None:
    """Wave 2A: _col emits physicalType '<T>[]' and items metadata for array columns."""
    from spicyentities._seed_data import _col

    prop = _col("fec_candidate_ids", "array", "FEC IDs.", items_type="string")
    assert prop["logicalType"] == "array"
    assert prop["physicalType"] == "VARCHAR[]"
    assert prop["items"] == {"logicalType": "string", "physicalType": "VARCHAR"}
    req_prop = _col("codes", "array", "Codes.", items_type="string", items_required=True)
    assert req_prop["items"] == {"logicalType": "string", "physicalType": "VARCHAR", "required": True}
    with pytest.raises(ValueError, match="items_type"):
        _col("bad", "array", "Missing items_type.")


@pytest.mark.parametrize(
    ("entity_kind", "source_system", "reason", "predecessor_end", "redirect_since", "expected_violations"),
    [
        # Valid organization historical merger: predecessor identifier ended on or before redirect.since.
        ("organization", "ipeds_unitid", "merged", "2020-06-30", "2020-07-01", 0),
        # Invalid: organization merged predecessor identifier lingers past redirect.since.
        ("organization", "ipeds_unitid", "merged", "2020-07-02", "2020-07-01", 1),
        # Invalid: duplicate redirect (not a merger) cannot excuse overlapping once_per_entity identifiers.
        ("organization", "ipeds_unitid", "duplicate", "2020-06-30", "2020-07-01", 1),
        # Invalid: two humans never merge into one human; person reason='merged' cannot excuse overlaps.
        ("person", "bioguide", "merged", "2020-06-30", "2020-07-01", 1),
    ],
)
def test_once_per_entity_merge_exemption_is_organization_only_and_bounded_by_since(
    entity_kind: str,
    source_system: str,
    reason: str,
    predecessor_end: str,
    redirect_since: str,
    expected_violations: int,
) -> None:
    """guard:merge-gives-two-once-per-entity-values restricts ended_by_merge to organization mergers <= since."""
    from datetime import date

    import duckdb
    import pyarrow as pa

    from spicyentities.guards import entity_resolution_guards

    rule, = (r for r in entity_resolution_guards() if r["name"] == "guard:merge-gives-two-once-per-entity-values")
    prefix = "org" if entity_kind == "organization" else "person"
    surv = f"{prefix}:0000000000000001"
    pred = f"{prefix}:0000000000000002"
    con = duckdb.connect(":memory:")
    con.register(
        "entity_identifiers",
        pa.table({
            "entity_kind": pa.array([entity_kind, entity_kind], pa.string()),
            "person_id": pa.array([surv, pred] if entity_kind == "person" else [None, None], pa.string()),
            "org_id": pa.array([surv, pred] if entity_kind == "organization" else [None, None], pa.string()),
            "source_system": pa.array([source_system, source_system], pa.string()),
            "source_identifier": pa.array(["ID_A", "ID_B"], pa.string()),
            "valid_from": pa.array([date(2015, 1, 1), date(2015, 1, 1)], pa.date32()),
            "valid_through": pa.array([None, date.fromisoformat(predecessor_end)], pa.date32()),
        }),
    )
    con.register(
        "entity_redirects",
        pa.table({
            "superseded_id": pa.array([pred], pa.string()),
            "current_id": pa.array([surv], pa.string()),
            "reason": pa.array([reason], pa.string()),
            "since": pa.array([date.fromisoformat(redirect_since)], pa.date32()),
        }),
    )
    con.register(
        "entity_judgements",
        pa.table({
            "entity_kind": pa.array([], pa.string()),
            "left_source_system": pa.array([], pa.string()),
            "left_source_identifier": pa.array([], pa.string()),
            "right_source_system": pa.array([], pa.string()),
            "right_source_identifier": pa.array([], pa.string()),
            "judgement": pa.array([], pa.string()),
            "retracted_at": pa.array([], pa.timestamp("us", tz="UTC")),
        }),
    )
    assert int(con.execute(rule["query"]).fetchone()[0]) == expected_violations


def test_identifier_audience_and_witness_guards_fail_closed() -> None:
    """guard:identifier-audience and guard:witness-publication-ratified-only fail closed on NULL and non-held internal keys."""
    import duckdb
    import pyarrow as pa

    from spicyentities.guards import WITNESS_REVISION_HOLDS, entity_resolution_guards, witness_guards

    id_rule, = (r for r in entity_resolution_guards() if r["name"] == "guard:identifier-audience")
    wit_rule, = (r for r in witness_guards(0, 0) if r["name"] == "guard:witness-publication-ratified-only")
    held_key = WITNESS_REVISION_HOLDS[0]

    con = duckdb.connect(":memory:")
    con.register(
        "people",
        pa.table({
            "person_id": pa.array(["person:0000000000000001", "person:0000000000000002"], pa.string()),
            "primary_role": pa.array(["legislator", "hearing_witness"], pa.string()),
            "audience": pa.array(["publishable", "internal_evidence_only"], pa.string()),
        }),
    )
    con.register(
        "organizations",
        pa.table({"org_id": pa.array([], pa.string()), "audience": pa.array([], pa.string())}),
    )
    # 1. guard:identifier-audience rejects NULL audience on both internal entities and WITNESS_REVISION_HOLDS keys.
    con.register(
        "entity_identifiers",
        pa.table({
            "entity_kind": pa.array(["person", "person"], pa.string()),
            "person_id": pa.array(["person:0000000000000002", "person:0000000000000001"], pa.string()),
            "org_id": pa.array([None, None], pa.string()),
            "source_system": pa.array(["bioguide", "ct_witness_appearance"], pa.string()),
            "source_identifier": pa.array(["X000002", held_key], pa.string()),
            "is_primary": pa.array([True, False], pa.bool_()),
            "audience": pa.array([None, None], pa.string()),
        }),
    )
    assert int(con.execute(id_rule["query"]).fetchone()[0]) == 2

    # 2. guard:witness-publication-ratified-only exempts ONLY internal_evidence_only WITNESS_REVISION_HOLDS keys;
    #    a non-held internal ct_witness_appearance OR a NULL-audience held key on a publishable person still fails.
    con.register("witness_public_mint_admissions", pa.table({
        "anchor_witness_key": pa.array([], pa.string()),
        "audience": pa.array([], pa.string()),
        "ruling": pa.array([], pa.string()),
        "primary_role": pa.array([], pa.string()),
        "method_version": pa.array([], pa.string()),
        "actor": pa.array([], pa.string()),
        "admission_tier": pa.array([], pa.string()),
    }))
    con.register("entity_judgements", pa.table({
        "judgement_id": pa.array([], pa.string()),
        "entity_kind": pa.array([], pa.string()),
        "left_source_system": pa.array([], pa.string()),
        "left_source_identifier": pa.array([], pa.string()),
        "right_source_system": pa.array([], pa.string()),
        "right_source_identifier": pa.array([], pa.string()),
        "judgement": pa.array([], pa.string()),
        "evidence_grade": pa.array([], pa.string()),
        "method_version": pa.array([], pa.string()),
        "actor": pa.array([], pa.string()),
        "retracted_at": pa.array([], pa.timestamp("us", tz="UTC")),
        "audience": pa.array([], pa.string()),
    }))
    con.register("review_queue", pa.table({
        "category": pa.array([], pa.string()),
        "disposition": pa.array([], pa.string()),
        "ruling": pa.array([], pa.string()),
        "left_source_system": pa.array([], pa.string()),
        "left_source_identifier": pa.array([], pa.string()),
        "right_source_system": pa.array([], pa.string()),
        "right_source_identifier": pa.array([], pa.string()),
    }))
    con.register("identity_review_events", pa.table({
        "decision": pa.array([], pa.string()),
        "witness_key": pa.array([], pa.string()),
        "external_native_id": pa.array([], pa.string()),
        "audience": pa.array([], pa.string()),
    }))
    con.register("ct_witness_appearances", pa.table({"audience": pa.array([], pa.string())}))
    con.register("witness_appearance_decisions", pa.table({
        "audience": pa.array([], pa.string()),
        "witness_key": pa.array([], pa.string()),
        "lda_lobbyist_id": pa.array([], pa.string()),
    }))
    wit_sql = wit_rule["query"].replace("${object}", "witness_appearance_decisions")

    # Held key marked internal_evidence_only -> exempted (0 violations).
    con.register("entity_identifiers", pa.table({
        "entity_kind": pa.array(["person"], pa.string()),
        "person_id": pa.array(["person:0000000000000001"], pa.string()),
        "source_system": pa.array(["ct_witness_appearance"], pa.string()),
        "source_identifier": pa.array([held_key], pa.string()),
        "is_primary": pa.array([False], pa.bool_()),
        "audience": pa.array(["internal_evidence_only"], pa.string()),
    }))
    assert int(con.execute(wit_sql).fetchone()[0]) == 0

    # Non-held key marked internal_evidence_only -> NOT exempted (1 violation).
    con.register("entity_identifiers", pa.table({
        "entity_kind": pa.array(["person"], pa.string()),
        "person_id": pa.array(["person:0000000000000001"], pa.string()),
        "source_system": pa.array(["ct_witness_appearance"], pa.string()),
        "source_identifier": pa.array(["deadbeefdeadbeef"], pa.string()),
        "is_primary": pa.array([False], pa.bool_()),
        "audience": pa.array(["internal_evidence_only"], pa.string()),
    }))
    assert int(con.execute(wit_sql).fetchone()[0]) == 1

    # Held key with NULL audience -> NOT exempted (1 violation; fail-closed against SQL 3VL).
    con.register("entity_identifiers", pa.table({
        "entity_kind": pa.array(["person"], pa.string()),
        "person_id": pa.array(["person:0000000000000001"], pa.string()),
        "source_system": pa.array(["ct_witness_appearance"], pa.string()),
        "source_identifier": pa.array([held_key], pa.string()),
        "is_primary": pa.array([False], pa.bool_()),
        "audience": pa.array([None], pa.string()),
    }))
    assert int(con.execute(wit_sql).fetchone()[0]) == 1


def test_wave2c_ratified_witness_strata_pass_and_unratified_holds_fail_all_3_witness_guards() -> None:
    """ss-0f84: All 10 owner-ratified Wave 2C person-corroboration strata pass live DuckDB execution of
    guard:witness-positive-owner-only, guard:witness-positive-is-ratified, and guard:witness-publication-ratified-only
    (0 violations); unratified strata, mismatched systems/methods/actors, quarantined holds, and WITNESS_REVISION_HOLDS
    are hard-rejected (> 0 violations) by all 3 guards."""
    import json

    import duckdb
    import pyarrow as pa

    from spicyentities import precision, rulings
    from spicyentities.guards import (
        WAVE2C_CORROB_ACTOR,
        WAVE2C_CORROB_EVIDENCE_GRADE,
        WAVE2C_CORROB_RATIFICATION_RULING,
        WAVE2C_RATIFIED_WITNESS_STRATA,
        WITNESS_REVISION_HOLDS,
        witness_guards,
    )

    assert WAVE2C_CORROB_RATIFICATION_RULING in rulings.AUDIENCE_RULINGS
    assert WAVE2C_CORROB_RATIFICATION_RULING == rulings.WITNESS_WAVE2C_RATIFICATION

    rules_list = witness_guards(0, 0)
    rules = {r["name"]: r["query"] for r in rules_list}
    owner_rule = next(r for r in rules_list if r["name"] == "guard:witness-positive-owner-only")
    assert "65 blind-audited automated witness strata" in owner_rule["description"]
    assert "10 Wave 2C PERSON-CORROBORATION witness strata" in owner_rule["description"]
    assert len(WAVE2C_RATIFIED_WITNESS_STRATA) == 10
    assert sum(cap for _, _, cap in WAVE2C_RATIFIED_WITNESS_STRATA) == 309

    # Verify precision.py registers all 10 Wave 2C census-audited strata summing to 309 with exact SHA-256.
    w2c_entries = [
        e for e in precision.POST_ESTIMATE_AUDIT_REGISTRY if e.evidence_pin == precision.W2C_CENSUS_AUDIT_PIN
    ]
    assert len(w2c_entries) == 10
    assert sum(e.N_h for e in w2c_entries) == 309
    assert all(e.census is True and e.optional is True and e.n == e.N_h == e.successes for e in w2c_entries)
    assert all(e.expected_sha256 == precision.W2C_CENSUS_AUDIT_SHA256 for e in w2c_entries)
    valid_census_payload = json.dumps(
        {
            "pooled_summary": {"errors": 0, "confirmed_false": 0, "uncertain": 0, "littlesis_conflicts": 0},
            "strata": {
                e.stratum: {
                    "stratum": e.stratum,
                    "N_h": e.N_h,
                    "n": e.n,
                    "successes": e.successes,
                    "census": True,
                    "errors": 0,
                    "littlesis_conflicts": 0,
                    "uncertain": 0,
                }
                for e in w2c_entries
            },
        }
    ).encode("utf-8")
    for e in w2c_entries:
        assert e.validator is not None
        e.validator(valid_census_payload)

    def _eval_3_guards(
        judgement_rows: list[dict[str, object]],
        *,
        quarantine_rows: list[dict[str, object]] | None = None,
        ident_rows: list[dict[str, object]] | None = None,
        people_rows: list[dict[str, object]] | None = None,
    ) -> dict[str, int]:
        con = duckdb.connect(":memory:")
        con.register(
            "people",
            pa.Table.from_pylist(
                people_rows
                or [{"person_id": "person:0000000000000001", "primary_role": "executive_official", "audience": "publishable"}],
                schema=pa.schema([("person_id", pa.string()), ("primary_role", pa.string()), ("audience", pa.string())]),
            ),
        )
        con.register(
            "entity_identifiers",
            pa.Table.from_pylist(
                ident_rows or [],
                schema=pa.schema(
                    [
                        ("entity_kind", pa.string()),
                        ("source_system", pa.string()),
                        ("source_identifier", pa.string()),
                        ("person_id", pa.string()),
                        ("is_primary", pa.bool_()),
                        ("audience", pa.string()),
                    ]
                ),
            ),
        )
        con.register(
            "witness_public_mint_admissions",
            pa.table(
                {
                    "anchor_witness_key": pa.array([], pa.string()),
                    "audience": pa.array([], pa.string()),
                    "ruling": pa.array([], pa.string()),
                    "primary_role": pa.array([], pa.string()),
                    "method_version": pa.array([], pa.string()),
                    "actor": pa.array([], pa.string()),
                    "admission_tier": pa.array([], pa.string()),
                }
            ),
        )
        con.register(
            "entity_judgements",
            pa.Table.from_pylist(
                judgement_rows,
                schema=pa.schema(
                    [
                        ("judgement_id", pa.string()),
                        ("entity_kind", pa.string()),
                        ("left_source_system", pa.string()),
                        ("left_source_identifier", pa.string()),
                        ("right_source_system", pa.string()),
                        ("right_source_identifier", pa.string()),
                        ("judgement", pa.string()),
                        ("evidence_grade", pa.string()),
                        ("method_version", pa.string()),
                        ("actor", pa.string()),
                        ("retracted_at", pa.timestamp("us", tz="UTC")),
                        ("audience", pa.string()),
                    ]
                ),
            ),
        )
        con.register(
            "review_queue",
            pa.Table.from_pylist(
                quarantine_rows or [],
                schema=pa.schema(
                    [
                        ("category", pa.string()),
                        ("disposition", pa.string()),
                        ("ruling", pa.string()),
                        ("left_source_system", pa.string()),
                        ("left_source_identifier", pa.string()),
                        ("right_source_system", pa.string()),
                        ("right_source_identifier", pa.string()),
                    ]
                ),
            ),
        )
        con.register(
            "identity_review_events",
            pa.table(
                {
                    "decision": pa.array([], pa.string()),
                    "witness_key": pa.array([], pa.string()),
                    "external_native_id": pa.array([], pa.string()),
                    "audience": pa.array([], pa.string()),
                }
            ),
        )
        con.register("ct_witness_appearances", pa.table({"audience": pa.array([], pa.string())}))
        con.register(
            "witness_appearance_decisions",
            pa.table(
                {
                    "audience": pa.array([], pa.string()),
                    "witness_key": pa.array([], pa.string()),
                    "lda_lobbyist_id": pa.array([], pa.string()),
                }
            ),
        )
        out: dict[str, int] = {}
        for gname in (
            "guard:witness-positive-owner-only",
            "guard:witness-positive-is-ratified",
            "guard:witness-publication-ratified-only",
        ):
            sql = rules[gname].replace("${object}", "witness_appearance_decisions")
            out[gname] = int(con.execute(sql).fetchone()[0])
        con.close()
        return out

    # 1. ALL 10 owner-ratified Wave 2C strata together -> 0 violations on ALL 3 guards!
    ratified_jrows: list[dict[str, object]] = []
    ratified_idents: list[dict[str, object]] = []
    for idx, (right_sys, mv, _) in enumerate(WAVE2C_RATIFIED_WITNESS_STRATA):
        wk = f"face0000000000{idx:02d}"
        rid = f"target-id-{idx:02d}"
        ratified_jrows.append(
            {
                "judgement_id": f"jdg-w2c-{idx:02d}",
                "entity_kind": "person",
                "left_source_system": "ct_witness_appearance",
                "left_source_identifier": wk,
                "right_source_system": right_sys,
                "right_source_identifier": rid,
                "judgement": "positive",
                "evidence_grade": WAVE2C_CORROB_EVIDENCE_GRADE,
                "method_version": mv,
                "actor": WAVE2C_CORROB_ACTOR,
                "retracted_at": None,
                "audience": "publishable",
            }
        )
        ratified_idents.append(
            {
                "entity_kind": "person",
                "source_system": "ct_witness_appearance",
                "source_identifier": wk,
                "person_id": "person:0000000000000001",
                "is_primary": False,
                "audience": "publishable",
            }
        )
    assert _eval_3_guards(ratified_jrows, ident_rows=ratified_idents) == {
        "guard:witness-positive-owner-only": 0,
        "guard:witness-positive-is-ratified": 0,
        "guard:witness-publication-ratified-only": 0,
    }

    # 2. Negative controls: unratified strata, mismatched system/method/actor/grade -> ALL 3 guards > 0!
    bad_cases = [
        ("opm_plum_appointee", "person-corrob-opm_plum-gap_exceeds_max@v1", WAVE2C_CORROB_ACTOR, "E4"),
        ("opm_plum_appointee", "person-corrob-opm_plum-undated_endpoint@v1", WAVE2C_CORROB_ACTOR, "E4"),
        ("irs990_part7", "person-corrob-irs990_part7-overlap_or_gap_le_5y@v1", WAVE2C_CORROB_ACTOR, "E4"),
        ("sec_person", "person-corrob-opm_plum-overlap_or_gap_le_5y@v1", WAVE2C_CORROB_ACTOR, "E4"),
        ("opm_plum_appointee", "person-corrob-opm_plum-overlap_or_gap_le_5y@v1", "person-corroboration@v2", "E4"),
        ("opm_plum_appointee", "person-corrob-opm_plum-overlap_or_gap_le_5y@v1", WAVE2C_CORROB_ACTOR, "E3"),
    ]
    for right_sys, mv, actor, grade in bad_cases:
        res = _eval_3_guards(
            [
                {
                    "judgement_id": "jdg-bad-1",
                    "entity_kind": "person",
                    "left_source_system": "ct_witness_appearance",
                    "left_source_identifier": "dead000000000001",
                    "right_source_system": right_sys,
                    "right_source_identifier": "bad-target-1",
                    "judgement": "positive",
                    "evidence_grade": grade,
                    "method_version": mv,
                    "actor": actor,
                    "retracted_at": None,
                    "audience": "publishable",
                }
            ]
        )
        assert res["guard:witness-positive-owner-only"] > 0, (right_sys, mv, actor, grade, res)
        assert res["guard:witness-positive-is-ratified"] > 0, (right_sys, mv, actor, grade, res)
        assert res["guard:witness-publication-ratified-only"] > 0, (right_sys, mv, actor, grade, res)

    # 3. WITNESS_REVISION_HOLDS key dressed as a ratified Wave 2C stratum -> HARD-REJECTED by ALL 3 guards!
    rev_res = _eval_3_guards(
        [
            {
                "judgement_id": "jdg-rev-hold",
                "entity_kind": "person",
                "left_source_system": "ct_witness_appearance",
                "left_source_identifier": WITNESS_REVISION_HOLDS[0],
                "right_source_system": "opm_plum_appointee",
                "right_source_identifier": "plum:2024:rev-hold-1",
                "judgement": "positive",
                "evidence_grade": WAVE2C_CORROB_EVIDENCE_GRADE,
                "method_version": "person-corrob-opm_plum-overlap_or_gap_le_5y@v1",
                "actor": WAVE2C_CORROB_ACTOR,
                "retracted_at": None,
                "audience": "publishable",
            }
        ]
    )
    assert rev_res["guard:witness-positive-owner-only"] > 0
    assert rev_res["guard:witness-positive-is-ratified"] > 0
    assert rev_res["guard:witness-publication-ratified-only"] > 0

    # 4. Quarantined witness key dressed as a ratified Wave 2C stratum -> HARD-REJECTED by ALL 3 guards!
    q_wk = "badd000000000009"
    q_res = _eval_3_guards(
        [
            {
                "judgement_id": "jdg-quar-hold",
                "entity_kind": "person",
                "left_source_system": "ct_witness_appearance",
                "left_source_identifier": q_wk,
                "right_source_system": "lda_lobbyist",
                "right_source_identifier": "999111",
                "judgement": "positive",
                "evidence_grade": WAVE2C_CORROB_EVIDENCE_GRADE,
                "method_version": "person-corrob-lda_lobbyist-overlap_or_gap_le_5y@v1",
                "actor": WAVE2C_CORROB_ACTOR,
                "retracted_at": None,
                "audience": "publishable",
            }
        ],
        quarantine_rows=[
            {
                "category": "identity-review-quarantine",
                "disposition": "held",
                "ruling": "owner-witness-quarantine-held",
                "left_source_system": "ct_witness_appearance",
                "left_source_identifier": q_wk,
                "right_source_system": "lda_lobbyist",
                "right_source_identifier": "999111",
            }
        ],
    )
    assert q_res["guard:witness-positive-owner-only"] > 0
    assert q_res["guard:witness-positive-is-ratified"] > 0
    assert q_res["guard:witness-publication-ratified-only"] > 0

    # 5. WARNING 5 (SQL 3VL NULL guard + reversed orientation): NULL left/right source_identifier or reversed
    #    system orientation MUST be hard-rejected (> 0 violations) by ALL 3 witness guards!
    null_and_reversed_cases = [
        (
            "ct_witness_appearance",
            None,
            "opm_plum_appointee",
            "plum:2024:null-left",
            "person-corrob-opm_plum-overlap_or_gap_le_5y@v1",
        ),
        (
            "ct_witness_appearance",
            "face000000000099",
            "opm_plum_appointee",
            None,
            "person-corrob-opm_plum-overlap_or_gap_le_5y@v1",
        ),
        (
            "opm_plum_appointee",
            "plum:2024:reversed-1",
            "ct_witness_appearance",
            "face000000000098",
            "person-corrob-opm_plum-overlap_or_gap_le_5y@v1",
        ),
    ]
    for idx_nr, (ls, li, rs, ri, mv) in enumerate(null_and_reversed_cases):
        nr_res = _eval_3_guards(
            [
                {
                    "judgement_id": f"jdg-null-rev-{idx_nr}",
                    "entity_kind": "person",
                    "left_source_system": ls,
                    "left_source_identifier": li,
                    "right_source_system": rs,
                    "right_source_identifier": ri,
                    "judgement": "positive",
                    "evidence_grade": WAVE2C_CORROB_EVIDENCE_GRADE,
                    "method_version": mv,
                    "actor": WAVE2C_CORROB_ACTOR,
                    "retracted_at": None,
                    "audience": "publishable",
                }
            ]
        )
        assert nr_res["guard:witness-positive-owner-only"] > 0, (ls, li, rs, ri, nr_res)
        assert nr_res["guard:witness-positive-is-ratified"] > 0, (ls, li, rs, ri, nr_res)
        assert nr_res["guard:witness-publication-ratified-only"] > 0, (ls, li, rs, ri, nr_res)


def test_wave2c_multi_stratum_json_audit_validator_and_precision_gate_negatives() -> None:
    """WARNING 7: make_multi_stratum_json_audit_validator() and precision_gate() fail closed on tampered
    SHA-256, missing stratum, mismatched counts, non-bool census, bool-as-int counts, non-zero errors/
    uncertain/littlesis_conflicts, non-zero pooled_summary.*, and non-mapping pooled_summary."""
    import copy
    import hashlib
    import json
    from dataclasses import dataclass

    import pytest

    from spicyentities import precision

    target_stratum = "person:ct_witness_appearance~opm_plum_appointee@person-corrob-opm_plum-overlap_or_gap_le_5y@v1"
    validator = precision.make_multi_stratum_json_audit_validator(
        stratum=target_stratum,
        N_h=183,
        n=183,
        successes=183,
        census=True,
    )

    def _valid_doc() -> dict[str, object]:
        return {
            "pooled_summary": {
                "errors": 0,
                "confirmed_false": 0,
                "uncertain": 0,
                "littlesis_conflicts": 0,
            },
            "strata": {
                target_stratum: {
                    "stratum": target_stratum,
                    "N_h": 183,
                    "n": 183,
                    "successes": 183,
                    "census": True,
                    "errors": 0,
                    "littlesis_conflicts": 0,
                    "uncertain": 0,
                }
            },
        }

    # Baseline passes cleanly.
    validator(json.dumps(_valid_doc()).encode("utf-8"))

    # 1. Invalid JSON & non-object top-level
    with pytest.raises(ValueError, match="not valid JSON"):
        validator(b"{not-json")
    with pytest.raises(ValueError, match="must be a JSON object"):
        validator(b"[]")

    # 2. Missing stratum or non-mapping strata / entry
    doc = _valid_doc()
    doc["strata"] = {}
    with pytest.raises(ValueError, match="missing stratum"):
        validator(json.dumps(doc).encode("utf-8"))
    doc = _valid_doc()
    doc["strata"] = "bad"
    with pytest.raises(ValueError, match="missing stratum"):
        validator(json.dumps(doc).encode("utf-8"))
    doc = _valid_doc()
    doc["strata"] = {target_stratum: ["not-a-dict"]}
    with pytest.raises(ValueError, match="must be an object"):
        validator(json.dumps(doc).encode("utf-8"))

    # 3. Mismatched N_h / n / successes / stratum name
    for field, bad_val in (("N_h", 182), ("n", 182), ("successes", 182), ("stratum", "other@v1")):
        d = copy.deepcopy(_valid_doc())
        d["strata"][target_stratum][field] = bad_val  # type: ignore[index]
        with pytest.raises(ValueError, match="disagrees with registry"):
            validator(json.dumps(d).encode("utf-8"))

    # 4. Non-bool census ("true", 1, None)
    for bad_census in ("true", 1, None):
        d = copy.deepcopy(_valid_doc())
        d["strata"][target_stratum]["census"] = bad_census  # type: ignore[index]
        with pytest.raises(ValueError, match="field 'census' must be bool"):
            validator(json.dumps(d).encode("utf-8"))

    # 5. Bool-as-int counts (N_h=True, n=True, successes=True, errors=False, littlesis_conflicts=False, uncertain=False)
    for int_field in ("N_h", "n", "successes"):
        d = copy.deepcopy(_valid_doc())
        d["strata"][target_stratum][int_field] = True  # type: ignore[index]
        with pytest.raises(ValueError, match=f"field {int_field!r} must be int"):
            validator(json.dumps(d).encode("utf-8"))
    for zero_field, pat in (
        ("errors", "inconsistent errors"),
        ("littlesis_conflicts", "littlesis_conflicts"),
        ("uncertain", "uncertain"),
    ):
        for bad_val in (1, False, "0"):
            d = copy.deepcopy(_valid_doc())
            d["strata"][target_stratum][zero_field] = bad_val  # type: ignore[index]
            with pytest.raises(ValueError, match=pat):
                validator(json.dumps(d).encode("utf-8"))

    # 6. Non-zero or bool pooled_summary.* counters
    for pooled_key in ("errors", "confirmed_false", "uncertain", "littlesis_conflicts"):
        for bad_val in (1, False, "0"):
            d = copy.deepcopy(_valid_doc())
            d["pooled_summary"][pooled_key] = bad_val  # type: ignore[index]
            with pytest.raises(ValueError, match=f"pooled_summary.{pooled_key}"):
                validator(json.dumps(d).encode("utf-8"))

    # 7. Non-mapping pooled_summary (None, [], "ok", 0) -> MUST fail closed!
    for bad_pooled in (None, [], "ok", 0):
        d = copy.deepcopy(_valid_doc())
        d["pooled_summary"] = bad_pooled
        with pytest.raises(ValueError, match="pooled_summary must be a JSON object"):
            validator(json.dumps(d).encode("utf-8"))

    # 8. Tampered SHA-256 through precision_gate() -> MUST refuse with digest mismatch!
    @dataclass(frozen=True)
    class _FakePinEntry:
        sha256: str

    class _FakePins:
        def __init__(self, payloads: dict[str, bytes]) -> None:
            self._payloads = payloads
            self._entries = {
                k: _FakePinEntry(sha256=hashlib.sha256(v).hexdigest()) for k, v in payloads.items()
            }

        def __contains__(self, name: str) -> bool:
            return name in self._payloads

        def __getitem__(self, name: str) -> _FakePinEntry:
            return self._entries[name]

        def bytes(self, name: str) -> bytes:
            return self._payloads[name]

    lbl_a = b'{"labels":"a"}\n'
    lbl_b = b'{"labels":"b"}\n'
    lbl_b2_a = b'{"labels":"b2_a"}\n'
    lbl_b2_b = b'{"labels":"b2_b"}\n'
    base_strata = [{"N_h": 1000, "census": True, "n": 1000, "successes": 1000}]
    base_lower = precision.pooled_lower(base_strata)["one_sided_lower"]
    est_bytes = json.dumps(
        {
            "inputs": {
                "labels_A": {"sha256": hashlib.sha256(lbl_a).hexdigest()},
                "labels_B": {"sha256": hashlib.sha256(lbl_b).hexdigest()},
                "b2_topup": {
                    "labels_A": {"sha256": hashlib.sha256(lbl_b2_a).hexdigest()},
                    "labels_B": {"sha256": hashlib.sha256(lbl_b2_b).hexdigest()},
                },
            },
            "binomial_inputs": {
                "per_stratum": [
                    {
                        "class": precision.GATE_CLASS,
                        "stratum": "person:bioguide~icpsr@synthetic-base@v1",
                        "N_h": 1000,
                        "census": True,
                        precision.GATE_SCENARIO: {"n": 1000, "successes": 1000},
                    }
                ],
                "per_class": {
                    precision.GATE_CLASS: {
                        precision.GATE_SCENARIO: {"one_sided_lower": base_lower}
                    }
                },
            },
        }
    ).encode("utf-8")

    w2c_entries = tuple(
        e for e in precision.POST_ESTIMATE_AUDIT_REGISTRY if e.evidence_pin == precision.W2C_CENSUS_AUDIT_PIN
    )
    tampered_w2c_bytes = json.dumps(
        {
            "pooled_summary": {"errors": 0, "confirmed_false": 0, "uncertain": 0, "littlesis_conflicts": 0},
            "strata": {
                e.stratum: {
                    "stratum": e.stratum,
                    "N_h": e.N_h,
                    "n": e.n,
                    "successes": e.successes,
                    "census": True,
                    "errors": 0,
                    "littlesis_conflicts": 0,
                    "uncertain": 0,
                }
                for e in w2c_entries
            },
        }
    ).encode("utf-8")
    assert hashlib.sha256(tampered_w2c_bytes).hexdigest() != precision.W2C_CENSUS_AUDIT_SHA256

    fake_pins = _FakePins(
        {
            precision.ESTIMATE_PIN: est_bytes,
            "est-labels-a": lbl_a,
            "est-labels-b": lbl_b,
            "est-b2-labels-a": lbl_b2_a,
            "est-b2-labels-b": lbl_b2_b,
            precision.W2C_CENSUS_AUDIT_PIN: tampered_w2c_bytes,
        }
    )
    with pytest.raises(ValueError, match="digest mismatch for post-estimate audit pin"):
        precision.precision_gate(fake_pins, post_estimate_registry=w2c_entries)  # type: ignore[arg-type]
