"""Unit tests for Wave 5 WITNESS-CLEANUP-RECOVERY (`seed-v38`)."""

from __future__ import annotations

import pytest

from spicyentities.acquisitions.witness_cleanup_recovery import (
    _names_strictly_compatible,
    _pick_surviving_person,
    recover_dirty_witness_name,
)

KNOWN_GIVENS = frozenset({
    "susan", "madeleine", "brian", "mary", "john", "charles", "mark", "glenn", "judith",
    "howard", "jason", "nancy", "julie", "darryl", "kerry", "melinda", "fred", "joseph",
    "james", "bruce", "jerry", "norman", "reynaldo", "richard", "william", "barbara",
    "robert", "michael", "jane", "dan", "steven", "ronald", "andrew", "grace", "thomas",
    "karen", "melvin", "denise", "walter", "robin", "victor", "stacy", "terry", "trevor",
})


@pytest.mark.parametrize(
    ("raw_name", "pos", "org", "source", "reason", "expected_name", "expected_rule"),
    [
        # 1. GPO "Page " prefix (direct & inverted with generational suffix moved to end)
        (
            "Page Ms. Susan Rice",
            "Assistant Secretary for African Affairs",
            "United States Department of State",
            "mods",
            "dirty_document_or_org_heading",
            "Susan Rice",
            "page_prefix_direct",
        ),
        (
            "Page Lane",
            "Brian",
            "Director, U.S. Securities & Exchange Commission",
            "mods",
            "dirty_document_or_org_heading",
            "Brian Lane",
            "page_prefix_inverted",
        ),
        (
            "Page DeStefano",
            "Hon. John Jr.",
            "Mayor, New Haven, Conn.",
            "mods",
            "dirty_document_or_org_heading",
            "John DeStefano Jr",
            "page_prefix_inverted",
        ),
        # 2. GPO broken comma-before-quote & paired LaTeX double-backtick nicknames
        (
            "Walter L. ``Skip Sharp",
            "'' USA",
            "Department of Defense",
            "mods",
            "gpo_quote_title_in_position",
            "Walter L. Sharp",
            "gpo_broken_backtick_nick",
        ),
        (
            "Melvin Alan ``Mel'' Karmazin",
            "CEO",
            "Sirius Satellite Radio",
            "mods",
            "dirty_punctuation_or_multi_person",
            "Melvin Alan Karmazin",
            "gpo_paired_backtick_nick",
        ),
        # 3. Surname-first leading credentials (P.E., F.A.C.H.E., Ch.E., B.S.c.)
        (
            "P.E. Zimmerman",
            "Charles R.",
            "Vice President, Wal-Mart Stores, Inc.",
            "mods",
            "initial_only_given_name",
            "Charles R. Zimmerman",
            "leading_cred_swapped",
        ),
        (
            "B.S.c. Capper",
            "Judith ``Jude'' L.",
            "Assistant Professor of Dairy Science",
            "mods",
            "initial_only_given_name",
            "Judith L. Capper",
            "leading_cred_swapped",
        ),
        # 4. Shifted particle surnames (St. Cyr, Von Zuben) & bare surnames (Gerberding)
        (
            "St. Cyr",
            "Kerry",
            "Executive Director, Canadian Cattlemen's Association",
            "mods",
            "shifted_surname_only_given_in_position",
            "Kerry St. Cyr",
            "shifted_last_first",
        ),
        (
            "Gerberding",
            "Julie Louise",
            "Director, Centers for Disease Control and Prevention",
            "mods",
            "shifted_surname_only_given_in_position",
            "Julie Louise Gerberding",
            "shifted_last_first",
        ),
        # 5. Org: Human Name & Org | Human Name & Org | City | ST, Human Name, Title
        (
            "U.S. Department of Veterans Affairs: Hon. James P. Terry",
            "Chairman",
            "Board of Veterans' Appeals",
            "mods",
            "dirty_punctuation_or_multi_person",
            "James P. Terry",
            "org_colon_human",
        ),
        (
            "U.S. Court of Appeals for Veterans Claims",
            "Hon. Bruce E. Kasold",
            "Judge",
            "mods",
            "shifted_column_person_in_position",
            "Bruce E. Kasold",
            "org_in_name_human_in_pos",
        ),
        (
            "Give an Hour",
            "Bethesda",
            "MD, Barbara Van Dahlen Romberg, Ph.D., Founder",
            "mods",
            "shifted_surname_only_cred_org_given_pos",
            "Barbara Van Dahlen Romberg",
            "mods_org_city_state_human",
        ),
        # 6. Trailing role & Senate Banking spliced role
        (
            "Robert K. Stumberg Professor of Law and Director of Harrison Institute for Public Law",
            "Georgetown University Law Center",
            "",
            "mods",
            "multi_person_name",
            "Robert K. Stumberg",
            "trailing_role_stripped",
        ),
        (
            "Jane CEO Citigroup Fraser",
            "",
            "",
            "senate_page",
            "embedded_role_in_name",
            "Jane Fraser",
            "embedded_role_spliced",
        ),
        (
            "Dan United States Senator Alaska Sullivan",
            "",
            "",
            "senate_page",
            "embedded_role_in_name",
            "Dan Sullivan",
            "embedded_role_spliced",
        ),
        # 7. Legitimate two-initial human names, unblocked human first names, SGML residue
        (
            "O.J. Oleka",
            "Chief Executive Officer",
            "State Financial Officers Foundation",
            "congress_gov",
            "initial_only_given_name",
            "O.J. Oleka",
            "two_initial_given_human",
        ),
        (
            "Grace Shimizu",
            "Director",
            "Japanese Peruvian Oral History Project",
            "mods",
            "forbidden_leading_token",
            "Grace Shimizu",
            "human_first_unblocked",
        ),
        (
            "Karen Kerr<plus-minus>igan",
            "",
            "Small Business Survival Committee",
            "mods",
            "dirty_punctuation_or_multi_person",
            "Karen Kerrigan",
            "sgml_entity_stripped",
        ),
    ],
)
def test_recover_dirty_witness_name_valid_patterns(
    raw_name: str,
    pos: str,
    org: str,
    source: str,
    reason: str,
    expected_name: str,
    expected_rule: str,
) -> None:
    res = recover_dirty_witness_name(
        raw_name,
        position=pos,
        organization=org,
        source=source,
        prior_dirty_reason=reason,
        known_givens=KNOWN_GIVENS,
    )
    assert res is not None, f"expected recovery for {raw_name!r}"
    assert res.canonical_name == expected_name
    assert res.recovery_rule == expected_rule


@pytest.mark.parametrize(
    ("raw_name", "pos", "org", "source", "reason"),
    [
        ("Page Hearing held on June 8", "2000", "", "mods", "dirty_document_or_org_heading"),
        ("Integrated ECO -ECO<INF>2</INF> Installation Chart", "", "", "mods", "dirty_punctuation_or_multi_person"),
        ("Native American Treaty between the United States and the Dwamish", "Suquamish", "et al", "mods", "multi_person_name"),
        ("Harvard Health Policy Review article", "Internet address to", "", "mods", "dirty_document_or_org_heading"),
        ("U.S. Department of State", "", "", "mods", "initial_only_given_name"),
        ("Identity Protected", "Anonymous", "", "mods", "protected_or_anonymous_witness"),
    ],
)
def test_recover_dirty_witness_name_rejects_non_people(
    raw_name: str, pos: str, org: str, source: str, reason: str
) -> None:
    res = recover_dirty_witness_name(
        raw_name,
        position=pos,
        organization=org,
        source=source,
        prior_dirty_reason=reason,
        known_givens=KNOWN_GIVENS,
    )
    assert res is None


def test_names_strictly_compatible_handles_inversions_and_two_initials() -> None:
    assert _names_strictly_compatible("C. Fred Bergsten", "Fred C. Bergsten")
    assert _names_strictly_compatible("B.J. Penn", "B. J. Penn")
    assert _names_strictly_compatible("William Cherrier", "Bill Cherrier")
    assert not _names_strictly_compatible("B.J. Penn", "J.B. Penn")
    assert not _names_strictly_compatible("James Williams Jr.", "James Williams Sr.")


def test_pick_surviving_person_prefers_authoritative_anchor_then_id_count() -> None:
    people = {
        "person:1111111111111111": {"anchor": ("ct_witness_appearance", "wk1"), "identifiers": [("ct_witness_appearance", "wk1")] * 5},
        "person:2222222222222222": {"anchor": ("senate_nomination", "pn1"), "identifiers": [("senate_nomination", "pn1")]},
        "person:3333333333333333": {"anchor": ("lda_lobbyist", "123"), "identifiers": [("lda_lobbyist", "123")] * 10},
    }
    assert _pick_surviving_person(list(people), people) == "person:2222222222222222"


def _write_synthetic_wcr_bundle(
    root: Path,
    *,
    non_empty_redirects: bool = True,
    override_tables: dict[str, pa.Table] | None = None,
) -> Pins:
    """Create a complete digest-pinned synthetic WCR bundle under `root` and return its `Pins`."""
    import hashlib
    import json
    from datetime import date

    import pyarrow as pa
    import pyarrow.parquet as pq

    from spicyentities.acquisitions import witness_cleanup_recovery as wcr
    from spicyentities.bundles import BundleFile, Pins

    root.mkdir(parents=True, exist_ok=True)
    schemas: dict[str, pa.Schema] = {
        "merge_redirects": wcr.WCR_MERGE_REDIRECTS_SCHEMA,
        "merge_links": wcr.WCR_MERGE_LINKS_SCHEMA,
        "existing_links": wcr.WBE_LINK_SCHEMA,
        "mint_people": wcr.WITNESS_PUBLIC_MINT_PEOPLE_SCHEMA,
        "mint_memberships": wcr.WITNESS_PUBLIC_MINT_MEMBERSHIPS_SCHEMA,
        "dedupe_links": wcr.WITNESS_PUBLIC_MINT_DEDUPE_LINKS_SCHEMA,
        "mint_admissions": wcr.WITNESS_PUBLIC_MINT_ADMISSIONS_SCHEMA,
        "held_candidates": wcr.HELD_WITNESS_CANDIDATES_SCHEMA,
    }
    default_tables: dict[str, pa.Table] = {k: s.empty_table() for k, s in schemas.items()}
    if non_empty_redirects:
        default_tables["merge_redirects"] = pa.Table.from_pylist(
            [
                {
                    "superseded_anchor_system": "ct_witness_appearance",
                    "superseded_anchor_identifier": "1111111111111111",
                    "superseded_person_id": "person:1111111111111111",
                    "superseded_canonical_name": "Jane Doe",
                    "superseded_primary_role": "hearing_witness",
                    "surviving_anchor_system": "bioguide",
                    "surviving_anchor_identifier": "D000001",
                    "surviving_person_id": "person:2222222222222222",
                    "surviving_canonical_name": "Jane Doe",
                    "surviving_primary_role": "legislator",
                    "reason": "merged",
                    "since": date(2026, 12, 9),
                    "evidence": "wcr:test",
                    "cluster_key": "doe|jane",
                }
            ],
            schema=wcr.WCR_MERGE_REDIRECTS_SCHEMA,
        )
    if override_tables:
        default_tables.update(override_tables)

    files: dict[str, BundleFile] = {}
    outputs_meta: dict[str, dict[str, object]] = {}
    for logical, table in default_tables.items():
        pin_key = wcr.WCR_PIN_KEYS[logical]
        path = root / wcr.OUTPUT_FILENAMES[logical]
        pq.write_table(table, path)
        raw = path.read_bytes()
        digest = hashlib.sha256(raw).hexdigest()
        outputs_meta[logical] = {
            "path": path.name,
            "rows": table.num_rows,
            "bytes": len(raw),
            "sha256": digest,
        }
        files[pin_key] = BundleFile(pin_key, wcr.BUNDLE_NAME, path, digest, len(raw), None, "2026-12-09T06:00:00Z")

    receipts_path = root / "RECEIPTS.json"
    receipts_bytes = json.dumps(
        {
            "bundle": wcr.BUNDLE_NAME,
            "created_at": "2026-12-09T06:00:00+00:00",
            "outputs": outputs_meta,
        },
        sort_keys=True,
    ).encode("utf-8")
    receipts_path.write_bytes(receipts_bytes)
    r_sha = hashlib.sha256(receipts_bytes).hexdigest()
    r_key = wcr.WCR_PIN_KEYS["receipts"]
    files[r_key] = BundleFile(r_key, wcr.BUNDLE_NAME, receipts_path, r_sha, len(receipts_bytes), None, "2026-12-09T06:00:00Z")
    return Pins(files, (str(root), r_sha))


def test_load_wcr_bundle_verifies_on_disk_bytes_and_refuses_tampered_files(tmp_path: Path) -> None:
    """Custody fix: tampering with pinned Parquet or RECEIPTS bytes on disk refuses via pins.bytes()/pins.table()."""
    from spicyentities.acquisitions import witness_cleanup_recovery as wcr

    # 1. Valid bundle loads cleanly and matches exact schemas
    pins_ok = _write_synthetic_wcr_bundle(tmp_path / "valid", non_empty_redirects=True)
    loaded = wcr.load_witness_cleanup_recovery_bundle(pins_ok)
    assert loaded is not None
    assert loaded.merge_redirects.num_rows == 1
    assert loaded.merge_redirects.schema == wcr.WCR_MERGE_REDIRECTS_SCHEMA
    assert loaded.merge_links.schema == wcr.WCR_MERGE_LINKS_SCHEMA
    assert loaded.held_candidates.schema == wcr.HELD_WITNESS_CANDIDATES_SCHEMA

    # 2. Tamper with a pinned Parquet file on disk while RECEIPTS.json & pin strings still match
    pins_tampered_pq = _write_synthetic_wcr_bundle(tmp_path / "tampered_pq", non_empty_redirects=True)
    pq_path = pins_tampered_pq[wcr.WCR_PIN_KEYS["merge_redirects"]].path
    pq_path.write_bytes(pq_path.read_bytes() + b"tampered")
    with pytest.raises(ValueError, match="differs from its pin"):
        wcr.load_witness_cleanup_recovery_bundle(pins_tampered_pq)

    # 3. Tamper with RECEIPTS.json on disk (even keeping same valid JSON shape)
    pins_tampered_rcpt = _write_synthetic_wcr_bundle(tmp_path / "tampered_rcpt", non_empty_redirects=True)
    rcpt_path = pins_tampered_rcpt[wcr.WCR_PIN_KEYS["receipts"]].path
    rcpt_path.write_bytes(rcpt_path.read_bytes() + b"\n")
    with pytest.raises(ValueError, match="differs from its pin"):
        wcr.load_witness_cleanup_recovery_bundle(pins_tampered_rcpt)


def test_load_wcr_bundle_validates_and_casts_schema_for_empty_and_non_empty_tables(tmp_path: Path) -> None:
    """Both empty and non-empty tables validate column names, types, and nullability against expected Arrow schemas."""
    import pyarrow as pa

    from spicyentities.acquisitions import witness_cleanup_recovery as wcr

    # 1. All-empty valid tables pass and carry exact expected schemas
    pins_empty = _write_synthetic_wcr_bundle(tmp_path / "empty_ok", non_empty_redirects=False)
    loaded_empty = wcr.load_witness_cleanup_recovery_bundle(pins_empty)
    assert loaded_empty is not None
    assert loaded_empty.merge_redirects.num_rows == 0
    assert loaded_empty.merge_redirects.schema == wcr.WCR_MERGE_REDIRECTS_SCHEMA

    # 2. Empty table with missing column MUST refuse (not silently replaced by _empty_table!)
    bad_missing = wcr.WCR_MERGE_LINKS_SCHEMA.remove(0).empty_table()
    pins_missing = _write_synthetic_wcr_bundle(
        tmp_path / "empty_missing_col", non_empty_redirects=False, override_tables={"merge_links": bad_missing}
    )
    with pytest.raises(ValueError, match="schema columns mismatch"):
        wcr.load_witness_cleanup_recovery_bundle(pins_missing)

    # 3. Empty table with incompatible column type (int64 where string expected) MUST refuse
    bad_empty_type = pa.table(
        {
            f.name: pa.array([], type=pa.int64() if f.name == "stratum" else f.type)
            for f in wcr.WCR_MERGE_LINKS_SCHEMA
        }
    )
    pins_bad_empty_type = _write_synthetic_wcr_bundle(
        tmp_path / "empty_bad_type", non_empty_redirects=False, override_tables={"merge_links": bad_empty_type}
    )
    with pytest.raises(ValueError, match="incompatible type"):
        wcr.load_witness_cleanup_recovery_bundle(pins_bad_empty_type)

    # 4. Non-empty table with incompatible column type (int64 where string expected) MUST refuse
    bad_non_empty_type = pa.table(
        {
            f.name: pa.array([123] if f.name == "stratum" else ["x"], type=pa.int64() if f.name == "stratum" else f.type)
            for f in wcr.WCR_MERGE_LINKS_SCHEMA
        }
    )
    pins_bad_type = _write_synthetic_wcr_bundle(
        tmp_path / "non_empty_bad_type", non_empty_redirects=False, override_tables={"merge_links": bad_non_empty_type}
    )
    with pytest.raises(ValueError, match="incompatible type"):
        wcr.load_witness_cleanup_recovery_bundle(pins_bad_type)

    # 5. Non-empty table with null in non-nullable field MUST refuse
    bad_null = pa.table(
        {
            f.name: pa.array([None if f.name == "stratum" else "x"], type=f.type)
            for f in wcr.WCR_MERGE_LINKS_SCHEMA
        }
    )
    pins_bad_null = _write_synthetic_wcr_bundle(
        tmp_path / "non_empty_null", non_empty_redirects=False, override_tables={"merge_links": bad_null}
    )
    with pytest.raises(ValueError, match="failed schema validation/cast"):
        wcr.load_witness_cleanup_recovery_bundle(pins_bad_null)

    # 6. PII hidden inside a pa.string_view() column MUST be caught after schema canonicalization
    pii_string_view = pa.table(
        {
            f.name: pa.array(
                ["private.witness@example.com" if f.name == "rationale" else "x"],
                type=pa.string_view() if f.name == "rationale" else f.type,
            )
            for f in wcr.WCR_MERGE_LINKS_SCHEMA
        }
    )
    pins_sv_pii = _write_synthetic_wcr_bundle(
        tmp_path / "string_view_pii", non_empty_redirects=False, override_tables={"merge_links": pii_string_view}
    )
    with pytest.raises(ValueError, match="ZERO-PII violation"):
        wcr.load_witness_cleanup_recovery_bundle(pins_sv_pii)
