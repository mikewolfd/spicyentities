"""Comprehensive tests for wire-compatible R2 Entity Site-Shards exporter (`spicyentities.site_shards`)."""

from __future__ import annotations

from datetime import date
import gzip
from hashlib import sha256
import json
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from spicyentities.site_shards import (
    ASSUMED_OPEN,
    CONFLICT,
    CONNECTIONS_PREFIX,
    CURRENT,
    ENTITY_CONNECTION_FILES,
    EXAMPLE_NAMES_FILE,
    MANIFEST_FILENAME,
    MOST_CONNECTIONS_FILED,
    MOST_NAMES_IN_A_FILE,
    NAMES_PREFIX,
    SITE_SHARDS_DIRNAME,
    SITE_SHARDS_MANIFEST_R2_UPLOAD_HEADERS,
    SITE_SHARDS_R2_UPLOAD_HEADERS,
    SITE_SHARDS_SCHEMA_VERSION,
    SiteShardsError,
    address_of,
    build_site_shards_manifest_entry,
    clean_role_detail,
    connection_detail,
    entity_connection_file_at,
    entity_connection_file_of,
    export_site_shards,
    export_site_shards_from_parquets,
    gzip_json_bytes,
    hash_text,
    may_have_ended,
    name_files_of,
    normalize_display_name,
    presidential_term_start,
    shard_of,
    words_of,
)

# ---------------------------------------------------------------------------
# Reference decoder mirroring spicydash/src/utils/entities/connectionFiles.ts
# ---------------------------------------------------------------------------

_PR_SCHEMA = pa.schema(
    [
        ("relationship_key", pa.string()),
        ("relationship_type", pa.string()),
        ("subject_entity_id", pa.string()),
        ("object_entity_id", pa.string()),
        ("role_detail", pa.string()),
        ("valid_from", pa.date32()),
        ("valid_through", pa.date32()),
        ("is_current", pa.bool_()),
        ("assumed_open", pa.bool_()),
        ("asserted_by", pa.string()),
        ("episode_count", pa.int64()),
        ("date_precision", pa.string()),
        ("conflict", pa.bool_()),
        ("audience", pa.string()),
        ("as_of", pa.date32()),
    ]
)

_DUC_SCHEMA = pa.schema(
    [
        ("subject_entity_id", pa.string()),
        ("ultimate_controller_entity_id", pa.string()),
        ("assertion_basis", pa.string()),
        ("method_version", pa.string()),
        ("alpha_threshold", pa.float64()),
        ("integrated_ownership_share", pa.float64()),
        ("control_status", pa.string()),
        ("hop_count", pa.int32()),
        ("crossed_cycle_scc", pa.bool_()),
        ("weights_normalized", pa.bool_()),
        ("conduit_entity_ids", pa.list_(pa.string())),
        ("supporting_relationship_keys", pa.list_(pa.string())),
        ("as_of", pa.date32()),
        ("audience", pa.string()),
    ]
)


def _load_shard(site_dir: Path, logical_name: str) -> dict[str, Any]:
    raw = (site_dir / f"{logical_name}.json.gz").read_bytes()
    return json.loads(gzip.decompress(raw).decode("utf-8"))


def _groups_at(file_obj: dict[str, Any], position: int) -> list[dict[str, Any]]:
    texts = file_obj["texts"]
    text_at = lambda idx: texts[idx] if 0 <= idx < len(texts) else None  # noqa: E731
    first_group = sum(file_obj["groupsPerName"][:position])
    end_group = first_group + file_obj["groupsPerName"][position]
    packed = file_obj["packed"]
    groups: list[dict[str, Any]] = []
    row_i = 0
    named_i = 0
    addr_i = 0
    said_i = 0
    for g in range(end_group):
        rows: list[dict[str, Any]] = []
        end_row = row_i + file_obj["groupRows"][g]
        while row_i < end_row:
            other = file_obj["others"][row_i]
            if isinstance(other, str):
                found: dict[str, Any] = {"id": other, "name": file_obj["otherNames"][named_i]}
                named_i += 1
            else:
                found = {"at": other, "place": file_obj["places"][addr_i]}
                addr_i += 1
            if "place" not in found or found["place"] < 0:
                n = said_i
                said_i += 1
                if g >= first_group:
                    ep = packed["episodes"][n]
                    found["facts"] = {
                        "state": packed["states"][n],
                        "validFrom": text_at(packed["froms"][n]),
                        "validThrough": text_at(packed["throughs"][n]),
                        "episodeCount": None if ep < 0 else ep,
                        "datePrecision": text_at(packed["precisions"][n]),
                        "detail": text_at(packed["details"][n]),
                        "assertedBy": text_at(packed["sources"][n]),
                    }
            if g >= first_group:
                rows.append(found)
            row_i += 1
        if g < first_group:
            continue
        rel_type, direction = file_obj["kinds"][file_obj["groupKinds"][g]]
        raw_counts = file_obj["groupCounts"][g]
        groups.append(
            {
                "type": rel_type,
                "direction": direction,
                "counts": None if raw_counts == 0 else raw_counts,
                "rows": rows,
            }
        )
    return groups


def _decode_filed_entity(site_dir: Path, entity_id: str) -> tuple[str, dict[str, Any] | None]:
    file_obj = _load_shard(site_dir, entity_connection_file_of(entity_id))
    release_id = file_obj["releaseId"]
    if entity_id not in file_obj["ids"]:
        return release_id, None
    pos = file_obj["ids"].index(entity_id)
    out_groups: list[dict[str, Any]] = []
    for grp in _groups_at(file_obj, pos):
        resolved_rows: list[dict[str, Any]] = []
        for conn in grp["rows"]:
            if "at" not in conn:
                resolved_rows.append(
                    {"otherId": conn["id"], "otherName": conn["name"], **conn["facts"]}
                )
            else:
                other_file = _load_shard(
                    site_dir, entity_connection_file_at(conn["at"] % ENTITY_CONNECTION_FILES)
                )
                other_pos = conn["at"] // ENTITY_CONNECTION_FILES
                facts = conn.get("facts")
                if facts is None:
                    flat = [r for og in _groups_at(other_file, other_pos) for r in og["rows"]]
                    facts = flat[conn["place"]].get("facts")
                assert facts is not None, f"Missing cross-file facts for {entity_id}"
                resolved_rows.append(
                    {
                        "otherId": other_file["ids"][other_pos],
                        "otherName": other_file["names"][other_pos],
                        **facts,
                    }
                )
        counts = grp["counts"]
        if counts is None:
            counts = [0, 0, 0, 0]
            for r in resolved_rows:
                counts[r["state"] & ~CONFLICT] += 1
        out_groups.append(
            {
                "type": grp["type"],
                "direction": grp["direction"],
                "counts": counts,
                "rows": resolved_rows,
            }
        )
    entity_doc: dict[str, Any] = {"name": file_obj["names"][pos], "groups": out_groups}
    if entity_id in file_obj["controllers"]:
        entity_doc["controller"] = file_obj["controllers"][entity_id]
    return release_id, entity_doc


def _write_nodes(path: Path, nodes: list[tuple[str, str]]) -> Path:
    pq.write_table(
        pa.table(
            {
                "entity_id": pa.array([n[0] for n in nodes], type=pa.string()),
                "canonical_name": pa.array([n[1] for n in nodes], type=pa.string()),
            }
        ),
        path,
    )
    return path


def _make_rel(
    key: str,
    rel_type: str,
    subj: str,
    obj: str,
    *,
    role_detail: str | None = None,
    valid_from: date | None = None,
    valid_through: date | None = None,
    is_current: bool = True,
    assumed_open: bool = False,
    asserted_by: str | None = "test:source",
    episode_count: int | None = 1,
    date_precision: str | None = None,
    conflict: bool = False,
    audience: str = "publishable",
    as_of: date | None = date(2026, 12, 24),
) -> dict[str, Any]:
    return {
        "relationship_key": key,
        "relationship_type": rel_type,
        "subject_entity_id": subj,
        "object_entity_id": obj,
        "role_detail": role_detail,
        "valid_from": valid_from,
        "valid_through": valid_through,
        "is_current": is_current,
        "assumed_open": assumed_open,
        "asserted_by": asserted_by,
        "episode_count": episode_count,
        "date_precision": date_precision,
        "conflict": conflict,
        "audience": audience,
        "as_of": as_of,
    }


def _write_rels(path: Path, rels: list[dict[str, Any]]) -> Path:
    pq.write_table(pa.Table.from_pylist(rels, schema=_PR_SCHEMA), path)
    return path


def _write_duc(path: Path, rows: list[dict[str, Any]]) -> Path:
    pq.write_table(pa.Table.from_pylist(rows, schema=_DUC_SCHEMA), path)
    return path


# ---------------------------------------------------------------------------
# 1. Bucket hash, shard path, and search prefix parity with spicydash TS
# ---------------------------------------------------------------------------


def test_fnv1a_hash_and_bucket_parity_with_spicydash() -> None:
    # Exact golden values verified directly against spicydash/src/utils/siteData.ts
    assert hash_text("") == 0x811C9DC5
    assert hash_text("org:000336887e042109") == 0x0675ACDF
    assert shard_of("org:000336887e042109", 8192) == "0cdf"
    assert hash_text("ref_org:2caddcfae61b2ce7") == 0x4D3F8886
    assert shard_of("ref_org:2caddcfae61b2ce7", 8192) == "0886"

    # Exact UTF-16 code unit FNV-1a parity (including non-ASCII & surrogate pairs)
    def _ref_js_fnv1a(text: str) -> int:
        raw = text.encode("utf-16-le")
        h = 0x811C9DC5
        for i in range(0, len(raw), 2):
            cu = raw[i] | (raw[i + 1] << 8)
            h = ((h ^ cu) * 0x01000193) & 0xFFFFFFFF
        return h

    samples = [
        "org:000336887e042109",
        "ref_org:2caddcfae61b2ce7",
        "person:0000000000000001",
        "gov_unit:us-senate",
        "ref_person:abc_123.def-4",
        "org:unicode_café_😀",
    ]
    for s in samples:
        expected_hash = _ref_js_fnv1a(s)
        assert hash_text(s) == expected_hash
        expected_hex = f"{expected_hash % ENTITY_CONNECTION_FILES:04x}"
        assert shard_of(s, ENTITY_CONNECTION_FILES) == expected_hex
        assert entity_connection_file_of(s) == f"entity-connections/{expected_hex[:2]}/{expected_hex}"

    # Verify all 8,192 connection shard paths are formatted with 2-char subdir + 4-hex leaf
    assert entity_connection_file_at(0) == "entity-connections/00/0000"
    assert entity_connection_file_at(0x0A1B) == "entity-connections/0a/0a1b"
    assert entity_connection_file_at(8191) == "entity-connections/1f/1fff"
    assert address_of(0x0A1B, 7) == 7 * 8192 + 0x0A1B

    with pytest.raises(ValueError):
        entity_connection_file_at(-1)
    with pytest.raises(ValueError):
        entity_connection_file_at(8192)


def test_words_of_and_name_files_of_parity() -> None:
    assert words_of("The Apple Inc. & Co.") == ["the", "apple", "inc", "co"]
    assert name_files_of("The Apple Inc. & Co.") == ["entity-names/app"]
    assert name_files_of("O'Brien's Café Résumé LLC") == [
        "entity-names/obr",
        "entity-names/caf",
        "entity-names/res",
    ]
    # Max 3 non-filler words of length >= 3, deduplicated preserving order
    assert name_files_of("Alpha Alpine Alligator Beta Gamma") == [
        "entity-names/alp",
        "entity-names/all",
    ]
    assert name_files_of("U.S. Department of Energy") == [
        "entity-names/dep",
        "entity-names/ene",
    ]
    # Short words and pure filler yield no search files
    assert name_files_of("The Inc. & Co.") == []


def test_standing_and_presidential_term_start_parity() -> None:
    assert presidential_term_start("2026-12-24") == "2025-01-20"
    assert presidential_term_start("2025-01-20") == "2025-01-20"
    assert presidential_term_start("2025-01-19") == "2021-01-20"
    assert presidential_term_start("2028-06-01") == "2025-01-20"
    assert presidential_term_start("2029-01-01") == "2025-01-20"

    base = {
        "valid_from": "2005-01-20",
        "valid_through": None,
        "is_current": True,
        "assumed_open": False,
        "asserted_by": "congress:nominations",
        "as_of": "2026-12-24",
    }
    assert may_have_ended(base) is True
    assert may_have_ended({**base, "valid_from": "2025-03-03"}) is False
    assert may_have_ended({**base, "asserted_by": "congress:nominations; opm:plum-book"}) is False
    assert may_have_ended({**base, "asserted_by": "gleif:rr-cdf"}) is False
    assert may_have_ended({**base, "valid_through": "2009-01-20", "is_current": False}) is False
    assert may_have_ended({**base, "assumed_open": True, "asserted_by": "sec:forms345"}) is True
    # Lifetime judges vs fixed-term posts
    assert may_have_ended({**base, "role_detail": "Chief Justice of the United States"}) is False
    assert (
        may_have_ended(
            {**base, "role_detail": "United States District Judge for the Southern District of Texas"}
        )
        is False
    )
    assert (
        may_have_ended({**base, "role_detail": "a Judge of the United States Court of International Trade"})
        is False
    )
    assert (
        may_have_ended(
            {**base, "role_detail": "a Judge of the United States Tax Court for a term of fifteen years"}
        )
        is True
    )


def test_connection_detail_golden_vectors() -> None:
    # The golden cases of spicydash/src/utils/entities/connectionDetail.test.ts
    cases: list[tuple[str | None, str | None]] = [
        ("tax_year=2024;total_cash_usd=9000;grant_count=1;filing_id=202543189349305969", "$9,000 in tax year 2024"),
        ("tax_year=2021;total_cash_usd=218432;grant_count=3;filing_id=1", "$218,432 in tax year 2021, 3 grants"),
        ("payer_domain=fec_committee;source_cycle=2026;total_usd=1111377.64;tx_count=20", "$1,111,378 in the 2026 election cycle, 20 payments"),
        ("filing_year=2026;dedup_basis=x;selected_filings=124;activities=160;dedup_spend_usd=8240000.00;issues=AGR,BUD", "124 lobbying filings in 2026 reporting $8,240,000 in all"),
        ("year=2020;comment_count=2;docket_count=1;match=exact_name+state;rins=1557-AE34", "2 comments in 2020"),
        ("state=CO;year=2017;filings=18", "18 filings in 2017, CO"),
        ("5% OR GREATER DIRECT OWNERSHIP INTEREST;pct=33.00", "33% owned"),
        ("5% OR GREATER INDIRECT OWNERSHIP INTEREST;pct=100.00;flags=HOLDING|CHAIN_HOME_OFFICE", "100% owned"),
        ('{"fraction_owned":0.567251}', "56.7% owned"),
        ('{"documents":"REGULATORY_FILING","sources":"FULLY_CORROBORATED"}', None),
        ("schedule=A;owner_type=DE;code=E;range=>=75%;control=true", "75% or more owned"),
        ("schedule=A;code=A;range=5%-10%;control=true|schedule=A;code=E;range=>=75%;control=true", None),
        ("role=custodian;series=S000007547|role=custodian;series=S000007549", "Custodian"),
        ("degree_levels=jd;degree_details=J.D.;degree_year=1954", "J.D., 1954"),
        ("chow_type=CH;provider_type=snf;ccn=015331", "Nursing home"),
        ("part=II;kind=related_organization;section=501(c)(3)", None),
        ("title (inferred) Ranking Member; rank 1", "Ranking Member"),
        ("rank 14", None),
        ("Chief Executive Officer", "Chief Executive Officer"),
        ("Attorney Advisor ; ; Senate Finance Committee", "Attorney Advisor; Senate Finance Committee"),
        ("CHIEF FINANCIAL OFFICER [NA]", "Chief Financial Officer, a political appointment to a senior staff job"),
        ("UNITED STATES MARSHAL, MASSACHUSETTS [PAS]", "United States Marshal, Massachusetts, a post that needs Senate confirmation"),
        # Real rows, whose values hold semicolons. A release before seed-v74 cut the first inside a word.
        (
            "conviction_summary=Federal convictions: three counts of honest services wire fraud; one count of paying a gratuity to a public official; and one count of conspiracy to commit hone",
            "Federal convictions: three counts of honest services wire fraud; one count of paying a gratuity to a public official; and one count of conspiracy to commit…",
        ),
        (
            "conviction_summary=Federal convictions: three counts of honest services wire fraud; one count of paying a gratuity to a public official; and one count of conspiracy to commit honest services fraud.",
            "Federal convictions: three counts of honest services wire fraud; one count of paying a gratuity to a public official; and one count of conspiracy to commit honest services fraud.",
        ),
        ("conviction_summary=Violation of one count of 18 USC 1341; sentenced to two years of probation", "Violation of one count of 18 USC 1341; sentenced to two years of probation"),
        ("jurisdiction=CA-FED;role=in_house_lobbyist;position=President", "Registered with the Government of Canada"),
        ("jurisdiction=CA-FED;role=consultant_lobbyist;former_poh:Director, Space Division / Industry, Science and Technology Canada", "Registered with the Government of Canada, formerly Director, Space Division / Industry, Science and Technology Canada"),
        ("role=custodian;;", "Custodian"),
        ("  ", None),
        (None, None),
    ]
    for raw, expected in cases:
        assert connection_detail(raw) == expected, f"Failed for {raw!r}"

    assert connection_detail("in_house") == "Own staff"
    assert clean_role_detail("Appropriations CommitteeGeneral Counsel") == "Appropriations Committee; General Counsel"
    assert normalize_display_name("L3HARRIS TECHNOLOGIES INC") == "L3Harris Technologies Inc."


# ---------------------------------------------------------------------------
# 2. Full schema parity, Top-60 truncation, cross-file places, and search files
# ---------------------------------------------------------------------------


def test_export_schema_places_truncation_search_and_controllers(tmp_path: Path) -> None:
    nodes: list[tuple[str, str]] = [
        ("org:funder", "Funder"),
        ("org:a", "Alpha Org"),
        ("org:b", "Beta Org"),
        ("org:self", "Self Loop LLC"),
        ("org:parent", "Parent Holding"),
        ("org:conduit", "Shell Conduit"),
        ("org:child", "Owned Child"),
        ("org:dispersed", "Dispersed Entity"),
        ("org:uni_emoji", "😀 Emoji Corp"),
        ("org:uni_full", "！Fullwidth Corp"),
        ("ref_org:forest_t2", "Forest Tier2"),
        ("org:forest_t1", "Forest Tier1"),
        ("person:nom_old", "Old Nominee"),
        ("org:dept_ed", "Department of Education"),
    ]
    for i in range(100):
        nodes.append((f"org:g{i:03d}", f"Grantee {i:03d}"))

    nodes_path = _write_nodes(tmp_path / "graph_nodes.parquet", nodes)

    rels: list[dict[str, Any]] = []
    # 100 grants from org:funder (10 historical, 90 current; conflict on g001)
    for i in range(100):
        rels.append(
            _make_rel(
                f"rk_grant_{i:03d}",
                "granted_to",
                "org:funder",
                f"org:g{i:03d}",
                role_detail=f"tax_year=2024;total_cash_usd={1000 + i};grant_count=1;filing_id=1",
                valid_from=date(2024, 1, 1),
                is_current=(i % 10 != 0),
                asserted_by="irs990:schedule-i-grants",
                episode_count=2,
                conflict=(i == 1),
            )
        )
    # Few-to-few, self-loop, unicode UTF-16 ordering, nominations, ownership, plus non-publishable drop
    rels.extend(
        [
            _make_rel("rk_ab", "lobbies_for", "org:a", "org:b", valid_through=date(2020, 12, 31), is_current=True),
            _make_rel("rk_self", "lobbies_for", "org:self", "org:self", role_detail="in_house"),
            _make_rel("rk_own1", "gleif_direct_parent", "org:child", "org:conduit", role_detail='{"fraction_owned":0.75}'),
            _make_rel("rk_own2", "gleif_direct_parent", "org:conduit", "org:parent", role_detail='{"fraction_owned":1.0}'),
            _make_rel("rk_disp", "gleif_direct_parent", "org:dispersed", "org:a", role_detail='{"fraction_owned":0.1}'),
            _make_rel("rk_uni1", "partner_of", "org:a", "org:uni_emoji"),
            _make_rel("rk_uni2", "partner_of", "org:a", "org:uni_full"),
            _make_rel("rk_t1", "affiliated_with", "org:forest_t1", "org:b"),
            _make_rel("rk_t2", "affiliated_with", "ref_org:forest_t2", "org:b"),
            _make_rel(
                "rk_nom",
                "appointed_to",
                "person:nom_old",
                "org:dept_ed",
                role_detail="Inspector General, Department of Education",
                valid_from=date(2005, 1, 20),
                is_current=True,
                assumed_open=False,
                asserted_by="congress:nominations",
            ),
            # Must be dropped (internal audience)
            _make_rel("rk_secret", "lobbies_for", "org:a", "org:b", audience="internal"),
            # Must be dropped (unknown endpoint)
            _make_rel("rk_unknown", "lobbies_for", "org:a", "org:not_in_nodes"),
        ]
    )
    pr_path = _write_rels(tmp_path / "projected_relationships.parquet", rels)

    duc_path = _write_duc(
        tmp_path / "derived_ultimate_controllers.parquet",
        [
            {
                "subject_entity_id": "org:child",
                "ultimate_controller_entity_id": "org:parent",
                "assertion_basis": "derived",
                "method_version": "alpha-icon@v1",
                "alpha_threshold": 0.5,
                "integrated_ownership_share": 0.75,
                "control_status": "sole_majority",
                "hop_count": 2,
                "crossed_cycle_scc": False,
                "weights_normalized": False,
                "conduit_entity_ids": ["org:conduit"],
                "supporting_relationship_keys": ["rk_own1", "rk_own2"],
                "as_of": date(2026, 12, 24),
                "audience": "publishable",
            },
            {
                "subject_entity_id": "org:dispersed",
                "ultimate_controller_entity_id": None,
                "assertion_basis": "derived",
                "method_version": "alpha-icon@v1",
                "alpha_threshold": 0.5,
                "integrated_ownership_share": 0.1,
                "control_status": "dispersed_or_cycle_unresolved",
                "hop_count": 0,
                "crossed_cycle_scc": False,
                "weights_normalized": False,
                "conduit_entity_ids": [],
                "supporting_relationship_keys": [],
                "as_of": date(2026, 12, 24),
                "audience": "publishable",
            },
            # Subject absent from graph_nodes is ignored (matching spicydash validateAndStoreController)
            {
                "subject_entity_id": "org:isolated_not_in_nodes",
                "ultimate_controller_entity_id": "org:parent",
                "assertion_basis": "derived",
                "method_version": "alpha-icon@v1",
                "alpha_threshold": 0.5,
                "integrated_ownership_share": 1.0,
                "control_status": "sole_majority",
                "hop_count": 1,
                "crossed_cycle_scc": False,
                "weights_normalized": False,
                "conduit_entity_ids": [],
                "supporting_relationship_keys": ["rk_own1"],
                "as_of": date(2026, 12, 24),
                "audience": "publishable",
            },
        ],
    )

    out_dir = tmp_path / "site-shards"
    summary = export_site_shards_from_parquets(
        release_id="urn:spicyentities:release:test:v73",
        nodes_path=nodes_path,
        projected_relationships_paths=[pr_path],
        ultimate_controllers_path=duc_path,
        output_dir=out_dir,
        base_url="https://data.spicygov.ai/spicyentities",
        rel_prefix="releases/seed-v73-deadbeef0001",
    )

    assert summary["connectionShardCount"] == ENTITY_CONNECTION_FILES
    assert summary["entityCount"] == len(nodes)
    assert summary["connectionCount"] == 110  # 100 grants + 10 extra publishable valid edges
    assert summary["controllerCount"] == 2
    assert summary["totalFiles"] == summary["connectionShardCount"] + summary["nameShardCount"]

    # Check exact EntityConnectionFile keys on a populated shard
    funder_shard = _load_shard(out_dir, entity_connection_file_of("org:funder"))
    assert set(funder_shard.keys()) == {
        "releaseId",
        "ids",
        "names",
        "groupsPerName",
        "groupKinds",
        "groupRows",
        "groupCounts",
        "kinds",
        "others",
        "otherNames",
        "places",
        "packed",
        "texts",
        "controllers",
    }
    assert set(funder_shard["packed"].keys()) == {
        "states",
        "froms",
        "throughs",
        "episodes",
        "precisions",
        "details",
        "sources",
    }

    # Verify high-degree hub Top-60 per standing + exact standing counts [10, 90, 0, 0]
    rel_id, funder = _decode_filed_entity(out_dir, "org:funder")
    assert rel_id == "urn:spicyentities:release:test:v73"
    assert funder is not None
    assert len(funder["groups"]) == 1
    fgrp = funder["groups"][0]
    assert fgrp["type"] == "granted_to"
    assert fgrp["direction"] == "outgoing"
    assert fgrp["counts"] == [10, 90, 0, 0]
    assert len(fgrp["rows"]) == MOST_CONNECTIONS_FILED + 10
    assert fgrp["rows"][0]["otherName"] == "Grantee 000"

    # Verify BOTH kept grantee (g001, via cross-file place) AND evicted grantee (g095, via inline fallback)
    _, g1 = _decode_filed_entity(out_dir, "org:g001")
    assert g1 is not None
    assert g1["groups"][0]["rows"] == [
        {
            "otherId": "org:funder",
            "otherName": "Funder",
            "state": CURRENT | CONFLICT,
            "validFrom": "2024-01-01",
            "validThrough": None,
            "episodeCount": 2,
            "datePrecision": None,
            "detail": "$1,001 in tax year 2024",
            "assertedBy": "irs990:schedule-i-grants",
        }
    ]
    # Confirm g001's shard actually used a non-negative cross-file `place`
    g1_shard = _load_shard(out_dir, entity_connection_file_of("org:g001"))
    assert any(p >= 0 for p in g1_shard["places"])

    _, g95 = _decode_filed_entity(out_dir, "org:g095")
    assert g95 is not None
    assert g95["groups"][0]["rows"][0]["detail"] == "$1,095 in tax year 2024"

    # Verify few-to-few deduplication + self-loop + old nomination ASSUMED_OPEN bit
    _, self_ent = _decode_filed_entity(out_dir, "org:self")
    assert self_ent is not None
    assert [(g["direction"], g["rows"][0]["otherId"], g["rows"][0]["detail"]) for g in self_ent["groups"]] == [
        ("outgoing", "org:self", "Own staff"),
        ("incoming", "org:self", "Own staff"),
    ]
    _, nom_ent = _decode_filed_entity(out_dir, "person:nom_old")
    assert nom_ent is not None
    assert nom_ent["groups"][0]["rows"][0]["state"] == (CURRENT | ASSUMED_OPEN)

    # Verify UTF-16 ordering: supplementary emoji 😀 (0xD83D) sorts BEFORE fullwidth ！ (0xFF01)
    _, ent_a = _decode_filed_entity(out_dir, "org:a")
    assert ent_a is not None
    partner_grp = [g for g in ent_a["groups"] if g["type"] == "partner_of"][0]
    assert [r["otherId"] for r in partner_grp["rows"]] == ["org:uni_emoji", "org:uni_full"]

    # Verify derived ultimate controllers attachment (resolved + dispersed)
    _, child = _decode_filed_entity(out_dir, "org:child")
    assert child is not None
    assert child["controller"] == {
        "ultimateControllerEntityId": "org:parent",
        "ultimateControllerName": "Parent Holding",
        "assertionBasis": "derived",
        "methodVersion": "alpha-icon@v1",
        "alphaThreshold": 0.5,
        "integratedOwnershipShare": 0.75,
        "controlStatus": "sole_majority",
        "hopCount": 2,
        "crossedCycleScc": False,
        "weightsNormalized": False,
        "conduitEntityIds": ["org:conduit"],
        "conduitNames": {"org:conduit": "Shell Conduit"},
        "supportingRelationshipKeys": ["rk_own1", "rk_own2"],
        "asOf": "2026-12-24",
        "audience": "publishable",
    }
    _, dispersed = _decode_filed_entity(out_dir, "org:dispersed")
    assert dispersed is not None
    assert dispersed["controller"]["ultimateControllerEntityId"] is None
    assert dispersed["controller"]["ultimateControllerName"] is None
    assert dispersed["controller"]["conduitNames"] == {}

    # Verify entity-names/examples.json.gz only includes `org:` sorted by degree DESC, id ASC
    examples = _load_shard(out_dir, EXAMPLE_NAMES_FILE)
    assert examples["ids"][0] == "org:funder"
    assert examples["connections"][0] == 100
    assert len(examples["ids"]) == 6
    assert all(eid.startswith("org:") for eid in examples["ids"])

    # Verify entity-names/for.json.gz sorted alphabetically by name
    for_shard = _load_shard(out_dir, f"{NAMES_PREFIX}/for")
    assert for_shard["names"] == ["Forest Tier1", "Forest Tier2"]
    assert for_shard["ids"] == ["org:forest_t1", "ref_org:forest_t2"]


def test_crowded_name_shard_cap_and_tier1_preference(tmp_path: Path) -> None:
    # 1,600 entities sharing prefix "for": 1 Tier-2 hub with degree 1,600 + 1,599 Tier-1 + 1 extra Tier-2 with degree 1
    nodes: list[tuple[str, str]] = [("ref_org:hub", "Fordham Hub")]
    for i in range(1599):
        nodes.append((f"org:f{i:04d}", f"Forest {i:04d}"))
    nodes.append(("ref_org:t2_low", "Forest Aardvark"))
    nodes_path = _write_nodes(tmp_path / "nodes.parquet", nodes)

    rels = [
        _make_rel(f"rk_{i}", "granted_to", "ref_org:hub", f"org:f{i:04d}") for i in range(1599)
    ]
    rels.append(_make_rel("rk_t2", "granted_to", "ref_org:hub", "ref_org:t2_low"))
    pr_path = _write_rels(tmp_path / "rels.parquet", rels)

    out_dir = tmp_path / "shards"
    export_site_shards_from_parquets(
        release_id="urn:spicyentities:release:test:crowded",
        nodes_path=nodes_path,
        projected_relationships_paths=[pr_path],
        output_dir=out_dir,
    )
    shard = _load_shard(out_dir, f"{NAMES_PREFIX}/for")
    assert len(shard["ids"]) == MOST_NAMES_IN_A_FILE
    # Highest-degree Tier-2 hub MUST be kept; degree-1 Tier-2 must be evicted ahead of degree-1 Tier-1
    assert "ref_org:hub" in shard["ids"]
    assert "ref_org:t2_low" not in shard["ids"]
    # Final output is sorted alphabetically by name
    assert shard["names"] == sorted(shard["names"])


# ---------------------------------------------------------------------------
# 3. Gzip determinism, RFC-1952 mtime=0, and manifest.json integrity
# ---------------------------------------------------------------------------


def test_gzip_determinism_mtime_zero_and_manifest_integrity(tmp_path: Path) -> None:
    gz = gzip_json_bytes({"b": 1, "a": "café"}, compresslevel=6)
    assert gz[:2] == b"\x1f\x8b"
    assert gz[4:8] == b"\x00\x00\x00\x00"  # deterministic mtime=0
    assert gzip.decompress(gz).decode("utf-8") == '{"b":1,"a":"café"}'
    assert gzip_json_bytes({"b": 1, "a": "café"}, compresslevel=9) != b""
    with pytest.raises(ValueError):
        gzip_json_bytes({}, compresslevel=0)
    with pytest.raises(ValueError):
        gzip_json_bytes({}, compresslevel=10)

    nodes_path = _write_nodes(tmp_path / "nodes.parquet", [("org:a", "Alpha"), ("org:b", "Beta")])
    pr_path = _write_rels(
        tmp_path / "rels.parquet",
        [_make_rel("rk_1", "lobbies_for", "org:a", "org:b", role_detail="in_house")],
    )

    out1 = tmp_path / "run1"
    out2 = tmp_path / "run2"
    s1 = export_site_shards_from_parquets(
        release_id="urn:spicyentities:release:test:det",
        nodes_path=nodes_path,
        projected_relationships_paths=[pr_path],
        output_dir=out1,
        base_url="https://data.spicygov.ai/spicyentities",
        rel_prefix="releases/seed-test-001",
    )
    s2 = export_site_shards_from_parquets(
        release_id="urn:spicyentities:release:test:det",
        nodes_path=nodes_path,
        projected_relationships_paths=[pr_path],
        output_dir=out2,
        base_url="https://data.spicygov.ai/spicyentities",
        rel_prefix="releases/seed-test-001",
    )
    assert s1 == s2
    m1_bytes = (out1 / MANIFEST_FILENAME).read_bytes()
    m2_bytes = (out2 / MANIFEST_FILENAME).read_bytes()
    assert m1_bytes == m2_bytes
    home_root_prefix = "/".join(("", "Users", ""))
    assert home_root_prefix.encode("utf-8") not in m1_bytes
    assert str(tmp_path).encode("utf-8") not in m1_bytes

    manifest = json.loads(m1_bytes.decode("utf-8"))
    assert manifest["schemaVersion"] == SITE_SHARDS_SCHEMA_VERSION
    assert manifest["releaseId"] == "urn:spicyentities:release:test:det"
    assert manifest["connectionsPrefix"] == CONNECTIONS_PREFIX
    assert manifest["namesPrefix"] == NAMES_PREFIX
    assert manifest["connectionShardCount"] == ENTITY_CONNECTION_FILES
    assert manifest["totalFiles"] == len(manifest["shards"])
    assert manifest["totalBytes"] == sum(v["bytes"] for v in manifest["shards"].values())

    # Verify every listed shard file exists on disk with exact bytes & SHA-256 and mtime=0
    inv_hasher = sha256()
    for rel_path in sorted(manifest["shards"]):
        meta = manifest["shards"][rel_path]
        raw1 = (out1 / rel_path).read_bytes()
        raw2 = (out2 / rel_path).read_bytes()
        assert raw1 == raw2
        assert raw1[:2] == b"\x1f\x8b"
        assert raw1[4:8] == b"\x00\x00\x00\x00"
        assert len(raw1) == meta["bytes"]
        assert sha256(raw1).hexdigest() == meta["sha256"]
        inv_hasher.update(f"{rel_path}\t{meta['bytes']}\t{meta['sha256']}\n".encode("utf-8"))
    assert manifest["sha256"] == inv_hasher.hexdigest()
    assert s1["manifestSha256"] == sha256(m1_bytes).hexdigest()
    assert s1["manifestBytes"] == len(m1_bytes)

    # Verify build_site_shards_manifest_entry produces exact publication.v2.json shape
    # with strictly relative sub-prefixes (zero double-prefixing when joined to baseUrl!)
    entry = build_site_shards_manifest_entry("urn:spicyentities:release:test:det", s1)
    assert entry["audience"] == "publishable"
    assert entry["schemaVersion"] == SITE_SHARDS_SCHEMA_VERSION
    assert entry["releaseId"] == "urn:spicyentities:release:test:det"
    assert entry["prefix"] == f"releases/seed-test-001/{SITE_SHARDS_DIRNAME}"
    assert entry["baseUrl"] == f"https://data.spicygov.ai/spicyentities/releases/seed-test-001/{SITE_SHARDS_DIRNAME}"
    assert entry["connectionsPrefix"] == CONNECTIONS_PREFIX
    assert entry["namesPrefix"] == NAMES_PREFIX
    assert entry["examplesPath"] == f"{EXAMPLE_NAMES_FILE}.json.gz"
    assert entry["manifestPath"] == MANIFEST_FILENAME
    assert entry["connectionsUrl"] == f"https://data.spicygov.ai/spicyentities/releases/seed-test-001/{SITE_SHARDS_DIRNAME}/{CONNECTIONS_PREFIX}"
    assert entry["namesUrl"] == f"https://data.spicygov.ai/spicyentities/releases/seed-test-001/{SITE_SHARDS_DIRNAME}/{NAMES_PREFIX}"
    assert entry["manifest"] == {
        "path": MANIFEST_FILENAME,
        "url": f"https://data.spicygov.ai/spicyentities/releases/seed-test-001/{SITE_SHARDS_DIRNAME}/{MANIFEST_FILENAME}",
        "sha256": s1["manifestSha256"],
        "bytes": s1["manifestBytes"],
    }

    # Explicit no-double-prefix URL join check matching spicydash shardConfig.ts
    slug_marker = f"releases/seed-test-001/{SITE_SHARDS_DIRNAME}/"
    joined_conn_url = f"{entry['baseUrl']}/{entry['connectionsPrefix']}/00/0000.json.gz"
    joined_names_url = f"{entry['baseUrl']}/{entry['namesPrefix']}/app.json.gz"
    joined_manifest_url = f"{entry['baseUrl']}/{entry['manifestPath']}"
    assert joined_conn_url == (
        "https://data.spicygov.ai/spicyentities/releases/seed-test-001/site-shards/entity-connections/00/0000.json.gz"
    )
    assert joined_names_url == (
        "https://data.spicygov.ai/spicyentities/releases/seed-test-001/site-shards/entity-names/app.json.gz"
    )
    assert joined_manifest_url == entry["manifest"]["url"]
    assert joined_conn_url.count(slug_marker) == 1
    assert joined_names_url.count(slug_marker) == 1
    assert joined_manifest_url.count(slug_marker) == 1
    assert home_root_prefix not in json.dumps(entry)

    # Verify R2 upload headers contract (NO ContentEncoding; worker.js rejects it with HTTP 502)
    assert SITE_SHARDS_R2_UPLOAD_HEADERS["ContentType"] == "application/gzip"
    assert "immutable" in SITE_SHARDS_R2_UPLOAD_HEADERS["CacheControl"]
    assert "ContentEncoding" not in SITE_SHARDS_R2_UPLOAD_HEADERS
    assert all(k.lower() != "content-encoding" for k in SITE_SHARDS_R2_UPLOAD_HEADERS)
    assert SITE_SHARDS_MANIFEST_R2_UPLOAD_HEADERS["ContentType"] == "application/json; charset=utf-8"
    assert "ContentEncoding" not in SITE_SHARDS_MANIFEST_R2_UPLOAD_HEADERS


# ---------------------------------------------------------------------------
# 4. Fail-closed privacy, integrity, empty/edge-case, and symlink refusal
# ---------------------------------------------------------------------------


def test_fail_closed_controller_rejections_leave_output_untouched(tmp_path: Path) -> None:
    nodes_path = _write_nodes(tmp_path / "nodes.parquet", [("org:sub", "Sub"), ("org:par", "Par")])
    pr_path = _write_rels(
        tmp_path / "rels.parquet",
        [_make_rel("rk_pub", "gleif_direct_parent", "org:sub", "org:par")],
    )

    # Pre-populate sentinel output_dir to prove atomic failure leaves it intact
    out_dir = tmp_path / "existing-shards"
    out_dir.mkdir()
    sentinel = out_dir / "sentinel.txt"
    sentinel.write_text("keep-me", encoding="utf-8")

    # Case A: controller references non-public ultimate controller
    bad_uc_priv = _write_duc(
        tmp_path / "duc_bad_priv.parquet",
        [
            {
                "subject_entity_id": "org:sub",
                "ultimate_controller_entity_id": "org:hidden_owner",
                "assertion_basis": "derived",
                "method_version": "alpha-icon@v1",
                "alpha_threshold": 0.5,
                "integrated_ownership_share": 1.0,
                "control_status": "sole_majority",
                "hop_count": 1,
                "crossed_cycle_scc": False,
                "weights_normalized": False,
                "conduit_entity_ids": [],
                "supporting_relationship_keys": ["rk_pub"],
                "as_of": date(2026, 12, 24),
                "audience": "publishable",
            }
        ],
    )
    with pytest.raises(SiteShardsError, match="not a public name"):
        export_site_shards_from_parquets(
            release_id="urn:spicyentities:release:test:bad",
            nodes_path=nodes_path,
            projected_relationships_paths=[pr_path],
            ultimate_controllers_path=bad_uc_priv,
            output_dir=out_dir,
        )
    assert sentinel.read_text(encoding="utf-8") == "keep-me"

    # Case B: controller references non-public supporting_relationship_key
    bad_uc_key = _write_duc(
        tmp_path / "duc_bad_key.parquet",
        [
            {
                "subject_entity_id": "org:sub",
                "ultimate_controller_entity_id": "org:par",
                "assertion_basis": "derived",
                "method_version": "alpha-icon@v1",
                "alpha_threshold": 0.5,
                "integrated_ownership_share": 1.0,
                "control_status": "sole_majority",
                "hop_count": 1,
                "crossed_cycle_scc": False,
                "weights_normalized": False,
                "conduit_entity_ids": [],
                "supporting_relationship_keys": ["rk_internal_only"],
                "as_of": date(2026, 12, 24),
                "audience": "publishable",
            }
        ],
    )
    with pytest.raises(SiteShardsError, match="not a public connection"):
        export_site_shards_from_parquets(
            release_id="urn:spicyentities:release:test:bad",
            nodes_path=nodes_path,
            projected_relationships_paths=[pr_path],
            ultimate_controllers_path=bad_uc_key,
            output_dir=out_dir,
        )
    assert sentinel.read_text(encoding="utf-8") == "keep-me"


def test_empty_and_duplicate_edge_cases(tmp_path: Path) -> None:
    # Duplicate entity_id in graph_nodes preserves last canonical_name (matching JS Map.set)
    nodes_path = _write_nodes(
        tmp_path / "nodes.parquet",
        [("org:dup", "Old Name"), ("org:dup", "New Name"), ("org:other", "Other")],
    )
    empty_pr = _write_rels(tmp_path / "empty_rels.parquet", [])

    with pytest.raises(SiteShardsError, match="None of the connections could be filed"):
        export_site_shards_from_parquets(
            release_id="urn:spicyentities:release:test:empty",
            nodes_path=nodes_path,
            projected_relationships_paths=[empty_pr],
            output_dir=tmp_path / "empty_fail",
        )

    out_empty = tmp_path / "empty_ok"
    summary = export_site_shards_from_parquets(
        release_id="urn:spicyentities:release:test:empty",
        nodes_path=nodes_path,
        projected_relationships_paths=[empty_pr],
        output_dir=out_empty,
        allow_empty=True,
    )
    assert summary["connectionShardCount"] == ENTITY_CONNECTION_FILES
    assert summary["nameShardCount"] == 1  # examples.json.gz only
    assert summary["connectionCount"] == 0
    assert summary["entityCount"] == 2
    _, dup_ent = _decode_filed_entity(out_empty, "org:dup")
    assert dup_ent == {"name": "New Name", "groups": []}
    assert _load_shard(out_empty, EXAMPLE_NAMES_FILE) == {"ids": [], "names": [], "connections": []}


def test_symlink_and_remote_path_refusal(tmp_path: Path) -> None:
    real_nodes = _write_nodes(tmp_path / "real_nodes.parquet", [("org:a", "Alpha"), ("org:b", "Beta")])
    real_pr = _write_rels(
        tmp_path / "real_rels.parquet",
        [_make_rel("rk_1", "lobbies_for", "org:a", "org:b")],
    )
    link_nodes = tmp_path / "link_nodes.parquet"
    link_nodes.symlink_to(real_nodes)
    link_out = tmp_path / "link_out"
    link_target = tmp_path / "real_out"
    link_target.mkdir()
    link_out.symlink_to(link_target)

    with pytest.raises(SiteShardsError, match="Refusing symlink"):
        export_site_shards_from_parquets(
            release_id="urn:spicyentities:release:test:sym",
            nodes_path=link_nodes,
            projected_relationships_paths=[real_pr],
            output_dir=tmp_path / "out_sym1",
        )

    with pytest.raises(SiteShardsError, match="Refusing symlink"):
        export_site_shards_from_parquets(
            release_id="urn:spicyentities:release:test:sym",
            nodes_path=real_nodes,
            projected_relationships_paths=[real_pr],
            output_dir=link_out,
        )

    with pytest.raises(SiteShardsError, match="remote URI refused"):
        export_site_shards_from_parquets(
            release_id="urn:spicyentities:release:test:uri",
            nodes_path="https://example.com/graph_nodes.parquet",
            projected_relationships_paths=[real_pr],
            output_dir=tmp_path / "out_uri",
        )


def test_export_site_shards_from_publication_v2_dir(tmp_path: Path) -> None:
    pub_root = tmp_path / "public_v73"
    rel_prefix = "releases/seed-v73-abcdef012345"
    rel_dir = pub_root / rel_prefix
    (rel_dir / "projected_relationships" / "relationship_type=granted_to").mkdir(parents=True)
    (rel_dir / "projected_relationships" / "relationship_type=lobbies_for").mkdir(parents=True)

    _write_nodes(rel_dir / "graph_nodes.parquet", [("org:a", "Alpha"), ("org:b", "Beta")])
    part1 = rel_dir / "projected_relationships" / "relationship_type=granted_to" / "part-00.parquet"
    part2 = rel_dir / "projected_relationships" / "relationship_type=lobbies_for" / "part-00.parquet"
    _write_rels(part1, [_make_rel("rk_g1", "granted_to", "org:a", "org:b")])
    _write_rels(part2, [_make_rel("rk_l1", "lobbies_for", "org:b", "org:a")])

    v2 = {
        "schemaVersion": "spicyentities.publication.v2",
        "releaseId": "urn:spicyentities:release:seed-v73:abcdef012345",
        "lockSha256": "a" * 64,
        "publishedAt": "2026-12-26T00:00:00Z",
        "baseUrl": "https://data.spicygov.ai/spicyentities",
        "prefix": rel_prefix,
        "privacyAudit": {"passed": True},
        "graphArtifacts": {
            "audience": "publishable",
            "nodes": {"path": f"{rel_prefix}/graph_nodes.parquet"},
        },
        "tables": {
            "projected_relationships": {
                "audience": "publishable",
                "parts": [
                    {"path": f"{rel_prefix}/projected_relationships/relationship_type=granted_to/part-00.parquet"},
                    {"path": f"{rel_prefix}/projected_relationships/relationship_type=lobbies_for/part-00.parquet"},
                ],
            }
        },
    }
    (pub_root / "publication.v2.json").write_text(json.dumps(v2), encoding="utf-8")

    summary = export_site_shards(pub_root)
    expected_out = rel_dir / SITE_SHARDS_DIRNAME
    assert (expected_out / MANIFEST_FILENAME).is_file()
    assert summary["connectionCount"] == 2
    assert summary["entityCount"] == 2

    entry = build_site_shards_manifest_entry(v2["releaseId"], summary)
    assert entry["prefix"] == f"{rel_prefix}/{SITE_SHARDS_DIRNAME}"
    assert entry["manifest"]["url"] == (
        f"https://data.spicygov.ai/spicyentities/{rel_prefix}/{SITE_SHARDS_DIRNAME}/{MANIFEST_FILENAME}"
    )

    # Validation failures on build_site_shards_manifest_entry
    with pytest.raises(SiteShardsError, match="disagrees"):
        build_site_shards_manifest_entry("urn:wrong", summary)
    with pytest.raises(SiteShardsError, match="HTTPS"):
        build_site_shards_manifest_entry(v2["releaseId"], summary, base_url="http://evil.example/data")
    with pytest.raises(SiteShardsError, match="invalid path segment"):
        build_site_shards_manifest_entry(v2["releaseId"], summary, rel_prefix="../escape")


def test_hardening_url_prefix_bool_flags_heterogeneous_parts_and_whitespace_trim(tmp_path: Path) -> None:
    nodes_path = _write_nodes(
        tmp_path / "nodes.parquet",
        [("\torg:a\r\n", "\tAlpha Corp\n"), ("org:b", "Beta LLC")],
    )
    # Part 0 has date32 valid_from + full schema; Part 1 has VARCHAR valid_from and omits optional columns
    part0 = _write_rels(
        tmp_path / "part0.parquet",
        [
            _make_rel(
                "rk_0",
                "granted_to",
                "\torg:a\n",
                "org:b",
                valid_from=date(2024, 1, 2),
                asserted_by="\tirs990:grants\r\n",
            )
        ],
    )
    part1 = tmp_path / "part1.parquet"
    pq.write_table(
        pa.table(
            {
                "relationship_type": pa.array(["\tlobbies_for\r\n"], type=pa.string()),
                "subject_entity_id": pa.array(["org:b"], type=pa.string()),
                "object_entity_id": pa.array(["org:a"], type=pa.string()),
                "valid_from": pa.array(["\t2023-05-06\n"], type=pa.string()),
                "is_current": pa.array([True], type=pa.bool_()),
                "audience": pa.array(["publishable"], type=pa.string()),
            }
        ),
        part1,
    )

    # Strict bool enforcement on allow_empty and canonical_order
    with pytest.raises(SiteShardsError, match="allow_empty must be a bool"):
        export_site_shards_from_parquets(
            release_id="urn:spicyentities:release:test:bool",
            nodes_path=nodes_path,
            projected_relationships_paths=[part0],
            output_dir=tmp_path / "out_bad_bool1",
            allow_empty="false",  # type: ignore[arg-type]
        )
    with pytest.raises(SiteShardsError, match="canonical_order must be a bool"):
        export_site_shards_from_parquets(
            release_id="urn:spicyentities:release:test:bool",
            nodes_path=nodes_path,
            projected_relationships_paths=[part0],
            output_dir=tmp_path / "out_bad_bool2",
            canonical_order="true",  # type: ignore[arg-type]
        )
    with pytest.raises(SiteShardsError, match="allow_empty must be a bool"):
        export_site_shards(tmp_path, allow_empty=1)  # type: ignore[arg-type]
    with pytest.raises(SiteShardsError, match="canonical_order must be a bool"):
        export_site_shards(tmp_path, canonical_order=0)  # type: ignore[arg-type]

    # Leading `/` on rel_prefix must be rejected (not silently stripped)
    with pytest.raises(SiteShardsError, match="unsafe relative path"):
        export_site_shards_from_parquets(
            release_id="urn:spicyentities:release:test:leadslash",
            nodes_path=nodes_path,
            projected_relationships_paths=[part0],
            output_dir=tmp_path / "out_leadslash",
            rel_prefix="/releases/seed-v73",
        )

    # Malicious / unsafe base_url rejections (backslash, control/whitespace, dot segments, %2e/%2f/%5c)
    bad_urls = [
        "https://data.spicygov.ai/spicyentities\\evil",
        "https://data.spicygov.ai/spicyentities\x00",
        "https://data.spicygov.ai/spicyentities\n",
        "https://data.spicygov.ai/spicy entities",
        "https://data.spicygov.ai/spicyentities/../escape",
        "https://data.spicygov.ai/spicyentities/./here",
        "https://data.spicygov.ai/spicyentities/%2e%2e/escape",
        "https://data.spicygov.ai/spicyentities/%2f/slash",
        "https://data.spicygov.ai/spicyentities/%5c/backslash",
        "https://data.spicygov.ai/spicyentities?",
        "https://data.spicygov.ai/spicyentities#",
    ]
    for bad_url in bad_urls:
        with pytest.raises(SiteShardsError):
            export_site_shards_from_parquets(
                release_id="urn:spicyentities:release:test:badurl",
                nodes_path=nodes_path,
                projected_relationships_paths=[part0],
                output_dir=tmp_path / "out_badurl",
                base_url=bad_url,
            )

    # Missing required column in second part fails closed
    bad_part = tmp_path / "part_missing_req.parquet"
    pq.write_table(
        pa.table(
            {
                "relationship_type": pa.array(["lobbies_for"], type=pa.string()),
                "subject_entity_id": pa.array(["org:a"], type=pa.string()),
                "object_entity_id": pa.array(["org:b"], type=pa.string()),
            }
        ),
        bad_part,
    )
    with pytest.raises(SiteShardsError, match=r"projected_relationships\[1\] missing required column 'audience'"):
        export_site_shards_from_parquets(
            release_id="urn:spicyentities:release:test:badpart",
            nodes_path=nodes_path,
            projected_relationships_paths=[part0, bad_part],
            output_dir=tmp_path / "out_badpart",
        )

    # Heterogeneous multi-part export + tab/CR/LF whitespace trimming succeeds cleanly
    out_dir = tmp_path / "out_hetero"
    summary = export_site_shards_from_parquets(
        release_id="urn:spicyentities:release:test:hetero",
        nodes_path=nodes_path,
        projected_relationships_paths=[part0, part1],
        output_dir=out_dir,
        base_url="https://data.spicygov.ai/spicyentities",
        rel_prefix="releases/seed-v73-hardened",
    )
    assert summary["entityCount"] == 2
    assert summary["connectionCount"] == 2
    _, ent_a = _decode_filed_entity(out_dir, "org:a")
    assert ent_a is not None
    assert ent_a["name"] == "Alpha Corp"
    by_type = {g["type"]: g["rows"][0] for g in ent_a["groups"]}
    assert by_type["granted_to"]["validFrom"] == "2024-01-02"
    assert by_type["granted_to"]["assertedBy"] == "irs990:grants"
    assert by_type["lobbies_for"]["validFrom"] == "2023-05-06"
    assert by_type["lobbies_for"]["episodeCount"] is None

    # build_site_shards_manifest_entry also rejects leading `/` on rel_prefix and unsafe base_url
    with pytest.raises(SiteShardsError, match="unsafe relative path"):
        build_site_shards_manifest_entry(summary["releaseId"], summary, rel_prefix="/releases/seed-v73")
    for bad_url in bad_urls:
        with pytest.raises(SiteShardsError):
            build_site_shards_manifest_entry(summary["releaseId"], summary, base_url=bad_url)
