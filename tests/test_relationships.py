"""The relationship edge contract outside the build: statutory wall layers 1 and 2, key parity, the pinned bundle.

Layer 3 (guard:no-contributor-edges) is a build failcase (tests/failcases/cases.py). Set
SPICYENTITIES_GATE_REJECTIONS_LOG to append each verbatim refusal, as tests/test_failcases.py does.
"""

from __future__ import annotations

import json
import os
from datetime import date
from hashlib import sha256
from pathlib import Path

import duckdb
import pytest

from spicyentities.bundles import bundle_table, load_pins
from spicyentities.guards import RELATIONSHIP_ASSERTERS, RELATIONSHIP_TYPES, relationship_id, relationship_key
from spicyentities.relationships import (
    EDGE_BUNDLE,
    RECEIPT_BUNDLE,
    _normalized,
    check_receipts,
    extract,
    individual_free,
    mention_identifier,
    normalize_mention,
    require_allowed,
)


def _log(case_id: str, layer: str, message: str) -> None:
    path = os.environ.get("SPICYENTITIES_GATE_REJECTIONS_LOG")
    if path:
        with Path(path).open("a", encoding="utf-8") as handle:
            handle.write(f"== {case_id}\nexpected: {layer}\nrefusal: {message}\n\n")


@pytest.mark.parametrize("table", ["fec_receipts", "fec_contribution_rows", "fec_intercommittee_transactions",
                                   "itcont", "fec_inaugural_donations", "org_committee_links", "comments",
                                   "house_financial_disclosures", "senate_ptr_transactions", "oge_278"])
def test_layer1_refuses_contribution_and_disclosure_tables(table) -> None:
    with pytest.raises(ValueError, match="Statutory wall") as refused:
        require_allowed(table)
    _log(f"source-allowlist-refuses-{table}", "statutory wall layer 1 (require_allowed)", str(refused.value))


def test_layer1_refuses_unlisted_tables_and_planted_receipts(tmp_path) -> None:
    with pytest.raises(ValueError, match="not an allowlisted"):
        require_allowed("fec_committees")
    planted = [{"file": "fec_committee_history.parquet", "family": "fec-committee-history"},
               {"file": "fec_receipts.parquet", "family": "fec-receipts"}]
    with pytest.raises(ValueError, match="Statutory wall") as refused:
        check_receipts(planted)
    _log("receipts-name-a-contribution-table", "statutory wall layer 1 (check_receipts)", str(refused.value))
    # The extraction re-checks its own receipts before it opens a byte.
    raw = tmp_path / "raw"
    raw.mkdir()
    (raw / "receipts.jsonl").write_text("".join(json.dumps(row) + "\n" for row in planted))
    with pytest.raises(ValueError, match="Statutory wall") as refused:
        extract(raw, tmp_path / "out")
    _log("extraction-over-a-contribution-table", "statutory wall layer 1 (extract)", str(refused.value))
    assert not (tmp_path / "out").exists()


def test_layer2_drops_individual_parties_and_rows_without_ids() -> None:
    con = duckdb.connect()
    con.execute("""CREATE TABLE fec_rows AS SELECT * FROM (VALUES
        ('C00000001', 'committee', 'C00000002', 'committee'),
        ('C00000001', 'committee', NULL, 'IND'),
        ('C00000001', 'committee', '', 'individual'),
        ('C00000001', 'committee', 'H0AK00105', 'candidate'),
        ('C00000001', 'committee', NULL, 'candidate')
    ) AS t(subject_id, subject_type, object_id, object_type)""")
    view = individual_free(con, "fec_rows", ("subject_type", "object_type"), ("subject_id", "object_id"))
    kept = con.execute(f"SELECT object_id, object_type FROM {view} ORDER BY object_id").fetchall()
    assert kept == [("C00000002", "committee"), ("H0AK00105", "candidate")]
    assert con.execute(f"SELECT COUNT(*) FROM {view} WHERE lower(object_type) IN ('ind', 'individual')").fetchone()[0] == 0


def test_mention_normalization_and_keys_agree_between_python_and_sql() -> None:
    texts = ["TEAMSTERS; INT'L BROTHERHOOD OF", "  American Medical   Ass'n ", "AFL-CIO", "Café Société"]
    con = duckdb.connect()
    for text in texts:
        sql_norm, sql_sha = con.execute(f"SELECT {_normalized('?')}, sha256({_normalized('?')})[:16]",
                                        [text, text]).fetchone()
        assert sql_norm == normalize_mention(text)
        assert mention_identifier("fec-connected-org", sql_norm) == f"fec-connected-org:{sql_sha}"
    # The key is injective: separators inside identifiers are percent-encoded.
    assert relationship_key("org_mention", "a|b", "connected_organization", "org_mention", "c") != relationship_key(
        "org_mention", "a", "connected_organization", "org_mention", "b|c")
    assert relationship_key("x", "50%|", "t", "y", "z") == "x:50%25%7C|t|y:z"


@pytest.mark.skipif(EDGE_BUNDLE not in load_pins(), reason="no relationship bundle pinned")
def test_pinned_bundle_holds_the_wall_and_the_contract() -> None:
    receipts = [json.loads(line) for line in Path(load_pins()[RECEIPT_BUNDLE].path).read_text().splitlines() if line]
    check_receipts(receipts)  # layer 1, on the pinned receipts
    edges = bundle_table(EDGE_BUNDLE)
    con = duckdb.connect()
    con.register("edges", edges)
    # Layer 2, on the landed bytes: an FEC edge joins only candidates, committees and organization mentions.
    assert con.execute("""SELECT COUNT(*) FROM edges WHERE asserted_by LIKE 'fec:%' AND (
        subject_system NOT IN ('fec_candidate', 'fec_committee') OR object_system NOT IN ('fec_committee', 'org_mention'))
        """).fetchone()[0] == 0
    assert con.execute("SELECT COUNT(*) FROM edges WHERE 'person_mention' IN (subject_system, object_system)").fetchone()[0] == 0
    assert set(con.execute("SELECT DISTINCT asserted_by FROM edges").fetchall()) <= {(a,) for a in RELATIONSHIP_ASSERTERS}
    assert set(con.execute("SELECT DISTINCT relationship_type FROM edges").fetchall()) <= {(t,) for t in RELATIONSHIP_TYPES}
    # Every locator names its asserter's own table at the digest the receipts pinned.
    digests = {Path(row["file"]).stem: row["sha256"] for row in receipts}
    for asserter, table, locator_sha in con.execute("""
            SELECT DISTINCT asserted_by, regexp_extract(evidence_locator, '^spicy-regs:([a-z0-9_]+)@', 1),
              regexp_extract(evidence_locator, '@sha256:([0-9a-f]{64})#', 1) FROM edges""").fetchall():
        assert table == RELATIONSHIP_ASSERTERS[asserter]
        assert locator_sha == digests[table]
    # Python and the extraction compute the same key and ID (a sample per type).
    sample = con.execute("""SELECT * FROM (SELECT *, ROW_NUMBER() OVER (PARTITION BY relationship_type
        ORDER BY relationship_id) AS n FROM edges) WHERE n <= 25""").fetchall()
    columns = [d[0] for d in con.description]
    for values in sample:
        row = dict(zip(columns, values, strict=True))
        key = relationship_key(row["subject_system"], row["subject_identifier"], row["relationship_type"],
                               row["object_system"], row["object_identifier"])
        assert key == row["relationship_key"]
        assert relationship_id(key, row["asserted_by"], row["valid_from"].isoformat()) == row["relationship_id"]
        assert isinstance(row["valid_from"], date)
    assert sha256(load_pins()[EDGE_BUNDLE].read_bytes()).hexdigest() == load_pins()[EDGE_BUNDLE].sha256


def test_crosswalk_endpoint_lists_match_the_vocabulary() -> None:
    """The crosswalks filter edges by literal endpoint systems (no hash table over the edges); a new type's
    systems must join the lists, or its people silently drop out of the counts."""
    import re

    from spicyentities.guards import SYSTEM_KINDS
    from spicyentities.paths import DATAMAP_ROOT

    used = {system for subjects, objects in RELATIONSHIP_TYPES.values() for system in (*subjects, *objects)}
    people = {s for s in used if SYSTEM_KINDS[s] == "person"}
    orgs = {s for s in used if SYSTEM_KINDS[s] == "organization" and not s.endswith("_mention")}
    for name in ("person_crosswalk.sql", "organization_crosswalk.sql"):
        sql = (DATAMAP_ROOT / "answers/sql" / name).read_text()
        lists = [set(re.findall(r"'([a-z_]+)'", m)) for m in re.findall(r"_system IN \(([^)]*)\)", sql)]
        assert lists and all(found in (people, orgs) for found in lists), (name, lists)
        assert people in lists


def _projection_sql(as_of: str) -> str:
    from spicyentities.paths import DATAMAP_ROOT

    return (DATAMAP_ROOT / "answers/sql/projected_relationships.sql").read_text().replace("$as_of", f"'{as_of}'")


def test_a_mention_judged_to_a_non_edge_system_identifier_projects() -> None:
    # The regression the LAND-2 review found: mention judgements resolved only through the index narrowed to
    # systems that sit on edges, so a judgement to a committee (house_committee, on no edge) never projected.
    con = duckdb.connect()
    mention = "house-committee-code:" + sha256(b"hsbu00").hexdigest()[:16]
    con.execute("""CREATE TABLE entity_identifiers AS SELECT * FROM (VALUES
        ('person', 'bioguide', 'X000001', 'person:aaaaaaaaaaaaaaaa', NULL, NULL::DATE, NULL::DATE),
        ('organization', 'house_committee', 'hsbu00', NULL, 'org:bbbbbbbbbbbbbbbb', NULL::DATE, NULL::DATE),
        ('organization', 'house_committee', 'hsxx00', NULL, 'org:cccccccccccccccc', NULL::DATE, DATE '2000-01-01'))
        AS t(entity_kind, source_system, source_identifier, person_id, org_id, valid_from, valid_through)""")
    con.execute("CREATE TABLE entity_redirects (superseded_id VARCHAR, current_id VARCHAR)")
    con.execute(f"""CREATE TABLE entity_judgements AS SELECT * FROM (VALUES
        ('organization', 'house_committee', 'hsbu00', 'org_mention', '{mention}', 'positive', NULL::TIMESTAMP))
        AS t(entity_kind, left_source_system, left_source_identifier, right_source_system, right_source_identifier,
             judgement, retracted_at)""")
    con.execute(f"""CREATE TABLE entity_relationships AS SELECT * FROM (VALUES
        ('bioguide:X000001|committee_member|org_mention:{mention}', 'committee_member', 'person', 'bioguide', 'X000001',
         'organization', 'org_mention', '{mention}', DATE '2025-01-03', DATE '2027-01-02', NULL,
         'congress:committee-assignments', 'internal_evidence_only'))
        AS t(relationship_key, relationship_type, subject_kind, subject_system, subject_identifier, object_kind,
             object_system, object_identifier, valid_from, valid_through, role_detail, asserted_by, audience)""")
    con.execute("CREATE TABLE people AS SELECT 'person:aaaaaaaaaaaaaaaa' AS person_id, 'publishable' AS audience")
    con.execute("CREATE TABLE organizations AS SELECT 'org:bbbbbbbbbbbbbbbb' AS org_id, 'publishable' AS audience")
    rows = con.execute(_projection_sql("2026-11-22")).fetchall()
    cols = [d[0] for d in con.description]
    row, = (dict(zip(cols, r, strict=True)) for r in rows)
    assert (row["subject_entity_id"], row["object_entity_id"], row["is_current"]) == (
        "person:aaaaaaaaaaaaaaaa", "org:bbbbbbbbbbbbbbbb", True)
    assert row["audience"] == "internal_evidence_only"


def test_committee_seat_mentions_judge_to_the_landed_committees() -> None:
    from spicyentities.landing import landed
    from spicyentities.relationships import (
        committee_era_corroboration,
        committee_mention_judgements,
        landed_relationships,
    )

    codes = frozenset(spec["anchor"][1] for spec in landed().specs if spec["anchor"][0] == "house_committee")
    judgements, counts = committee_mention_judgements(landed_relationships().mentions, codes,
                                                      committee_era_corroboration())
    # 285 systemCode mentions (RL3); hsec00, jsik00 and a task-force code are not congress.gov committees.
    assert (counts["mentions"], counts["judged"], counts["no committee entity"]) == (285, 282, 3)
    assert {j["grade"] for j in judgements} <= {"E4", "E5"}
    assert all(j["left"][0] == "house_committee" and j["right"][0] == "org_mention" for j in judgements)
    assert {j["audience"] for j in judgements} == {"internal_evidence_only"}


def test_insider_roles_reconcile_with_the_bundle_and_hold_what_the_dispositions_hold() -> None:
    from spicyentities.guards import LOCATOR_NAMESPACES, METHOD_VERSION_PATTERN
    from spicyentities.relationships import RL4_ASSERTER, landed_insiders

    insiders = landed_insiders()
    counts = insiders.counts
    # 87,302 standing edges (BUNDLE.md) = landed + held: self-edges dropped, 'other' and owner-kind queued.
    assert sum(n for k, n in counts.items() if not k.startswith("owners:")) == 87_302
    assert counts["self-edge"] == 29 and counts["other-flag"] + 2 == 2_901  # two 'other' rows are self-edges
    con = duckdb.connect()
    con.register("e", insiders.edges)
    assert con.execute("SELECT COUNT(*) FROM e").fetchone()[0] == counts["landed"]
    assert con.execute("SELECT DISTINCT relationship_type FROM e ORDER BY 1").fetchall() == [
        ("director_of",), ("officer_of",), ("ten_percent_owner_of",)]
    # Edges and their people stay internal (D4); every locator names the SEC data set in its own namespace.
    assert con.execute("SELECT DISTINCT audience, asserted_by FROM e").fetchall() == [
        ("internal_evidence_only", RL4_ASSERTER)]
    namespace = LOCATOR_NAMESPACES[RL4_ASSERTER]
    assert con.execute(f"SELECT COUNT(*) FROM e WHERE NOT starts_with(evidence_locator, '{namespace}:"
                       f"{RELATIONSHIP_ASSERTERS[RL4_ASSERTER]}@sha256:') OR valid_from > valid_through "
                       "OR subject_system NOT IN ('sec_person', 'sec') OR subject_identifier = object_identifier"
                       ).fetchone()[0] == 0
    assert con.execute(f"SELECT COUNT(*) FROM e WHERE NOT regexp_matches(method_version, '{METHOD_VERSION_PATTERN}')"
                       ).fetchone()[0] == 0
    for row in insiders.edges.take(list(range(0, insiders.edges.num_rows, 1_681))).to_pylist():
        key = relationship_key(row["subject_system"], row["subject_identifier"], row["relationship_type"],
                               row["object_system"], row["object_identifier"])
        assert key == row["relationship_key"]
        assert relationship_id(key, row["asserted_by"], row["valid_from"].isoformat()) == row["relationship_id"]


def test_the_seed_fixture_cik_is_never_an_insider_issuer() -> None:
    from spicyentities.landing import SEED_FIXTURE_CIKS
    from spicyentities.relationships import landed_insiders

    assert not SEED_FIXTURE_CIKS & set(landed_insiders().issuers["cik"].to_pylist())
