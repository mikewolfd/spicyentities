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

from spicyentities._seed_data import seed_relationships
from spicyentities.bundles import load_pins
from spicyentities.guards import (CONTRIBUTION_TABLE_PATTERNS, RELATIONSHIP_ASSERTERS, RELATIONSHIP_TYPES, _LOCATOR_TABLE,
                                  SEED_LOCATOR_PATTERN, relationship_id, relationship_key)
from spicyentities.relationships import (
    EDGE_BUNDLE,
    MENTION_BUNDLE,
    RECEIPT_BUNDLE,
    REVIEW_BUNDLE,
    check_receipts,
    extract,
    individual_free,
    mention_identifier,
    require_allowed,
    verify_receipts,
)
from spicyentities.names import NAME_RULE, normalize_name, normalized_sql

from _artifacts import require_ledger_shards, require_phase2_bundles


def _log(case_id: str, layer: str, message: str) -> None:
    path = os.environ.get("SPICYENTITIES_GATE_REJECTIONS_LOG")
    if path:
        with Path(path).open("a", encoding="utf-8") as handle:
            handle.write(f"== {case_id}\nexpected: {layer}\nrefusal: {message}\n\n")


@pytest.mark.parametrize("table", ["fec_receipts", "fec_contribution_rows", "fec_intercommittee_transactions",
                                   "fec_bundled_contributions", "itcont", "fec_inaugural_donations",
                                   "irs527_contributions", "org_committee_links",
                                   "house_financial_disclosures", "senate_ptr_transactions", "oge_278",
                                   "court_financial_disclosures"])
def test_layer1_refuses_contribution_and_disclosure_tables(table) -> None:
    with pytest.raises(ValueError, match="Statutory wall") as refused:
        require_allowed(table)
    _log(f"source-allowlist-refuses-{table}", "statutory wall layer 1 (require_allowed)", str(refused.value))


def test_layer1_refuses_unlisted_tables_and_planted_receipts(tmp_path) -> None:
    with pytest.raises(ValueError, match="not an allowlisted"):
        require_allowed("fec_committees")
    # Org-only rulemaking comments are routed through Wave C's dedicated connector, not legacy relationships.py.
    with pytest.raises(ValueError, match="not an allowlisted"):
        require_allowed("comments")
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


NON_LATIN = ["Москва Холдинг", "北京有限公司", "شركة النفط", "ΣΟΦΙΑ Α.Ε.", "Ångström AB", "ODAŞ ELEKTRİK A.Ş.",
             "Nguyễn Văn", "ＡＢＣ　Corp", "Straße GmbH", "x² ½"]


def test_mention_normalization_and_keys_agree_between_python_and_sql() -> None:
    """I9: one versioned rule (names.NAME_RULE) in both engines; letters of every script survive."""
    texts = ["TEAMSTERS; INT'L BROTHERHOOD OF", "  American Medical   Ass'n ", "AFL-CIO", "Café Société", *NON_LATIN,
             "  --!!  ", ""]
    con = duckdb.connect()
    for text in texts:
        sql_norm, sql_sha = con.execute(f"SELECT {normalized_sql('?')}, sha256({normalized_sql('?')})[:16]",
                                        [text, text]).fetchone()
        assert sql_norm == normalize_name(text), text
        assert mention_identifier("fec-connected-org", sql_norm) == f"fec-connected-org:{sql_sha}"
    assert all(normalize_name(text) for text in NON_LATIN)  # mention-normalize@1 emptied the first four
    assert normalize_name("  --!!  ") == ""  # the caller reports it (mention-unnormalizable), never drops it silently
    # The key is injective: separators inside identifiers are percent-encoded.
    assert relationship_key("org_mention", "a|b", "connected_organization", "org_mention", "c") != relationship_key(
        "org_mention", "a", "connected_organization", "org_mention", "b|c")
    assert relationship_key("x", "50%|", "t", "y", "z") == "x:50%25%7C|t|y:z"


@pytest.mark.skipif(MENTION_BUNDLE not in load_pins(), reason="no relationship bundle pinned")
def test_every_landed_mention_normalizes_identically_in_python_and_sql() -> None:
    require_phase2_bundles(MENTION_BUNDLE)
    mentions = load_pins().table(MENTION_BUNDLE).to_pylist()
    assert {row["rule_version"] for row in mentions} == {NAME_RULE}
    con = duckdb.connect()
    con.register("m", load_pins().table(MENTION_BUNDLE))
    sql = dict(con.execute(f"SELECT mention_identifier, {normalized_sql('mention_text')} FROM m").fetchall())
    for row in mentions:
        assert normalize_name(row["mention_text"]) == sql[row["mention_identifier"]] == row["normalized_text"]
        assert mention_identifier(row["mention_family"], row["normalized_text"]) == row["mention_identifier"]


def _committee_parquet(path: Path, system_code: str) -> None:
    con = duckdb.connect()
    path.parent.mkdir(parents=True, exist_ok=True)
    con.execute(f"""COPY (SELECT '119' AS congress, 'W000001' AS bioguide_id, '{system_code}' AS system_code,
        NULL::VARCHAR AS position, NULL::VARCHAR AS position_basis, '1' AS rank, '2025-02-01' AS edition_date)
        TO '{path}' (FORMAT parquet)""")


def _planted_raw(tmp_path: Path, receipt_file: str) -> Path:
    """A raw folder whose receipt names `receipt_file`, plus a decoy at the basename-derived root path."""
    raw = tmp_path / "raw"
    _committee_parquet(raw / receipt_file, "hsag15")
    if receipt_file != "committee_assignments.parquet":
        _committee_parquet(raw / "committee_assignments.parquet", "ssju00")  # the decoy: other bytes
    body = (raw / receipt_file).read_bytes()
    digest = sha256(body).hexdigest()
    prefix = "generations/committee-rosters/" + "a" * 64
    index = {"families": {"committee-rosters": {"prefix": prefix, "tables": {
        "committee_assignments.parquet": {"sha256": f"sha256:{digest}", "byteSize": len(body)}}}}}
    (raw / "publication.v2.json").write_text(json.dumps(index))
    receipt = {"file": receipt_file, "family": "committee-rosters", "sha256": digest, "generation_prefix": prefix,
               "index": "publication.v2.json", "index_sha256": sha256((raw / "publication.v2.json").read_bytes()).hexdigest()}
    (raw / "receipts.jsonl").write_text(json.dumps(receipt) + "\n")
    return raw


def _index_sha(raw: Path) -> str:
    return sha256((raw / "publication.v2.json").read_bytes()).hexdigest()


def test_a_consistent_but_stale_receipt_and_index_pair_is_refused(tmp_path) -> None:
    """R3: the receipts cannot choose their own index. A receipt/index pair that agrees with itself but is not the
    repository's pinned publication index refuses, and so does an index path outside the raw folder."""
    stale = _planted_raw(tmp_path, "committee_assignments.parquet")
    receipt = json.loads((stale / "receipts.jsonl").read_text())
    verify_receipts(stale, [receipt], expected_index_sha256=_index_sha(stale))  # self-consistent
    with pytest.raises(ValueError, match="not the repository's pinned") as refused:
        extract(stale, tmp_path / "out")  # bound to bundles/phase2.pin.json rl-publication-index by default
    _log("stale-receipt-index-pair", "R3 verify_receipts (repository pin)", str(refused.value))
    assert not (tmp_path / "out").exists()
    outside = tmp_path / "elsewhere"
    outside.mkdir()
    (outside / "publication.v2.json").write_bytes((stale / "publication.v2.json").read_bytes())
    with pytest.raises(ValueError, match="index path leaves the raw folder") as refused:
        verify_receipts(stale, [{**receipt, "index": "../elsewhere/publication.v2.json"}],
                        expected_index_sha256=_index_sha(stale))
    _log("publication-index-path-leaves-raw", "R3 verify_receipts", str(refused.value))


def _planted_tables(tmp_path: Path, tables: dict[str, tuple[str, str]]) -> Path:
    """A raw folder holding `tables` ({table: (family, SELECT)}), its index and receipts."""
    raw = tmp_path / "raw"
    raw.mkdir(parents=True)
    con = duckdb.connect()
    families: dict[str, dict] = {}
    receipts = []
    for table, (family, select) in tables.items():
        path = raw / f"{table}.parquet"
        con.execute(f"COPY ({select}) TO '{path}' (FORMAT parquet)")
        digest = sha256(path.read_bytes()).hexdigest()
        prefix = f"generations/{family}/" + "b" * 64
        families.setdefault(family, {"prefix": prefix, "tables": {}})["tables"][path.name] = {
            "sha256": f"sha256:{digest}", "byteSize": path.stat().st_size}
        receipts.append({"file": path.name, "family": family, "sha256": digest, "generation_prefix": prefix,
                         "index": "publication.v2.json"})
    (raw / "publication.v2.json").write_text(json.dumps({"families": families}))
    index = _index_sha(raw)
    (raw / "receipts.jsonl").write_text("".join(json.dumps({**r, "index_sha256": index}) + "\n" for r in receipts))
    return raw


@pytest.mark.parametrize("asserter", ["fec:committee-master", "lda:affiliated-organizations"])
def test_a_single_asserter_extraction_completes(tmp_path, asserter) -> None:
    """R9: each selectable asserter's review queries own their column names (the principal-committee and
    unnormalizable-name unions used to borrow them from the first-sorted FEC branch)."""
    raw = _planted_tables(tmp_path, {
        "fec_committee_history": ("fec-committee-history", """SELECT 'C00000001' AS committee_id,
            'H0CA00001' AS candidate_id, 'P' AS designation, 2024 AS cycle, '!!!' AS connected_organization_name"""),
        "lobbying_filings": ("lobbying-filings", """SELECT 'f-1' AS filing_uuid, '100' AS registrant_id,
            '200' AS client_id, NULL::DATE AS termination_date, TIMESTAMP '2024-02-01' AS dt_posted,
            'first_quarter' AS filing_period, 2024 AS filing_year"""),
        "lobbying_affiliated_organizations": ("lobbying-filings", "SELECT 'f-1' AS filing_uuid, '???' AS name"),
    })
    summary = extract(raw, tmp_path / "out", asserters=[asserter], expected_index_sha256=_index_sha(raw))
    assert summary["review_by_category"].get("mention-unnormalizable") == 1
    for name in ("relationship_edges.parquet", "relationship_mentions.parquet", "relationship_review.parquet"):
        assert (tmp_path / "out" / name).exists()
    with pytest.raises(ValueError, match="No extraction SQL"):
        extract(raw, tmp_path / "out2", asserters=["sec:forms345"], expected_index_sha256=_index_sha(raw))


def test_extraction_reads_the_file_its_receipt_verified_not_the_basename(tmp_path) -> None:
    """B3: a receipt naming generation-a/committee_assignments.parquet is read from that path; a decoy at the
    basename-derived root path (raw/committee_assignments.parquet) never reaches an edge."""
    raw = _planted_raw(tmp_path, "generation-a/committee_assignments.parquet")
    paths, _ = verify_receipts(raw, [json.loads(raw.joinpath("receipts.jsonl").read_text())],
                               expected_index_sha256=_index_sha(raw))
    assert paths["committee_assignments"] == (raw / "generation-a/committee_assignments.parquet").resolve()
    extract(raw, tmp_path / "out", asserters=["congress:committee-assignments"], expected_index_sha256=_index_sha(raw))
    mentions = duckdb.sql(f"SELECT mention_text FROM '{tmp_path / 'out/relationship_mentions.parquet'}'").fetchall()
    assert mentions == [("hsag15",)]  # the verified file's code, not the decoy's ssju00


def test_a_file_the_pinned_index_does_not_publish_is_refused(tmp_path) -> None:
    """B3: the receipt digest must also be the publication index's digest for that family and file."""
    raw = _planted_raw(tmp_path, "committee_assignments.parquet")
    _committee_parquet(raw / "committee_assignments.parquet", "ssju00")  # bytes changed after the index was pinned
    receipt = json.loads((raw / "receipts.jsonl").read_text())
    receipt["sha256"] = sha256((raw / "committee_assignments.parquet").read_bytes()).hexdigest()
    (raw / "receipts.jsonl").write_text(json.dumps(receipt) + "\n")
    with pytest.raises(ValueError, match="not the file the pinned publication index publishes") as refused:
        extract(raw, tmp_path / "out", expected_index_sha256=_index_sha(raw))
    _log("receipt-digest-not-in-the-publication-index", "B3 verify_receipts", str(refused.value))
    raw2 = _planted_raw(tmp_path / "two", "generation-a/committee_assignments.parquet")
    doubled = json.loads((raw2 / "receipts.jsonl").read_text())
    with pytest.raises(ValueError, match="Two receipts name table") as refused:
        verify_receipts(raw2, [doubled, {**doubled, "file": "committee_assignments.parquet"}],
                        expected_index_sha256=_index_sha(raw2))
    _log("two-receipts-for-one-table", "B3 verify_receipts", str(refused.value))
    with pytest.raises(ValueError, match="leaves the raw folder") as refused:
        verify_receipts(raw2, [{**doubled, "file": "../escape/committee_assignments.parquet"}],
                        expected_index_sha256=_index_sha(raw2))
    _log("receipt-path-leaves-raw", "B3 verify_receipts", str(refused.value))


@pytest.mark.skipif(REVIEW_BUNDLE not in load_pins(), reason="no relationship review bundle pinned")
def test_review_routes_conflicts_and_termination_anomalies_with_their_locators() -> None:
    """I5, I6, I9 on the pinned bundle: principal-committee conflicts carry every claim's locator; a stated LDA
    termination is the episode's end even when a later filing exists; unnormalizable names are kept."""
    require_phase2_bundles(REVIEW_BUNDLE, EDGE_BUNDLE)
    from spicyentities.rulings import lda_ruling

    review = load_pins().table(REVIEW_BUNDLE).to_pylist()
    by = {}
    for row in review:
        by.setdefault(row["category"], []).append(row)
    conflicts = by["relationship-source-conflict"]
    assert conflicts and all(len(row["locator"].split(" | ")) >= 2 for row in conflicts)
    assert all(row["left_source_system"] == "fec_candidate" for row in conflicts)
    edges = duckdb.connect()
    edges.register("e", load_pins().table(EDGE_BUNDLE))
    later = by["lda-filing-after-termination"]
    sample = later[:: max(1, len(later) // 50)]
    for row in sample:
        stated = row["detail"].split(";")[0].removeprefix("terminated ")
        got = edges.execute("""SELECT CAST(valid_through AS VARCHAR) FROM e WHERE relationship_type = 'lobbies_for'
            AND subject_identifier = ? AND object_identifier = ? ORDER BY valid_from""",
                            [row["right_source_identifier"], row["left_source_identifier"]]).fetchall()
        # The first episode keeps the stated date; an E3 s4 re-engagement is a second episode, never a rewrite.
        assert got[0] == (stated,) and len(got) == (2 if lda_ruling(row) == "e3-s4-new-episode" else 1), row
    for row in by.get("lda-termination-before-first-period", []):
        assert not edges.execute("SELECT 1 FROM e WHERE relationship_type = 'lobbies_for' AND subject_identifier = ? "
                                 "AND object_identifier = ?", [row["right_source_identifier"],
                                                               row["left_source_identifier"]]).fetchall()
    assert all(normalize_name(row["detail"].split(": ", 1)[1].rsplit(" (", 1)[0]) == ""
               for row in by.get("mention-unnormalizable", []))


@pytest.mark.skipif(EDGE_BUNDLE not in load_pins(), reason="no relationship bundle pinned")
def test_pinned_bundle_holds_the_wall_and_the_contract() -> None:
    require_phase2_bundles(EDGE_BUNDLE, RECEIPT_BUNDLE)
    receipts = [json.loads(line) for line in Path(load_pins()[RECEIPT_BUNDLE].path).read_text().splitlines() if line]
    check_receipts(receipts)  # layer 1, on the pinned receipts
    edges = load_pins().table(EDGE_BUNDLE)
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


def test_both_crosswalks_use_the_same_dated_public_projection() -> None:
    from spicyentities.paths import DATAMAP_ROOT

    with duckdb.connect() as con:
        con.execute("""
            CREATE TABLE entity_identifiers(person_id VARCHAR, org_id VARCHAR, entity_kind VARCHAR,
                source_system VARCHAR, source_identifier VARCHAR, valid_from DATE, valid_through DATE,
                audience VARCHAR);
            CREATE TABLE people AS SELECT unnest(['p1','p2','p3']) AS person_id, 'name' AS canonical_name,
                'member' AS primary_role, 1960 AS birth_year, 'current' AS status, 'publishable' AS audience;
            CREATE TABLE organizations AS SELECT unnest(['o1','o2']) AS org_id, 'institution' AS canonical_name,
                'committee' AS org_kind, NULL AS parent_org_id, 'current' AS status, 'publishable' AS audience,
                'DC' AS state, 'US' AS country;
            CREATE TABLE projected_relationships AS
            SELECT DATE '2026-01-01' AS as_of, * FROM (VALUES
                ('person','p1','organization','o1','k1','publishable'),
                ('person','p1','organization','o1','k1','publishable'),
                ('organization','o1','person','p1','k2','publishable'),
                ('person','p2','organization','o1','k3','publishable'),
                ('person','p3','organization','o2','k4','internal'),
                ('person','p3','person','p2','k5','publishable'),
                ('organization','o1','organization','o2','k6','publishable')
            ) AS t(subject_kind,subject_entity_id,object_kind,object_entity_id,relationship_key,audience)
        """)
        for stem, key, count, expected in [
            ("person", "person_id", "affiliation_count", {"p1": 2, "p2": 1, "p3": 0}),
            ("organization", "org_id", "affiliated_person_count", {"o1": 2, "o2": 0}),
        ]:
            sql = (DATAMAP_ROOT / "answers/sql" / f"{stem}_crosswalk.sql").read_text()
            query = f"SELECT {key}, {count} FROM ({sql})"
            assert dict(con.execute(query, {"as_of": "2026-01-01"}).fetchall()) == expected
            assert dict(con.execute(query, {"as_of": "2025-12-31"}).fetchall()) == dict.fromkeys(expected)


def _episodes_sql(as_of: str, event_cutoff_date: str | None = None) -> str:
    from spicyentities.paths import DATAMAP_ROOT

    cutoff = as_of if event_cutoff_date is None else event_cutoff_date
    return (
        (DATAMAP_ROOT / "answers/sql/relationship_episodes.sql")
        .read_text()
        .replace("$as_of", f"'{as_of}'")
        .replace("$event_cutoff_date", f"'{cutoff}'")
    )


def _projection_sql(as_of: str) -> str:
    from spicyentities.paths import DATAMAP_ROOT

    return (DATAMAP_ROOT / "answers/sql/projected_relationships.sql").read_text().replace("$as_of", f"'{as_of}'")


def _run_projection(con: duckdb.DuckDBPyConnection, as_of: str, *, event_cutoff_date: str | None = None) -> str:
    con.execute(f"CREATE OR REPLACE TEMP TABLE relationship_episodes AS {_episodes_sql(as_of, event_cutoff_date)}")
    return _projection_sql(as_of)


def test_a_mention_judged_to_a_non_edge_system_identifier_projects() -> None:
    # The regression the LAND-2 review found: mention judgements resolved only through the index narrowed to
    # systems that sit on edges, so a judgement to a committee (house_committee, on no edge) never projected.
    con = duckdb.connect()
    mention = "house-committee-code:" + sha256(b"hsbu00").hexdigest()[:16]
    con.execute("""CREATE TABLE entity_identifiers AS SELECT * FROM (VALUES
        ('person', 'bioguide', 'X000001', 'person:aaaaaaaaaaaaaaaa', NULL, NULL::DATE, NULL::DATE, 'publishable'),
        ('organization', 'house_committee', 'hsbu00', NULL, 'org:bbbbbbbbbbbbbbbb', NULL::DATE, NULL::DATE, 'publishable'),
        ('organization', 'house_committee', 'hsxx00', NULL, 'org:cccccccccccccccc', NULL::DATE, DATE '2000-01-01', 'publishable'))
        AS t(entity_kind, source_system, source_identifier, person_id, org_id, valid_from, valid_through, audience)""")
    con.execute("CREATE TABLE entity_redirects (superseded_id VARCHAR, current_id VARCHAR)")
    con.execute(f"""CREATE TABLE entity_judgements AS SELECT * FROM (VALUES
        ('organization', 'house_committee', 'hsbu00', 'org_mention', '{mention}', 'positive', NULL::TIMESTAMP))
        AS t(entity_kind, left_source_system, left_source_identifier, right_source_system, right_source_identifier,
             judgement, retracted_at)""")
    key = f"bioguide:X000001|committee_member|org_mention:{mention}"
    con.execute(f"""CREATE TABLE entity_relationships AS SELECT * FROM (VALUES
        ('{relationship_id(key, "congress:committee-assignments", "2025-01-03")}', '{key}', 'committee_member',
         'person', 'bioguide', 'X000001',
         'organization', 'org_mention', '{mention}', DATE '2025-01-03', DATE '2027-01-02', NULL,
         'congress:committee-assignments', 'internal_evidence_only', NULL::DATE, NULL::DATE))
        AS t(relationship_id, relationship_key, relationship_type, subject_kind, subject_system, subject_identifier,
             object_kind, object_system, object_identifier, valid_from, valid_through, role_detail, asserted_by,
             audience, first_observed_on, last_observed_on)""")
    con.execute("ALTER TABLE entity_relationships ADD COLUMN validity_basis VARCHAR DEFAULT 'stated'")
    con.execute("ALTER TABLE entity_relationships ADD COLUMN evidence_locator VARCHAR DEFAULT 'test'")
    con.execute("CREATE TABLE people AS SELECT 'person:aaaaaaaaaaaaaaaa' AS person_id, 'publishable' AS audience")
    con.execute("CREATE TABLE organizations AS SELECT 'org:bbbbbbbbbbbbbbbb' AS org_id, 'publishable' AS audience")
    rows = con.execute(_run_projection(con, "2026-11-22")).fetchall()
    cols = [d[0] for d in con.description]
    row, = (dict(zip(cols, r, strict=True)) for r in rows)
    assert (row["subject_entity_id"], row["object_entity_id"], row["is_current"]) == (
        "person:aaaaaaaaaaaaaaaa", "org:bbbbbbbbbbbbbbbb", True)
    assert row["audience"] == "internal_evidence_only"
    # R4: a second, corroborating judgement to another identifier of the same committee resolves the mention to
    # the same entity once: the episode is counted once, not once per judgement. Since RL5 the per-side MIN pairing
    # also collapses the duplicate, so the mention CTE's DISTINCT is defense-in-depth (F8): this passes without it.
    con.execute("""INSERT INTO entity_identifiers VALUES
        ('organization', 'thomas_committee', 'HSBU', NULL, 'org:bbbbbbbbbbbbbbbb', NULL, NULL, 'publishable')""")
    con.execute(f"""INSERT INTO entity_judgements VALUES
        ('organization', 'org_mention', '{mention}', 'thomas_committee', 'HSBU', 'positive', NULL)""")
    rows = con.execute(_run_projection(con, "2026-11-22")).fetchall()
    row, = (dict(zip(cols, r, strict=True)) for r in rows)
    assert (row["object_entity_id"], row["episode_count"]) == ("org:bbbbbbbbbbbbbbbb", 1)


def test_committee_seat_mentions_judge_to_the_landed_committees() -> None:
    require_phase2_bundles()
    require_ledger_shards()
    from spicyentities.landing import landed
    from spicyentities.relationships import (
        committee_era_corroboration,
        committee_mention_judgements,
        landed_relationships,
    )

    pins = load_pins()
    codes = frozenset(spec["anchor"][1] for spec in landed(pins=pins).specs if spec["anchor"][0] == "house_committee")
    judgements, counts = committee_mention_judgements(landed_relationships(pins).mentions, codes,
                                                      committee_era_corroboration(pins))
    # 285 systemCode mentions (RL3); hsec00, jsik00 and a task-force code are not congress.gov committees.
    assert (counts["mentions"], counts["judged"], counts["no committee entity"]) == (285, 282, 3)
    assert {j["grade"] for j in judgements} <= {"E4", "E5"}
    assert all(j["left"][0] == "house_committee" and j["right"][0] == "org_mention" for j in judgements)
    assert {j["audience"] for j in judgements} == {"internal_evidence_only"}


def test_insider_roles_reconcile_with_the_bundle_and_hold_what_the_dispositions_hold() -> None:
    require_phase2_bundles("rl-edges", "rl4-standing-edges", "rl4-issuer-ciks", "rl4-receipts", "rl4-filing-edges")
    from spicyentities.guards import LOCATOR_NAMESPACES, METHOD_VERSION_PATTERN
    from spicyentities.relationships import RL4_ASSERTER, landed_insiders

    insiders = landed_insiders()
    counts = insiders.counts
    # 87,302 standing edges (BUNDLE.md) = landed + held: self-edges dropped, 'other' and owner-kind queued.
    assert sum(n for k, n in counts.items() if not k.startswith(("owners:", "other:"))) == 87_302
    assert counts["self-edge"] == 29  # two 'other' rows are self-edges
    # E3 section 5 + Wave 2 sec-owner-kind: 'other' roles by bucket (A self-describing, B pointer/blank, C former)
    # and outcome (19 previously ambiguous owner-kind 'other' rows now resolve cleanly to landed edges).
    assert {k: n for k, n in counts.items() if k.startswith("other:")} == {
        "other:A:landed": 2_045, "other:A:owner-kind": 2, "other:A:self-edge": 2, "other:B:other-flag": 586,
        "other:C:landed": 266}
    assert counts["other-flag"] == 586 and sum(n for k, n in counts.items() if k.startswith("other:")) == 2_901
    con = duckdb.connect()
    con.register("e", insiders.edges)
    assert con.execute("SELECT COUNT(*) FROM e").fetchone()[0] == counts["landed"]
    assert con.execute("SELECT DISTINCT relationship_type FROM e ORDER BY 1").fetchall() == [
        ("director_of",), ("former_insider_role_of",), ("insider_other_role_of",), ("officer_of",),
        ("ten_percent_owner_of",)]  # E3 section 5 adds the two 'other' role types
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
    require_phase2_bundles("rl-edges", "rl4-standing-edges", "rl4-issuer-ciks", "rl4-receipts", "rl4-filing-edges")
    from spicyentities.landing import SEED_FIXTURE_CIKS
    from spicyentities.relationships import landed_insiders

    assert not SEED_FIXTURE_CIKS & set(landed_insiders().issuers["cik"].to_pylist())


def test_committee_names_keep_each_tenure() -> None:
    """R2: hsgo00's history keeps every tenure's interval, and an as-of read in one tenure shows only its name
    (Oversight and Government Reform 2007-2019 and again from 2025; Oversight and Reform in between)."""
    require_phase2_bundles()
    require_ledger_shards()
    from spicyentities.landing import landed

    spec, = (s for s in landed().specs if s["anchor"] == ("house_committee", "hsgo00"))

    def names_at(day: date) -> set[str]:
        return {label for kind, label, vf, vt in spec["labels"] if kind != "canonical" or True
                if (vf is None or vf <= day) and (vt is None or vt >= day)}

    assert names_at(date(2020, 6, 1)) == {"Committee on Oversight and Reform", "Oversight and Reform"}
    assert "Committee on Oversight and Government Reform" in names_at(date(2010, 6, 1))
    assert "Committee on Oversight and Government Reform" not in names_at(date(2024, 6, 1))
    assert names_at(date(2026, 1, 1)) >= {"Oversight and Government Reform Committee",
                                          "Committee on Oversight and Government Reform"}
    tenures = sorted((vf, vt) for kind, label, vf, vt in spec["labels"]
                     if label == "Committee on Oversight and Government Reform")
    assert tenures == [(date(2007, 1, 3), date(2019, 1, 2)), (date(2025, 1, 3), None)]


def test_an_ended_final_tenure_keeps_its_dated_row_beside_the_canonical() -> None:
    """F6: hlcn00's only name is its canonical, used 2019-01-03 .. 2023-01-03. The ended final tenure keeps its
    published interval as a dated row beside the canonical display label (which guard:canonical-label-agrees keeps
    current for every entity), so the tenure read names it within the tenure and no current name after it."""
    require_phase2_bundles()
    require_ledger_shards()
    from spicyentities.landing import landed

    spec, = (s for s in landed().specs if s["anchor"] == ("house_committee", "hlcn00"))
    name = "Select Committee on the Climate Crisis"
    assert spec["row"]["status"] == "inactive"
    assert sorted(spec["labels"]) == [("alias", name, date(2019, 1, 3), date(2023, 1, 3)),
                                      ("canonical", name, date(2019, 1, 3), None)]

    def tenure_names_at(day: date) -> set[str]:
        return {label for kind, label, vf, vt in spec["labels"] if kind != "canonical"
                if (vf is None or vf <= day) and (vt is None or vt >= day)}

    assert tenure_names_at(date(2022, 6, 1)) == {name}
    assert tenure_names_at(date(2023, 6, 1)) == set()


def test_insider_people_without_affirmative_evidence_are_reviewed() -> None:
    """R5: the 39 organization-marker names and the CIK a GLEIF organization also holds go to review; the
    already-issued people stay (append-only ledger), and nothing new is minted for them. F1 added ten end-of-name
    dotted suffixes the `\b` boundary missed (nine S.A./N.V. names and one SARL; the seven S.a.r.l./S.A.S. names
    it caught by accident are named markers now): 29 -> 39 marker names over the 58,489 person owners."""
    require_phase2_bundles()
    require_ledger_shards()
    from spicyentities.landing import landed

    review = [q for q in landed().queue if q["category"] == "sec-person-review"]
    assert len(review) == 40
    assert "0001825471" in {q["left_source_identifier"] for q in review}  # 'Danone S.A.'
    dual, = (q for q in review if q["left_source_identifier"] == "0001268476")
    assert "a landed sec organization holds the CIK" in dual["detail"]
    # E3 section 8: 35 re-kinded to organizations; the five confirmed people stay issued, pending nothing.
    rekinded = [q for q in review if "re-kinded" in q["detail"]]
    assert len(rekinded) == 35
    assert all("already issued, kept pending review" in q["detail"] for q in review if q not in rekinded)


def test_insider_roles_with_no_stated_end_stay_current_ten_years_and_say_so() -> None:
    """R12 (owner E5): a Forms 3/4/5 role last seen within ten years of as_of is current with assumed_open; one
    last seen earlier is not; a role whose window covers as_of is current without the inference."""
    from spicyentities.guards import OPEN_ENDED_ROLES

    assert OPEN_ENDED_ROLES == {"sec:forms345": 10}
    assert "asserted_by IN ('sec:forms345')" in _episodes_sql("2026-11-22")
    assert "INTERVAL '10 years'" in _episodes_sql("2026-11-22")
    con = duckdb.connect()
    con.execute("""CREATE TABLE entity_identifiers AS SELECT * FROM (VALUES
        ('person', 'sec_person', '0000000001', 'person:aaaaaaaaaaaaaaaa', NULL, NULL::DATE, NULL::DATE, 'publishable'),
        ('person', 'sec_person', '0000000002', 'person:cccccccccccccccc', NULL, NULL::DATE, NULL::DATE, 'publishable'),
        ('person', 'sec_person', '0000000003', 'person:dddddddddddddddd', NULL, NULL::DATE, NULL::DATE, 'publishable'),
        ('person', 'sec_person', '0000000004', 'person:eeeeeeeeeeeeeeee', NULL, NULL::DATE, NULL::DATE, 'publishable'),
        ('organization', 'sec', '0000000009', NULL, 'org:bbbbbbbbbbbbbbbb', NULL::DATE, NULL::DATE, 'publishable'))
        AS t(entity_kind, source_system, source_identifier, person_id, org_id, valid_from, valid_through, audience)""")
    con.execute("CREATE TABLE entity_redirects (superseded_id VARCHAR, current_id VARCHAR)")
    con.execute("""CREATE TABLE entity_judgements (entity_kind VARCHAR, left_source_system VARCHAR,
        left_source_identifier VARCHAR, right_source_system VARCHAR, right_source_identifier VARCHAR,
        judgement VARCHAR, retracted_at TIMESTAMP)""")
    # (owner, valid_from, valid_through, first filing, last filing)
    rows = [("0000000001", "2025-10-01", "2026-03-31", "2026-04-02", "2026-04-02"),  # one filing this year: assumed open
            ("0000000002", "2010-01-01", "2016-06-30", "2016-07-01", "2016-07-01"),  # > 10 years back: not current
            ("0000000003", "2026-01-01", "2026-12-31", "2026-02-01", "2026-02-01"),  # stated window covers as_of
            ("0000000004", "2025-10-01", "2026-03-31", "2026-03-10", "2026-04-02")]  # G4: filings Mar 10 + Apr 2
    values = ", ".join(f"('{relationship_id(f'sec_person:{c}|director_of|sec:0000000009', 'sec:forms345', vf)}', "
                       f"'sec_person:{c}|director_of|sec:0000000009', 'director_of', 'person', 'sec_person', '{c}', "
                       f"'organization', 'sec', '0000000009', DATE '{vf}', DATE '{vt}', NULL, 'sec:forms345', "
                       f"'internal_evidence_only', DATE '{first}', DATE '{last}')" for c, vf, vt, first, last in rows)
    con.execute(f"""CREATE TABLE entity_relationships AS SELECT * FROM (VALUES {values})
        AS t(relationship_id, relationship_key, relationship_type, subject_kind, subject_system, subject_identifier,
             object_kind, object_system, object_identifier, valid_from, valid_through, role_detail, asserted_by,
             audience, first_observed_on, last_observed_on)""")
    con.execute("ALTER TABLE entity_relationships ADD COLUMN validity_basis VARCHAR DEFAULT 'stated'")
    con.execute("ALTER TABLE entity_relationships ADD COLUMN evidence_locator VARCHAR DEFAULT 'test'")
    con.execute("CREATE TABLE people AS SELECT 'x' AS person_id, 'internal_evidence_only' AS audience")
    con.execute("CREATE TABLE organizations AS SELECT 'y' AS org_id, 'publishable' AS audience")
    got = {r[0]: (r[1], r[2]) for r in con.execute(
        f"SELECT subject_identifier, is_current, assumed_open FROM ({_run_projection(con, '2026-11-22')})").fetchall()}
    assert got == {"0000000001": (True, True), "0000000002": (False, False), "0000000003": (True, False),
                   "0000000004": (True, True)}
    # F4: the qualifying filing is bounded at as_of. Role 1's period ends Mar 31 and its only filing lands Apr 2, so
    # an Apr 1 read has not seen that filing: not current (the unbounded predicate said current, assumed open).
    # G4: role 4 has the same period and the same Apr 2 filing, but also a Mar 10 filing: the most recent filing on
    # or before Apr 1 qualifies it, current and assumed open (the last-filing predicate said not current). Role 2,
    # last seen 2016-07-01, is within ten years of this earlier as_of.
    got = {r[0]: (r[1], r[2]) for r in con.execute(
        f"SELECT subject_identifier, is_current, assumed_open FROM ({_run_projection(con, '2026-04-01')})").fetchall()}
    assert got == {"0000000001": (False, False), "0000000002": (True, True), "0000000003": (True, False),
                   "0000000004": (True, True)}


def test_ultimate_parents_reconcile_with_the_bundle() -> None:
    """RL5: the pinned ACQ-RL5 bundle lands as built and reconciles with its BUNDLE.md before landing."""
    require_phase2_bundles("rl-edges", "rl5-receipts", "rl5-edges", "rl5-held", "rl5-review", "rl5-endpoints", "rl5-summary")
    from spicyentities.guards import LOCATOR_NAMESPACES, RELATIONSHIP_ASSERTERS
    from spicyentities.relationships import RL5_ASSERTERS, RL5_EXPECTED, landed_ultimate_parents

    parents = landed_ultimate_parents()
    assert parents.counts == RL5_EXPECTED
    con = duckdb.connect()
    con.register("e", parents.edges)
    for asserter in RL5_ASSERTERS:
        prefix = f"{LOCATOR_NAMESPACES[asserter]}:{RELATIONSHIP_ASSERTERS[asserter]}@sha256:"
        assert con.execute(f"SELECT COUNT(*) FROM e WHERE asserted_by = '{asserter}' "
                           f"AND NOT starts_with(evidence_locator, '{prefix}')").fetchone()[0] == 0
    assert con.execute("SELECT DISTINCT audience FROM e").fetchall() == [("internal_evidence_only",)]
    for row in parents.edges.take(list(range(0, parents.edges.num_rows, 997))).to_pylist():
        key = relationship_key(row["subject_system"], row["subject_identifier"], row["relationship_type"],
                               row["object_system"], row["object_identifier"])
        assert key == row["relationship_key"]
        assert relationship_id(key, row["asserted_by"], row["valid_from"].isoformat()) == row["relationship_id"]


def _rl5_receipts() -> dict:
    import json

    from spicyentities.relationships import RL5_RECEIPTS

    return json.loads(load_pins().bytes(RL5_RECEIPTS))


def test_the_pinned_rl5_receipts_pass_the_provenance_check() -> None:
    require_phase2_bundles("rl5-receipts", "rl-publication-index")
    from spicyentities.bundles import load_pins
    from spicyentities.relationships import check_rl5_receipts, pinned_publication_index_sha256, rl5_pins_complete

    pins = load_pins()
    assert rl5_pins_complete(pins)
    check_rl5_receipts(pins, _rl5_receipts(), pinned_publication_index_sha256(pins))
    assert not rl5_pins_complete({k: v for k, v in pins.items() if not k.startswith("rl5-")})  # none: no landing


@pytest.mark.parametrize("omitted", ["rl5-receipts", "rl5-edges", "rl5-held", "rl5-review", "rl5-endpoints",
                                     "rl5-summary"])
def test_a_partial_rl5_pin_set_refuses(omitted: str) -> None:
    """G3: any one ACQ-RL5 pin missing beside the others refuses; it never skips the landing."""
    from spicyentities.bundles import load_pins
    from spicyentities.relationships import rl5_pins_complete

    with pytest.raises(ValueError, match=f"ACQ-RL5 pins \\['{omitted}'\\] are missing"):
        rl5_pins_complete({k: v for k, v in load_pins().items() if k != omitted})


def _seed_input(receipts: dict) -> dict:
    seed, = (i for i in receipts["inputs"] if i.get("family") == "usaspending-recipients")
    return seed


@pytest.mark.parametrize("omission", ["empty inputs", "missing inputs", "missing index_sha256", "other index",
                                      "no seed input"])
def test_incomplete_rl5_receipts_refuse(omission: str) -> None:
    """G3: empty or missing inputs, a seed input without an explicit index_sha256 (no default stands in for it), one
    naming another index, or no designated seed input at all: each refuses."""
    require_phase2_bundles("rl5-receipts", "rl-publication-index")
    from spicyentities.bundles import load_pins
    from spicyentities.relationships import check_rl5_receipts, pinned_publication_index_sha256

    receipts = _rl5_receipts()
    if omission == "empty inputs":
        receipts["inputs"] = []
    elif omission == "missing inputs":
        del receipts["inputs"]
    elif omission == "missing index_sha256":
        del _seed_input(receipts)["index_sha256"]
    elif omission == "other index":
        _seed_input(receipts)["index_sha256"] = "0" * 64
    else:
        _seed_input(receipts)["family"] = "something-else"
    pins = load_pins()
    with pytest.raises(ValueError, match="ACQ-RL5 receipts"):
        check_rl5_receipts(pins, receipts, pinned_publication_index_sha256(pins))


def test_a_re_pin_in_a_warm_process_is_re_checked(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """H3: the RL5 landing and the bundle bytes are cached under the pins in force, not once per process. After a
    successful landing, re-pinning a receipt whose seed input lacks its index digest refuses in the same process
    (the stale validated landing and stale bytes are not served); restoring the pins lands again."""
    require_phase2_bundles("rl-edges", "rl5-receipts", "rl5-edges", "rl5-held", "rl5-review", "rl5-endpoints", "rl5-summary")
    from spicyentities import bundles
    from spicyentities.relationships import RL5_RECEIPTS, landed_ultimate_parents

    assert landed_ultimate_parents() is not None  # validated (and cached) under the repository pins
    receipts = _rl5_receipts()
    del _seed_input(receipts)["index_sha256"]
    body = json.dumps(receipts).encode()
    (tmp_path / "RECEIPTS.json").write_bytes(body)
    manifest = json.loads(bundles.PIN_PATH.read_bytes())
    entry, = (e for e in manifest["files"] if e["name"] == RL5_RECEIPTS)
    entry.update(path=str(tmp_path / "RECEIPTS.json"), bytes=len(body), sha256=sha256(body).hexdigest())
    (tmp_path / "phase2.pin.json").write_text(json.dumps(manifest))
    with monkeypatch.context() as m:
        m.setattr(bundles, "PIN_PATH", tmp_path / "phase2.pin.json")
        assert bundles.load_pins().bytes(RL5_RECEIPTS) == body
        with pytest.raises(ValueError, match="ACQ-RL5 receipts"):
            landed_ultimate_parents()
    assert landed_ultimate_parents() is not None
    assert bundles.load_pins().bytes(RL5_RECEIPTS) != body


def test_a_re_pin_between_key_and_read_is_keyed_to_what_was_read(tmp_path: Path,
                                                                 monkeypatch: pytest.MonkeyPatch) -> None:
    """I1: the cache key and the landing come from one manifest snapshot. A re-pin to a manifest without RL5 takes
    effect right after the first read of the manifest (fix 5 read the key there, then re-read the manifest inside
    the landing): the value cached under the digest read is the full landing of those pins (19,525 edges, 6,651
    review rows), never a None computed from the flipped file; the flipped pins get their own key and value."""
    require_phase2_bundles("rl-edges", "rl5-receipts", "rl5-edges", "rl5-held", "rl5-review", "rl5-endpoints", "rl5-summary")
    from spicyentities import bundles
    from spicyentities.relationships import landed_ultimate_parents

    manifest = json.loads(bundles.PIN_PATH.read_bytes())
    manifest["files"] = [e for e in manifest["files"] if not e["name"].startswith("rl5-")]
    flipped_body = json.dumps(manifest).encode()
    flipped = tmp_path / "phase2.pin.json"
    flipped.write_bytes(flipped_body)
    flipped_sha = sha256(flipped_body).hexdigest()
    reads: list[str] = []

    class InstrumentedPinPath(type(bundles.PIN_PATH)):  # type: ignore[misc]
        def read_bytes(self) -> bytes:
            body = super().read_bytes()
            reads.append(sha256(body).hexdigest())
            return body

    instrumented_flipped = InstrumentedPinPath(flipped)

    class RePinnedAfterRead(InstrumentedPinPath):  # type: ignore[misc]
        def read_bytes(self) -> bytes:
            body = super().read_bytes()
            monkeypatch.setattr(bundles, "PIN_PATH", instrumented_flipped)  # a concurrent re-pin, just after this read
            return body

    landed_ultimate_parents.slot.get("reset", lambda: None)  # force a computation on the next call
    monkeypatch.setattr(bundles, "PIN_PATH", RePinnedAfterRead(bundles.PIN_PATH))
    parents = landed_ultimate_parents()
    assert len(reads) == 1 and landed_ultimate_parents.slot.key[1] == reads[0]  # keyed by the one read
    assert parents is not None and (parents.counts["edges"], parents.counts["queue"]) == (19525, 6651)
    assert landed_ultimate_parents() is None  # the flipped pins: their own key and value
    assert len(reads) == 2 and reads[1] == flipped_sha
    assert landed_ultimate_parents.slot.key[1] == flipped_sha


def test_rl4_and_rl5_refuse_without_the_base_edge_bundle(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """H4: with the base rl-edges pin absent and the RL4/RL5 pins present, the landings both the edge bulk and the
    review queue read refuse (never a queue-only catalog: RL5's 6,651 review rows without its 19,525 edges)."""
    from spicyentities import bundles
    from spicyentities._seed_data import _with_insider_edges
    from spicyentities.relationships import (EDGE_BUNDLE, landed_insiders, landed_relationships,
                                             landed_ultimate_parents)

    manifest = json.loads(bundles.PIN_PATH.read_bytes())
    manifest["files"] = [e for e in manifest["files"] if e["name"] != EDGE_BUNDLE]
    (tmp_path / "phase2.pin.json").write_text(json.dumps(manifest))
    monkeypatch.setattr(bundles, "PIN_PATH", tmp_path / "phase2.pin.json")
    with pytest.raises(ValueError, match="ACQ-RL5 is pinned but the base relationship bundle rl-edges is not"):
        landed_ultimate_parents()  # the review-queue path's read
    with pytest.raises(ValueError, match="ACQ-RL4 is pinned but the base relationship bundle rl-edges is not"):
        landed_insiders()
    with pytest.raises(ValueError, match="base relationship bundle rl-edges is not"):
        pins = bundles.load_pins()
        rels = landed_relationships(pins)
        assert rels.edges is None
        _with_insider_edges(rels, pins)  # the edge path


@pytest.mark.parametrize(("locator", "table"), [
    ("spicy-regs:fec_committees@sha256:" + "0" * 64 + "#{}", "fec_committees"),
    ("usaspending:fec_receipts@sha256:" + "0" * 64 + '#{"line":1}', "fec_receipts"),
    ('seed:fec_receipts#{"line":1}', "fec_receipts"),
    ('seed:fec-receipts#{"line":1}', "fec_receipts"),
    ("SEED:ITCONT#x", "itcont"),
    ("seed:fec_receipts", "fec_receipts"),
    ('seed:itcont#{"a":\n"b"}', "itcont"),
    ('seed:fec-committees-ref#{"committee_id":"C99999993"}', "fec_committees_ref"),
])
def test_the_statutory_guards_read_the_table_of_either_locator_form(locator: str, table: str) -> None:
    """I2: the table or dataset is read from the publisher form and the seed form alike (the seed form was returned
    whole, so no contribution pattern could match it); only the last, a shipped seed dataset, is not walled."""
    con = duckdb.connect()
    got = con.execute(f"SELECT {_LOCATOR_TABLE.replace('evidence_locator', '$1')}", [locator]).fetchone()[0]
    walled = any(con.execute("SELECT ? LIKE ?", [got, p]).fetchone()[0] for p in CONTRIBUTION_TABLE_PATTERNS)
    assert (got, walled) == (table, table != "fec_committees_ref" and table != "fec_committees")


@pytest.mark.parametrize(("locator", "canonical"), [
    *((edge["evidence_locator"], True) for edge in seed_relationships()),
    ('seed:oge_278#{"doc_id":"1"}', True),
    ("seed:fec_receipts.csv#1", False), ("seed:fec_receipts/line/1", False), ("seed:fec_receipts:1", False),
    ("seed:itcont.txt#1", False), ("seed:oge_278.json#1", False), ("SEED:ITCONT#x", False), ("seed:fec_receipts", False),
])
def test_the_seed_locator_grammar_is_anchored(locator: str, canonical: bool) -> None:
    """ss-zu29 (FIX6 minor 1): relationship-evidence holds a constructed edge to seed:<dataset>#<key>, the spelling the
    statutory extraction reads; the shipped seed edges pass and every non-canonical spelling the review probed fails."""
    assert bool(duckdb.connect().execute("SELECT regexp_matches(?, ?)", [locator, SEED_LOCATOR_PATTERN]).fetchone()[0]) is canonical


def test_the_published_locator_contract_names_every_namespace_the_guard_accepts() -> None:
    """H6: the linked declaration's evidence_locator description is derived from LOCATOR_NAMESPACES, so a consumer
    implementing it accepts sec-dera: and usaspending: locators beside spicy-regs: and seed:."""
    from spicyentities.guards import DEFAULT_LOCATOR_NAMESPACE, LOCATOR_NAMESPACES, evidence_locator_description

    published = json.loads((Path(__file__).parents[1] / "datamap/linked/linked.odcs.json").read_text())
    descriptions = [p.get("description") for s in published["schema"] for p in s.get("properties", ())
                    if s["name"] == "entity_relationships" and p["name"] == "evidence_locator"]
    assert descriptions == [evidence_locator_description()]
    for namespace in {*LOCATOR_NAMESPACES.values(), DEFAULT_LOCATOR_NAMESPACE, "seed"}:
        assert f"{namespace} for" in descriptions[0] or f"{namespace}:" in descriptions[0], namespace


def _windows(filings: list[tuple[str, str | None]], first: str | None, last: str | None, count: int) -> str | None:
    """open_window_refusal over one standing role and its filings (accession, filing date; None is NULL)."""
    from spicyentities.relationships import open_window_refusal

    def day(d: str | None) -> str:
        return "NULL" if d is None else f"'{d}'"

    con = duckdb.connect()
    con.execute(f"""CREATE TABLE s AS SELECT '1' AS subject_identifier, '9' AS object_identifier,
        'director_of' AS relationship_type, CAST({day(first)} AS DATE) AS first_filed,
        CAST({day(last)} AS DATE) AS last_filed, {count} AS observation_count""")
    con.execute("CREATE TABLE f AS SELECT '1' AS subject_identifier, '9' AS object_identifier, "
                "'director_of' AS relationship_type, accession AS evidence_locator, CAST(day AS DATE) AS filing_date "
                f"FROM (VALUES {', '.join(f'({a!r}, {day(d)})' for a, d in filings)}) AS t(accession, day)")
    return open_window_refusal(con, 10)


def test_first_and_last_filing_decide_the_open_window_only_without_a_wider_gap() -> None:
    """G4: first/last filing date decide "most recent filing on or before as_of within ten years" exactly when no
    two consecutive filings lie more than ten years apart; the landing refuses a role where they do, and one whose
    first/last/count disagree with its filings."""
    assert _windows([("a", "2026-03-10"), ("b", "2026-04-02")], "2026-03-10", "2026-04-02", 2) is None
    assert _windows([("a", "2006-01-01"), ("b", "2015-12-31"), ("c", "2025-12-30")], "2006-01-01", "2025-12-30", 3) is None
    assert "more than 10 years apart" in _windows([("a", "2006-01-01"), ("b", "2016-01-02")], "2006-01-01",
                                                   "2016-01-02", 2)
    assert "do not reconcile" in _windows([("a", "2026-03-10"), ("b", "2026-04-02")], "2026-03-10", "2026-04-02", 3)
    assert "do not reconcile" in _windows([("a", "2026-03-10")], "2026-03-01", "2026-03-10", 1)


def test_an_undated_filing_refuses_the_open_window_proof() -> None:
    """H2: one filing with a locator and no date, its role's first/last NULL and count 1, reconciles under
    IS DISTINCT FROM and passes the gap test (NULL is false); the proof refuses it instead, as it does a NULL
    filing beside dated ones."""
    assert "are NULL" in _windows([("a", None)], None, None, 1)
    assert "are NULL" in _windows([("a", "2026-03-10"), ("b", None)], "2026-03-10", "2026-03-10", 2)


def test_projected_relationships_conflict_flags_competing_targets_not_same_origin_windows() -> None:
    """MAJOR-5: same-origin snapshot-window deltas (usaspending:*, fec:*) on one target are NOT conflicts;
    overlapping competing targets on functional predicates (ultimate_parent, principal_campaign_committee per
    candidacy, appointed_by) ARE conflicts, while sequential non-overlapping spans and separate House/Senate
    candidacies stay conflict = False."""
    con = duckdb.connect()
    con.execute("""CREATE TABLE entity_identifiers AS SELECT * FROM (VALUES
        ('organization', 'sam', 'CHILD_SAME01', NULL, 'org:0000000000000001', NULL::DATE, NULL::DATE, 'publishable'),
        ('organization', 'sam', 'CHILD_OVLP02', NULL, 'org:0000000000000002', NULL::DATE, NULL::DATE, 'publishable'),
        ('organization', 'sam', 'CHILD_SEQ003', NULL, 'org:0000000000000003', NULL::DATE, NULL::DATE, 'publishable'),
        ('organization', 'sam', 'PARENT_A0001', NULL, 'org:0000000000000010', NULL::DATE, NULL::DATE, 'publishable'),
        ('organization', 'sam', 'PARENT_B0002', NULL, 'org:0000000000000020', NULL::DATE, NULL::DATE, 'publishable'),
        ('person', 'fec_candidate', 'H0CA00001', 'person:0000000000000001', NULL, NULL::DATE, NULL::DATE, 'publishable'),
        ('person', 'fec_candidate', 'S0CA00001', 'person:0000000000000001', NULL, NULL::DATE, NULL::DATE, 'publishable'),
        ('person', 'fec_candidate', 'H0NY00002', 'person:0000000000000002', NULL, NULL::DATE, NULL::DATE, 'publishable'),
        ('organization', 'fec_committee', 'C00000001', NULL, 'org:0000000000000031', NULL::DATE, NULL::DATE, 'publishable'),
        ('organization', 'fec_committee', 'C00000002', NULL, 'org:0000000000000032', NULL::DATE, NULL::DATE, 'publishable'),
        ('organization', 'fec_committee', 'C00000003', NULL, 'org:0000000000000033', NULL::DATE, NULL::DATE, 'publishable'),
        ('organization', 'fec_committee', 'C00000004', NULL, 'org:0000000000000034', NULL::DATE, NULL::DATE, 'publishable'),
        ('person', 'fjc', '1000001', 'person:0000000000000003', NULL, NULL::DATE, NULL::DATE, 'publishable'),
        ('person', 'fjc', '1000002', 'person:0000000000000004', NULL, NULL::DATE, NULL::DATE, 'publishable'),
        ('person', 'bioguide', 'P000001', 'person:0000000000000011', NULL, NULL::DATE, NULL::DATE, 'publishable'),
        ('person', 'bioguide', 'P000002', 'person:0000000000000012', NULL, NULL::DATE, NULL::DATE, 'publishable'),
        ('organization', 'house_committee', 'hsbu00', NULL, 'org:0000000000000041', NULL::DATE, NULL::DATE, 'publishable'),
        ('organization', 'house_committee', 'hsap00', NULL, 'org:0000000000000042', NULL::DATE, NULL::DATE, 'publishable'))
        AS t(entity_kind, source_system, source_identifier, person_id, org_id, valid_from, valid_through, audience)""")
    con.execute("CREATE TABLE entity_redirects (superseded_id VARCHAR, current_id VARCHAR)")
    con.execute("""CREATE TABLE entity_judgements (entity_kind VARCHAR, left_source_system VARCHAR,
        left_source_identifier VARCHAR, right_source_system VARCHAR, right_source_identifier VARCHAR,
        judgement VARCHAR, retracted_at TIMESTAMP)""")
    con.execute("""CREATE TABLE people AS SELECT * FROM (VALUES
        ('person:0000000000000001', 'publishable'),
        ('person:0000000000000002', 'publishable'),
        ('person:0000000000000003', 'publishable'),
        ('person:0000000000000004', 'publishable'),
        ('person:0000000000000011', 'publishable'),
        ('person:0000000000000012', 'publishable')) AS t(person_id, audience)""")
    con.execute("""CREATE TABLE organizations AS SELECT * FROM (VALUES
        ('org:0000000000000001', 'publishable'),
        ('org:0000000000000002', 'publishable'),
        ('org:0000000000000003', 'publishable'),
        ('org:0000000000000010', 'publishable'),
        ('org:0000000000000020', 'publishable'),
        ('org:0000000000000031', 'publishable'),
        ('org:0000000000000032', 'publishable'),
        ('org:0000000000000033', 'publishable'),
        ('org:0000000000000034', 'publishable'),
        ('org:0000000000000041', 'publishable'),
        ('org:0000000000000042', 'publishable')) AS t(org_id, audience)""")

    def mk(rtype: str, sk: str, ss: str, si: str, ok: str, osys: str, oi: str, vf: str, vt: str, asserter: str) -> tuple:
        key = relationship_key(ss, si, rtype, osys, oi)
        return (
            relationship_id(key, asserter, vf), key, rtype, sk, ss, si, ok, osys, oi,
            date.fromisoformat(vf), date.fromisoformat(vt), None, asserter, "publishable",
            None, None, "observed_span", "test:loc#1",
        )

    episodes = [
        # 1. Same-origin USAspending snapshot delta on ONE ultimate_parent target -> NOT a conflict.
        mk("ultimate_parent", "organization", "sam", "CHILD_SAME01", "organization", "sam", "PARENT_A0001",
           "2025-12-09", "2026-11-24", "usaspending:prime-transaction-parent"),
        mk("ultimate_parent", "organization", "sam", "CHILD_SAME01", "organization", "sam", "PARENT_A0001",
           "2026-12-05", "2026-12-05", "usaspending:recipient-profile"),
        # 2. Overlapping competing ultimate_parent targets for CHILD_OVLP02 -> CONFLICT on both.
        mk("ultimate_parent", "organization", "sam", "CHILD_OVLP02", "organization", "sam", "PARENT_A0001",
           "2026-01-01", "2026-12-05", "usaspending:prime-transaction-parent"),
        mk("ultimate_parent", "organization", "sam", "CHILD_OVLP02", "organization", "sam", "PARENT_B0002",
           "2026-04-01", "2026-06-30", "usaspending:prime-transaction-parent"),
        # 3. Non-overlapping sequential ultimate_parent episodes (A -> B -> A) -> NOT a conflict (no gap bridging).
        mk("ultimate_parent", "organization", "sam", "CHILD_SEQ003", "organization", "sam", "PARENT_A0001",
           "2025-01-01", "2025-06-30", "usaspending:prime-transaction-parent"),
        mk("ultimate_parent", "organization", "sam", "CHILD_SEQ003", "organization", "sam", "PARENT_B0002",
           "2025-07-01", "2025-12-31", "usaspending:prime-transaction-parent"),
        mk("ultimate_parent", "organization", "sam", "CHILD_SEQ003", "organization", "sam", "PARENT_A0001",
           "2026-01-01", "2026-12-05", "usaspending:recipient-profile"),
        # 4. Same-origin FEC window delta + separate House & Senate candidacies for person:1 -> NOT a conflict.
        mk("principal_campaign_committee", "person", "fec_candidate", "H0CA00001", "organization", "fec_committee", "C00000001",
           "2023-01-01", "2026-12-31", "fec:candidate-master"),
        mk("principal_campaign_committee", "person", "fec_candidate", "H0CA00001", "organization", "fec_committee", "C00000001",
           "2025-01-01", "2026-12-31", "fec:ccl-linkage"),
        mk("principal_campaign_committee", "person", "fec_candidate", "S0CA00001", "organization", "fec_committee", "C00000002",
           "2025-01-01", "2026-12-31", "fec:candidate-master"),
        # 5. Competing PCC committees on the SAME candidacy (H0NY00002) in overlapping 2025-2026 -> CONFLICT on both.
        mk("principal_campaign_committee", "person", "fec_candidate", "H0NY00002", "organization", "fec_committee", "C00000003",
           "2025-01-01", "2026-12-31", "fec:candidate-master"),
        mk("principal_campaign_committee", "person", "fec_candidate", "H0NY00002", "organization", "fec_committee", "C00000004",
           "2025-01-01", "2026-12-31", "fec:ccl-linkage"),
        # 6. Disjoint appointed_by elevations (1992 District, 2014 Circuit) -> NOT a conflict.
        mk("appointed_by", "person", "fjc", "1000001", "person", "bioguide", "P000001",
           "1992-02-10", "1992-02-10", "fjc:service"),
        mk("appointed_by", "person", "fjc", "1000001", "person", "bioguide", "P000002",
           "2014-07-31", "2014-07-31", "fjc:service"),
        # 7. Overlapping same-day dual-president appointed_by -> CONFLICT on both.
        mk("appointed_by", "person", "fjc", "1000002", "person", "bioguide", "P000001",
           "2020-05-01", "2020-05-01", "fjc:service"),
        mk("appointed_by", "person", "fjc", "1000002", "person", "bioguide", "P000002",
           "2020-05-01", "2020-05-01", "fjc:service"),
        # 8. Non-functional predicate (committee_member) with two simultaneous targets -> NOT a conflict.
        mk("committee_member", "person", "bioguide", "P000001", "organization", "house_committee", "hsbu00",
           "2025-01-03", "2027-01-02", "congress-legislators:membership"),
        mk("committee_member", "person", "bioguide", "P000001", "organization", "house_committee", "hsap00",
           "2025-01-03", "2027-01-02", "congress-legislators:membership"),
    ]
    con.execute("""CREATE TABLE entity_relationships (
        relationship_id VARCHAR, relationship_key VARCHAR, relationship_type VARCHAR,
        subject_kind VARCHAR, subject_system VARCHAR, subject_identifier VARCHAR,
        object_kind VARCHAR, object_system VARCHAR, object_identifier VARCHAR,
        valid_from DATE, valid_through DATE, role_detail VARCHAR, asserted_by VARCHAR,
        audience VARCHAR, first_observed_on DATE, last_observed_on DATE,
        validity_basis VARCHAR, evidence_locator VARCHAR)""")
    con.executemany(
        "INSERT INTO entity_relationships VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
        episodes,
    )
    got = dict(con.execute(
        f"SELECT relationship_key, conflict FROM ({_run_projection(con, '2026-12-05')})"
    ).fetchall())
    assert got == {
        relationship_key("sam", "CHILD_SAME01", "ultimate_parent", "sam", "PARENT_A0001"): False,
        relationship_key("sam", "CHILD_OVLP02", "ultimate_parent", "sam", "PARENT_A0001"): True,
        relationship_key("sam", "CHILD_OVLP02", "ultimate_parent", "sam", "PARENT_B0002"): True,
        relationship_key("sam", "CHILD_SEQ003", "ultimate_parent", "sam", "PARENT_A0001"): False,
        relationship_key("sam", "CHILD_SEQ003", "ultimate_parent", "sam", "PARENT_B0002"): False,
        relationship_key("fec_candidate", "H0CA00001", "principal_campaign_committee", "fec_committee", "C00000001"): False,
        relationship_key("fec_candidate", "S0CA00001", "principal_campaign_committee", "fec_committee", "C00000002"): False,
        relationship_key("fec_candidate", "H0NY00002", "principal_campaign_committee", "fec_committee", "C00000003"): True,
        relationship_key("fec_candidate", "H0NY00002", "principal_campaign_committee", "fec_committee", "C00000004"): True,
        relationship_key("fjc", "1000001", "appointed_by", "bioguide", "P000001"): False,
        relationship_key("fjc", "1000001", "appointed_by", "bioguide", "P000002"): False,
        relationship_key("fjc", "1000002", "appointed_by", "bioguide", "P000001"): True,
        relationship_key("fjc", "1000002", "appointed_by", "bioguide", "P000002"): True,
        relationship_key("bioguide", "P000001", "committee_member", "house_committee", "hsbu00"): False,
        relationship_key("bioguide", "P000001", "committee_member", "house_committee", "hsap00"): False,
    }


def test_projected_relationships_conflict_isolates_publishable_rows_from_internal_and_mixed_competitors() -> None:
    """P0 audience-isolation regression:
    (a) An overlapping internal_evidence_only edge (via edge audience OR via internal target spine) must NOT
        set conflict = True on a competing publishable edge, while the internal edge retains conflict = True.
    (b) A mixed-audience relationship_key (one publishable + one internal episode, withheld as internal) must
        NOT contaminate a competing publishable edge.
    (c) Two distinct object_identifiers resolving to the same object_entity_id (via redirect) stay conflict = False.
    """
    con = duckdb.connect()
    con.execute("""CREATE TABLE entity_identifiers AS SELECT * FROM (VALUES
        ('organization', 'sam', 'CHILD_INTEDG', NULL::VARCHAR, 'org:0000000000000101', NULL::DATE, NULL::DATE, 'publishable'),
        ('organization', 'sam', 'CHILD_INTSPN', NULL, 'org:0000000000000102', NULL::DATE, NULL::DATE, 'publishable'),
        ('organization', 'sam', 'CHILD_MIXED1', NULL, 'org:0000000000000103', NULL::DATE, NULL::DATE, 'publishable'),
        ('organization', 'sam', 'CHILD_SAMEID', NULL, 'org:0000000000000104', NULL::DATE, NULL::DATE, 'publishable'),
        ('organization', 'sam', 'PARENT_PUB01', NULL, 'org:0000000000000201', NULL::DATE, NULL::DATE, 'publishable'),
        ('organization', 'sam', 'PARENT_PUB02', NULL, 'org:0000000000000202', NULL::DATE, NULL::DATE, 'publishable'),
        ('organization', 'sam', 'PARENT_INT03', NULL, 'org:0000000000000203', NULL::DATE, NULL::DATE, 'internal_evidence_only'),
        ('organization', 'sam', 'PARENT_RED01', NULL, 'org:0000000000000299', NULL::DATE, NULL::DATE, 'publishable'))
        AS t(entity_kind, source_system, source_identifier, person_id, org_id, valid_from, valid_through, audience)""")
    con.execute("""CREATE TABLE entity_redirects AS SELECT * FROM (VALUES
        ('org:0000000000000299', 'org:0000000000000201')) AS t(superseded_id, current_id)""")
    con.execute("""CREATE TABLE entity_judgements (entity_kind VARCHAR, left_source_system VARCHAR,
        left_source_identifier VARCHAR, right_source_system VARCHAR, right_source_identifier VARCHAR,
        judgement VARCHAR, retracted_at TIMESTAMP)""")
    con.execute("CREATE TABLE people (person_id VARCHAR, audience VARCHAR)")
    con.execute("""CREATE TABLE organizations AS SELECT * FROM (VALUES
        ('org:0000000000000101', 'publishable'),
        ('org:0000000000000102', 'publishable'),
        ('org:0000000000000103', 'publishable'),
        ('org:0000000000000104', 'publishable'),
        ('org:0000000000000201', 'publishable'),
        ('org:0000000000000202', 'publishable'),
        ('org:0000000000000203', 'internal_evidence_only'),
        ('org:0000000000000299', 'publishable')) AS t(org_id, audience)""")

    def mk(si: str, oi: str, vf: str, vt: str, asserter: str, audience: str) -> tuple:
        key = relationship_key("sam", si, "ultimate_parent", "sam", oi)
        return (
            relationship_id(key, asserter, vf), key, "ultimate_parent",
            "organization", "sam", si, "organization", "sam", oi,
            date.fromisoformat(vf), date.fromisoformat(vt), None, asserter, audience,
            None, None, "observed_span", "test:loc#1",
        )

    episodes = [
        # (a1) Publishable edge vs overlapping edge with internal_evidence_only audience
        mk("CHILD_INTEDG", "PARENT_PUB01", "2026-01-01", "2026-12-05", "usaspending:recipient-profile", "publishable"),
        mk("CHILD_INTEDG", "PARENT_PUB02", "2026-03-01", "2026-06-01", "usaspending:prime-transaction-parent", "internal_evidence_only"),
        # (a2) Publishable edge vs overlapping edge targeting an internal_evidence_only spine org
        mk("CHILD_INTSPN", "PARENT_PUB01", "2026-01-01", "2026-12-05", "usaspending:recipient-profile", "publishable"),
        mk("CHILD_INTSPN", "PARENT_INT03", "2026-03-01", "2026-06-01", "usaspending:prime-transaction-parent", "publishable"),
        # (b) Publishable edge vs mixed-audience relationship_key (overlapping episode is publishable, another episode is internal)
        mk("CHILD_MIXED1", "PARENT_PUB01", "2026-01-01", "2026-12-05", "usaspending:recipient-profile", "publishable"),
        mk("CHILD_MIXED1", "PARENT_PUB02", "2026-03-01", "2026-06-01", "usaspending:prime-transaction-parent", "publishable"),
        mk("CHILD_MIXED1", "PARENT_PUB02", "2025-01-01", "2025-06-01", "usaspending:prime-transaction-parent", "internal_evidence_only"),
        # (c) Two distinct object_identifiers (PARENT_PUB01 and redirected PARENT_RED01) resolving to same object_entity_id
        mk("CHILD_SAMEID", "PARENT_PUB01", "2026-01-01", "2026-12-05", "usaspending:recipient-profile", "publishable"),
        mk("CHILD_SAMEID", "PARENT_RED01", "2026-03-01", "2026-06-01", "usaspending:prime-transaction-parent", "publishable"),
    ]
    con.execute("""CREATE TABLE entity_relationships (
        relationship_id VARCHAR, relationship_key VARCHAR, relationship_type VARCHAR,
        subject_kind VARCHAR, subject_system VARCHAR, subject_identifier VARCHAR,
        object_kind VARCHAR, object_system VARCHAR, object_identifier VARCHAR,
        valid_from DATE, valid_through DATE, role_detail VARCHAR, asserted_by VARCHAR,
        audience VARCHAR, first_observed_on DATE, last_observed_on DATE,
        validity_basis VARCHAR, evidence_locator VARCHAR)""")
    con.executemany(
        "INSERT INTO entity_relationships VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
        episodes,
    )
    got = {
        key: (aud, conf)
        for key, aud, conf in con.execute(
            f"SELECT relationship_key, audience, conflict FROM ({_run_projection(con, '2026-12-05')})"
        ).fetchall()
    }
    assert got == {
        relationship_key("sam", "CHILD_INTEDG", "ultimate_parent", "sam", "PARENT_PUB01"): ("publishable", False),
        relationship_key("sam", "CHILD_INTEDG", "ultimate_parent", "sam", "PARENT_PUB02"): ("internal_evidence_only", True),
        relationship_key("sam", "CHILD_INTSPN", "ultimate_parent", "sam", "PARENT_PUB01"): ("publishable", False),
        relationship_key("sam", "CHILD_INTSPN", "ultimate_parent", "sam", "PARENT_INT03"): ("internal_evidence_only", True),
        relationship_key("sam", "CHILD_MIXED1", "ultimate_parent", "sam", "PARENT_PUB01"): ("publishable", False),
        relationship_key("sam", "CHILD_MIXED1", "ultimate_parent", "sam", "PARENT_PUB02"): ("internal_evidence_only", True),
        relationship_key("sam", "CHILD_SAMEID", "ultimate_parent", "sam", "PARENT_PUB01"): ("publishable", False),
        relationship_key("sam", "CHILD_SAMEID", "ultimate_parent", "sam", "PARENT_RED01"): ("publishable", False),
    }


def test_relationship_episodes_coalescing_cm_dedup_end_kind_and_span_mismatch() -> None:
    """Wave 2A: contiguous coalescing without gap bridging, committee_member dedup, end_kind, cutoff param, and observation_span_mismatch."""
    con = duckdb.connect()
    mention = "house-committee-code:" + sha256(b"hsag00").hexdigest()[:16]
    con.execute("""CREATE TABLE entity_identifiers AS SELECT * FROM (VALUES
        ('person', 'bioguide', 'B000001', 'person:0000000000000001', NULL, NULL::DATE, NULL::DATE, 'publishable'),
        ('person', 'ct_witness_appearance', 'aaaaaaaaaaaaaaaa', 'person:0000000000000001', NULL, NULL::DATE, NULL::DATE, 'publishable'),
        ('person', 'fjc', '1000001', 'person:0000000000000002', NULL, NULL::DATE, NULL::DATE, 'publishable'),
        ('organization', 'house_committee', 'hsag00', NULL, 'org:0000000000000001', NULL::DATE, NULL::DATE, 'publishable'),
        ('organization', 'fjc_court_label', 'ct1', NULL, 'org:0000000000000002', NULL::DATE, NULL::DATE, 'publishable'))
        AS t(entity_kind, source_system, source_identifier, person_id, org_id, valid_from, valid_through, audience)""")
    con.execute("CREATE TABLE entity_redirects (superseded_id VARCHAR, current_id VARCHAR)")
    con.execute(f"""CREATE TABLE entity_judgements AS SELECT * FROM (VALUES
        ('organization', 'house_committee', 'hsag00', 'org_mention', '{mention}', 'positive', NULL::TIMESTAMP))
        AS t(entity_kind, left_source_system, left_source_identifier, right_source_system, right_source_identifier,
             judgement, retracted_at)""")
    con.execute("""CREATE TABLE people AS SELECT * FROM (VALUES
        ('person:0000000000000001', 'publishable'),
        ('person:0000000000000002', 'publishable')) AS t(person_id, audience)""")
    con.execute("""CREATE TABLE organizations AS SELECT * FROM (VALUES
        ('org:0000000000000001', 'publishable'),
        ('org:0000000000000002', 'publishable')) AS t(org_id, audience)""")

    def mk(rtype, sk, ss, si, ok, osys, oi, vf, vt, asserter, basis="observed_span", loc="loc#1"):
        key = relationship_key(ss, si, rtype, osys, oi)
        return (
            relationship_id(key, asserter, vf), key, rtype, sk, ss, si, ok, osys, oi,
            date.fromisoformat(vf), date.fromisoformat(vt) if vt else None, None, asserter, "publishable",
            date.fromisoformat(vf), date.fromisoformat(vt) if vt else None, basis, loc,
        )

    rows = [
        # Contiguous congress:committee-assignments (2021-01-03..2023-01-02 + 2023-01-03..2025-01-02) via org_mention
        # -> collapses onto house_committee canonical key AND coalesces to 1 episode!
        mk("committee_member", "person", "bioguide", "B000001", "organization", "org_mention", mention,
           "2021-01-03", "2023-01-02", "congress:committee-assignments", "congress", "loc#c1"),
        mk("committee_member", "person", "bioguide", "B000001", "organization", "org_mention", mention,
           "2023-01-03", "2025-01-02", "congress:committee-assignments", "congress", "loc#c2"),
        # Gapped congress-legislators:membership (2021-02-01..2022-12-01, then gap, then 2023-03-01..2024-12-01)
        # -> stays 2 episodes, different overall span -> observation_span_mismatch = True!
        mk("committee_member", "person", "bioguide", "B000001", "organization", "house_committee", "hsag00",
           "2021-02-01", "2022-12-01", "congress-legislators:membership", "observed_span", "loc#m1"),
        mk("committee_member", "person", "bioguide", "B000001", "organization", "house_committee", "hsag00",
           "2023-03-01", "2024-12-01", "congress-legislators:membership", "observed_span", "loc#m2"),
        # Open-ended sitting judge -> end_kind = 'open_as_of'
        mk("judge_of", "person", "fjc", "1000001", "organization", "fjc_court_label", "ct1",
           "2010-05-01", None, "fjc:service", "stated", "loc#j1"),
        # Adjacent testified_representing point events (never coalesce!) + custom event_cutoff_date = 2026-12-31
        mk("testified_representing", "person", "ct_witness_appearance", "aaaaaaaaaaaaaaaa", "organization",
           "house_committee", "hsag00", "2026-05-01", "2026-05-01",
           "congressional-tech:witness-appearances", "observed_span", "loc#w1"),
        mk("testified_representing", "person", "ct_witness_appearance", "aaaaaaaaaaaaaaaa", "organization",
           "house_committee", "hsag00", "2026-05-02", "2026-05-02",
           "congressional-tech:witness-appearances", "observed_span", "loc#w2"),
        mk("testified_representing", "person", "ct_witness_appearance", "aaaaaaaaaaaaaaaa", "organization",
           "house_committee", "hsag00", "2026-12-31", "2026-12-31",
           "congressional-tech:witness-appearances", "observed_span", "loc#w3"),
    ]
    con.execute("""CREATE TABLE entity_relationships (
        relationship_id VARCHAR, relationship_key VARCHAR, relationship_type VARCHAR,
        subject_kind VARCHAR, subject_system VARCHAR, subject_identifier VARCHAR,
        object_kind VARCHAR, object_system VARCHAR, object_identifier VARCHAR,
        valid_from DATE, valid_through DATE, role_detail VARCHAR, asserted_by VARCHAR,
        audience VARCHAR, first_observed_on DATE, last_observed_on DATE,
        validity_basis VARCHAR, evidence_locator VARCHAR)""")
    con.executemany("INSERT INTO entity_relationships VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)", rows)

    proj_sql = _run_projection(con, "2026-11-22", event_cutoff_date="2026-12-31")
    eps = con.execute("""
        SELECT relationship_key, asserted_by, episode_ordinal, valid_from, valid_through, end_kind, date_precision
        FROM relationship_episodes ORDER BY relationship_key, asserted_by, episode_ordinal
    """).fetchall()
    cm_key = relationship_key("bioguide", "B000001", "committee_member", "house_committee", "hsag00")
    cm_eps = [e for e in eps if e[0] == cm_key]
    assert cm_eps == [
        (cm_key, "congress-legislators:membership", 1, date(2021, 2, 1), date(2022, 12, 1), "exact", "exact_day"),
        (cm_key, "congress-legislators:membership", 2, date(2023, 3, 1), date(2024, 12, 1), "exact", "exact_day"),
        (cm_key, "congress:committee-assignments", 1, date(2021, 1, 3), date(2025, 1, 2), "exact", "congress"),
    ]
    judge_key = relationship_key("fjc", "1000001", "judge_of", "fjc_court_label", "ct1")
    assert [e[5] for e in eps if e[0] == judge_key] == ["open_as_of"]
    wit_key = relationship_key("ct_witness_appearance", "aaaaaaaaaaaaaaaa", "testified_representing", "house_committee", "hsag00")
    assert [(e[2], e[3], e[5], e[6]) for e in eps if e[0] == wit_key] == [
        (1, date(2026, 5, 1), "point_event", "exact_day"),
        (2, date(2026, 5, 2), "point_event", "exact_day"),
        (3, date(2026, 12, 31), "unknown", "unknown"),
    ]
    proj = {r[0]: r[1:] for r in con.execute(
        f"SELECT relationship_key, object_system, asserted_by, episode_count, observation_span_mismatch FROM ({proj_sql})"
    ).fetchall()}
    assert proj[cm_key] == (
        "house_committee",
        "congress-legislators:membership; congress:committee-assignments",
        3,
        True,
    )
    assert proj[judge_key][3] is False
    assert proj[wit_key][2] == 3 and proj[wit_key][3] is False


def test_relationship_episodes_identifier_audience_and_open_sec_precedence() -> None:
    """Internal identifiers on publishable people stay internal, and open-ended SEC roles emit open_as_of."""
    con = duckdb.connect()
    con.execute("""CREATE TABLE entity_identifiers AS SELECT * FROM (VALUES
        ('person', 'ct_witness_appearance', 'bbbbbbbbbbbbbbbb', 'person:0000000000000001', NULL, NULL::DATE, NULL::DATE, 'internal_evidence_only'),
        ('person', 'sec_person', '0000000099', 'person:0000000000000001', NULL, NULL::DATE, NULL::DATE, 'publishable'),
        ('organization', 'sec', '0000000088', NULL, 'org:0000000000000001', NULL::DATE, NULL::DATE, 'publishable'))
        AS t(entity_kind, source_system, source_identifier, person_id, org_id, valid_from, valid_through, audience)""")
    con.execute("CREATE TABLE entity_redirects (superseded_id VARCHAR, current_id VARCHAR)")
    con.execute("""CREATE TABLE entity_judgements (entity_kind VARCHAR, left_source_system VARCHAR,
        left_source_identifier VARCHAR, right_source_system VARCHAR, right_source_identifier VARCHAR,
        judgement VARCHAR, retracted_at TIMESTAMP)""")
    con.execute("CREATE TABLE people AS SELECT 'person:0000000000000001' AS person_id, 'publishable' AS audience")
    con.execute("CREATE TABLE organizations AS SELECT 'org:0000000000000001' AS org_id, 'publishable' AS audience")
    k_int = relationship_key("ct_witness_appearance", "bbbbbbbbbbbbbbbb", "testified_representing", "sec", "0000000088")
    k_sec = relationship_key("sec_person", "0000000099", "director_of", "sec", "0000000088")
    con.execute("""CREATE TABLE entity_relationships (
        relationship_id VARCHAR, relationship_key VARCHAR, relationship_type VARCHAR,
        subject_kind VARCHAR, subject_system VARCHAR, subject_identifier VARCHAR,
        object_kind VARCHAR, object_system VARCHAR, object_identifier VARCHAR,
        valid_from DATE, valid_through DATE, role_detail VARCHAR, asserted_by VARCHAR,
        audience VARCHAR, first_observed_on DATE, last_observed_on DATE,
        validity_basis VARCHAR, evidence_locator VARCHAR)""")
    con.executemany(
        "INSERT INTO entity_relationships VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
        [
            (relationship_id(k_int, "congressional-tech:witness-appearances", "2026-05-01"), k_int,
             "testified_representing", "person", "ct_witness_appearance", "bbbbbbbbbbbbbbbb",
             "organization", "sec", "0000000088", date(2026, 5, 1), date(2026, 5, 1), None,
             "congressional-tech:witness-appearances", "publishable", date(2026, 5, 1), date(2026, 5, 1),
             "observed_span", "loc#int"),
            (relationship_id(k_sec, "sec:forms345", "2024-01-01"), k_sec,
             "director_of", "person", "sec_person", "0000000099",
             "organization", "sec", "0000000088", date(2024, 1, 1), None, None,
             "sec:forms345", "publishable", date(2024, 1, 1), date(2026, 4, 1),
             "stated", "loc#sec"),
        ],
    )
    proj_sql = _run_projection(con, "2026-11-22")
    ep_map = {
        r[0]: (r[1], r[2])
        for r in con.execute("SELECT relationship_key, audience, end_kind FROM relationship_episodes").fetchall()
    }
    assert ep_map[k_int] == ("internal_evidence_only", "point_event")
    assert ep_map[k_sec] == ("publishable", "open_as_of")
    proj_map = {
        r[0]: (r[1], r[2])
        for r in con.execute(f"SELECT relationship_key, audience, assumed_open FROM ({proj_sql})").fetchall()
    }
    assert proj_map[k_int] == ("internal_evidence_only", False)
    assert proj_map[k_sec] == ("publishable", False)


def test_an_appointment_is_open_or_ended_and_a_later_job_keeps_it_current() -> None:
    """An appointment is not a one-day event, and an ended job never hides that a later one is open."""
    con = duckdb.connect()
    con.execute("""CREATE TABLE entity_identifiers AS SELECT * FROM (VALUES
        ('person', 'opm_plum_appointee', 'left', 'person:0000000000000001', NULL, NULL::DATE, NULL::DATE, 'publishable'),
        ('person', 'opm_plum_appointee', 'moved', 'person:0000000000000002', NULL, NULL::DATE, NULL::DATE, 'publishable'),
        ('organization', 'federal_agencies', 'epa', NULL, 'org:0000000000000001', NULL::DATE, NULL::DATE, 'publishable'))
        AS t(entity_kind, source_system, source_identifier, person_id, org_id, valid_from, valid_through, audience)""")
    con.execute("CREATE TABLE entity_redirects (superseded_id VARCHAR, current_id VARCHAR)")
    con.execute("""CREATE TABLE entity_judgements (entity_kind VARCHAR, left_source_system VARCHAR,
        left_source_identifier VARCHAR, right_source_system VARCHAR, right_source_identifier VARCHAR,
        judgement VARCHAR, retracted_at TIMESTAMP)""")
    con.execute("""CREATE TABLE people AS SELECT * FROM (VALUES
        ('person:0000000000000001', 'publishable'), ('person:0000000000000002', 'publishable')) AS t(person_id, audience)""")
    con.execute("CREATE TABLE organizations AS SELECT 'org:0000000000000001' AS org_id, 'publishable' AS audience")
    con.execute("""CREATE TABLE entity_relationships (
        relationship_id VARCHAR, relationship_key VARCHAR, relationship_type VARCHAR,
        subject_kind VARCHAR, subject_system VARCHAR, subject_identifier VARCHAR,
        object_kind VARCHAR, object_system VARCHAR, object_identifier VARCHAR,
        valid_from DATE, valid_through DATE, role_detail VARCHAR, asserted_by VARCHAR,
        audience VARCHAR, first_observed_on DATE, last_observed_on DATE,
        validity_basis VARCHAR, evidence_locator VARCHAR)""")
    for who, start, end in (
        ("left", "2019-01-19", "2025-01-24"),
        ("moved", "2025-01-20", "2025-07-31"), ("moved", "2025-02-09", None),
    ):
        key = relationship_key("opm_plum_appointee", who, "appointed_to", "federal_agencies", "epa")
        con.execute("INSERT INTO entity_relationships VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)", (
            relationship_id(key, "opm:plum-book", start), key, "appointed_to", "person", "opm_plum_appointee", who,
            "organization", "federal_agencies", "epa", start, end, "Title", "opm:plum-book", "publishable",
            start, end or "2026-12-24", "stated" if end else "snapshot", f"loc#{who}-{start}",
        ))
    projected = con.execute(f"""SELECT subject_identifier, valid_through, is_current, episode_count
        FROM ({_run_projection(con, "2026-12-26")}) ORDER BY 1""").fetchall()
    assert projected == [("left", date(2025, 1, 24), False, 1), ("moved", None, True, 2)]
    assert con.execute("""SELECT subject_identifier, valid_through, end_kind FROM relationship_episodes
        ORDER BY subject_identifier, valid_from""").fetchall() == [
        ("left", date(2025, 1, 24), "exact"), ("moved", date(2025, 7, 31), "exact"), ("moved", None, "open_as_of"),
    ]
