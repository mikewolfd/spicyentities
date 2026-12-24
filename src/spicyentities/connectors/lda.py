"""Senate LDA lobbying connector implementing the Ratified ADJUDICATION D8 Amendment (Wave 2A).

Unlocks the ~907K dated LDA relationship episodes (``lobbies_for``, ``lobbyist_at``,
``lobbied_for``, ``affiliated_organization``, ``foreign_entity_interest``) under strict
fail-closed identity, collision, solo-lobbyist, corroboration, and date-hygiene guards:

1. **5-condition Senate-era corporate ``lda_registrant`` admission filter:**
   - (a) Non-colliding: statically excludes the 4 confirmed House-era colliding IDs
     (8 ``lda_registrant`` IDs from ``ss-cx8b``) PLUS a dynamic SQL window check
     (``COUNT(DISTINCT registrant_id) OVER (PARTITION BY house_registrant_id) = 1``).
   - (b) Non-blank legal name & valid ``lda-registrant-id`` RefSpec grammar.
   - (c) Not a solo-lobbyist individual: matches ``lobbying_profiles.py``
     ``lp_person_registrants`` token-set check AND natural-person heuristics without
     corporate suffix -> routed to ``review_queue`` (``lda-registrant-solo-person-held``,
     ``disposition="held"``), NEVER minted as ``org:``.
   - (d) Positive corporate/institutional evidence (corporate suffix OR ``>= 2`` distinct
     registered ``lda_lobbyist`` IDs OR corroborated external ``org:``).
   - (e) Prefer attaching ``lda_registrant`` onto an existing spine ``org:`` via ``id_claim``
     over minting a duplicate ``entity_obs``.
2. **Corroborated ``lda_client`` resolution + deterministic Tier-2 ``ref_org``:**
   - Self-filers (``client_self_select = TRUE`` + matching normalized name + admitted
     corporate registrant, with no prior negative) -> ``E2`` ``lda-self-filer@1`` judgement
     and ``id_claim`` attaching ``lda_client`` to the registrant's ``org:``.
   - External-corroborated ``lda_client -> org:`` ONLY via non-LDA external corroboration
     (explicitly forbidding standalone ``name``, ``state``, ``address``, ``network``,
     ``connected_component``, and ``ein`` merges — Kill #5).
   - Clean non-self-filer, non-individual uncorroborated clients with a valid filing on an
     admitted registrant -> deterministic 1:1 Tier-2 ``ref_org:<16-hex>``
     (``mint_tier="tier2_ref"``, ``role_or_kind="lobbying_client"``, ZERO cross-client merges).
3. **Exact future-date termination typo clamp:**
   - Any ``valid_through > make_date(year(as_of) + 1, 12, 31)`` (catching all 7 RL0 rows such
     as ``3014-06-30``) is clamped to ``GREATEST(valid_from, COALESCE(last_observed_on, valid_from))``,
     preserves ``raw_termination_date`` and ``clamped_reason`` in the ``evidence_locator`` JSON
     fragment, and emits a closed ``review_queue`` audit row
     (``category="lda-termination-future-typo"``, ``ruling="e3-s4-future-typo-clamped"``).
4. **Salvaged ``filing_evidence`` (``1a8e727`` / ``e5cba34``) SQL invariants:**
   - ``verify_filing_inputs``, ``check_filing_episode_pins``, ``prepare_filing_evidence``, and
     ``trace_filing_observations`` enforce single-generation filing verification, unique
     ``(filing_uuid, entry_index, relationship_type)`` keying, retention of client episode dates
     alongside filing quarter spans, and exact ``episode_overlap`` classification under bounded
     DuckDB execution (``memory_limit='2GB'``, ``threads=3``, ``preserve_insertion_order=false``).
"""

from __future__ import annotations

import json
from collections.abc import Mapping
from dataclasses import dataclass, field
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any

import duckdb
import pyarrow as pa
import pyarrow.dataset as ds

from spicyentities import relationships
from spicyentities.bundles import load_pins
from spicyentities.connector_spec import (
    ENTITY_OBS_SCHEMA,
    ID_CLAIM_SCHEMA,
    JUDGEMENT_OR_QUEUE_SCHEMA,
    LABEL_CLAIM_SCHEMA,
    REL_CLAIM_SCHEMA,
    ConnectorContext,
    ConnectorInputPin,
    ConnectorOutput,
    ExportTier,
    MintTier,
    RawVisualReviewRef,
    StatutoryWallAttestation,
    validate_arrow_table_schema,
    verify_input_pin,
)
from spicyentities.guards import (
    LOBBYING_DISALLOWED_MERGE_BASES,
    SELF_FILER_EVIDENCE_GRADE,
)
from spicyentities.ledger import mint_reference_id
from spicyentities.names import normalized_sql

# ---------------------------------------------------------------------------
# Ratified ADJUDICATION D8 Amendment Constants & Hard Exclusion Sets
# ---------------------------------------------------------------------------

DUCKDB_LIMITS_SQL = (
    "SET memory_limit = '900MB'; "
    "SET threads = 2; "
    "SET preserve_insertion_order = false; "
    "SET TimeZone = 'UTC';"
)

# Exact 4 colliding House-era IDs (8 lda_registrant IDs from ss-cx8b) — PERMANENTLY EXCLUDED.
EXCLUDED_HOUSE_COLLISION_IDS: frozenset[str] = frozenset({
    "37155",
    "39431",
    "39636",
    "40030",
})
EXCLUDED_LDA_REGISTRANT_IDS: frozenset[str] = frozenset({
    "21596",      # house 37155: KSCW, INC.
    "289911",     # house 37155: ADVANCED NAVIGATION & POSITIONING CORP
    "320452",     # house 39431: CATHERINE R.NOLAN LLC
    "84217",      # house 39431: CARD & ASSOCIATES, LLC
    "324332",     # house 39636: UNIVERSITY OF MASSACHUSETTS
    "39440",      # house 39636: UNIVERSITY OF MASSACHUSETTS AMHERST
    "400305429",  # house 40030: MANZANO STRATEGIES LLC BUSINESS DEVELOPMENT UNIT
    "400306433",  # house 40030: BRUCE W. DONISTHORPE
})

LDA_REGISTRANT_ID_PATTERN = r"^[A-Za-z0-9][A-Za-z0-9_-]{0,63}$"
LDA_CLIENT_ID_PATTERN = r"^[A-Za-z0-9][A-Za-z0-9_-]{0,63}$"
LDA_LOBBYIST_ID_PATTERN = r"^[1-9][0-9]{0,9}$"

LDA_RELATIONSHIP_TYPES: tuple[str, ...] = (
    "lobbies_for",
    "lobbyist_at",
    "lobbied_for",
    "affiliated_organization",
    "foreign_entity_interest",
)
LDA_ASSERTERS: tuple[str, ...] = (
    "lda:filing",
    "lda:filing-lobbyists",
    "lda:affiliated-organizations",
    "lda:foreign-entities",
)

# Strict legal-entity suffixes capable of turning a personal-prefixed or ", ESQ." name into a legal entity
# (e.g. "MR. DON B. MILLER, PC", "MR. RALPH E. BURNS, JR., PA"). Generic business nouns such as "advisors"
# or "consulting" do NOT override MR./MRS./MS./MISS or ", ESQ." solo-person detection.
STRICT_LEGAL_ENTITY_TOKENS: tuple[str, ...] = (
    "llc", "llp", "lp", "pllp", "plc", "pllc", "pc", "pa", "lpa", "lc", "pbc",
    "inc", "incorporated", "corp", "corporation", "ltd", "limited",
    "ag", "gmbh", "sarl", "sas", "srl", "sezc",
)
STRICT_LEGAL_ENTITY_REGEX = (
    r"(?:^| )(?:"
    + "|".join(STRICT_LEGAL_ENTITY_TOKENS)
    + r"|l l c|l l p|p l l p|p l l c|p l c|p c|p a|l p a|l c|p b c|n a|s a|s l|b v|n v|a s)(?:$| )"
)

# Ratified positive corporate/institutional vocabulary (§1.1 condition d + standard legal expansions).
CORPORATE_INSTITUTIONAL_TOKENS: tuple[str, ...] = (
    "llc", "llp", "lp", "pllp", "plc", "pllc", "pc", "pa", "lpa", "lc", "pbc",
    "inc", "incorporated", "corp", "corporation", "ltd", "limited",
    "ag", "gmbh", "sarl", "sas", "srl", "sezc",
    "group", "partners", "partnership", "associates", "assoc",
    "strategies", "advisors", "counsel", "consulting", "foundation", "association", "assn",
    "coalition", "council", "institute", "inst", "federation", "society", "union", "chamber",
    "alliance", "network", "committee", "board", "university", "college", "hospital", "system",
    "health", "bank", "trust", "fund", "company", "co", "cooperative", "coop",
)
CORPORATE_SUFFIX_REGEX = (
    r"(?:^| )(?:"
    + "|".join(CORPORATE_INSTITUTIONAL_TOKENS)
    + r"|l l c|l l p|p l l p|p l l c|p l c|p c|p a|l p a|l c|p b c|n a|law firm|law offices?)(?:$| )"
)

# Strict personal markers (MR./MRS./MS./MISS prefix or trailing ", ESQ." / ", ESQUIRE"):
# overridden ONLY by STRICT_LEGAL_ENTITY_REGEX on the parenthetical-stripped name (never by
# generic words like "advisors"/"consulting" or "(ON BEHALF OF ...)").
NATURAL_PERSON_STRICT_PREFIX_REGEX = r"(?i)^(?:mr|mrs|ms|miss)\.?\s+"
NATURAL_PERSON_TRAILING_ESQ_REGEX = r"(?i),\s*(?:esq\.?|esquire)\s*$"

# Contextual title honorifics: require trailing period for short abbreviations (so "GEN X ENERGY",
# "GEN DIGITAL", "HON INDUSTRIES", "DR JOHNSON LUMBER" are never misclassified) and exclude
# "REPRESENTATIVE OF ..." plus corporate industry nouns.
NATURAL_PERSON_HONORIFIC_REGEX = (
    r"(?i)^(?:(?:dr|hon|sen|rep|amb|gen|col|capt|prof)\.\s+|"
    r"(?:honorable|senator|ambassador|representative)\s+)"
)
NATURAL_PERSON_HONORIFIC_EXCLUSION_REGEX = (
    r"(?i)(?:^representative\s+of\b|"
    r"\b(?:industries|digital|energy|lumber|pepper|motors|electric|dynamics|mills|foods|pharma|"
    r"pharmaceuticals|laboratories|labs|manufacturing|trade|industry|communications|media|"
    r"technologies|technology|services|solutions|enterprises|holdings|ventures|capital|financial|"
    r"insurance|resources|development|realty|properties|airlines|railroad|steel|chemical|chemicals|"
    r"petroleum|oil|gas|power|mining|construction|engineering|electronics|semiconductor|software|"
    r"networks|telecommunications|studios|records|publishing|press|news|broadcasting|bank|trust|"
    r"fund|company|co\.?)\b)"
)

# Natural-person "LAST, FIRST [M.] [JR/SR]" heuristic (applied ONLY when NO corporate/institutional
# suffix is present and excluding geographic/government/corporate tails and leading "THE ").
NATURAL_PERSON_LAST_FIRST_REGEX = (
    r"^[A-Za-z][A-Za-z'.-]*(?:\s+[A-Za-z][A-Za-z'.-]*)?,"
    r"\s*[A-Za-z][A-Za-z'.-]*(?:\s+[A-Za-z][A-Za-z'.-]*){0,2}$"
)
NATURAL_PERSON_COMMA_EXCLUSION_REGEX = (
    r"(?i)(?:&|\band\b|^the\s+|"
    r",\s*(?:the|etc|acb|fcb|fsb|n\.?a\.?|in\.?c\.?|p\.?c\.?|p\.?a\.?|l\.?l\.?c\.?|l\.?c\.?c\.?|l\.?l\.?p\.?|"
    r"p\.?l\.?l\.?p\.?|p\.?l\.?c\.?|p\.?b\.?c\.?|l\.?p\.?a\.?|l\.?p\.?|l\.?c\.?|l\.?n\.?c\.?|l\.?l\.?l\.?|l\.?l\.?x\.?|"
    r"a\.?\s*s\.?|s\.?\s*l\.?|s\.?l\.?u\.?|s\.?\s*a\.?|s\.?a\.?s\.?|s\.?r\.?l\.?|s\.?r\.?o\.?|s\.?p\.?c\.?|s\.?c\.?a\.?|"
    r"s\.?e\.?|s\.?e\.?z\.?c\.?|gmbh|a\.?g\.?|b\.?v\.?|n\.?v\.?|"
    r"usa|u\.s\.a\.|us|u\.s\.|uk|u\.k\.|canada|mexico|america|north\s+america|"
    r"international|intl\.?|global|worldwide|americas|europe|asia|sociedad\b)\.?$|"
    r"\b(?:n\.?a\.?|p\.?c\.?|p\.?a\.?|l\.?l\.?c\.?|l\.?c\.?c\.?|l\.?l\.?p\.?|p\.?l\.?l\.?p\.?|p\.?l\.?c\.?|p\.?b\.?c\.?|"
    r"l\.?p\.?a\.?|l\.?p\.?|l\.?c\.?|inc\.?|corp\.?|ltd\.?|intl\.?|s\.?a\.?|a\.?g\.?|n\.?v\.?|b\.?v\.?|gmbh|sezc|sociedad|"
    r"county|country|city|town|village|parish|borough|township|municipality|municipal|district|authority|commission|"
    r"department|state|commonwealth|territory|port|airport|metro|metropolitan|transit|water|sewer|housing|redevelopment|"
    r"law\s+firm|law\s+offices?|laboratories|laboratoris|labs|industries|technologies|technology|solutions|services|"
    r"enterprises|enterprise|holdings|corporation|national|american|federal|united|global|international|grid|energy|"
    r"power|communications|media|airlines|air|motors|electric|systems|publishing|contractor|telco|goodwill|chapter|"
    r"pharmaceuticals|biosciences|therapeutics|diagnostics|medical|surgical|clinic|center|centre|church|ministries|"
    r"school|academy|museum|library|symphony|opera|zoo|aquarium|club|league|conference|congress|guild|corps|bureau|"
    r"agency|office|embassy|consulate|ministry|government|republic|kingdom|province|prefecture|region|tribe|nation|"
    r"band|pueblo|rancheria|indian|native|defense)\b)"
)
NATURAL_PERSON_US_STATE_TAIL_REGEX = (
    r"(?i)(?:,\s*|\s+)(?:AL|AK|AZ|AR|CA|CO|CT|DE|DC|FL|GA|HI|ID|IL|IN|IA|KS|KY|LA|ME|MD|MA|MI|MN|MS|MO|MT|NE|NV|NH|NJ|"
    r"NM|NY|NC|ND|OH|OK|OR|PA|RI|SC|SD|TN|TX|UT|VT|VA|WA|WV|WI|WY|PR|VI|GU|AS|MP)\.?\s*$|"
    r"(?i),\s*(?:alabama|alaska|arizona|arkansas|california|colorado|connecticut|delaware|florida|georgia|hawaii|idaho|"
    r"illinois|indiana|iowa|kansas|kentucky|louisiana|maine|maryland|massachusetts|michigan|minnesota|mississippi|"
    r"missouri|montana|nebraska|nevada|new\s+hampshire|new\s+jersey|new\s+mexico|new\s+york|north\s+carolina|"
    r"north\s+dakota|ohio|oklahoma|oregon|pennsylvania|rhode\s+island|south\s+carolina|south\s+dakota|tennessee|texas|"
    r"utah|vermont|virginia|washington|west\s+virginia|wisconsin|wyoming|puerto\s+rico)\.?\s*$"
)

# Method versions, actors, and review-queue categories/rulings.
LDA_CONNECTOR_ACTOR = "connector:lda-lobbying"
SELF_FILER_METHOD_VERSION = "lda-self-filer@1"
CORP_REGISTRANT_METHOD_VERSION = "lda-corp-registrant-d8@v1"
EXTERNAL_CORROB_METHOD_VERSION = "lda-external-corrob@v1"
FUTURE_CLAMP_METHOD_VERSION = "lda-termination-clamp@v1"

CATEGORY_HOUSE_COLLISION = "lda-registrant-house-collision-held"
RULING_HOUSE_COLLISION = "lda-registrant-house-collision-held"
CATEGORY_SOLO_PERSON = "lda-registrant-solo-person-held"
RULING_SOLO_PERSON = "lda-registrant-solo-person-held"
CATEGORY_FUTURE_TYPO = "lda-termination-future-typo"
RULING_FUTURE_TYPO = "e3-s4-future-typo-clamped"

FUTURE_CLAMP_REASON = "future_typo_gt_as_of_plus_1y"

# Verified SHA-256 of P4/raw/spicyregs-parquet-20261204/lobbying_registrants.parquet.
DEFAULT_LDA_REGISTRANTS_VISUAL_SHA256 = (
    "caf3c88ebbc72ac927f391297ed3ada925139d4147f0545ecdb02d0482b6fdcf"
)

# Salvaged filing_evidence.py (1a8e727 / e5cba34) constants.
FILING_EVIDENCE_VERSION = "filing-evidence@2"
FILING_EVIDENCE_TABLES: tuple[str, ...] = (
    "lobbying_filings",
    "lobbying_affiliated_organizations",
    "lobbying_foreign_entities",
)

# Non-LDA systems forbidden as external corroboration targets.
_DISALLOWED_EXTERNAL_TARGET_SYSTEMS: frozenset[str] = frozenset({
    "lda_registrant",
    "lda_client",
    "ein",
    "org_mention",
    "person_mention",
})


def _sql_quote(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def _sql_in(values: Any) -> str:
    return ", ".join(_sql_quote(str(v)) for v in values)


def _natural_person_sql(name_col: str, norm_col: str) -> str:
    """Return a DuckDB boolean SQL expression detecting natural-person registrant/client names."""
    bare_norm = normalized_sql(f"regexp_replace(COALESCE({name_col}, ''), '\\([^)]*\\)', ' ', 'g')")
    return f"""(
        {name_col} IS NOT NULL
        AND (
            (
                (regexp_matches({name_col}, {_sql_quote(NATURAL_PERSON_STRICT_PREFIX_REGEX)})
                 OR regexp_matches({name_col}, {_sql_quote(NATURAL_PERSON_TRAILING_ESQ_REGEX)}))
                AND NOT regexp_matches({bare_norm}, {_sql_quote(STRICT_LEGAL_ENTITY_REGEX)})
            )
            OR (
                regexp_matches({name_col}, {_sql_quote(NATURAL_PERSON_HONORIFIC_REGEX)})
                AND NOT regexp_matches({bare_norm}, {_sql_quote(CORPORATE_SUFFIX_REGEX)})
                AND NOT regexp_matches({name_col}, {_sql_quote(NATURAL_PERSON_HONORIFIC_EXCLUSION_REGEX)})
            )
            OR (
                NOT regexp_matches({norm_col}, {_sql_quote(CORPORATE_SUFFIX_REGEX)})
                AND regexp_matches({name_col}, {_sql_quote(NATURAL_PERSON_LAST_FIRST_REGEX)})
                AND NOT regexp_matches({name_col}, {_sql_quote(NATURAL_PERSON_COMMA_EXCLUSION_REGEX)})
                AND NOT regexp_matches({name_col}, {_sql_quote(NATURAL_PERSON_US_STATE_TAIL_REGEX)})
            )
        )
    )"""


def _register_parquet_safe(con: duckdb.DuckDBPyConnection, view_name: str, path: Path) -> None:
    """Register a Parquet file without triggering DuckDB glob expansion on metacharacters."""
    raw = str(path)
    if any(ch in raw for ch in "*?[]"):
        con.register(view_name, ds.dataset(path, format="parquet"))
    else:
        con.register(view_name, con.read_parquet(raw))


def _cast_to_schema(table: pa.Table, schema: pa.Schema, *, label: str) -> pa.Table:
    """Select exact column order, cast to target Arrow schema, and fail-closed validate."""
    if table.num_rows == 0:
        out = schema.empty_table()
    else:
        out = table.select(schema.names).cast(schema)
    validate_arrow_table_schema(out, schema, label=label)
    return out


def tier2_client_ref_id(client_id: str) -> str:
    """Return the deterministic Tier-2 ``ref_org:<16-hex>`` ID for an uncorroborated ``lda_client``."""
    return mint_reference_id("organization", "lda_client", client_id)


def future_typo_cutoff(as_of: date) -> date:
    """Return the inclusive upper bound ``DATE(year(as_of) + 1, 12, 31)`` for valid LDA terminations."""
    return date(as_of.year + 1, 12, 31)


def _default_attestation() -> StatutoryWallAttestation:
    return StatutoryWallAttestation(
        excludes_52_usc_30111_a_4=True,
        excludes_5_usc_13107=True,
        excludes_daniel_anderl_pii=True,
        ein_never_merge_key=True,
        private_individuals_internal=True,
        notes=(
            "Senate LDA statutory filings (2 U.S.C. 1601 et seq.); zero FEC contribution or "
            "financial-disclosure reads; EIN never used as a merge key; solo-lobbyist individuals "
            "held out of organization minting."
        ),
    )


def _default_visual_review() -> RawVisualReviewRef:
    return RawVisualReviewRef(
        ticket_id="ss-cx8b",
        review_doc_path="acquisitions/P4/VISUAL-REVIEW.md",
        original_path="acquisitions/P4/raw/spicyregs-parquet-20261204/lobbying_registrants.parquet",
        original_sha256=DEFAULT_LDA_REGISTRANTS_VISUAL_SHA256,
        locator_or_page="lobbying_registrants.parquet rows 310472, 3355, 21596, 289911, 400411945",
        viewed_image_path="acquisitions/P4/raw/upstream-spotchecks-20261204/lda-registrant-21596.json",
        sample_limits=(
            "Spot-checked 6 registrant and 4 client raw rows against lda.gov/api/v1/registrants "
            "plus full-table collision & date-range scans confirming 4 colliding House IDs "
            "(8 registrants) and 7 future termination_date typos."
        ),
        disposition="corrected",
    )


# ---------------------------------------------------------------------------
# Salvaged filing_evidence.py (1a8e727 / e5cba34) SQL Invariants Helper
# ---------------------------------------------------------------------------


def verify_filing_inputs(
    con: duckdb.DuckDBPyConnection,
    raw: Path,
    *,
    expected_index_sha256: str | None = None,
) -> dict[str, Any]:
    """Verify single-generation pinned LDA filing tables and register views glob-safely.

    Salvaged from ``filing_evidence.py`` (``1a8e727`` / ``e5cba34``): enforces a single
    ``generation_prefix`` across ``lobbying_filings``, ``lobbying_affiliated_organizations``,
    and ``lobbying_foreign_entities`` via ``relationships.verify_receipts`` and returns
    ``source_available_on = max(fetched_at[:10])``.
    """
    con.execute(DUCKDB_LIMITS_SQL)
    receipts_file = Path(raw) / "receipts.jsonl"
    rows = [
        json.loads(line)
        for line in receipts_file.read_text(encoding="utf-8").splitlines()
        if line.strip()
    ]
    receipts = [r for r in rows if Path(r["file"]).stem in FILING_EVIDENCE_TABLES]
    relationships.check_receipts(receipts)
    index = (
        expected_index_sha256
        if expected_index_sha256 is not None
        else relationships.pinned_publication_index_sha256(load_pins())
    )
    paths, sha = relationships.verify_receipts(Path(raw), receipts, expected_index_sha256=index)
    versions = {r["generation_prefix"] for r in receipts}
    if set(paths) != set(FILING_EVIDENCE_TABLES) or len(versions) != 1:
        raise ValueError("mixed_release: filing tables")
    for name, path in paths.items():
        _register_parquet_safe(con, name, Path(path))
    return {
        "generation_prefix": versions.pop(),
        "index_sha256": index,
        "filing_inputs": sha,
        "source_available_on": max(str(row["fetched_at"])[:10] for row in receipts),
    }


def check_filing_episode_pins(con: duckdb.DuckDBPyConnection, hashes: Mapping[str, str]) -> None:
    """Verify non-constructed LDA episodes bind the exact verified filing generation digests."""
    predicates = {
        "lobbies_for": "lobbying_filings",
        "affiliated_organization": "lobbying_affiliated_organizations",
        "foreign_entity_interest": "lobbying_foreign_entities",
    }
    for role, table in predicates.items():
        prefix = f"spicy-regs:{table}@sha256:{hashes[table]}#"
        bad = con.execute(
            """
            SELECT count(*) FROM episodes WHERE relationship_type = ?
              AND asserted_by IS DISTINCT FROM 'seed:constructed'
              AND NOT coalesce(starts_with(evidence_locator, ?), false)
            """,
            [role, prefix],
        ).fetchone()[0]
        if bad:
            raise ValueError(f"mixed_release: {role} evidence_locator")


def prepare_filing_evidence(con: duckdb.DuckDBPyConnection, generation: str) -> None:
    """Materialize filing-level interest evidence and ``episode_overlap`` tables on ``con``.

    Salvaged from ``filing_evidence.py`` (``1a8e727`` & ``e5cba34``):
    - Enforces bounded DuckDB limits (``memory_limit='2GB'``, ``threads=3``,
      ``preserve_insertion_order=false``).
    - Enforces unique ``(filing_uuid, entry_index, relationship_type)`` across
      ``affiliated_organization`` and ``foreign_entity_interest`` entries.
    - Retains both filing quarter span (``valid_from``, ``valid_through``) AND client episode
      dates (``client_valid_from``, ``client_valid_through``).
    - Classifies ``episode_overlap`` / ``period_status`` strictly into
      ``missing_key``, ``undecidable``, ``disjoint``, ``single_overlap``, or ``multiple_overlaps``.
    """
    con.execute(DUCKDB_LIMITS_SQL)
    con.execute("""
    CREATE OR REPLACE TEMP TABLE client_episodes AS
      SELECT relationship_id, subject_identifier AS registrant_id, object_identifier AS client_id,
             valid_from, valid_through, asserted_by, observation_count, evidence_locator,
             asserted_by = 'seed:constructed' AS constructed
      FROM episodes
      WHERE relationship_type = 'lobbies_for'
        AND subject_system = 'lda_registrant'
        AND object_system = 'lda_client';

    CREATE OR REPLACE TEMP TABLE interests AS
      SELECT relationship_id, relationship_key, relationship_type, subject_identifier AS client_id,
             object_identifier AS mention_identifier, valid_from, valid_through, evidence_locator
      FROM episodes
      WHERE subject_system = 'lda_client'
        AND object_system = 'org_mention'
        AND relationship_type IN ('affiliated_organization', 'foreign_entity_interest');

    CREATE OR REPLACE TEMP TABLE episode_overlap AS
    WITH possible AS (
      SELECT i.relationship_id, c.relationship_id AS episode,
             CASE WHEN c.valid_from > i.valid_through OR c.valid_through < i.valid_from THEN 'disjoint'
                  WHEN c.valid_from IS NULL OR c.valid_through IS NULL
                       OR i.valid_from IS NULL OR i.valid_through IS NULL THEN 'undecidable'
                  ELSE 'bounded' END AS kind
      FROM interests i
      LEFT JOIN client_episodes c ON i.client_id = c.client_id AND NOT c.constructed
    )
    SELECT relationship_id,
           count(episode) AS known_episodes,
           countif(kind = 'bounded') AS period_hits,
           CASE WHEN count(episode) = 0 THEN 'missing_key'
                WHEN countif(kind = 'undecidable') > 0 THEN 'undecidable'
                WHEN countif(kind = 'bounded') = 0 THEN 'disjoint'
                WHEN countif(kind = 'bounded') = 1 THEN 'single_overlap'
                ELSE 'multiple_overlaps' END AS period_status
    FROM possible
    GROUP BY relationship_id;
    """)

    filing_cols = {row[0] for row in con.execute("DESCRIBE lobbying_filings").fetchall()}
    predecessor = "f.supersedes_filing_uuid" if "supersedes_filing_uuid" in filing_cols else "NULL::VARCHAR"
    start = " ".join(f"WHEN '{p}' THEN {a}" for p, (a, _) in relationships._PERIODS.items())
    end = " ".join(f"WHEN '{p}' THEN {b}" for p, (_, b) in relationships._PERIODS.items())

    con.execute(f"""
    CREATE OR REPLACE TEMP TABLE entries AS
      SELECT filing_uuid,
             affiliated_organization_index AS entry_index,
             'affiliated_organization' AS relationship_type,
             'lobbying_affiliated_organizations' AS source_table,
             name,
             source_sha256,
             NULL AS ownership_percentage
      FROM lobbying_affiliated_organizations
      UNION ALL
      SELECT filing_uuid,
             foreign_entity_index AS entry_index,
             'foreign_entity_interest' AS relationship_type,
             'lobbying_foreign_entities' AS source_table,
             name,
             source_sha256,
             ownership_percentage
      FROM lobbying_foreign_entities;
    CREATE UNIQUE INDEX entry_key ON entries(filing_uuid, entry_index, relationship_type);

    CREATE OR REPLACE TEMP TABLE headers AS
    SELECT f.filing_uuid, registrant_id, client_id, filing_type, filing_year, filing_period,
           dt_posted::VARCHAR AS dt_posted, source_sha256, {predecessor} AS supersedes_filing_uuid,
           filing_type IN ('RR', 'RA') AS registration,
           filing_type_display ILIKE '%amendment%' AS amended,
           filing_year * 4 + (CASE filing_period {start} END) - 1 AS q_from,
           filing_year * 4 + (CASE filing_period {end} END) - 1 AS q_to
    FROM lobbying_filings f
    SEMI JOIN (
      SELECT DISTINCT registrant_id, client_id
      FROM lobbying_filings
      SEMI JOIN entries USING (filing_uuid)
    ) USING (registrant_id, client_id);
    CREATE UNIQUE INDEX header_key ON headers(filing_uuid);

    CREATE OR REPLACE TEMP TABLE revisions AS
      SELECT a.supersedes_filing_uuid AS predecessor,
             a.filing_uuid AS successor,
             coalesce(
               a.amended AND a.filing_uuid <> b.filing_uuid AND a.registration = b.registration
               AND a.registrant_id = b.registrant_id AND a.client_id = b.client_id
               AND a.filing_period = b.filing_period AND a.filing_year = b.filing_year
               AND a.dt_posted::TIMESTAMPTZ > b.dt_posted::TIMESTAMPTZ,
               false
             ) AS verified
      FROM headers a
      LEFT JOIN headers b ON a.supersedes_filing_uuid = b.filing_uuid
      WHERE a.supersedes_filing_uuid IS NOT NULL;
    CREATE UNIQUE INDEX one_successor ON revisions(predecessor);

    CREATE OR REPLACE TEMP TABLE occurrences AS
    WITH versions AS (
      SELECT *,
             bool_or(amended) OVER (
               PARTITION BY registrant_id, client_id, registration,
                 IF(registration, NULL, filing_year),
                 IF(registration, NULL, filing_period)
             ) AS possible_amendment
      FROM headers
    )
    SELECT e.*,
           f.registrant_id,
           f.client_id,
           f.supersedes_filing_uuid,
           r.successor AS superseded_by,
           f.filing_type,
           f.filing_year,
           f.filing_period,
           f.dt_posted,
           {relationships._Q_START} AS valid_from,
           {relationships._Q_END} AS valid_through,
           {normalized_sql('e.name')} AS normalized_text,
           CASE WHEN {normalized_sql('e.name')} = '' THEN NULL
                WHEN e.relationship_type = 'affiliated_organization'
                  THEN {relationships._mention('lda-affiliated-org', normalized_sql('e.name'))}
                ELSE {relationships._mention('lda-foreign-entity', normalized_sql('e.name'))}
           END AS mention_identifier,
           CASE WHEN f.filing_uuid IS NULL THEN 'missing_header'
                WHEN r.successor IS NOT NULL THEN 'superseded'
                WHEN f.amended THEN 'amendment'
                WHEN f.possible_amendment OR f.amended IS NULL THEN 'possible_supersession'
                ELSE 'uncontested' END AS amendment_status,
           f.source_sha256 AS header_sha256
    FROM entries e
    LEFT JOIN versions f USING (filing_uuid)
    LEFT JOIN revisions r ON e.filing_uuid = r.predecessor;
    """)

    if con.execute("SELECT count(*) FROM revisions WHERE NOT verified").fetchone()[0]:
        raise ValueError("Invalid supersession across parties, periods or filings")
    if con.execute("""
      SELECT count(*) FROM occurrences
      WHERE entry_index IS NULL OR entry_index < 0 OR filing_uuid IS NULL
         OR NOT coalesce(regexp_full_match(source_sha256, 'sha256:[0-9a-f]{64}'), false)
         OR (amendment_status <> 'missing_header' AND source_sha256 IS DISTINCT FROM header_sha256)
    """).fetchone()[0]:
        raise ValueError("Invalid filing entry or inconsistent source_sha256")

    con.execute(
        """
        CREATE OR REPLACE TEMP TABLE filing_observations AS
        WITH scoped AS (
          SELECT e.*, i.relationship_key, i.relationship_id, i.evidence_locator,
             countif(c.relationship_id IS NOT NULL AND c.valid_from <= e.valid_through AND c.valid_through >= e.valid_from)
               AS hits,
             countif(c.relationship_id IS NOT NULL AND (c.valid_from IS NULL OR c.valid_through IS NULL)
               AND NOT coalesce(c.valid_from > e.valid_through OR c.valid_through < e.valid_from, false)) AS uncertain,
             min(c.relationship_id) FILTER (c.valid_from <= e.valid_through AND c.valid_through >= e.valid_from) AS candidate,
             min(c.valid_from) FILTER (c.valid_from <= e.valid_through AND c.valid_through >= e.valid_from) AS client_start,
             max(c.valid_through) FILTER (c.valid_from <= e.valid_through AND c.valid_through >= e.valid_from) AS client_end,
             count(c.relationship_id) AS scoped_episodes
          FROM occurrences e
          LEFT JOIN interests i
            ON e.client_id = i.client_id
           AND e.mention_identifier = i.mention_identifier
           AND e.relationship_type = i.relationship_type
           AND e.valid_from >= i.valid_from
           AND e.valid_through <= i.valid_through
          LEFT JOIN client_episodes c
            ON NOT c.constructed
           AND e.registrant_id = c.registrant_id
           AND e.client_id = c.client_id
          GROUP BY ALL
        )
        SELECT * EXCLUDE (hits, uncertain, candidate, scoped_episodes, client_start, client_end),
          IF(hits = 1 AND uncertain = 0, client_start, NULL) AS client_valid_from,
          IF(hits = 1 AND uncertain = 0, client_end, NULL) AS client_valid_through,
          ? AS filing_release,
          CASE WHEN valid_from IS NULL OR valid_through IS NULL OR uncertain > 0 THEN 'undecidable'
               WHEN scoped_episodes = 0 THEN 'missing_key'
               WHEN hits = 0 THEN 'disjoint'
               WHEN hits = 1 THEN 'single_overlap'
               ELSE 'multiple_overlaps' END AS period_status,
          IF(hits = 1 AND uncertain = 0, candidate, NULL) AS client_relationship_id,
          relationship_id IS NOT NULL AND header_sha256 = source_sha256 AND registrant_id IS NOT NULL AS exact_witness
        FROM scoped
        """,
        [generation],
    )
    con.execute("""
    CREATE UNIQUE INDEX unique_observation ON filing_observations(filing_uuid, entry_index, relationship_type);
    CREATE OR REPLACE TEMP TABLE interest_coverage AS
    SELECT i.*,
           o.known_episodes,
           o.period_hits,
           o.period_status,
           countif(f.exact_witness) AS exact_entries,
           countif(f.exact_witness AND f.period_status = 'single_overlap'
                   AND f.amendment_status = 'uncontested') AS uncontested_entries
    FROM interests i
    JOIN episode_overlap o USING (relationship_id)
    LEFT JOIN filing_observations f USING (relationship_id)
    GROUP BY ALL
    """)


def trace_filing_observations(
    con: duckdb.DuckDBPyConnection,
    *,
    filing_uuid: str | None = None,
    registrant_id: str | None = None,
    client_id: str | None = None,
    mention_identifier: str | None = None,
) -> list[dict[str, Any]]:
    """Reopen filing observations by ``filing_uuid``, scoped ``(registrant_id, client_id)``, or ``mention_identifier``."""
    if bool(registrant_id) != bool(client_id) or not (filing_uuid or registrant_id or mention_identifier):
        raise ValueError("Supply a filing_uuid, both registrant_id and client_id, or mention_identifier")
    filters = {
        "filing_uuid": filing_uuid,
        "registrant_id": registrant_id,
        "client_id": client_id,
        "mention_identifier": mention_identifier,
    }
    active = {k: v for k, v in filters.items() if v is not None}
    cur = con.execute(
        "SELECT * FROM filing_observations WHERE "
        + " AND ".join(f"{k} = ?" for k in active)
        + " ORDER BY filing_uuid, relationship_type, entry_index",
        list(active.values()),
    )
    names = [d[0] for d in cur.description]
    return [dict(zip(names, row, strict=True)) for row in cur.fetchall()]


# ---------------------------------------------------------------------------
# Internal Base / Optional Pin Registration Helpers
# ---------------------------------------------------------------------------


def _register_optional_base_tables(
    con: duckdb.DuckDBPyConnection,
    base_tables: Mapping[str, Path],
) -> None:
    """Register base spine tables if present, else typed empty views so SQL stays uniform."""
    orgs_path = base_tables.get("linked/organizations")
    if orgs_path is not None and Path(orgs_path).is_file():
        _register_parquet_safe(con, "base_orgs", Path(orgs_path))
    else:
        con.execute(
            "CREATE TEMP VIEW base_orgs AS "
            "SELECT CAST(NULL AS VARCHAR) AS org_id, CAST(NULL AS VARCHAR) AS canonical_name, "
            "CAST(NULL AS VARCHAR) AS org_kind, CAST(NULL AS VARCHAR) AS status, "
            "CAST(NULL AS VARCHAR) AS audience WHERE FALSE"
        )

    ids_path = base_tables.get("linked/entity-identifiers")
    if ids_path is not None and Path(ids_path).is_file():
        _register_parquet_safe(con, "base_ids", Path(ids_path))
    else:
        con.execute(
            "CREATE TEMP VIEW base_ids AS "
            "SELECT CAST(NULL AS VARCHAR) AS entity_kind, CAST(NULL AS VARCHAR) AS source_system, "
            "CAST(NULL AS VARCHAR) AS source_identifier, CAST(NULL AS VARCHAR) AS person_id, "
            "CAST(NULL AS VARCHAR) AS org_id, CAST(NULL AS BOOLEAN) AS is_primary, "
            "CAST(NULL AS DATE) AS valid_from, CAST(NULL AS DATE) AS valid_through, "
            "CAST(NULL AS VARCHAR) AS audience WHERE FALSE"
        )

    labels_path = base_tables.get("linked/entity-labels")
    if labels_path is not None and Path(labels_path).is_file():
        _register_parquet_safe(con, "base_labels", Path(labels_path))
    else:
        con.execute(
            "CREATE TEMP VIEW base_labels AS "
            "SELECT CAST(NULL AS VARCHAR) AS entity_id, CAST(NULL AS VARCHAR) AS entity_kind, "
            "CAST(NULL AS VARCHAR) AS label_kind, CAST(NULL AS VARCHAR) AS label WHERE FALSE"
        )

    judg_path = base_tables.get("linked/entity-judgements")
    if judg_path is not None and Path(judg_path).is_file():
        _register_parquet_safe(con, "base_judgements", Path(judg_path))
    else:
        con.execute(
            "CREATE TEMP VIEW base_judgements AS "
            "SELECT CAST(NULL AS VARCHAR) AS judgement_id, CAST(NULL AS VARCHAR) AS entity_kind, "
            "CAST(NULL AS VARCHAR) AS left_source_system, CAST(NULL AS VARCHAR) AS left_source_identifier, "
            "CAST(NULL AS VARCHAR) AS right_source_system, CAST(NULL AS VARCHAR) AS right_source_identifier, "
            "CAST(NULL AS VARCHAR) AS judgement, CAST(NULL AS TIMESTAMPTZ) AS retracted_at WHERE FALSE"
        )

    redir_path = base_tables.get("linked/entity-redirects")
    if redir_path is not None and Path(redir_path).is_file():
        _register_parquet_safe(con, "base_redirects", Path(redir_path))
    else:
        con.execute(
            "CREATE TEMP VIEW base_redirects AS "
            "SELECT CAST(NULL AS VARCHAR) AS superseded_id, CAST(NULL AS VARCHAR) AS current_id WHERE FALSE"
        )

    people_path = base_tables.get("linked/people")
    if people_path is not None and Path(people_path).is_file():
        _register_parquet_safe(con, "base_people", Path(people_path))
    else:
        con.execute(
            "CREATE TEMP VIEW base_people AS "
            "SELECT CAST(NULL AS VARCHAR) AS person_id, CAST(NULL AS VARCHAR) AS status, "
            "CAST(NULL AS VARCHAR) AS audience WHERE FALSE"
        )


def _register_external_corroborations(
    con: duckdb.DuckDBPyConnection,
    pin: ConnectorInputPin | None,
) -> None:
    """Register optional pre-verified non-LDA external corroborations with hard Kill #5 refusal."""
    if pin is None:
        con.execute(
            "CREATE TEMP VIEW ext_corrob_raw AS "
            "SELECT CAST(NULL AS VARCHAR) AS source_system, CAST(NULL AS VARCHAR) AS source_identifier, "
            "CAST(NULL AS VARCHAR) AS target_anchor_system, CAST(NULL AS VARCHAR) AS target_anchor_identifier, "
            "CAST(NULL AS VARCHAR) AS corroboration_basis, CAST(NULL AS VARCHAR) AS evidence_grade, "
            "CAST(NULL AS VARCHAR) AS method_version, CAST(NULL AS VARCHAR) AS evidence_locator WHERE FALSE"
        )
        return
    _register_parquet_safe(con, "ext_corrob_raw", Path(pin.path))
    cols = {row[0] for row in con.execute("DESCRIBE ext_corrob_raw").fetchall()}
    required = {
        "source_system",
        "source_identifier",
        "target_anchor_system",
        "target_anchor_identifier",
        "corroboration_basis",
        "evidence_grade",
        "method_version",
        "evidence_locator",
    }
    if not required.issubset(cols):
        raise ValueError(f"external_corroborations pin missing required column(s): {sorted(required - cols)}")


# ---------------------------------------------------------------------------
# LdaLobbyingConnector (ConnectorSpec)
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class LdaLobbyingConnector:
    """Declarative ``ConnectorSpec`` unlocking Senate LDA corporate registrants, clients, and ~907K episodes."""

    input_pins: Mapping[str, ConnectorInputPin] = field(default_factory=dict)
    name: str = "lda-lobbying"
    version: str = "2.0.0"
    export_tier: ExportTier = "public_clean"
    mint_tier: MintTier = "hybrid"
    statutory_wall_attestation: StatutoryWallAttestation = field(default_factory=_default_attestation)
    raw_visual_review_ref: RawVisualReviewRef = field(default_factory=_default_visual_review)
    lineage_entry_ref: str = "evaluation/lineage.md#senate-lda-wave2a"
    identifier_systems: tuple[str, ...] = ("lda_registrant", "lda_client", "lda_lobbyist")
    relationship_types: tuple[str, ...] = LDA_RELATIONSHIP_TYPES
    asserters: tuple[str, ...] = LDA_ASSERTERS

    def extract(self, ctx: ConnectorContext) -> ConnectorOutput:
        merged_pins = {**self.input_pins, **ctx.input_pins}
        required_keys = ("lobbying_registrants", "lobbying_clients", "rl_edges")
        missing = [k for k in required_keys if k not in merged_pins]
        if missing:
            raise ValueError(f"LdaLobbyingConnector missing required input pin(s): {missing}")

        reg_pin = merged_pins["lobbying_registrants"]
        cli_pin = merged_pins["lobbying_clients"]
        edges_pin = merged_pins["rl_edges"]
        mentions_pin = merged_pins.get("rl_mentions")
        ext_pin = merged_pins.get("external_corroborations")
        lob_people_pin = merged_pins.get("lda_lobbyist_people")
        lob_memb_pin = merged_pins.get("lda_lobbyist_memberships")
        raw_lob_pin = merged_pins.get("lobbying_activity_lobbyists")

        active_pins: list[ConnectorInputPin] = [reg_pin, cli_pin, edges_pin]
        for opt_pin in (mentions_pin, ext_pin, lob_people_pin, lob_memb_pin, raw_lob_pin):
            if opt_pin is not None:
                active_pins.append(opt_pin)

        # Verify every input pin's exact bytes and SHA-256 before reading.
        verified_shas: dict[str, str] = {}
        for pin in active_pins:
            sha, _ = verify_input_pin(pin)
            verified_shas[pin.system] = sha

        reg_sha = reg_pin.sha256
        cli_sha = cli_pin.sha256
        edges_sha = edges_pin.sha256
        ext_sha = ext_pin.sha256 if ext_pin is not None else reg_sha

        as_of_iso = ctx.as_of.isoformat()
        cutoff_iso = future_typo_cutoff(ctx.as_of).isoformat()
        created_at_iso = datetime(ctx.as_of.year, ctx.as_of.month, ctx.as_of.day, 0, 0, tzinfo=UTC).isoformat()

        con = duckdb.connect(":memory:", config={"threads": 2})
        try:
            con.execute(DUCKDB_LIMITS_SQL)
            duck_tmp = ctx.scratch_dir / "lda_duckdb_tmp"
            duck_tmp.mkdir(parents=True, exist_ok=True)
            con.execute(f"SET temp_directory = '{str(duck_tmp).replace(chr(39), chr(39)*2)}'")
            _register_parquet_safe(con, "in_registrants", Path(reg_pin.path))
            _register_parquet_safe(con, "in_clients", Path(cli_pin.path))
            _register_parquet_safe(con, "in_rl_edges", Path(edges_pin.path))
            if mentions_pin is not None:
                _register_parquet_safe(con, "in_rl_mentions", Path(mentions_pin.path))
            else:
                con.execute(
                    "CREATE TEMP VIEW in_rl_mentions AS "
                    "SELECT CAST(NULL AS VARCHAR) AS mention_system, "
                    "CAST(NULL AS VARCHAR) AS mention_identifier, "
                    "CAST(NULL AS VARCHAR) AS mention_text WHERE FALSE"
                )
            _register_optional_base_tables(con, ctx.base_tables)
            _register_external_corroborations(con, ext_pin)

            # Build lobbyist name lookup for lp_person_registrants (union of base labels + optional pins).
            lob_name_queries: list[str] = [
                f"""
                SELECT i.source_identifier AS lobbyist_id, {normalized_sql('l.label')} AS lob_norm_name
                FROM base_ids AS i
                JOIN base_labels AS l
                  ON l.entity_id = i.person_id AND l.entity_kind = 'person'
                WHERE i.entity_kind = 'person' AND i.source_system = 'lda_lobbyist'
                  AND NULLIF(TRIM(l.label), '') IS NOT NULL
                """
            ]
            if lob_people_pin is not None and lob_memb_pin is not None:
                _register_parquet_safe(con, "in_lob_people", Path(lob_people_pin.path))
                _register_parquet_safe(con, "in_lob_memb", Path(lob_memb_pin.path))
                lob_name_queries.append(
                    f"""
                    SELECT CAST(m.source_identifier AS VARCHAR) AS lobbyist_id,
                           {normalized_sql('p.canonical_name')} AS lob_norm_name
                    FROM in_lob_memb AS m
                    JOIN in_lob_people AS p ON p.anchor_identifier = m.anchor_identifier
                    WHERE NULLIF(TRIM(p.canonical_name), '') IS NOT NULL
                    """
                )
            if raw_lob_pin is not None:
                _register_parquet_safe(con, "in_raw_lobs", Path(raw_lob_pin.path))
                lob_name_queries.append(
                    f"""
                    SELECT DISTINCT CAST(lobbyist_id AS VARCHAR) AS lobbyist_id,
                           {normalized_sql("concat_ws(' ', NULLIF(TRIM(first_name), ''), NULLIF(TRIM(middle_name), ''), NULLIF(TRIM(last_name), ''))")} AS lob_norm_name
                    FROM in_raw_lobs
                    WHERE NULLIF(TRIM(CAST(lobbyist_id AS VARCHAR)), '') IS NOT NULL
                    UNION
                    SELECT DISTINCT CAST(lobbyist_id AS VARCHAR) AS lobbyist_id,
                           {normalized_sql("concat_ws(' ', NULLIF(TRIM(first_name), ''), NULLIF(TRIM(last_name), ''))")} AS lob_norm_name
                    FROM in_raw_lobs
                    WHERE NULLIF(TRIM(CAST(lobbyist_id AS VARCHAR)), '') IS NOT NULL
                    """
                )
            con.execute(
                "CREATE TEMP TABLE lobbyist_norm_names AS "
                "SELECT DISTINCT lobbyist_id, lob_norm_name FROM ("
                + " UNION ".join(lob_name_queries)
                + ") WHERE lob_norm_name <> ''"
            )

            # Active spine organizations, primary anchors, existing LDA owners, and unretracted negatives.
            con.execute(f"""
            CREATE TEMP TABLE base_active_orgs AS
            SELECT o.org_id, o.canonical_name, o.status, o.audience,
                   a.anchor_system, a.anchor_identifier
            FROM base_orgs AS o
            JOIN (
              SELECT COALESCE(r.current_id, i.org_id) AS org_id,
                     arg_min(i.source_system,
                       CASE WHEN COALESCE(i.is_primary, FALSE) THEN '0' ELSE '1' END
                       || CASE WHEN i.source_system = 'ein' THEN '1' ELSE '0' END
                       || i.source_system || '|' || i.source_identifier) AS anchor_system,
                     arg_min(i.source_identifier,
                       CASE WHEN COALESCE(i.is_primary, FALSE) THEN '0' ELSE '1' END
                       || CASE WHEN i.source_system = 'ein' THEN '1' ELSE '0' END
                       || i.source_system || '|' || i.source_identifier) AS anchor_identifier
              FROM base_ids AS i
              LEFT JOIN base_redirects AS r ON r.superseded_id = i.org_id
              WHERE i.entity_kind = 'organization' AND i.org_id IS NOT NULL
                AND i.source_system <> 'ein'
                AND (i.valid_from IS NULL OR i.valid_from <= DATE {_sql_quote(as_of_iso)})
                AND (i.valid_through IS NULL OR i.valid_through >= DATE {_sql_quote(as_of_iso)})
              GROUP BY 1
            ) AS a USING (org_id)
            WHERE o.status IN ('active', 'inactive');

            CREATE TEMP TABLE base_org_anchors AS
            SELECT DISTINCT
                i.source_system,
                i.source_identifier,
                COALESCE(r.current_id, i.org_id) AS org_id,
                o.canonical_name,
                o.audience,
                o.anchor_system,
                o.anchor_identifier
            FROM base_ids AS i
            LEFT JOIN base_redirects AS r ON r.superseded_id = i.org_id
            JOIN base_active_orgs AS o ON o.org_id = COALESCE(r.current_id, i.org_id)
            WHERE i.entity_kind = 'organization' AND i.org_id IS NOT NULL
              AND (i.valid_from IS NULL OR i.valid_from <= DATE {_sql_quote(as_of_iso)})
              AND (i.valid_through IS NULL OR i.valid_through >= DATE {_sql_quote(as_of_iso)});

            CREATE TEMP TABLE active_org_negatives AS
            SELECT left_source_system AS a_sys, left_source_identifier AS a_id,
                   right_source_system AS b_sys, right_source_identifier AS b_id
            FROM base_judgements
            WHERE entity_kind = 'organization' AND retracted_at IS NULL AND judgement = 'negative'
            UNION ALL
            SELECT right_source_system, right_source_identifier, left_source_system, left_source_identifier
            FROM base_judgements
            WHERE entity_kind = 'organization' AND retracted_at IS NULL AND judgement = 'negative';
            """)

            # Validate and filter external corroborations (Kill #5: NEVER allow standalone name/state/address/network/ein!).
            disallowed_bases_sql = _sql_in(LOBBYING_DISALLOWED_MERGE_BASES)
            disallowed_targets_sql = _sql_in(sorted(_DISALLOWED_EXTERNAL_TARGET_SYSTEMS))
            con.execute(f"""
            CREATE TEMP TABLE ext_corrob_checked AS
            SELECT
                TRIM(e.source_system) AS source_system,
                TRIM(e.source_identifier) AS source_identifier,
                TRIM(e.target_anchor_system) AS target_anchor_system,
                TRIM(e.target_anchor_identifier) AS target_anchor_identifier,
                lower(TRIM(COALESCE(e.corroboration_basis, ''))) AS basis_clean,
                TRIM(e.evidence_grade) AS evidence_grade,
                TRIM(e.method_version) AS method_version,
                TRIM(e.evidence_locator) AS evidence_locator,
                boa.org_id AS target_org_id,
                boa.canonical_name AS target_canonical_name,
                boa.audience AS target_audience,
                boa.anchor_system AS spine_anchor_system,
                boa.anchor_identifier AS spine_anchor_identifier,
                CASE
                    WHEN lower(TRIM(COALESCE(e.corroboration_basis, ''))) = ''
                      OR lower(TRIM(COALESCE(e.corroboration_basis, ''))) IN ({disallowed_bases_sql})
                      THEN 'disallowed_merge_basis'
                    WHEN TRIM(e.target_anchor_system) IN ({disallowed_targets_sql})
                      THEN 'disallowed_target_system'
                    WHEN boa.org_id IS NULL
                      THEN 'missing_active_spine_org'
                    WHEN EXISTS (
                      SELECT 1 FROM active_org_negatives AS n
                      JOIN base_org_anchors AS opp
                        ON opp.source_system = n.b_sys AND opp.source_identifier = n.b_id
                      WHERE n.a_sys = TRIM(e.source_system) AND n.a_id = TRIM(e.source_identifier)
                        AND opp.org_id = boa.org_id
                    )
                      THEN 'prior_negative'
                    ELSE 'valid'
                END AS status
            FROM ext_corrob_raw AS e
            LEFT JOIN base_org_anchors AS boa
              ON boa.source_system = TRIM(e.target_anchor_system)
             AND boa.source_identifier = TRIM(e.target_anchor_identifier)
            WHERE TRIM(e.source_system) IN ('lda_registrant', 'lda_client');

            -- Keep only unambiguous 1-target valid external corroborations (multi-target ties are never auto-assigned!).
            CREATE TEMP TABLE ext_corrob_valid AS
            WITH valid_only AS (
                SELECT * FROM ext_corrob_checked WHERE status = 'valid'
            ),
            single_target AS (
                SELECT source_system, source_identifier
                FROM valid_only
                GROUP BY source_system, source_identifier
                HAVING COUNT(DISTINCT target_org_id) = 1
            )
            SELECT v.*
            FROM valid_only AS v
            JOIN single_target AS st USING (source_system, source_identifier)
            QUALIFY ROW_NUMBER() OVER (
                PARTITION BY v.source_system, v.source_identifier
                ORDER BY v.evidence_grade ASC, v.evidence_locator ASC
            ) = 1;
            """)

            # Extract LDA relationship edges from rl_edges, normalize columns, and detect future-date typos.
            lda_types_sql = _sql_in(LDA_RELATIONSHIP_TYPES)
            lda_asserters_sql = _sql_in(LDA_ASSERTERS)
            edge_cols = {row[0] for row in con.execute("DESCRIBE in_rl_edges").fetchall()}
            has_subj_mention = "subject_mention_text" in edge_cols
            has_obj_mention = "object_mention_text" in edge_cols
            subj_mention_expr = "NULLIF(TRIM(CAST(e.subject_mention_text AS VARCHAR)), '')" if has_subj_mention else "CAST(NULL AS VARCHAR)"
            obj_mention_expr = (
                "COALESCE(NULLIF(TRIM(CAST(e.object_mention_text AS VARCHAR)), ''), NULLIF(TRIM(m.mention_text), ''))"
                if has_obj_mention
                else (
                    "COALESCE("
                    "NULLIF(TRIM(m.mention_text), ''), "
                    "CASE WHEN strpos(e.evidence_locator, '#') > 0 "
                    "  AND json_valid(substr(e.evidence_locator, strpos(e.evidence_locator, '#') + 1)) "
                    "  AND json_type(substr(e.evidence_locator, strpos(e.evidence_locator, '#') + 1)) = 'OBJECT' "
                    "THEN NULLIF(TRIM(json_extract_string(substr(e.evidence_locator, strpos(e.evidence_locator, '#') + 1), '$.name')), '') "
                    "ELSE NULL END"
                    ")"
                )
            )
            con.execute(f"""
            CREATE TEMP TABLE lda_edges_staged AS
            SELECT
                CAST(e.relationship_type AS VARCHAR) AS relationship_type,
                CAST(e.subject_kind AS VARCHAR) AS subject_kind,
                CAST(e.subject_system AS VARCHAR) AS subject_system,
                TRIM(CAST(e.subject_identifier AS VARCHAR)) AS subject_identifier,
                CASE WHEN e.subject_system IN ('org_mention', 'person_mention')
                     THEN {subj_mention_expr} ELSE CAST(NULL AS VARCHAR) END AS subject_mention_text,
                CAST(e.object_kind AS VARCHAR) AS object_kind,
                CAST(e.object_system AS VARCHAR) AS object_system,
                TRIM(CAST(e.object_identifier AS VARCHAR)) AS object_identifier,
                CASE WHEN e.object_system IN ('org_mention', 'person_mention')
                     THEN {obj_mention_expr} ELSE CAST(NULL AS VARCHAR) END AS object_mention_text,
                CAST(e.valid_from AS DATE) AS valid_from,
                CAST(e.valid_through AS DATE) AS raw_valid_through,
                CAST(e.validity_basis AS VARCHAR) AS validity_basis,
                CAST(e.first_observed_on AS DATE) AS first_observed_on,
                CAST(e.last_observed_on AS DATE) AS last_observed_on,
                CAST(e.observation_count AS BIGINT) AS observation_count,
                CAST(e.role_detail AS VARCHAR) AS role_detail,
                CAST(e.asserted_by AS VARCHAR) AS asserted_by,
                CAST(e.method_version AS VARCHAR) AS method_version,
                CAST(e.evidence_locator AS VARCHAR) AS raw_evidence_locator,
                CAST(e.assertion_basis AS VARCHAR) AS assertion_basis,
                CAST(e.valid_through AS DATE) IS NOT NULL
                  AND CAST(e.valid_through AS DATE) > DATE {_sql_quote(cutoff_iso)} AS is_future_typo
            FROM in_rl_edges AS e
            LEFT JOIN in_rl_mentions AS m
              ON m.mention_system = e.object_system
             AND m.mention_identifier = e.object_identifier
            WHERE e.relationship_type IN ({lda_types_sql})
              AND e.asserted_by IN ({lda_asserters_sql})
              AND e.valid_from IS NOT NULL
              AND (e.valid_through IS NULL OR e.valid_from <= e.valid_through)
              AND (e.first_observed_on IS NULL OR e.last_observed_on IS NULL OR e.first_observed_on <= e.last_observed_on)
              AND e.observation_count >= 1
              AND NOT (e.subject_system = e.object_system AND e.subject_identifier = e.object_identifier);
            """)

            # -----------------------------------------------------------------
            # Stage 1: Exact 5-Condition Corporate lda_registrant Admission
            # -----------------------------------------------------------------
            reg_cols = {row[0] for row in con.execute("DESCRIBE in_registrants").fetchall()}
            house_col = "NULLIF(TRIM(CAST(house_registrant_id AS VARCHAR)), '')" if "house_registrant_id" in reg_cols else "CAST(NULL AS VARCHAR)"
            state_col = "NULLIF(TRIM(CAST(state AS VARCHAR)), '')" if "state" in reg_cols else "CAST(NULL AS VARCHAR)"
            country_col = "NULLIF(TRIM(CAST(country AS VARCHAR)), '')" if "country" in reg_cols else "'US'"
            excl_house_sql = _sql_in(sorted(EXCLUDED_HOUSE_COLLISION_IDS))
            excl_reg_sql = _sql_in(sorted(EXCLUDED_LDA_REGISTRANT_IDS))

            cli_cols = {row[0] for row in con.execute("DESCRIBE in_clients").fetchall()}
            cli_self_col_c = (
                "CAST(c.client_self_select AS BOOLEAN)" if "client_self_select" in cli_cols else "CAST(NULL AS BOOLEAN)"
            )
            cli_self_col = (
                "CAST(client_self_select AS BOOLEAN)" if "client_self_select" in cli_cols else "CAST(NULL AS BOOLEAN)"
            )
            cli_gov_col = (
                "CAST(client_government_entity AS BOOLEAN)"
                if "client_government_entity" in cli_cols
                else "CAST(NULL AS BOOLEAN)"
            )
            cli_state_col = (
                "NULLIF(TRIM(CAST(state AS VARCHAR)), '')" if "state" in cli_cols else "CAST(NULL AS VARCHAR)"
            )
            cli_country_col = (
                "NULLIF(TRIM(CAST(country AS VARCHAR)), '')" if "country" in cli_cols else "'US'"
            )

            con.execute(f"""
            CREATE TEMP TABLE reg_dedup AS
            SELECT
                TRIM(CAST(registrant_id AS VARCHAR)) AS registrant_id,
                {house_col} AS house_registrant_id,
                NULLIF(TRIM(CAST(name AS VARCHAR)), '') AS name,
                {state_col} AS state,
                {country_col} AS country
            FROM in_registrants
            WHERE NULLIF(TRIM(CAST(registrant_id AS VARCHAR)), '') IS NOT NULL
            QUALIFY ROW_NUMBER() OVER (
                PARTITION BY TRIM(CAST(registrant_id AS VARCHAR))
                ORDER BY CASE WHEN NULLIF(TRIM(CAST(name AS VARCHAR)), '') IS NOT NULL THEN 0 ELSE 1 END,
                         CAST(name AS VARCHAR) ASC
            ) = 1;

            CREATE TEMP TABLE reg_with_house_guard AS
            SELECT
                r.*,
                {normalized_sql('r.name')} AS norm_name,
                CASE WHEN r.house_registrant_id IS NOT NULL
                     THEN COUNT(DISTINCT r.registrant_id) OVER (PARTITION BY r.house_registrant_id)
                     ELSE 1 END AS house_registrant_count
            FROM reg_dedup AS r;

            -- lp_person_registrants + distinct lobbyist count per registrant.
            CREATE TEMP TABLE reg_lobbyist_stats AS
            WITH lob_edges AS (
                SELECT DISTINCT
                    object_identifier AS registrant_id,
                    subject_identifier AS lobbyist_id
                FROM lda_edges_staged
                WHERE relationship_type = 'lobbyist_at'
                  AND subject_system = 'lda_lobbyist'
                  AND object_system = 'lda_registrant'
            )
            SELECT
                le.registrant_id,
                COUNT(DISTINCT le.lobbyist_id) AS distinct_lobbyists,
                COALESCE(bool_or(
                    r.norm_name <> ''
                    AND ln.lob_norm_name IS NOT NULL
                    AND list_sort(string_split(r.norm_name, ' ')) = list_sort(string_split(ln.lob_norm_name, ' '))
                ), FALSE) AS is_own_lobbyist_person
            FROM lob_edges AS le
            JOIN reg_with_house_guard AS r USING (registrant_id)
            LEFT JOIN lobbyist_norm_names AS ln ON ln.lobbyist_id = le.lobbyist_id
            GROUP BY le.registrant_id;

            -- Check if a client_self_select=TRUE + matching normalized name client is already owned by or
            -- externally corroborated to a unique active spine org (Conditions d & e).
            CREATE TEMP TABLE reg_self_client_corrob AS
            WITH cli_self AS (
                SELECT
                    TRIM(CAST(c.registrant_id AS VARCHAR)) AS registrant_id,
                    TRIM(CAST(c.client_id AS VARCHAR)) AS client_id,
                    {normalized_sql('c.name')} AS cli_norm_name,
                    COALESCE(ex.org_id, ec.target_org_id) AS spine_org_id,
                    COALESCE(ex.anchor_system, ec.spine_anchor_system) AS spine_anchor_system,
                    COALESCE(ex.anchor_identifier, ec.spine_anchor_identifier) AS spine_anchor_identifier,
                    COALESCE(ex.canonical_name, ec.target_canonical_name) AS spine_canonical_name,
                    COALESCE(ex.audience, ec.target_audience) AS spine_audience,
                    COALESCE(ec.evidence_grade, {_sql_quote(SELF_FILER_EVIDENCE_GRADE)}) AS corrob_grade,
                    COALESCE(ec.method_version, {_sql_quote(SELF_FILER_METHOD_VERSION)}) AS corrob_method,
                    COALESCE(
                        ec.evidence_locator,
                        'spicy-regs:lobbying_clients@sha256:' || {_sql_quote(cli_sha)} || '#'
                        || json_object('client_id', TRIM(CAST(c.client_id AS VARCHAR)), 'registrant_id', TRIM(CAST(c.registrant_id AS VARCHAR)), 'self_select', TRUE)::VARCHAR
                    ) AS corrob_locator
                FROM in_clients AS c
                JOIN reg_with_house_guard AS r ON r.registrant_id = TRIM(CAST(c.registrant_id AS VARCHAR))
                LEFT JOIN base_org_anchors AS ex
                  ON ex.source_system = 'lda_client' AND ex.source_identifier = TRIM(CAST(c.client_id AS VARCHAR))
                LEFT JOIN ext_corrob_valid AS ec
                  ON ec.source_system = 'lda_client' AND ec.source_identifier = TRIM(CAST(c.client_id AS VARCHAR))
                WHERE COALESCE({cli_self_col_c}, FALSE)
                  AND {normalized_sql('c.name')} = r.norm_name
                  AND r.norm_name <> ''
                  AND COALESCE(ex.org_id, ec.target_org_id) IS NOT NULL
                  AND NOT EXISTS (
                      SELECT 1 FROM active_org_negatives AS n
                      WHERE n.a_sys = 'lda_registrant' AND n.a_id = r.registrant_id
                        AND n.b_sys = 'lda_client' AND n.b_id = TRIM(CAST(c.client_id AS VARCHAR))
                  )
                  AND NOT EXISTS (
                      SELECT 1 FROM active_org_negatives AS n
                      JOIN base_org_anchors AS opp
                        ON opp.source_system = n.b_sys AND opp.source_identifier = n.b_id
                      WHERE n.a_sys = 'lda_registrant' AND n.a_id = r.registrant_id
                        AND opp.org_id = COALESCE(ex.org_id, ec.target_org_id)
                  )
            ),
            unique_target AS (
                SELECT registrant_id
                FROM cli_self
                GROUP BY registrant_id
                HAVING COUNT(DISTINCT spine_org_id) = 1
            )
            SELECT s.*
            FROM cli_self AS s
            JOIN unique_target AS u USING (registrant_id)
            QUALIFY ROW_NUMBER() OVER (
                PARTITION BY s.registrant_id
                ORDER BY s.corrob_grade ASC, s.client_id ASC
            ) = 1;

            CREATE TEMP TABLE reg_classified AS
            SELECT
                r.registrant_id,
                r.house_registrant_id,
                r.name,
                r.norm_name,
                r.state,
                r.country,
                r.house_registrant_count,
                COALESCE(ls.distinct_lobbyists, 0) AS distinct_lobbyists,
                COALESCE(ls.is_own_lobbyist_person, FALSE) AS is_own_lobbyist_person,
                regexp_full_match(r.registrant_id, {_sql_quote(LDA_REGISTRANT_ID_PATTERN)}) AS grammar_ok,
                (
                    r.registrant_id IN ({excl_reg_sql})
                    OR (r.house_registrant_id IS NOT NULL AND r.house_registrant_id IN ({excl_house_sql}))
                    OR r.house_registrant_count > 1
                ) AS is_house_collision,
                regexp_matches(r.norm_name, {_sql_quote(CORPORATE_SUFFIX_REGEX)}) AS has_corp_suffix,
                {_natural_person_sql('r.name', 'r.norm_name')} AS is_natural_person_name,
                ex.org_id AS existing_org_id,
                ex.anchor_system AS existing_anchor_system,
                ex.anchor_identifier AS existing_anchor_identifier,
                ex.canonical_name AS existing_canonical_name,
                ex.audience AS existing_audience,
                COALESCE(ec.target_org_id, sc.spine_org_id) AS corrob_org_id,
                COALESCE(ec.spine_anchor_system, sc.spine_anchor_system) AS corrob_anchor_system,
                COALESCE(ec.spine_anchor_identifier, sc.spine_anchor_identifier) AS corrob_anchor_identifier,
                COALESCE(ec.target_canonical_name, sc.spine_canonical_name) AS corrob_canonical_name,
                COALESCE(ec.target_audience, sc.spine_audience) AS corrob_audience,
                COALESCE(ec.evidence_grade, sc.corrob_grade) AS corrob_grade,
                COALESCE(ec.method_version, sc.corrob_method) AS corrob_method,
                COALESCE(ec.evidence_locator, sc.corrob_locator) AS corrob_locator,
                CASE WHEN ec.target_org_id IS NOT NULL THEN {_sql_quote(ext_sha)} ELSE {_sql_quote(cli_sha)} END AS corrob_source_sha256
            FROM reg_with_house_guard AS r
            LEFT JOIN reg_lobbyist_stats AS ls USING (registrant_id)
            LEFT JOIN base_org_anchors AS ex
              ON ex.source_system = 'lda_registrant' AND ex.source_identifier = r.registrant_id
            LEFT JOIN ext_corrob_valid AS ec
              ON ec.source_system = 'lda_registrant' AND ec.source_identifier = r.registrant_id
            LEFT JOIN reg_self_client_corrob AS sc USING (registrant_id);

            CREATE TEMP TABLE reg_decisions AS
            SELECT
                c.*,
                CASE
                    WHEN c.is_house_collision THEN 'excluded_house_collision'
                    WHEN NOT c.grammar_ok OR c.name IS NULL OR c.norm_name = '' THEN 'excluded_invalid_or_blank'
                    WHEN c.is_own_lobbyist_person OR c.is_natural_person_name THEN 'held_solo_person'
                    WHEN c.existing_org_id IS NOT NULL THEN 'admitted_existing_spine'
                    WHEN c.corrob_org_id IS NOT NULL THEN 'admitted_attach_spine'
                    WHEN c.has_corp_suffix OR c.distinct_lobbyists >= 2 THEN 'admitted_mint_tier1'
                    ELSE 'held_insufficient_corp_evidence'
                END AS decision,
                CASE
                    WHEN c.existing_org_id IS NOT NULL THEN c.existing_anchor_system
                    WHEN c.corrob_org_id IS NOT NULL THEN c.corrob_anchor_system
                    ELSE 'lda_registrant'
                END AS resolved_anchor_system,
                CASE
                    WHEN c.existing_org_id IS NOT NULL THEN c.existing_anchor_identifier
                    WHEN c.corrob_org_id IS NOT NULL THEN c.corrob_anchor_identifier
                    ELSE c.registrant_id
                END AS resolved_anchor_identifier,
                CASE
                    WHEN c.existing_org_id IS NOT NULL THEN c.existing_audience
                    WHEN c.corrob_org_id IS NOT NULL THEN c.corrob_audience
                    ELSE 'publishable'
                END AS resolved_audience
            FROM reg_classified AS c;
            """)

            # -----------------------------------------------------------------
            # Stage 2: Corroborated lda_client Resolution + Clean Tier-2 ref_org
            # -----------------------------------------------------------------
            con.execute(f"""
            CREATE TEMP TABLE cli_dedup AS
            SELECT
                TRIM(CAST(client_id AS VARCHAR)) AS client_id,
                TRIM(CAST(registrant_id AS VARCHAR)) AS registrant_id,
                NULLIF(TRIM(CAST(name AS VARCHAR)), '') AS name,
                {normalized_sql('name')} AS norm_name,
                {cli_self_col} AS client_self_select,
                {cli_gov_col} AS client_government_entity,
                {cli_state_col} AS state,
                {cli_country_col} AS country
            FROM in_clients
            WHERE NULLIF(TRIM(CAST(client_id AS VARCHAR)), '') IS NOT NULL
            QUALIFY ROW_NUMBER() OVER (
                PARTITION BY TRIM(CAST(client_id AS VARCHAR))
                ORDER BY CASE WHEN NULLIF(TRIM(CAST(name AS VARCHAR)), '') IS NOT NULL THEN 0 ELSE 1 END,
                         CAST(name AS VARCHAR) ASC
            ) = 1;

            CREATE TEMP TABLE valid_client_filings AS
            SELECT DISTINCT
                object_identifier AS client_id,
                subject_identifier AS registrant_id
            FROM lda_edges_staged
            WHERE relationship_type = 'lobbies_for'
              AND subject_system = 'lda_registrant'
              AND object_system = 'lda_client'
              AND valid_from IS NOT NULL;

            CREATE TEMP TABLE cli_decisions AS
            WITH joined AS (
                SELECT
                    c.*,
                    regexp_full_match(c.client_id, {_sql_quote(LDA_CLIENT_ID_PATTERN)}) AS grammar_ok,
                    r.decision AS reg_decision,
                    r.norm_name AS reg_norm_name,
                    r.resolved_anchor_system AS reg_anchor_system,
                    r.resolved_anchor_identifier AS reg_anchor_identifier,
                    r.resolved_audience AS reg_audience,
                    (r.decision IN ('admitted_existing_spine', 'admitted_attach_spine', 'admitted_mint_tier1')) AS reg_admitted,
                    (vf.client_id IS NOT NULL) AS has_valid_filing,
                    (
                        NOT COALESCE(c.client_government_entity, FALSE)
                        AND {_natural_person_sql('c.name', 'c.norm_name')}
                    ) AS is_individual_client,
                    EXISTS (
                        SELECT 1 FROM active_org_negatives AS n
                        LEFT JOIN base_org_anchors AS opp
                          ON opp.source_system = n.b_sys AND opp.source_identifier = n.b_id
                        WHERE n.a_sys = 'lda_client' AND n.a_id = c.client_id
                          AND (
                            (n.b_sys = 'lda_registrant' AND n.b_id = c.registrant_id)
                            OR (r.resolved_anchor_system IS NOT NULL
                                AND n.b_sys = r.resolved_anchor_system
                                AND n.b_id = r.resolved_anchor_identifier)
                            OR (COALESCE(r.existing_org_id, r.corrob_org_id) IS NOT NULL
                                AND opp.org_id = COALESCE(r.existing_org_id, r.corrob_org_id))
                          )
                    ) AS has_self_negative,
                    ex.org_id AS existing_org_id,
                    ex.anchor_system AS existing_anchor_system,
                    ex.anchor_identifier AS existing_anchor_identifier,
                    ex.audience AS existing_audience,
                    ec.target_org_id AS corrob_org_id,
                    ec.spine_anchor_system AS corrob_anchor_system,
                    ec.spine_anchor_identifier AS corrob_anchor_identifier,
                    ec.target_canonical_name AS corrob_canonical_name,
                    ec.target_audience AS corrob_audience,
                    ec.evidence_grade AS corrob_grade,
                    ec.method_version AS corrob_method,
                    ec.evidence_locator AS corrob_locator
                FROM cli_dedup AS c
                LEFT JOIN reg_decisions AS r ON r.registrant_id = c.registrant_id
                LEFT JOIN valid_client_filings AS vf
                  ON vf.client_id = c.client_id AND vf.registrant_id = c.registrant_id
                LEFT JOIN base_org_anchors AS ex
                  ON ex.source_system = 'lda_client' AND ex.source_identifier = c.client_id
                LEFT JOIN ext_corrob_valid AS ec
                  ON ec.source_system = 'lda_client' AND ec.source_identifier = c.client_id
            )
            SELECT
                j.*,
                CASE
                    WHEN NOT j.grammar_ok OR j.name IS NULL OR j.norm_name = '' THEN 'excluded_invalid_or_blank'
                    WHEN j.existing_org_id IS NOT NULL THEN 'admitted_existing_spine'
                    WHEN j.corrob_org_id IS NOT NULL THEN 'admitted_external_corrob'
                    WHEN COALESCE(j.client_self_select, FALSE)
                         AND j.reg_admitted
                         AND j.norm_name = j.reg_norm_name
                         AND NOT j.has_self_negative
                         THEN 'admitted_self_filer'
                    WHEN j.reg_admitted
                         AND j.has_valid_filing
                         AND NOT j.is_individual_client
                         AND NOT COALESCE(j.client_self_select, FALSE)
                         AND {'TRUE' if ctx.allow_tier2_mint else 'FALSE'}
                         THEN 'admitted_tier2_ref'
                    ELSE 'unprojected_client'
                END AS decision
            FROM joined AS j;
            """)

            # -----------------------------------------------------------------
            # Stage 3: Build All 5 Arrow Tables Strictly Conforming to Schemas
            # -----------------------------------------------------------------

            # 3a. entity_obs (Tier-1 admitted corporate registrants + Tier-2 clean clients)
            entity_obs_raw = con.execute(f"""
            SELECT
                'lda-reg:' || registrant_id AS obs_key,
                'organization' AS entity_kind,
                'lda_registrant' AS anchor_system,
                registrant_id AS anchor_identifier,
                name AS canonical_name,
                norm_name AS normalized_name,
                'lobbying_registrant' AS role_or_kind,
                CAST(NULL AS VARCHAR) AS parent_anchor_system,
                CAST(NULL AS VARCHAR) AS parent_anchor_identifier,
                state,
                COALESCE(country, 'US') AS country,
                CAST(NULL AS BIGINT) AS birth_year,
                'active' AS status,
                'publishable' AS audience,
                'tier1_minted' AS mint_tier,
                {_sql_quote(reg_sha)} AS source_sha256,
                'spicy-regs:lobbying_registrants@sha256:' || {_sql_quote(reg_sha)} || '#'
                  || json_object('registrant_id', registrant_id)::VARCHAR AS evidence_locator
            FROM reg_decisions
            WHERE decision = 'admitted_mint_tier1'
            UNION ALL
            SELECT
                'lda-cli:' || client_id AS obs_key,
                'organization' AS entity_kind,
                'lda_client' AS anchor_system,
                client_id AS anchor_identifier,
                name AS canonical_name,
                norm_name AS normalized_name,
                'lobbying_client' AS role_or_kind,
                CAST(NULL AS VARCHAR) AS parent_anchor_system,
                CAST(NULL AS VARCHAR) AS parent_anchor_identifier,
                state,
                COALESCE(country, 'US') AS country,
                CAST(NULL AS BIGINT) AS birth_year,
                'active' AS status,
                'publishable' AS audience,
                'tier2_ref' AS mint_tier,
                {_sql_quote(cli_sha)} AS source_sha256,
                'spicy-regs:lobbying_clients@sha256:' || {_sql_quote(cli_sha)} || '#'
                  || json_object('client_id', client_id, 'registrant_id', registrant_id)::VARCHAR AS evidence_locator
            FROM cli_decisions
            WHERE decision = 'admitted_tier2_ref'
            ORDER BY obs_key ASC
            """).to_arrow_table()
            entity_obs = _cast_to_schema(entity_obs_raw, ENTITY_OBS_SCHEMA, label=f"{self.name}.entity_obs")

            # 3b. id_claim (attached corporate registrants + self-filer clients + externally corroborated clients)
            id_claim_raw = con.execute(f"""
            SELECT
                'organization' AS entity_kind,
                corrob_anchor_system AS anchor_system,
                corrob_anchor_identifier AS anchor_identifier,
                'lda_registrant' AS source_system,
                registrant_id AS source_identifier,
                FALSE AS is_primary,
                CAST(NULL AS DATE) AS valid_from,
                CAST(NULL AS DATE) AS valid_through,
                corrob_audience AS audience,
                corrob_grade AS evidence_grade,
                corrob_method AS method_version,
                corrob_source_sha256 AS source_sha256,
                corrob_locator AS evidence_locator
            FROM reg_decisions
            WHERE decision = 'admitted_attach_spine'
            UNION ALL
            SELECT
                'organization' AS entity_kind,
                reg_anchor_system AS anchor_system,
                reg_anchor_identifier AS anchor_identifier,
                'lda_client' AS source_system,
                client_id AS source_identifier,
                FALSE AS is_primary,
                CAST(NULL AS DATE) AS valid_from,
                CAST(NULL AS DATE) AS valid_through,
                reg_audience AS audience,
                {_sql_quote(SELF_FILER_EVIDENCE_GRADE)} AS evidence_grade,
                {_sql_quote(SELF_FILER_METHOD_VERSION)} AS method_version,
                {_sql_quote(cli_sha)} AS source_sha256,
                'spicy-regs:lobbying_clients@sha256:' || {_sql_quote(cli_sha)} || '#'
                  || json_object('client_id', client_id, 'registrant_id', registrant_id, 'self_select', TRUE)::VARCHAR
                  AS evidence_locator
            FROM cli_decisions
            WHERE decision = 'admitted_self_filer'
            UNION ALL
            SELECT
                'organization' AS entity_kind,
                corrob_anchor_system AS anchor_system,
                corrob_anchor_identifier AS anchor_identifier,
                'lda_client' AS source_system,
                client_id AS source_identifier,
                FALSE AS is_primary,
                CAST(NULL AS DATE) AS valid_from,
                CAST(NULL AS DATE) AS valid_through,
                corrob_audience AS audience,
                corrob_grade AS evidence_grade,
                corrob_method AS method_version,
                {_sql_quote(ext_sha)} AS source_sha256,
                corrob_locator AS evidence_locator
            FROM cli_decisions
            WHERE decision = 'admitted_external_corrob'
            ORDER BY source_system, source_identifier, anchor_system, anchor_identifier
            """).to_arrow_table()
            id_claim = _cast_to_schema(id_claim_raw, ID_CLAIM_SCHEMA, label=f"{self.name}.id_claim")

            # 3c. label_claim (alias labels when attached LDA name differs from existing spine canonical_name)
            label_claim_raw = con.execute(f"""
            SELECT DISTINCT
                'organization' AS entity_kind,
                corrob_anchor_system AS anchor_system,
                corrob_anchor_identifier AS anchor_identifier,
                'alias' AS label_kind,
                name AS label,
                CAST(0 AS BIGINT) AS tenure,
                CAST(NULL AS DATE) AS valid_from,
                CAST(NULL AS DATE) AS valid_through,
                {_sql_quote(reg_sha)} AS source_sha256
            FROM reg_decisions
            WHERE decision = 'admitted_attach_spine'
              AND name IS NOT NULL
              AND name <> corrob_canonical_name
            UNION
            SELECT DISTINCT
                'organization' AS entity_kind,
                corrob_anchor_system AS anchor_system,
                corrob_anchor_identifier AS anchor_identifier,
                'alias' AS label_kind,
                name AS label,
                CAST(0 AS BIGINT) AS tenure,
                CAST(NULL AS DATE) AS valid_from,
                CAST(NULL AS DATE) AS valid_through,
                {_sql_quote(cli_sha)} AS source_sha256
            FROM cli_decisions
            WHERE decision = 'admitted_external_corrob'
              AND name IS NOT NULL
              AND name <> corrob_canonical_name
            ORDER BY anchor_system, anchor_identifier, label
            """).to_arrow_table()
            label_claim = _cast_to_schema(label_claim_raw, LABEL_CLAIM_SCHEMA, label=f"{self.name}.label_claim")

            # 3d. rel_claim (all 5 LDA predicates with future-date typo clamp + publishable endpoint awareness)
            con.execute(f"""
            CREATE TEMP TABLE pub_lda_endpoints AS
            SELECT 'lda_registrant' AS source_system, registrant_id AS source_identifier
            FROM reg_decisions
            WHERE decision IN ('admitted_existing_spine', 'admitted_attach_spine', 'admitted_mint_tier1')
              AND resolved_audience = 'publishable'
            UNION
            SELECT 'lda_client' AS source_system, client_id AS source_identifier
            FROM cli_decisions
            WHERE (decision = 'admitted_existing_spine' AND existing_audience = 'publishable')
               OR (decision = 'admitted_external_corrob' AND corrob_audience = 'publishable')
               OR (decision = 'admitted_self_filer' AND reg_audience = 'publishable')
               OR (decision = 'admitted_tier2_ref')
            UNION
            SELECT 'lda_lobbyist' AS source_system, i.source_identifier
            FROM base_ids AS i
            LEFT JOIN base_redirects AS r ON r.superseded_id = i.person_id
            JOIN base_people AS p ON p.person_id = COALESCE(r.current_id, i.person_id)
            WHERE i.entity_kind = 'person'
              AND i.source_system = 'lda_lobbyist'
              AND p.status IN ('active', 'inactive')
              AND p.audience = 'publishable'
              AND i.audience = 'publishable'
              AND (i.valid_from IS NULL OR i.valid_from <= DATE {_sql_quote(as_of_iso)})
              AND (i.valid_through IS NULL OR i.valid_through >= DATE {_sql_quote(as_of_iso)});

            CREATE TEMP TABLE rel_clamped AS
            SELECT
                e.relationship_type,
                e.subject_kind,
                e.subject_system,
                e.subject_identifier,
                e.subject_mention_text,
                e.object_kind,
                e.object_system,
                e.object_identifier,
                e.object_mention_text,
                e.valid_from,
                CASE
                    WHEN e.is_future_typo THEN
                        GREATEST(
                            e.valid_from,
                            COALESCE(
                                CASE
                                    WHEN e.last_observed_on IS NOT NULL
                                     AND e.last_observed_on <= DATE {_sql_quote(cutoff_iso)}
                                    THEN e.last_observed_on
                                    ELSE NULL
                                END,
                                e.valid_from
                            )
                        )
                    ELSE e.raw_valid_through
                END AS valid_through,
                e.raw_valid_through,
                e.is_future_typo,
                e.validity_basis,
                e.first_observed_on,
                e.last_observed_on,
                e.observation_count,
                e.role_detail,
                e.asserted_by,
                e.method_version,
                CASE
                    WHEN e.is_future_typo THEN
                        split_part(e.raw_evidence_locator, '#', 1) || '#' ||
                        CASE
                            WHEN strpos(e.raw_evidence_locator, '#') > 0
                             AND json_valid(substr(e.raw_evidence_locator, strpos(e.raw_evidence_locator, '#') + 1))
                             AND json_type(substr(e.raw_evidence_locator, strpos(e.raw_evidence_locator, '#') + 1)) = 'OBJECT'
                            THEN json_merge_patch(
                                substr(e.raw_evidence_locator, strpos(e.raw_evidence_locator, '#') + 1),
                                json_object(
                                    'raw_termination_date', strftime(e.raw_valid_through, '%Y-%m-%d'),
                                    'clamped_reason', {_sql_quote(FUTURE_CLAMP_REASON)}
                                )::VARCHAR
                            )::VARCHAR
                            WHEN strpos(e.raw_evidence_locator, '#') > 0
                            THEN json_object(
                                'raw_locator_fragment', substr(e.raw_evidence_locator, strpos(e.raw_evidence_locator, '#') + 1),
                                'raw_termination_date', strftime(e.raw_valid_through, '%Y-%m-%d'),
                                'clamped_reason', {_sql_quote(FUTURE_CLAMP_REASON)}
                            )::VARCHAR
                            ELSE json_object(
                                'raw_termination_date', strftime(e.raw_valid_through, '%Y-%m-%d'),
                                'clamped_reason', {_sql_quote(FUTURE_CLAMP_REASON)}
                            )::VARCHAR
                        END
                    ELSE e.raw_evidence_locator
                END AS evidence_locator,
                e.assertion_basis,
                CASE
                    WHEN e.relationship_type = 'lobbies_for'
                     AND ps.source_identifier IS NOT NULL AND po.source_identifier IS NOT NULL
                        THEN 'publishable'
                    WHEN e.relationship_type = 'lobbyist_at'
                     AND po.source_identifier IS NOT NULL
                     AND (ps.source_identifier IS NOT NULL OR NOT EXISTS (SELECT 1 FROM base_people LIMIT 1))
                        THEN 'publishable'
                    WHEN e.relationship_type = 'lobbied_for'
                     AND po.source_identifier IS NOT NULL
                     AND (ps.source_identifier IS NOT NULL OR NOT EXISTS (SELECT 1 FROM base_people LIMIT 1))
                        THEN 'publishable'
                    ELSE 'internal_evidence_only'
                END AS audience,
                {_sql_quote(edges_sha)} AS source_sha256
            FROM lda_edges_staged AS e
            LEFT JOIN pub_lda_endpoints AS ps
              ON ps.source_system = e.subject_system AND ps.source_identifier = e.subject_identifier
            LEFT JOIN pub_lda_endpoints AS po
              ON po.source_system = e.object_system AND po.source_identifier = e.object_identifier
            WHERE (e.object_system NOT IN ('org_mention', 'person_mention') OR e.object_mention_text IS NOT NULL)
              AND (e.subject_system NOT IN ('org_mention', 'person_mention') OR e.subject_mention_text IS NOT NULL);
            """)

            rel_claim_raw = con.execute("""
            SELECT
                relationship_type,
                subject_kind,
                subject_system,
                subject_identifier,
                subject_mention_text,
                object_kind,
                object_system,
                object_identifier,
                object_mention_text,
                valid_from,
                valid_through,
                validity_basis,
                first_observed_on,
                last_observed_on,
                observation_count,
                role_detail,
                asserted_by,
                method_version,
                evidence_locator,
                assertion_basis,
                audience,
                source_sha256
            FROM rel_clamped
            ORDER BY relationship_type, subject_system, subject_identifier, object_system, object_identifier, valid_from
            """).to_arrow_table()
            rel_claim = _cast_to_schema(rel_claim_raw, REL_CLAIM_SCHEMA, label=f"{self.name}.rel_claim")

            # 3e. judgement_or_queue:
            #   - E2 lda-self-filer@1 positive judgements
            #   - Held House-era collision registrants (lda-registrant-house-collision-held)
            #   - Held solo-lobbyist / non-corporate registrants (lda-registrant-solo-person-held)
            #   - Closed future-date typo clamp audit rows (lda-termination-future-typo)
            jq_raw = con.execute(f"""
            -- (1) E2 self-filer positive judgements (lda_client <-> lda_registrant; canonical order: lda_client < lda_registrant)
            SELECT
                'judgement' AS record_kind,
                'organization' AS entity_kind,
                'lda_client' AS left_source_system,
                client_id AS left_source_identifier,
                'lda_registrant' AS right_source_system,
                registrant_id AS right_source_identifier,
                'positive' AS verdict_or_proposed,
                {_sql_quote(SELF_FILER_EVIDENCE_GRADE)} AS evidence_grade,
                {_sql_quote(SELF_FILER_METHOD_VERSION)} AS method_version,
                {_sql_quote(LDA_CONNECTOR_ACTOR)} AS actor,
                CAST({_sql_quote(created_at_iso)} AS TIMESTAMPTZ) AS created_at,
                CAST(NULL AS TIMESTAMPTZ) AS retracted_at,
                'Publisher-declared client_self_select=TRUE with identical normalized name on admitted corporate registrant (Ratified D8 Amendment).' AS rationale_or_detail,
                reg_audience AS audience,
                CAST(NULL AS VARCHAR) AS category,
                CAST(NULL AS VARCHAR) AS reason,
                'spicy-regs:lobbying_clients@sha256:' || {_sql_quote(cli_sha)} || '#'
                  || json_object('client_id', client_id, 'registrant_id', registrant_id, 'self_select', TRUE)::VARCHAR AS locator,
                CAST(NULL AS VARCHAR) AS disposition,
                CAST(NULL AS VARCHAR) AS ruling,
                {_sql_quote(cli_sha)} AS source_sha256
            FROM cli_decisions
            WHERE decision = 'admitted_self_filer'

            UNION ALL

            -- (2) Permanently excluded colliding House-era lda_registrant IDs (static + dynamic)
            SELECT
                'review_queue' AS record_kind,
                'organization' AS entity_kind,
                'lda_registrant' AS left_source_system,
                registrant_id AS left_source_identifier,
                CAST(NULL AS VARCHAR) AS right_source_system,
                CAST(NULL AS VARCHAR) AS right_source_identifier,
                'negative' AS verdict_or_proposed,
                CAST(NULL AS VARCHAR) AS evidence_grade,
                {_sql_quote(CORP_REGISTRANT_METHOD_VERSION)} AS method_version,
                {_sql_quote(LDA_CONNECTOR_ACTOR)} AS actor,
                CAST({_sql_quote(created_at_iso)} AS TIMESTAMPTZ) AS created_at,
                CAST(NULL AS TIMESTAMPTZ) AS retracted_at,
                json_object(
                    'registrant_id', registrant_id,
                    'house_registrant_id', house_registrant_id,
                    'house_registrant_count', house_registrant_count,
                    'name', name
                )::VARCHAR AS rationale_or_detail,
                'internal_evidence_only' AS audience,
                {_sql_quote(CATEGORY_HOUSE_COLLISION)} AS category,
                'Colliding House-era registrant_id excluded from anchoring under Ratified D8 Amendment (ss-cx8b).' AS reason,
                'spicy-regs:lobbying_registrants@sha256:' || {_sql_quote(reg_sha)} || '#'
                  || json_object('registrant_id', registrant_id, 'house_registrant_id', house_registrant_id)::VARCHAR AS locator,
                'held' AS disposition,
                {_sql_quote(RULING_HOUSE_COLLISION)} AS ruling,
                {_sql_quote(reg_sha)} AS source_sha256
            FROM reg_decisions
            WHERE decision = 'excluded_house_collision'

            UNION ALL

            -- (3) Solo-lobbyist individuals & non-corporate registrants held out of org: minting
            SELECT
                'review_queue' AS record_kind,
                'organization' AS entity_kind,
                'lda_registrant' AS left_source_system,
                registrant_id AS left_source_identifier,
                CAST(NULL AS VARCHAR) AS right_source_system,
                CAST(NULL AS VARCHAR) AS right_source_identifier,
                'unsure' AS verdict_or_proposed,
                CAST(NULL AS VARCHAR) AS evidence_grade,
                {_sql_quote(CORP_REGISTRANT_METHOD_VERSION)} AS method_version,
                {_sql_quote(LDA_CONNECTOR_ACTOR)} AS actor,
                CAST({_sql_quote(created_at_iso)} AS TIMESTAMPTZ) AS created_at,
                CAST(NULL AS TIMESTAMPTZ) AS retracted_at,
                json_object(
                    'registrant_id', registrant_id,
                    'name', name,
                    'is_own_lobbyist_person', is_own_lobbyist_person,
                    'is_natural_person_name', is_natural_person_name,
                    'distinct_lobbyists', distinct_lobbyists,
                    'decision', decision
                )::VARCHAR AS rationale_or_detail,
                'internal_evidence_only' AS audience,
                {_sql_quote(CATEGORY_SOLO_PERSON)} AS category,
                CASE
                    WHEN decision = 'held_solo_person'
                        THEN 'Registrant matches an own registered lobbyist or natural-person name heuristic; held out of org: minting.'
                    ELSE 'Registrant lacks positive corporate/institutional evidence (no corporate suffix, <2 lobbyists, no external corroboration); held out of org: minting.'
                END AS reason,
                'spicy-regs:lobbying_registrants@sha256:' || {_sql_quote(reg_sha)} || '#'
                  || json_object('registrant_id', registrant_id, 'decision', decision)::VARCHAR AS locator,
                'held' AS disposition,
                {_sql_quote(RULING_SOLO_PERSON)} AS ruling,
                {_sql_quote(reg_sha)} AS source_sha256
            FROM reg_decisions
            WHERE decision IN ('held_solo_person', 'held_insufficient_corp_evidence')

            UNION ALL

            -- (4) Future-date termination typo clamps (audit trail, disposition='closed')
            SELECT
                'review_queue' AS record_kind,
                subject_kind AS entity_kind,
                subject_system AS left_source_system,
                subject_identifier AS left_source_identifier,
                object_system AS right_source_system,
                object_identifier AS right_source_identifier,
                'unsure' AS verdict_or_proposed,
                CAST(NULL AS VARCHAR) AS evidence_grade,
                {_sql_quote(FUTURE_CLAMP_METHOD_VERSION)} AS method_version,
                {_sql_quote(LDA_CONNECTOR_ACTOR)} AS actor,
                CAST({_sql_quote(created_at_iso)} AS TIMESTAMPTZ) AS created_at,
                CAST(NULL AS TIMESTAMPTZ) AS retracted_at,
                json_object(
                    'raw_termination_date', strftime(raw_valid_through, '%Y-%m-%d'),
                    'clamped_valid_through', strftime(valid_through, '%Y-%m-%d'),
                    'valid_from', strftime(valid_from, '%Y-%m-%d'),
                    'last_observed_on', CASE WHEN last_observed_on IS NOT NULL THEN strftime(last_observed_on, '%Y-%m-%d') ELSE NULL END,
                    'clamped_reason', {_sql_quote(FUTURE_CLAMP_REASON)}
                )::VARCHAR AS rationale_or_detail,
                'internal_evidence_only' AS audience,
                {_sql_quote(CATEGORY_FUTURE_TYPO)} AS category,
                'Upstream LDA termination_date exceeds as_of + 1 year; clamped to GREATEST(valid_from, COALESCE(last_observed_on, valid_from)) with raw date preserved in evidence_locator.' AS reason,
                evidence_locator AS locator,
                'closed' AS disposition,
                {_sql_quote(RULING_FUTURE_TYPO)} AS ruling,
                {_sql_quote(edges_sha)} AS source_sha256
            FROM rel_clamped
            WHERE is_future_typo
            ORDER BY record_kind, category, left_source_system, left_source_identifier, right_source_identifier
            """).to_arrow_table()
            judgement_or_queue = _cast_to_schema(
                jq_raw,
                JUDGEMENT_OR_QUEUE_SCHEMA,
                label=f"{self.name}.judgement_or_queue",
            )

            return ConnectorOutput(
                entity_obs=entity_obs,
                id_claim=id_claim,
                rel_claim=rel_claim,
                label_claim=label_claim,
                judgement_or_queue=judgement_or_queue,
                source_pins=tuple(active_pins),
            )
        finally:
            con.close()


__all__ = [
    "CATEGORY_FUTURE_TYPO",
    "CATEGORY_HOUSE_COLLISION",
    "CATEGORY_SOLO_PERSON",
    "CORPORATE_INSTITUTIONAL_TOKENS",
    "CORPORATE_SUFFIX_REGEX",
    "CORP_REGISTRANT_METHOD_VERSION",
    "DEFAULT_LDA_REGISTRANTS_VISUAL_SHA256",
    "DUCKDB_LIMITS_SQL",
    "EXCLUDED_HOUSE_COLLISION_IDS",
    "EXCLUDED_LDA_REGISTRANT_IDS",
    "EXTERNAL_CORROB_METHOD_VERSION",
    "FILING_EVIDENCE_TABLES",
    "FILING_EVIDENCE_VERSION",
    "FUTURE_CLAMP_METHOD_VERSION",
    "FUTURE_CLAMP_REASON",
    "LDA_ASSERTERS",
    "LDA_CLIENT_ID_PATTERN",
    "LDA_CONNECTOR_ACTOR",
    "LDA_LOBBYIST_ID_PATTERN",
    "LDA_REGISTRANT_ID_PATTERN",
    "LDA_RELATIONSHIP_TYPES",
    "NATURAL_PERSON_COMMA_EXCLUSION_REGEX",
    "NATURAL_PERSON_HONORIFIC_EXCLUSION_REGEX",
    "NATURAL_PERSON_HONORIFIC_REGEX",
    "NATURAL_PERSON_LAST_FIRST_REGEX",
    "NATURAL_PERSON_STRICT_PREFIX_REGEX",
    "NATURAL_PERSON_TRAILING_ESQ_REGEX",
    "NATURAL_PERSON_US_STATE_TAIL_REGEX",
    "RULING_FUTURE_TYPO",
    "RULING_HOUSE_COLLISION",
    "RULING_SOLO_PERSON",
    "SELF_FILER_METHOD_VERSION",
    "STRICT_LEGAL_ENTITY_REGEX",
    "STRICT_LEGAL_ENTITY_TOKENS",
    "LdaLobbyingConnector",
    "check_filing_episode_pins",
    "future_typo_cutoff",
    "prepare_filing_evidence",
    "tier2_client_ref_id",
    "trace_filing_observations",
    "verify_filing_inputs",
]
