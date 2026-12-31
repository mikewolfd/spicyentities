"""Declarative Wave 3D connector for OpenStates CC0-1.0 50-State Legislatures.

Consumes pinned ``openstates_people``, ``openstates_organizations``, and
``openstates_roles`` Parquet tables from ``spicy-regs``.

Hard privacy & identity invariants:
1. Refuses personal/home PII columns (``email``, ``phone``, ``offices``,
   ``residential_address``, ``birth_date``); retains 4-digit ``birth_year`` only.
2. Mints Tier-1 ``ocd_person`` (``primary_role = 'state_legislator'``) and
   ``ocd_organization`` (``state_legislative_body`` / ``state_legislative_committee``).
3. Emits ``state_legislator_in`` (``ocd_person -> ocd_organization``),
   ``state_chamber_of`` (``ocd_organization -> ocd_organization``, Tarjan SCC cycle-free),
   and ``committee_member`` (``ocd_person -> ocd_organization``), plus ``other_names``
   as ``label_claim``.
4. Routes external ``bioguide`` / ``wikidata`` / ``votesmart`` / ``ballotpedia``
   IDs strictly via ``judgement_or_queue`` (zero bare name merges; Daniel Anderl
   judicial exclusion; zero ``open_held_keys`` anchor poisoning!).
"""

from __future__ import annotations

import json
import re
from collections.abc import Mapping
from dataclasses import dataclass, field
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any

from spicyentities.connector_spec import (
    ENTITY_OBS_SCHEMA,
    ID_CLAIM_SCHEMA,
    JUDGEMENT_OR_QUEUE_SCHEMA,
    LABEL_CLAIM_SCHEMA,
    REL_CLAIM_SCHEMA,
    ConnectorContext,
    ConnectorOutput,
    ExportTier,
    MintTier,
    RawVisualReviewRef,
    StatutoryWallAttestation,
    validate_arrow_table_schema,
    verify_input_pin,
)
from spicyentities.connectors._io import (
    compact_json as _compact_json,
)
from spicyentities.connectors._io import (
    open_bounded_duckdb as _open_duckdb,
)
from spicyentities.connectors._io import (
    parse_iso_date as _parse_iso_date,
)
from spicyentities.connectors._io import (
    register_parquet_view as _register_parquet_literal,
)
from spicyentities.connectors._io import (
    table_from_rows,
)
from spicyentities.names import normalize_name
from spicyentities.relationships import mention_identifier

OPENSTATES_METHOD_VERSION = "openstates-connector@1.0"
OPENSTATES_ACTOR = "connector:openstates"
OPENSTATES_RULING_EXTERNAL_ID = "openstates-external-id-review"

OCD_PERSON_RE = re.compile(
    r"^ocd-person/[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$"
)
OCD_ORG_RE = re.compile(
    r"^ocd-organization/[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$"
)
_FORBIDDEN_PII_COLUMNS = frozenset(
    {
        "email",
        "phone",
        "voice",
        "fax",
        "offices",
        "home_address",
        "residential_address",
        "birth_date",
    }
)
_EXTERNAL_ID_SYSTEMS = ("bioguide", "wikidata", "votesmart", "ballotpedia")


def _tarjan_cycle_nodes(edges: list[tuple[str, str]]) -> set[str]:
    """Return every node participating in a directed cycle (SCC size >= 2 or self-loop)."""
    adj: dict[str, list[str]] = {}
    nodes: set[str] = set()
    self_loops: set[str] = set()
    for src, dst in edges:
        nodes.add(src)
        nodes.add(dst)
        if src == dst:
            self_loops.add(src)
        adj.setdefault(src, []).append(dst)

    index = 0
    indices: dict[str, int] = {}
    lowlink: dict[str, int] = {}
    on_stack: set[str] = set()
    stack: list[str] = []
    cycle_nodes: set[str] = set(self_loops)

    def strongconnect(v: str) -> None:
        nonlocal index
        indices[v] = index
        lowlink[v] = index
        index += 1
        stack.append(v)
        on_stack.add(v)
        for w in adj.get(v, ()):
            if w not in indices:
                strongconnect(w)
                lowlink[v] = min(lowlink[v], lowlink[w])
            elif w in on_stack:
                lowlink[v] = min(lowlink[v], indices[w])
        if lowlink[v] == indices[v]:
            scc: list[str] = []
            while True:
                w = stack.pop()
                on_stack.remove(w)
                scc.append(w)
                if w == v:
                    break
            if len(scc) > 1:
                cycle_nodes.update(scc)

    for node in sorted(nodes):
        if node not in indices:
            strongconnect(node)
    return cycle_nodes


def _normalize_external_id(scheme: str, raw: object) -> str:
    val = str(raw or "").strip()
    if not val:
        return ""
    if scheme == "bioguide":
        return val.upper()
    if scheme == "wikidata":
        val = val.split("#", 1)[0].split("?", 1)[0].strip()
        if "/" in val:
            val = val.rstrip("/").rsplit("/", 1)[-1]
        return val.upper()
    if scheme == "votesmart":
        val = val.split("#", 1)[0].split("?", 1)[0].strip()
        digits = re.sub(r"\D+", "", val)
        return digits
    if scheme == "ballotpedia":
        val = val.split("#", 1)[0].split("?", 1)[0].strip()
        if "ballotpedia.org/" in val.lower():
            val = re.split(r"ballotpedia\.org/", val, maxsplit=1, flags=re.IGNORECASE)[-1].strip("/")
        return val.replace(" ", "_")
    return val


_GENERATIONAL_SUFFIXES: frozenset[str] = frozenset(
    {"jr", "sr", "ii", "iii", "iv", "v", "vi"}
)
_HONORIFIC_PREFIXES: frozenset[str] = frozenset(
    {"rep", "sen", "gov", "dr", "hon", "mr", "mrs", "ms", "prof", "rev", "del", "asm"}
)
_NICKNAME_GROUPS: tuple[frozenset[str], ...] = (
    frozenset({"william", "will", "bill", "billy", "willie", "liam"}),
    frozenset({"robert", "rob", "bob", "bobby", "robbie", "bert", "beto"}),
    frozenset({"james", "jim", "jimmy", "jamie"}),
    frozenset({"john", "johnny", "jack", "jon"}),
    frozenset({"jonathan", "jon", "johnny", "nathan"}),
    frozenset({"michael", "mike", "mikey", "mick"}),
    frozenset({"richard", "rich", "rick", "ricky", "dick", "richie"}),
    frozenset({"charles", "charlie", "chuck", "chas"}),
    frozenset({"edward", "ed", "eddie", "ted", "teddy", "ned"}),
    frozenset({"theodore", "ted", "teddy", "theo"}),
    frozenset({"thomas", "tom", "tommy"}),
    frozenset({"joseph", "joe", "joey"}),
    frozenset({"daniel", "dan", "danny"}),
    frozenset({"david", "dave", "davy"}),
    frozenset({"christopher", "chris"}),
    frozenset({"matthew", "matt"}),
    frozenset({"patrick", "pat", "paddy"}),
    frozenset({"patricia", "pat", "patty", "patti", "trish", "tricia"}),
    frozenset({"elizabeth", "liz", "lizzy", "beth", "betsy", "betty", "eliza", "libby"}),
    frozenset({"margaret", "meg", "peggy", "maggie", "marge", "margie", "greta"}),
    frozenset({"katherine", "catherine", "kathryn", "kate", "katie", "kathy", "cathy", "kit"}),
    frozenset({"susan", "suzanne", "sue", "susie", "suzy"}),
    frozenset({"anthony", "tony"}),
    frozenset({"nicholas", "nick", "nicky"}),
    frozenset({"stephen", "steven", "steve", "stevie"}),
    frozenset({"gregory", "greg"}),
    frozenset({"jeffrey", "geoffrey", "jeff", "geoff"}),
    frozenset({"kenneth", "ken", "kenny"}),
    frozenset({"lawrence", "laurence", "larry"}),
    frozenset({"ronald", "ron", "ronnie"}),
    frozenset({"donald", "don", "donnie"}),
    frozenset({"francis", "frank", "frankie"}),
    frozenset({"albert", "al", "bert"}),
    frozenset({"alan", "allan", "allen", "al"}),
    frozenset({"alexander", "alex", "lex"}),
    frozenset({"alexandra", "alex", "lexi", "sandy"}),
    frozenset({"andrew", "andy", "drew"}),
    frozenset({"samuel", "sam", "sammy"}),
    frozenset({"samantha", "sam", "sammy"}),
    frozenset({"benjamin", "ben", "benny"}),
    frozenset({"joshua", "josh"}),
    frozenset({"nathaniel", "nathan", "nate"}),
    frozenset({"peter", "pete"}),
    frozenset({"philip", "phillip", "phil"}),
    frozenset({"raymond", "ray"}),
    frozenset({"timothy", "tim", "timmy"}),
    frozenset({"deborah", "debra", "deb", "debbie", "debby"}),
    frozenset({"jennifer", "jen", "jenny"}),
    frozenset({"kimberly", "kim"}),
    frozenset({"rebecca", "becky", "becca"}),
    frozenset({"cynthia", "cindy"}),
    frozenset({"victoria", "vicky", "vicki", "tori"}),
    frozenset({"sandra", "sandy"}),
    frozenset({"pamela", "pam"}),
    frozenset({"barbara", "barb", "barbie", "babs"}),
    frozenset({"valerie", "val"}),
    frozenset({"amanda", "mandy"}),
    frozenset({"abigail", "abby", "gail"}),
    frozenset({"christine", "christina", "chris", "christy", "tina"}),
    frozenset({"stephanie", "steph"}),
    frozenset({"martin", "marty"}),
    frozenset({"gerald", "jerome", "gerry", "jerry"}),
    frozenset({"henry", "harry", "hank"}),
    frozenset({"bernard", "bernie"}),
    frozenset({"frederick", "fred", "freddie"}),
    frozenset({"harold", "hal", "harry"}),
    frozenset({"jacob", "jake"}),
    frozenset({"leonard", "len", "lenny"}),
    frozenset({"louis", "lewis", "lou", "louie"}),
    frozenset({"mitchell", "mitch"}),
    frozenset({"randall", "randy"}),
    frozenset({"russell", "russ"}),
    frozenset({"vincent", "vince"}),
    frozenset({"walter", "walt"}),
    frozenset({"wesley", "wes"}),
    frozenset({"zachary", "zac", "zach"}),
    frozenset({"douglas", "doug"}),
    frozenset({"bradley", "brad"}),
    frozenset({"curtis", "curt"}),
    frozenset({"dennis", "denny"}),
    frozenset({"eugene", "gene"}),
    frozenset({"howard", "howie"}),
    frozenset({"matthew", "mathew", "matt"}),
    frozenset({"phillip", "philip", "phil"}),
    frozenset({"roger", "rodger"}),
    frozenset({"scott", "scotty"}),
    frozenset({"terence", "terrence", "terry"}),
    frozenset({"theresa", "teresa", "terry", "tess", "tessa"}),
    frozenset({"virginia", "ginny"}),
    frozenset({"judith", "judy"}),
    frozenset({"dorothy", "dot", "dottie"}),
    frozenset({"eleanor", "ellie", "nora"}),
    frozenset({"ann", "anne", "annie", "nancy"}),
    frozenset({"mary", "molly", "polly"}),
    frozenset({"rafael", "ralph"}),
)
_NICKNAME_MAP: dict[str, set[str]] = {}
for _grp in _NICKNAME_GROUPS:
    for _tok in _grp:
        _NICKNAME_MAP.setdefault(_tok, set()).update(_grp)


def _split_name_parts(raw_name: str) -> tuple[list[str], str | None, tuple[str, ...]]:
    """Return ``(core_tokens, generational_suffix_or_none, hyphenated_surname_parts)``.

    Tracks raw hyphenated final-token surnames (e.g. ``Ocasio-Cortez`` -> ``("ocasio", "cortez")``)
    so hyphenated compound surnames match either surname component cleanly without confusing a
    3-token ``First Middle Last`` name with a 2-token ``First Middle`` name.
    """
    raw_words = [w for w in str(raw_name or "").strip().split() if w]
    # Strip trailing generational suffixes on raw words to locate the raw surname token.
    raw_core = list(raw_words)
    while raw_core and normalize_name(raw_core[0]) in _HONORIFIC_PREFIXES:
        raw_core = raw_core[1:]
    while raw_core and normalize_name(raw_core[-1]) in _GENERATIONAL_SUFFIXES:
        raw_core = raw_core[:-1]
    hyphen_parts: tuple[str, ...] = ()
    if raw_core and "-" in raw_core[-1]:
        parts = [p for p in (normalize_name(seg) for seg in raw_core[-1].split("-")) if p]
        if len(parts) >= 2:
            hyphen_parts = tuple(parts)

    toks = normalize_name(raw_name).split()
    while toks and toks[0] in _HONORIFIC_PREFIXES:
        toks = toks[1:]
    suffix: str | None = None
    while toks and toks[-1] in _GENERATIONAL_SUFFIXES:
        suffix = toks[-1]
        toks = toks[:-1]
    return toks, suffix, hyphen_parts


def _given_tokens_match(tok_a: str, tok_b: str, *, allow_initial: bool = False) -> bool:
    if not tok_a or not tok_b:
        return False
    if tok_a == tok_b:
        return True
    if allow_initial and (len(tok_a) == 1 or len(tok_b) == 1) and tok_a[0] == tok_b[0]:
        return True
    if len(tok_a) >= 2 and len(tok_b) >= 2 and tok_b in _NICKNAME_MAP.get(tok_a, ()):
        return True
    return False


def _single_name_pair_compatible(name_a: str, name_b: str) -> bool:
    toks_a, suf_a, hyph_a = _split_name_parts(name_a)
    toks_b, suf_b, hyph_b = _split_name_parts(name_b)
    if len(toks_a) < 2 or len(toks_b) < 2:
        return False
    if suf_a and suf_b and suf_a != suf_b:
        return False

    # Determine matched surname span so NO token can serve as both surname and given name!
    # 1. Exact final-token surname match (also handles "Maria de la Cruz" vs "Maria Cruz").
    # 2. Hyphenated compound surname match ("Alexandria Ocasio-Cortez" vs "Alexandria Ocasio"),
    #    requiring strictly preceding given tokens on both sides.
    # Never treat a middle name in an unhyphenated 3-token name ("John Michael Smith") as a
    # surname match against a 2-token name ("John Michael").
    given_a: list[str]
    given_b: list[str]
    if toks_a[-1] == toks_b[-1]:
        given_a = toks_a[:-1]
        given_b = toks_b[:-1]
    elif hyph_a and toks_b[-1] in hyph_a and len(toks_a) > len(hyph_a):
        given_a = toks_a[: -len(hyph_a)]
        given_b = toks_b[:-1]
    elif hyph_b and toks_a[-1] in hyph_b and len(toks_b) > len(hyph_b):
        given_a = toks_a[:-1]
        given_b = toks_b[: -len(hyph_b)]
    elif hyph_a and hyph_b and (set(hyph_a) & set(hyph_b)) and len(toks_a) > len(hyph_a) and len(toks_b) > len(hyph_b):
        given_a = toks_a[: -len(hyph_a)]
        given_b = toks_b[: -len(hyph_b)]
    else:
        return False

    if not given_a or not given_b:
        return False

    # Single-char initial matching is permitted STRICTLY for first-name vs first-name (idx 0 vs 0);
    # a middle initial ("John M. Smith") MUST NEVER match a first name ("Mary Smith")!
    for i, ga in enumerate(given_a):
        for j, gb in enumerate(given_b):
            if _given_tokens_match(ga, gb, allow_initial=(i == 0 and j == 0)):
                return True
    return False


def _person_match_compatible(
    *,
    os_name: str,
    os_aliases: tuple[str, ...],
    os_birth_year: int | None,
    base_norm_name: str,
    base_aliases: tuple[str, ...],
    base_birth_year: int | None,
) -> bool:
    """Hardened person sanity guard for OpenStates external-ID matches.

    Supports generational suffixes, nicknames, middle-name usage, hyphenated compound surnames,
    and other_names/entity_labels aliases while blocking father/son birth-year conflicts,
    cross-gender nicknames, middle-initial false matches, and mis-assigned external IDs!
    """
    if (
        os_birth_year is not None
        and base_birth_year is not None
        and abs(os_birth_year - base_birth_year) > 1
    ):
        return False

    # Check conflicting generational suffixes between canonical names when birth years don't confirm same person.
    _, os_suf, _ = _split_name_parts(os_name)
    _, base_suf, _ = _split_name_parts(base_norm_name)
    if (
        os_suf
        and base_suf
        and os_suf != base_suf
        and not (
            os_birth_year is not None
            and base_birth_year is not None
            and abs(os_birth_year - base_birth_year) <= 1
        )
    ):
        return False

    os_names = (os_name, *os_aliases)
    base_names = (base_norm_name, *base_aliases)
    for na in os_names:
        for nb in base_names:
            if _single_name_pair_compatible(na, nb):
                return True
    return False


def _probe_base_external_people(
    base_tables: Mapping[str, Path],
) -> dict[tuple[str, str], dict[str, Any]]:
    """Map ``(external_system, normalized_external_id) -> person metadata`` for redirect-resolved
    active/inactive publishable non-judicial base people (full Daniel Anderl multi-ID exclusion)."""
    people_path = base_tables.get("linked/people")
    ids_path = base_tables.get("linked/entity-identifiers")
    redir_path = base_tables.get("linked/entity-redirects")
    labels_path = base_tables.get("linked/entity-labels")
    if (
        not people_path
        or not ids_path
        or not Path(people_path).is_file()
        or not Path(ids_path).is_file()
    ):
        return {}
    con = _open_duckdb()
    try:
        _register_parquet_literal(con, "b_people", Path(people_path))
        _register_parquet_literal(con, "b_ids", Path(ids_path))
        if redir_path and Path(redir_path).is_file():
            _register_parquet_literal(con, "b_redir", Path(redir_path))
            redir_join = "LEFT JOIN b_redir AS r ON r.superseded_id = i.person_id"
            resolved_pid = "COALESCE(r.current_id, i.person_id)"
        else:
            redir_join = ""
            resolved_pid = "i.person_id"

        aliases_by_pid: dict[str, list[str]] = {}
        if labels_path and Path(labels_path).is_file():
            _register_parquet_literal(con, "b_labels", Path(labels_path))
            if redir_path and Path(redir_path).is_file():
                lbl_sql = """
                    SELECT COALESCE(r.current_id, l.entity_id) AS pid, l.label
                    FROM b_labels AS l
                    LEFT JOIN b_redir AS r ON r.superseded_id = l.entity_id
                    WHERE l.entity_kind = 'person' AND l.label IS NOT NULL
                """
            else:
                lbl_sql = """
                    SELECT entity_id AS pid, label
                    FROM b_labels
                    WHERE entity_kind = 'person' AND label IS NOT NULL
                """
            for pid_l, lbl in con.execute(lbl_sql).fetchall():
                if pid_l and lbl:
                    aliases_by_pid.setdefault(str(pid_l), []).append(str(lbl))

        p_cols = {str(r[0]).lower() for r in con.execute("DESCRIBE b_people").fetchall()}
        byear_expr = "p.birth_year" if "birth_year" in p_cols else "NULL::BIGINT AS birth_year"
        rows = con.execute(
            f"""
            WITH resolved_ids AS (
                SELECT i.source_system, i.source_identifier, i.is_primary,
                       {resolved_pid} AS resolved_person_id
                FROM b_ids AS i
                {redir_join}
                WHERE i.entity_kind = 'person'
                  AND i.person_id IS NOT NULL
            ),
            judicial_people AS (
                SELECT person_id FROM b_people
                WHERE primary_role IN ('judge', 'non_article_iii_judge')
                UNION
                SELECT resolved_person_id AS person_id FROM resolved_ids
                WHERE source_system IN ('fjc', 'courtlistener_person', 'scdb_justice')
            )
            SELECT ri.source_system, ri.source_identifier, p.person_id, p.normalized_name,
                   p.primary_role, {byear_expr}, prim.source_system AS prim_sys,
                   prim.source_identifier AS prim_id
            FROM resolved_ids AS ri
            JOIN b_people AS p ON p.person_id = ri.resolved_person_id
            JOIN b_ids AS prim
              ON prim.person_id = p.person_id
             AND prim.entity_kind = 'person'
             AND prim.is_primary = TRUE
            WHERE p.status IN ('active', 'inactive')
              AND p.audience = 'publishable'
              AND p.person_id NOT IN (SELECT person_id FROM judicial_people)
              AND ri.source_system IN ('bioguide', 'wikidata', 'votesmart', 'ballotpedia')
            ORDER BY ri.source_system ASC, ri.source_identifier ASC,
                     p.person_id ASC, prim.source_system ASC, prim.source_identifier ASC
            """
        ).fetchall()
        result: dict[tuple[str, str], dict[str, Any]] = {}
        ambiguous_keys: set[tuple[str, str]] = set()
        for sys_name, ident, pid, norm_name, role, byear, prim_sys, prim_id in rows:
            scheme = str(sys_name)
            norm_id = _normalize_external_id(scheme, ident)
            if not norm_id:
                continue
            key = (scheme, norm_id)
            if key in ambiguous_keys:
                continue
            pid_s = str(pid)
            existing = result.get(key)
            if existing is not None:
                if existing["person_id"] != pid_s:
                    # External ID collides across >1 distinct base person_ids -> quarantine (never overwrite!).
                    ambiguous_keys.add(key)
                    del result[key]
                continue
            result[key] = {
                "person_id": pid_s,
                "normalized_name": str(norm_name or ""),
                "primary_role": str(role or ""),
                "birth_year": int(byear) if byear is not None else None,
                "primary_system": str(prim_sys),
                "primary_identifier": str(prim_id),
                "aliases": tuple(sorted(set(aliases_by_pid.get(pid_s, ())))),
            }
        return result
    finally:
        con.close()


_FEC_CANDIDATE_STATE_RE = re.compile(r"^[HSP][0-9]([A-Z]{2})[A-Z0-9]+$")


def _probe_base_name_birth_year_legislators(
    base_tables: Mapping[str, Path],
) -> dict[tuple[str, int], list[dict[str, Any]]]:
    """Index redirect-resolved, non-judicial publishable base Congress ``legislator`` rows by ``(normalized_name, birth_year)``.

    Requires:
    - redirect-resolved ``bioguide`` anchor (Daniel Anderl multi-ID exclusion applies across redirects),
    - explicit non-empty ``states`` evidence from redirect-resolved ``fec_candidate`` IDs (never wildcarded).
    """
    people_path = base_tables.get("linked/people")
    ids_path = base_tables.get("linked/entity-identifiers")
    redir_path = base_tables.get("linked/entity-redirects")
    if (
        not people_path
        or not ids_path
        or not Path(people_path).is_file()
        or not Path(ids_path).is_file()
    ):
        return {}
    con = _open_duckdb()
    try:
        _register_parquet_literal(con, "b_people", Path(people_path))
        _register_parquet_literal(con, "b_ids", Path(ids_path))
        p_cols = {str(r[0]).lower() for r in con.execute("DESCRIBE b_people").fetchall()}
        if "birth_year" not in p_cols or "normalized_name" not in p_cols:
            return {}
        if redir_path and Path(redir_path).is_file():
            _register_parquet_literal(con, "b_redir", Path(redir_path))
            redir_join = "LEFT JOIN b_redir AS r ON r.superseded_id = i.person_id"
            resolved_pid = "COALESCE(r.current_id, i.person_id)"
        else:
            redir_join = ""
            resolved_pid = "i.person_id"
        rows = con.execute(
            f"""
            WITH resolved_ids AS (
                SELECT i.source_system, i.source_identifier, {resolved_pid} AS resolved_person_id
                FROM b_ids AS i
                {redir_join}
                WHERE i.entity_kind = 'person'
                  AND i.person_id IS NOT NULL
            ),
            judicial_people AS (
                SELECT person_id FROM b_people
                WHERE primary_role IN ('judge', 'non_article_iii_judge')
                UNION
                SELECT resolved_person_id AS person_id FROM resolved_ids
                WHERE source_system IN ('fjc', 'courtlistener_person', 'scdb_justice')
            ),
            congress_people AS (
                SELECT DISTINCT resolved_person_id AS person_id FROM resolved_ids
                WHERE source_system = 'bioguide'
            )
            SELECT p.person_id, p.normalized_name, p.birth_year,
                   prim.source_system AS prim_sys, prim.source_identifier AS prim_id
            FROM b_people AS p
            JOIN congress_people AS cp ON cp.person_id = p.person_id
            JOIN b_ids AS prim
              ON prim.person_id = p.person_id
             AND prim.entity_kind = 'person'
             AND prim.is_primary = TRUE
            WHERE p.primary_role = 'legislator'
              AND p.status IN ('active', 'inactive')
              AND p.audience = 'publishable'
              AND p.birth_year IS NOT NULL
              AND p.normalized_name IS NOT NULL
              AND TRIM(p.normalized_name) <> ''
              AND p.person_id NOT IN (SELECT person_id FROM judicial_people)
            ORDER BY p.person_id ASC, prim.source_system ASC, prim.source_identifier ASC
            """
        ).fetchall()
        states_by_pid: dict[str, set[str]] = {}
        for pid_s, fec_id in con.execute(
            f"""
            SELECT {resolved_pid} AS resolved_person_id, i.source_identifier
            FROM b_ids AS i
            {redir_join}
            WHERE i.entity_kind = 'person'
              AND i.person_id IS NOT NULL
              AND i.source_system = 'fec_candidate'
            """
        ).fetchall():
            if not pid_s or not fec_id:
                continue
            m = _FEC_CANDIDATE_STATE_RE.fullmatch(str(fec_id).strip().upper())
            if m and m.group(1) != "US":
                states_by_pid.setdefault(str(pid_s), set()).add(m.group(1))
        out: dict[tuple[str, int], list[dict[str, Any]]] = {}
        seen_pids: set[str] = set()
        for pid, norm_name, byear, prim_sys, prim_id in rows:
            pid_s = str(pid)
            if pid_s in seen_pids:
                continue
            seen_pids.add(pid_s)
            norm_s = normalize_name(str(norm_name))
            if len(norm_s.split()) < 2:
                continue
            key = (norm_s, int(byear))
            out.setdefault(key, []).append(
                {
                    "person_id": pid_s,
                    "normalized_name": norm_s,
                    "birth_year": int(byear),
                    "primary_system": str(prim_sys),
                    "primary_identifier": str(prim_id),
                    "states": frozenset(states_by_pid.get(pid_s, ())),
                }
            )
        return out
    finally:
        con.close()


def _surname_compatible(name_a: str, name_b: str) -> bool:
    return _single_name_pair_compatible(name_a, name_b)


@dataclass(frozen=True, slots=True)
class OpenStatesConnector:
    """Declarative Wave 3D connector for OpenStates CC0-1.0 50-state legislatures."""

    name: str = "openstates"
    version: str = "3d.2.0"
    export_tier: ExportTier = "public_clean"
    mint_tier: MintTier = "tier1_minted"
    defer_unverified_crosslinks: bool = False
    emit_judgements: bool = True
    statutory_wall_attestation: StatutoryWallAttestation = field(
        default_factory=lambda: StatutoryWallAttestation(
            excludes_52_usc_30111_a_4=True,
            excludes_5_usc_13107=True,
            excludes_daniel_anderl_pii=True,
            ein_never_merge_key=True,
            private_individuals_internal=True,
            notes=(
                "Reads CC0-1.0 OpenStates 50-state legislator/chamber/committee YAML exports with "
                "all personal/home phone, email, residential addresses, and full birth dates stripped; "
                "external IDs route strictly via judgement_or_queue with zero bare-name merges."
            ),
        )
    )
    raw_visual_review_ref: RawVisualReviewRef = field(
        default_factory=lambda: RawVisualReviewRef(
            ticket_id="ss-wave3d-openstates",
            review_doc_path="evaluation/visual-reviews/openstates-people.md",
            original_path="raw/openstates/people-archive.zip",
            original_sha256="d" * 64,
            locator_or_page="data/tx/legislature/sample.yml",
            viewed_image_path="evaluation/visual-reviews/openstates-sample.png",
            sample_limits="Phase A fixture-verified contract; full live OpenStates archive visual review pinned prior to 3-INT Step 5.",
            disposition="unresolved_gap",
        )
    )
    lineage_entry_ref: str = "evaluation/lineage.md#openstates-people"
    identifier_systems: tuple[str, ...] = (
        "ocd_person",
        "ocd_organization",
        "bioguide",
        "wikidata",
        "votesmart",
        "ballotpedia",
    )
    relationship_types: tuple[str, ...] = (
        "state_legislator_in",
        "state_chamber_of",
        "committee_member",
    )
    asserters: tuple[str, ...] = (
        "openstates:people",
        "openstates:committees",
        "openstates:organizations",
    )

    def extract(self, ctx: ConnectorContext) -> ConnectorOutput:
        for required_pin in (
            "openstates_people",
            "openstates_organizations",
            "openstates_roles",
        ):
            if required_pin not in ctx.input_pins:
                raise ValueError(
                    f"OpenStatesConnector requires pinned input {required_pin!r} in ctx.input_pins"
                )

        people_pin = ctx.input_pins["openstates_people"]
        orgs_pin = ctx.input_pins["openstates_organizations"]
        roles_pin = ctx.input_pins["openstates_roles"]
        people_sha, _ = verify_input_pin(people_pin)
        orgs_sha, _ = verify_input_pin(orgs_pin)
        roles_sha, _ = verify_input_pin(roles_pin)

        base_ext_people = _probe_base_external_people(ctx.base_tables)
        base_name_byear_legs = _probe_base_name_birth_year_legislators(ctx.base_tables)
        now_utc = datetime(ctx.as_of.year, ctx.as_of.month, ctx.as_of.day, tzinfo=UTC)

        con = _open_duckdb()
        try:
            _register_parquet_literal(con, "os_people", Path(people_pin.path))
            _register_parquet_literal(con, "os_orgs", Path(orgs_pin.path))
            _register_parquet_literal(con, "os_roles", Path(roles_pin.path))

            p_cols = {
                str(r[0]).lower() for r in con.execute("DESCRIBE os_people").fetchall()
            }
            leaked_pii = p_cols & _FORBIDDEN_PII_COLUMNS
            if leaked_pii:
                raise ValueError(
                    f"OpenStatesConnector refuses personal PII column(s): {sorted(leaked_pii)}"
                )

            role_bucket_expr = (
                "role_bucket"
                if "role_bucket" in p_cols
                else "'legislature'::VARCHAR AS role_bucket"
            )
            people_rows = con.execute(
                f"""
                SELECT ocd_person_id, name, birth_year, primary_party,
                       other_names_json, external_ids_json, state_code, record_status,
                       {role_bucket_expr}
                FROM os_people
                ORDER BY ocd_person_id ASC
                """
            ).fetchall()
            org_rows = con.execute(
                """
                SELECT ocd_organization_id, name, classification, chamber,
                       state_code, parent_organization_id
                FROM os_orgs
                ORDER BY ocd_organization_id ASC
                """
            ).fetchall()
            role_rows = con.execute(
                """
                SELECT role_record_id, ocd_person_id, role_kind, role_type,
                       ocd_organization_id, district, party, role_title,
                       start_date, end_date
                FROM os_roles
                ORDER BY role_record_id ASC
                """
            ).fetchall()
        finally:
            con.close()

        entity_obs_rows: list[dict[str, Any]] = []
        id_claim_rows: list[dict[str, Any]] = []
        rel_claim_rows: list[dict[str, Any]] = []
        label_claim_rows: list[dict[str, Any]] = []
        jq_rows: list[dict[str, Any]] = []

        valid_org_ids: set[str] = set()
        org_parent_edges: list[tuple[str, str]] = []
        org_records_clean: list[tuple[str, str, str, str | None, str | None]] = []

        for oid_raw, name_raw, cls_raw, _chamber, st_raw, parent_raw in org_rows:
            oid = str(oid_raw or "").strip()
            name = str(name_raw or "").strip()
            if not OCD_ORG_RE.fullmatch(oid) or not name:
                continue
            valid_org_ids.add(oid)
            parent = str(parent_raw or "").strip() or None
            if parent and not OCD_ORG_RE.fullmatch(parent):
                parent = None
            org_records_clean.append(
                (oid, name, str(cls_raw or "committee").lower(), st_raw, parent)
            )

        for oid, _name, _cls, _st, parent in org_records_clean:
            if parent and parent in valid_org_ids:
                org_parent_edges.append((oid, parent))
        cycle_orgs = _tarjan_cycle_nodes(org_parent_edges)

        # 1. Organizations (legislatures, chambers, committees) + state_chamber_of hierarchy edges.
        for oid, name, cls_val, st_raw, parent in org_records_clean:
            role_kind = (
                "state_legislative_committee"
                if cls_val == "committee"
                else "state_legislative_body"
            )
            valid_parent = (
                parent
                if (
                    parent
                    and parent in valid_org_ids
                    and oid not in cycle_orgs
                    and parent not in cycle_orgs
                )
                else None
            )
            st_val = (
                str(st_raw).upper()
                if (st_raw and re.fullmatch(r"[A-Za-z]{2}", str(st_raw)))
                else None
            )
            loc = f"spicy-regs:openstates_organizations@sha256:{orgs_sha}#{_compact_json({'ocd_organization_id': oid})}"
            entity_obs_rows.append(
                {
                    "obs_key": f"openstates-org:{oid}",
                    "entity_kind": "organization",
                    "anchor_system": "ocd_organization",
                    "anchor_identifier": oid,
                    "canonical_name": name,
                    "normalized_name": normalize_name(name) or name.lower(),
                    "role_or_kind": role_kind,
                    "parent_anchor_system": "ocd_organization"
                    if valid_parent
                    else None,
                    "parent_anchor_identifier": valid_parent,
                    "state": st_val,
                    "country": "US",
                    "birth_year": None,
                    "status": "active",
                    "audience": "publishable",
                    "mint_tier": "tier1_minted",
                    "source_sha256": orgs_sha,
                    "evidence_locator": loc,
                }
            )
            if valid_parent:
                rel_claim_rows.append(
                    {
                        "relationship_type": "state_chamber_of",
                        "subject_kind": "organization",
                        "subject_system": "ocd_organization",
                        "subject_identifier": oid,
                        "subject_mention_text": None,
                        "object_kind": "organization",
                        "object_system": "ocd_organization",
                        "object_identifier": valid_parent,
                        "object_mention_text": None,
                        "valid_from": ctx.as_of,
                        "valid_through": None,
                        "validity_basis": "snapshot",
                        "first_observed_on": ctx.as_of,
                        "last_observed_on": ctx.as_of,
                        "observation_count": 1,
                        "role_detail": cls_val,
                        "asserted_by": "openstates:organizations",
                        "method_version": OPENSTATES_METHOD_VERSION,
                        "evidence_locator": loc,
                        "assertion_basis": "publisher_stated",
                        "audience": "publishable",
                        "source_sha256": orgs_sha,
                    }
                )

        # 2. People (state legislators & state executives) + other_names labels + external IDs via judgement_or_queue.
        # Pre-pass: detect multiple distinct ocd_person rows claiming the same base_pid in one snapshot!
        parsed_people: list[dict[str, Any]] = []
        explicit_pid_claimants: dict[str, set[str]] = {}
        for (
            pid_raw,
            name_raw,
            birth_year_raw,
            _party,
            other_json,
            ext_json,
            st_raw,
            rec_status,
            role_bucket_raw,
        ) in people_rows:
            pid = str(pid_raw or "").strip()
            name = str(name_raw or "").strip()
            if not OCD_PERSON_RE.fullmatch(pid) or not name:
                continue
            ext_map = json.loads(ext_json or "{}")
            other_names = tuple(
                str(a).strip() for a in json.loads(other_json or "[]") if str(a or "").strip()
            )
            byear_int = int(birth_year_raw) if birth_year_raw is not None else None
            compatible_hits: list[tuple[str, str, str, str, str, str]] = []
            unmatched_ext: list[tuple[str, str]] = []
            for scheme in _EXTERNAL_ID_SYSTEMS:
                for ext_val in ext_map.get(scheme, ()):
                    raw_val = str(ext_val).strip()
                    norm_val = _normalize_external_id(scheme, raw_val)
                    if not raw_val or not norm_val:
                        continue
                    base_hit = base_ext_people.get((scheme, norm_val))
                    if base_hit is not None and _person_match_compatible(
                        os_name=name,
                        os_aliases=other_names,
                        os_birth_year=byear_int,
                        base_norm_name=base_hit["normalized_name"],
                        base_aliases=base_hit["aliases"],
                        base_birth_year=base_hit["birth_year"],
                    ):
                        compatible_hits.append(
                            (
                                scheme,
                                norm_val,
                                base_hit["person_id"],
                                base_hit["normalized_name"],
                                base_hit["primary_system"],
                                base_hit["primary_identifier"],
                            )
                        )
                    else:
                        unmatched_ext.append((scheme, raw_val))
            explicit_pids = {h[2] for h in compatible_hits}
            if len(explicit_pids) == 1:
                explicit_pid_claimants.setdefault(next(iter(explicit_pids)), set()).add(pid)
            parsed_people.append(
                {
                    "pid": pid,
                    "name": name,
                    "other_names": other_names,
                    "birth_year": byear_int,
                    "other_json": other_json,
                    "st_raw": st_raw,
                    "rec_status": rec_status,
                    "role_bucket": str(role_bucket_raw or "legislature").strip().lower(),
                    "compatible_hits": compatible_hits,
                    "name_byear_hit": None,
                    "unmatched_ext": unmatched_ext,
                    "distinct_base_pids": explicit_pids,
                }
            )

        # Pass 2: resolve weak (normalized_name, birth_year, state) fallback strictly AFTER explicit
        # external-ID claimants so a weak fallback can NEVER cancel a verified explicit match!
        colliding_explicit_pids = {
            bpid for bpid, claimers in explicit_pid_claimants.items() if len(claimers) > 1
        }
        explicit_claimed_pids = set(explicit_pid_claimants)
        fallback_pid_claimants: dict[str, set[str]] = {}
        for pinfo in parsed_people:
            if pinfo["compatible_hits"] or self.defer_unverified_crosslinks:
                continue
            if pinfo["role_bucket"] != "legislature":
                continue
            # Never invoke fallback when OpenStates carries an unmatched/contradictory bioguide ID
            # or an authoritative external ID that disagrees with base_ext_people.
            has_contradictory_ext = any(
                sc == "bioguide" or (sc, _normalize_external_id(sc, raw_v)) in base_ext_people
                for sc, raw_v in pinfo["unmatched_ext"]
            )
            if has_contradictory_ext:
                continue
            byear_int = pinfo["birth_year"]
            st_raw = pinfo["st_raw"]
            st_upper = (
                str(st_raw).upper()
                if (st_raw and re.fullmatch(r"[A-Za-z]{2}", str(st_raw)))
                else None
            )
            norm_os_name = normalize_name(pinfo["name"])
            if (
                not st_upper
                or byear_int is None
                or not (1850 <= byear_int <= ctx.as_of.year - 18)
                or len(norm_os_name.split()) < 2
            ):
                continue
            candidates = [
                c
                for c in base_name_byear_legs.get((norm_os_name, byear_int), ())
                if c["person_id"] not in explicit_claimed_pids
                and st_upper in c["states"]
                and _person_match_compatible(
                    os_name=pinfo["name"],
                    os_aliases=pinfo["other_names"],
                    os_birth_year=byear_int,
                    base_norm_name=c["normalized_name"],
                    base_aliases=(),
                    base_birth_year=c["birth_year"],
                )
            ]
            if len(candidates) == 1:
                hit = candidates[0]
                pinfo["name_byear_hit"] = hit
                pinfo["distinct_base_pids"] = {hit["person_id"]}
                fallback_pid_claimants.setdefault(hit["person_id"], set()).add(pinfo["pid"])

        colliding_base_pids = colliding_explicit_pids | {
            bpid for bpid, claimers in fallback_pid_claimants.items() if len(claimers) > 1
        }

        valid_person_ids: set[str] = set()
        for pinfo in parsed_people:
            pid = pinfo["pid"]
            name = pinfo["name"]
            valid_person_ids.add(pid)
            st_raw = pinfo["st_raw"]
            st_val = (
                str(st_raw).upper()
                if (st_raw and re.fullmatch(r"[A-Za-z]{2}", str(st_raw)))
                else None
            )
            status = (
                "inactive"
                if str(pinfo["rec_status"] or "").lower() == "retired"
                else "active"
            )
            byear = pinfo["birth_year"]
            role_or_kind = (
                "executive_official"
                if pinfo["role_bucket"] == "executive"
                else "state_legislator"
            )
            loc = f"spicy-regs:openstates_people@sha256:{people_sha}#{_compact_json({'ocd_person_id': pid})}"

            compatible_hits = pinfo["compatible_hits"]
            unmatched_ext = list(pinfo["unmatched_ext"])
            distinct_base_pids = pinfo["distinct_base_pids"]
            unique_target_pid = (
                next(iter(distinct_base_pids)) if len(distinct_base_pids) == 1 else None
            )

            if (
                not self.defer_unverified_crosslinks
                and unique_target_pid is not None
                and unique_target_pid not in colliding_base_pids
            ):
                name_byear_hit = pinfo["name_byear_hit"]
                if compatible_hits:
                    # Single unambiguous corroborated base legislator (no intra-snapshot collision)!
                    _sc0, _v0, _bpid0, _bnorm0, prim_sys, prim_id = compatible_hits[0]
                    judge_pairs = [
                        (
                            scheme,
                            val,
                            f"OpenStates explicit {scheme}={val} corroborated by compatible name ({name!r} ~ {base_norm_name!r})",
                            {"ocd_person_id": pid, "scheme": scheme, "id": val},
                        )
                        for scheme, val, _bpid, base_norm_name, _ps, _pi in compatible_hits
                    ]
                else:
                    assert name_byear_hit is not None
                    prim_sys = name_byear_hit["primary_system"]
                    prim_id = name_byear_hit["primary_identifier"]
                    st_note = f",state={st_val}" if (st_val and st_val in name_byear_hit["states"]) else ""
                    judge_pairs = [
                        (
                            prim_sys,
                            prim_id,
                            f"OpenStates exact (normalized_name,birth_year=({name_byear_hit['normalized_name']!r},{byear}){st_note}) matched unique base legislator {name_byear_hit['person_id']}",
                            {"ocd_person_id": pid, "matched_on": "normalized_name_birth_year", "birth_year": byear},
                        )
                    ]
                label_anchor_sys, label_anchor_id = prim_sys, prim_id
                id_claim_rows.append(
                    {
                        "entity_kind": "person",
                        "anchor_system": prim_sys,
                        "anchor_identifier": prim_id,
                        "source_system": "ocd_person",
                        "source_identifier": pid,
                        "is_primary": False,
                        "valid_from": None,
                        "valid_through": None,
                        "audience": "publishable",
                        "evidence_grade": "E3",
                        "method_version": OPENSTATES_METHOD_VERSION,
                        "source_sha256": people_sha,
                        "evidence_locator": loc,
                    }
                )
                if self.emit_judgements:
                    for scheme, val, rationale, loc_meta in judge_pairs:
                        ext_loc = f"spicy-regs:openstates_people@sha256:{people_sha}#{_compact_json(loc_meta)}"
                        jq_rows.append(
                            {
                                "record_kind": "judgement",
                                "entity_kind": "person",
                                "left_source_system": "ocd_person",
                                "left_source_identifier": pid,
                                "right_source_system": scheme,
                                "right_source_identifier": val,
                                "verdict_or_proposed": "positive",
                                "evidence_grade": "E3",
                                "method_version": OPENSTATES_METHOD_VERSION,
                                "actor": OPENSTATES_ACTOR,
                                "created_at": now_utc,
                                "retracted_at": None,
                                "rationale_or_detail": rationale,
                                "audience": "publishable",
                                "category": None,
                                "reason": None,
                                "locator": ext_loc,
                                "disposition": None,
                                "ruling": None,
                                "source_sha256": people_sha,
                            }
                        )
            else:
                # Mint fresh Tier-1 state_legislator (or executive_official for executive/ bucket) anchored on ocd_person.
                label_anchor_sys, label_anchor_id = "ocd_person", pid
                entity_obs_rows.append(
                    {
                        "obs_key": f"openstates-person:{pid}",
                        "entity_kind": "person",
                        "anchor_system": "ocd_person",
                        "anchor_identifier": pid,
                        "canonical_name": name,
                        "normalized_name": normalize_name(name) or name.lower(),
                        "role_or_kind": role_or_kind,
                        "parent_anchor_system": None,
                        "parent_anchor_identifier": None,
                        "state": st_val,
                        "country": "US",
                        "birth_year": byear,
                        "status": status,
                        "audience": "publishable",
                        "mint_tier": "tier1_minted",
                        "source_sha256": people_sha,
                        "evidence_locator": loc,
                    }
                )
                # Conflicting multi-person or duplicate-snapshot-claimant external IDs route to review_queue without poisoning ocd_person.
                for scheme, val, _bpid, _bnorm, _ps, _pi in compatible_hits:
                    unmatched_ext.append((scheme, val))

            # Queue any remaining unmatched / conflicting external IDs via person_mention handle (zero open_held_keys collision!).
            for scheme, val in unmatched_ext:
                ext_loc = f"spicy-regs:openstates_people@sha256:{people_sha}#{_compact_json({'ocd_person_id': pid, 'scheme': scheme, 'id': val})}"
                handle = mention_identifier("openstates-extid", f"{pid}|{scheme}|{val}")
                jq_rows.append(
                    {
                        "record_kind": "review_queue",
                        "entity_kind": "person",
                        "left_source_system": "person_mention",
                        "left_source_identifier": handle,
                        "right_source_system": None,
                        "right_source_identifier": None,
                        "verdict_or_proposed": "positive",
                        "evidence_grade": None,
                        "method_version": OPENSTATES_METHOD_VERSION,
                        "actor": OPENSTATES_ACTOR,
                        "created_at": now_utc,
                        "retracted_at": None,
                        "rationale_or_detail": f"ocd_person={pid}; candidate_{scheme}={val}; openstates_name={name}",
                        "audience": "internal_evidence_only",
                        "category": "openstates-external-id",
                        "reason": "OpenStates external ID awaiting corroborated base match / precision_gate",
                        "locator": ext_loc,
                        "disposition": "held",
                        "ruling": OPENSTATES_RULING_EXTERNAL_ID,
                        "source_sha256": people_sha,
                    }
                )

            # other_names -> label_claim
            seen_labels: set[str] = {name}
            for alias in json.loads(pinfo["other_json"] or "[]"):
                alias_clean = str(alias or "").strip()
                if not alias_clean or alias_clean in seen_labels:
                    continue
                seen_labels.add(alias_clean)
                label_claim_rows.append(
                    {
                        "entity_kind": "person",
                        "anchor_system": label_anchor_sys,
                        "anchor_identifier": label_anchor_id,
                        "label_kind": "alias",
                        "label": alias_clean,
                        "tenure": 0,
                        "valid_from": None,
                        "valid_through": None,
                        "source_sha256": people_sha,
                    }
                )

        # 3. Roles -> state_legislator_in (openstates:people) and committee_member (openstates:committees).
        seen_rel_keys: set[tuple[str, str, str, date]] = set()
        for (
            rid,
            pid_raw,
            rkind,
            _rtype,
            oid_raw,
            district,
            party,
            rtitle,
            sdate_raw,
            edate_raw,
        ) in role_rows:
            pid = str(pid_raw or "").strip()
            oid = str(oid_raw or "").strip()
            if pid not in valid_person_ids or oid not in valid_org_ids:
                continue
            start_d = _parse_iso_date(sdate_raw)
            end_d = _parse_iso_date(edate_raw)
            if start_d and end_d and start_d > end_d:
                continue
            # Monotonic date invariants: handle retired (None, past_end) and incoming (future_start, None) safely!
            eff_from = start_d or end_d or ctx.as_of
            vbasis = "stated" if start_d is not None else "snapshot"
            last_obs = end_d if end_d is not None else max(eff_from, ctx.as_of)

            if rkind == "committee_member":
                rel_type = "committee_member"
                asserter = "openstates:committees"
                detail = str(rtitle or "member").strip()
            else:
                rel_type = "state_legislator_in"
                asserter = "openstates:people"
                dist_part = str(district or "").strip()
                party_part = str(party or "").strip()
                detail = (
                    f"{dist_part}:{party_part}" if (dist_part or party_part) else None
                )

            rkey = (rel_type, pid, oid, eff_from)
            if rkey in seen_rel_keys:
                continue
            seen_rel_keys.add(rkey)
            loc = f"spicy-regs:openstates_roles@sha256:{roles_sha}#{_compact_json({'role_record_id': str(rid)})}"
            rel_claim_rows.append(
                {
                    "relationship_type": rel_type,
                    "subject_kind": "person",
                    "subject_system": "ocd_person",
                    "subject_identifier": pid,
                    "subject_mention_text": None,
                    "object_kind": "organization",
                    "object_system": "ocd_organization",
                    "object_identifier": oid,
                    "object_mention_text": None,
                    "valid_from": eff_from,
                    "valid_through": end_d,
                    "validity_basis": vbasis,
                    "first_observed_on": eff_from,
                    "last_observed_on": last_obs,
                    "observation_count": 1,
                    "role_detail": detail,
                    "asserted_by": asserter,
                    "method_version": OPENSTATES_METHOD_VERSION,
                    "evidence_locator": loc,
                    "assertion_basis": "publisher_stated",
                    "audience": "publishable",
                    "source_sha256": roles_sha,
                }
            )

        entity_obs = table_from_rows(entity_obs_rows, ENTITY_OBS_SCHEMA)
        id_claim = table_from_rows(id_claim_rows, ID_CLAIM_SCHEMA)
        rel_claim = table_from_rows(rel_claim_rows, REL_CLAIM_SCHEMA)
        label_claim = table_from_rows(label_claim_rows, LABEL_CLAIM_SCHEMA)
        judgement_or_queue = table_from_rows(jq_rows, JUDGEMENT_OR_QUEUE_SCHEMA)

        for label, tbl, schema in (
            ("entity_obs", entity_obs, ENTITY_OBS_SCHEMA),
            ("id_claim", id_claim, ID_CLAIM_SCHEMA),
            ("rel_claim", rel_claim, REL_CLAIM_SCHEMA),
            ("label_claim", label_claim, LABEL_CLAIM_SCHEMA),
            ("judgement_or_queue", judgement_or_queue, JUDGEMENT_OR_QUEUE_SCHEMA),
        ):
            validate_arrow_table_schema(tbl, schema, label=f"{self.name}.{label}")

        return ConnectorOutput(
            entity_obs=entity_obs,
            id_claim=id_claim,
            rel_claim=rel_claim,
            label_claim=label_claim,
            judgement_or_queue=judgement_or_queue,
            source_pins=(people_pin, orgs_pin, roles_pin),
        )
