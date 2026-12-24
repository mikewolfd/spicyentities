"""Tests for Juice Tier-0 Batch 2: J0-6 state_charters (OR/8-state/mergers/history), J0-8 openstates + guards/entity_graph, and J1-4 crosswalks + coverage_ledger."""

from __future__ import annotations

import json
from datetime import date
from hashlib import sha256
from pathlib import Path
from typing import Any

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from spicyentities import connector_engine, entity_graph, guards, publish_public
from spicyentities.connector_spec import (
    ENTITY_OBS_SCHEMA,
    ID_CLAIM_SCHEMA,
    JUDGEMENT_OR_QUEUE_SCHEMA,
    LABEL_CLAIM_SCHEMA,
    REL_CLAIM_SCHEMA,
    ConnectorContext,
    ConnectorInputPin,
    ConnectorOutput,
    validate_connector_registration,
)
from spicyentities.connectors.openstates import (
    OpenStatesConnector,
    _person_match_compatible,
)
from spicyentities.connectors.state_charters import (
    GLEIF_STATE_SOS_RA_CODES,
    RULING_MANAGER_AMBIGUOUS,
    RULING_MERGER_CYCLE,
    StateChartersConnector,
    _assert_charters_privacy_and_tier2_invariants,
    normalize_charter_number_for_gleif_match,
)

AS_OF = date(2026, 12, 24)
REPO_ROOT = Path(__file__).resolve().parents[1]


def _pin_parquet(
    path: Path, rows: list[dict[str, Any]], *, system: str = "state_charter"
) -> ConnectorInputPin:
    path.parent.mkdir(parents=True, exist_ok=True)
    pq.write_table(pa.Table.from_pylist(rows), path)
    return ConnectorInputPin(
        system=system,
        provenance="catalog",
        path=path,
        sha256=sha256(path.read_bytes()).hexdigest(),
        observed_at="2026-12-24T00:00:00Z",
        scope=f"test:{path.stem}",
    )


def test_state_charters_or_fix_8state_gleif_ra_mergers_name_history_and_blind_review_fixes(
    tmp_path: Path,
) -> None:
    # Live-verified GLEIF RA codes (note NY=RA000628, VA=RA000639, WA=RA000641!)
    assert GLEIF_STATE_SOS_RA_CODES["US-CO"] == frozenset({"RA000599"})
    assert GLEIF_STATE_SOS_RA_CODES["US-CT"] == frozenset({"RA000600"})
    assert GLEIF_STATE_SOS_RA_CODES["US-FL"] == frozenset({"RA000603"})
    assert GLEIF_STATE_SOS_RA_CODES["US-NY"] == frozenset({"RA000628"})
    assert GLEIF_STATE_SOS_RA_CODES["US-OR"] == frozenset({"RA000631"})
    assert GLEIF_STATE_SOS_RA_CODES["US-PA"] == frozenset({"RA000632"})
    assert GLEIF_STATE_SOS_RA_CODES["US-TX"] == frozenset({"RA000637"})
    assert GLEIF_STATE_SOS_RA_CODES["US-VA"] == frozenset({"RA000639"})
    assert GLEIF_STATE_SOS_RA_CODES["US-WA"] == frozenset({"RA000641"})

    # Normalization: OR hyphens, TX 41-zero left-padding, Unicode bidi strip
    assert normalize_charter_number_for_gleif_match("US-OR", "000004-14") == "414"
    assert normalize_charter_number_for_gleif_match("US-OR", "00000414") == "414"
    assert (
        normalize_charter_number_for_gleif_match(
            "US-TX", "\u202d" + ("0" * 41) + "803713083\u202c"
        )
        == "803713083"
    )

    # Base tables containing a Tier-2 ref_org GLEIF entity for VA (RA000639) and OR (RA000631)
    base_dir = tmp_path / "base"
    base_dir.mkdir(parents=True, exist_ok=True)
    orgs_p = base_dir / "organizations.parquet"
    ids_p = base_dir / "entity-identifiers.parquet"
    pq.write_table(
        pa.Table.from_pylist(
            [
                {"org_id": "ref_org:va_lei", "canonical_name": "Dominion Maritime Holdings LLC", "org_kind": "gleif_legal_entity", "state": "VA", "status": "active", "audience": "publishable"},
                {"org_id": "ref_org:or_lei", "canonical_name": "Columbia Timber Corp", "org_kind": "gleif_legal_entity", "state": "OR", "status": "active", "audience": "publishable"},
            ]
        ),
        orgs_p,
    )
    pq.write_table(
        pa.Table.from_pylist(
            [
                {"entity_kind": "organization", "org_id": "ref_org:va_lei", "source_system": "lei", "source_identifier": "549300VA000000000001", "is_primary": True, "valid_from": None, "valid_through": None, "audience": "publishable"},
                {"entity_kind": "organization", "org_id": "ref_org:va_lei", "source_system": "gleif_ra_entity", "source_identifier": "RA000639|US-VA|00012345", "is_primary": False, "valid_from": None, "valid_through": None, "audience": "publishable"},
                {"entity_kind": "organization", "org_id": "ref_org:or_lei", "source_system": "lei", "source_identifier": "549300OR000000000002", "is_primary": True, "valid_from": None, "valid_through": None, "audience": "publishable"},
                {"entity_kind": "organization", "org_id": "ref_org:or_lei", "source_system": "gleif_ra_entity", "source_identifier": "RA000631|US-OR|000555-99", "is_primary": False, "valid_from": None, "valid_through": None, "audience": "publishable"},
            ]
        ),
        ids_p,
    )
    base_tables = {"linked/organizations": orgs_p, "linked/entity-identifiers": ids_p}

    charters_pin = _pin_parquet(
        tmp_path / "charters.parquet",
        [
            # OR active-only rows (status_norm='unknown', status_raw=None) -> BOTH manager & GLEIF match recover!
            {"state_charter_id": "US-OR|00055599", "jurisdiction": "US-OR", "charter_number_raw": "00055599", "legal_name": "Columbia Timber Corporation", "status_norm": "unknown", "status_raw": None, "formation_date": date(2014, 1, 1), "dissolution_date": None, "release_date": AS_OF, "registered_agent_name_raw": None, "registered_agent_name_norm": None, "source_locator_json": "{}"},
            {"state_charter_id": "US-OR|00055600", "jurisdiction": "US-OR", "charter_number_raw": "00055600", "legal_name": "Columbia Sawmills LLC", "status_norm": "unknown", "status_raw": None, "formation_date": date(2016, 1, 1), "dissolution_date": None, "release_date": AS_OF, "registered_agent_name_raw": None, "registered_agent_name_norm": None, "source_locator_json": "{}"},
            # Negative control: OR row with explicit status_raw='INACTIVE' MUST NOT be treated as active!
            {"state_charter_id": "US-OR|00055601", "jurisdiction": "US-OR", "charter_number_raw": "00055601", "legal_name": "Dormant Oregon Manager LLC", "status_norm": "unknown", "status_raw": "INACTIVE", "formation_date": date(2010, 1, 1), "dissolution_date": None, "release_date": AS_OF, "registered_agent_name_raw": None, "registered_agent_name_norm": None, "source_locator_json": "{}"},
            # VA charters: 1 GLEIF RA000639 match + 1 predecessor merged into survivor + 2-node merger cycle
            {"state_charter_id": "US-VA|00012345", "jurisdiction": "US-VA", "charter_number_raw": "00012345", "legal_name": "Dominion Maritime Holdings LLC", "status_norm": "active", "status_raw": "ACTIVE", "formation_date": date(2018, 5, 1), "dissolution_date": None, "release_date": AS_OF, "registered_agent_name_raw": None, "registered_agent_name_norm": None, "source_locator_json": "{}"},
            {"state_charter_id": "US-VA|00012346", "jurisdiction": "US-VA", "charter_number_raw": "00012346", "legal_name": "Old Norfolk Shipping LLC", "status_norm": "merged", "status_raw": "MERGED", "formation_date": date(2010, 5, 1), "dissolution_date": date(2022, 6, 1), "release_date": AS_OF, "registered_agent_name_raw": None, "registered_agent_name_norm": None, "source_locator_json": "{}"},
            {"state_charter_id": "US-VA|00012347", "jurisdiction": "US-VA", "charter_number_raw": "00012347", "legal_name": "Merger Cycle A LLC", "status_norm": "merged", "status_raw": "MERGED", "formation_date": date(2011, 1, 1), "dissolution_date": None, "release_date": AS_OF, "registered_agent_name_raw": None, "registered_agent_name_norm": None, "source_locator_json": "{}"},
            {"state_charter_id": "US-VA|00012348", "jurisdiction": "US-VA", "charter_number_raw": "00012348", "legal_name": "Merger Cycle B LLC", "status_norm": "merged", "status_raw": "MERGED", "formation_date": date(2011, 1, 1), "dissolution_date": None, "release_date": AS_OF, "registered_agent_name_raw": None, "registered_agent_name_norm": None, "source_locator_json": "{}"},
            # Ambiguous duplicate active charters in VA for Blind-Review Fix #1 (allow_tier2_mint=False!)
            {"state_charter_id": "US-VA|00090001", "jurisdiction": "US-VA", "charter_number_raw": "00090001", "legal_name": "Twin Manager Ventures LLC", "status_norm": "active", "status_raw": "ACTIVE", "formation_date": date(2020, 1, 1), "dissolution_date": None, "release_date": AS_OF, "registered_agent_name_raw": None, "registered_agent_name_norm": None, "source_locator_json": "{}"},
            {"state_charter_id": "US-VA|00090002", "jurisdiction": "US-VA", "charter_number_raw": "00090002", "legal_name": "Twin Manager Ventures LLC", "status_norm": "active", "status_raw": "ACTIVE", "formation_date": date(2021, 1, 1), "dissolution_date": None, "release_date": AS_OF, "registered_agent_name_raw": None, "registered_agent_name_norm": None, "source_locator_json": "{}"},
        ],
    )
    managers_pin = _pin_parquet(
        tmp_path / "managers.parquet",
        [
            {"charter_id": "US-OR|00055600", "manager_name_raw": "Columbia Timber Corporation", "manager_role_raw": "MANAGER", "manager_charter_id_optional": None, "source_locator_json": "{}"},
            # Dormant OR manager (status_raw='INACTIVE') MUST NOT resolve!
            {"charter_id": "US-OR|00055600", "manager_name_raw": "Dormant Oregon Manager LLC", "manager_role_raw": "MANAGER", "manager_charter_id_optional": None, "source_locator_json": "{}"},
            # Ambiguous manager targeting corroborated VA charter -> MUST quarantine even when allow_tier2_mint=False!
            {"charter_id": "US-VA|00012345", "manager_name_raw": "Twin Manager Ventures LLC", "manager_role_raw": "MANAGER", "manager_charter_id_optional": None, "source_locator_json": "{}"},
        ],
    )
    history_pin = _pin_parquet(
        tmp_path / "name_history.parquet",
        [
            {"state_charter_id": "US-VA|00012345", "jurisdiction": "US-VA", "charter_number_raw": "00012345", "historical_name": "Chesapeake Maritime Holdings LLC", "name_type": "FORMER", "effective_date": date(2019, 1, 1), "source_locator_json": "{}"},
            {"state_charter_id": "US-VA|00012345", "jurisdiction": "US-VA", "charter_number_raw": "00012345", "historical_name": "Dominion Maritime DBA", "name_type": "DBA", "effective_date": date(2020, 1, 1), "source_locator_json": "{}"},
        ],
    )
    mergers_pin = _pin_parquet(
        tmp_path / "mergers.parquet",
        [
            {"jurisdiction": "US-VA", "entity_charter_id": "US-VA|00012346", "survivor_charter_id": "US-VA|00012345", "merger_type": "MERGER", "effective_date": date(2022, 6, 1), "source_locator_json": "{}"},
            {"jurisdiction": "US-VA", "entity_charter_id": "US-VA|00012347", "survivor_charter_id": "US-VA|00012348", "merger_type": "MERGER", "effective_date": date(2022, 7, 1), "source_locator_json": "{}"},
            {"jurisdiction": "US-VA", "entity_charter_id": "US-VA|00012348", "survivor_charter_id": "US-VA|00012347", "merger_type": "MERGER", "effective_date": date(2022, 7, 1), "source_locator_json": "{}"},
        ],
    )

    conn = StateChartersConnector()
    assert validate_connector_registration(conn, allow_tier2_mint=True) == []
    pins = {
        "state_business_charters": charters_pin,
        "state_corporate_managers": managers_pin,
        "state_charter_name_history": history_pin,
        "state_charter_mergers": mergers_pin,
    }
    out = conn.extract(
        ConnectorContext(
            as_of=AS_OF,
            base_tables=base_tables,
            scratch_dir=tmp_path / "sc",
            allow_tier2_mint=True,
            input_pins=pins,
        )
    )
    connector_engine._validate_connector_output_duckdb(
        conn,
        out,
        allowed_source_shas=frozenset(p.sha256 for p in out.source_pins),
        allow_tier2_mint=True,
    )

    # Both VA (RA000639) and OR (RA000631 hyphenated + unknown/NULL status) corroborated onto Tier-2 GLEIF LEIs!
    corrob = {(c["anchor_identifier"], c["source_identifier"]) for c in out.id_claim.to_pylist()}
    assert corrob == {
        ("549300VA000000000001", "US-VA|00012345"),
        ("549300OR000000000002", "US-OR|00055599"),
    }

    # OR manager recovered (Columbia Timber -> Columbia Sawmills), Dormant OR manager excluded!
    rels = out.rel_claim.to_pylist()
    mgr_rels = [r for r in rels if r["relationship_type"] == "state_corporate_manager_of"]
    assert [(r["subject_identifier"], r["object_identifier"]) for r in mgr_rels] == [
        ("US-OR|00055599", "US-OR|00055600")
    ]

    # Acyclic VA merger emitted; 2-node VA merger cycle quarantined with state-charter-merger-cycle-held!
    merger_rels = [r for r in rels if r["relationship_type"] == "state_charter_merged_into"]
    assert [(r["subject_identifier"], r["object_identifier"]) for r in merger_rels] == [
        ("US-VA|00012346", "US-VA|00012345")
    ]
    q_rows = out.judgement_or_queue.to_pylist()
    assert sum(1 for q in q_rows if q["ruling"] == RULING_MERGER_CYCLE) == 2

    # Name history labels emitted cleanly: corroborated charter anchors on GLEIF spine (lei)
    # so Stage 4E never aborts if Stage 4A quarantines the state_charter id_claim (P2-2)!
    lbls = {
        (r["anchor_system"], r["anchor_identifier"], r["label_kind"], r["label"])
        for r in out.label_claim.to_pylist()
    }
    assert ("lei", "549300VA000000000001", "former", "Chesapeake Maritime Holdings LLC") in lbls
    assert ("lei", "549300VA000000000001", "dba", "Dominion Maritime DBA") in lbls

    # Blind-Review Fix #1: allow_tier2_mint=False STILL quarantines hit_cnt > 1 manager ambiguity!
    out_nomint = conn.extract(
        ConnectorContext(
            as_of=AS_OF,
            base_tables=base_tables,
            scratch_dir=tmp_path / "sc_nomint",
            allow_tier2_mint=False,
            input_pins=pins,
        )
    )
    assert out_nomint.entity_obs.num_rows == 0
    assert any(
        q["ruling"] == RULING_MANAGER_AMBIGUOUS
        for q in out_nomint.judgement_or_queue.to_pylist()
    )

    # Blind-Review Fix #4: _assert_charters_privacy_and_tier2_invariants fails closed on NULLs!
    null_obs = pa.table(
        {
            f.name: pa.array([None], type=f.type)
            for f in ENTITY_OBS_SCHEMA
        }
    )
    bad_out = ConnectorOutput(
        entity_obs=null_obs,
        id_claim=ID_CLAIM_SCHEMA.empty_table(),
        rel_claim=REL_CLAIM_SCHEMA.empty_table(),
        label_claim=LABEL_CLAIM_SCHEMA.empty_table(),
        judgement_or_queue=JUDGEMENT_OR_QUEUE_SCHEMA.empty_table(),
        source_pins=(),
    )
    with pytest.raises(ValueError):
        _assert_charters_privacy_and_tier2_invariants(bad_out)


def test_openstates_hardened_external_id_matching_and_negative_controls(
    tmp_path: Path,
) -> None:
    # Unit checks on _person_match_compatible
    assert _person_match_compatible(
        os_name="Bill Nelson Jr.",
        os_aliases=(),
        os_birth_year=1942,
        base_norm_name="clarence william nelson",
        base_aliases=(),
        base_birth_year=1942,
    ) is True
    assert _person_match_compatible(
        os_name="Mitch McConnell",
        os_aliases=(),
        os_birth_year=1942,
        base_norm_name="addison mitchell mcconnell",
        base_aliases=(),
        base_birth_year=1942,
    ) is True
    assert _person_match_compatible(
        os_name="Alexandria Ocasio-Cortez",
        os_aliases=(),
        os_birth_year=1989,
        base_norm_name="alexandria ocasio",
        base_aliases=(),
        base_birth_year=1989,
    ) is True
    # Planted negative control 1: father/son birth-year conflict (1926 vs 1955) -> BLOCKED!
    assert _person_match_compatible(
        os_name="John Dingell Jr.",
        os_aliases=(),
        os_birth_year=1955,
        base_norm_name="john dingell",
        base_aliases=(),
        base_birth_year=1926,
    ) is False
    # Planted negative control 2: conflicting generational suffix (Jr vs Sr) without confirming birth year -> BLOCKED!
    assert _person_match_compatible(
        os_name="Robert Casey Jr.",
        os_aliases=(),
        os_birth_year=None,
        base_norm_name="robert casey sr",
        base_aliases=(),
        base_birth_year=None,
    ) is False
    # Planted negative control 3: unrelated name on mis-assigned external ID -> BLOCKED!
    assert _person_match_compatible(
        os_name="Sarah Jenkins",
        os_aliases=(),
        os_birth_year=1980,
        base_norm_name="david ortega",
        base_aliases=(),
        base_birth_year=1980,
    ) is False
    # P1-2 regression 1: middle initial NEVER matches first name ("John M. Smith" vs "Mary Smith")!
    assert _person_match_compatible(
        os_name="John M. Smith",
        os_aliases=(),
        os_birth_year=1970,
        base_norm_name="mary smith",
        base_aliases=(),
        base_birth_year=1970,
    ) is False
    # P1-2 regression 2: middle name NEVER doubles as surname ("John Michael Smith" vs "John Michael")!
    assert _person_match_compatible(
        os_name="John Michael Smith",
        os_aliases=(),
        os_birth_year=1970,
        base_norm_name="john michael",
        base_aliases=(),
        base_birth_year=1970,
    ) is False
    # P1-2 regression 3: no unconstrained 4-char prefix ("Paul Miller" vs "Paula Miller")!
    assert _person_match_compatible(
        os_name="Paul Miller",
        os_aliases=(),
        os_birth_year=1975,
        base_norm_name="paula miller",
        base_aliases=(),
        base_birth_year=1975,
    ) is False
    # P1-2 regression 4: cross-gender / distinct-name pairings blocked!
    for n_a, n_b in (
        ("Samuel Jones", "samantha jones"),
        ("Alexander Lee", "alexandra lee"),
        ("Terence Brown", "theresa brown"),
        ("Albert King", "alexander king"),
    ):
        assert _person_match_compatible(
            os_name=n_a,
            os_aliases=(),
            os_birth_year=1975,
            base_norm_name=n_b,
            base_aliases=(),
            base_birth_year=1975,
        ) is False
    # Positive first-initial & middle-name checks still pass cleanly!
    assert _person_match_compatible(
        os_name="J. Michael Smith",
        os_aliases=(),
        os_birth_year=1970,
        base_norm_name="john smith",
        base_aliases=(),
        base_birth_year=1970,
    ) is True
    assert _person_match_compatible(
        os_name="W. Robert Smith",
        os_aliases=(),
        os_birth_year=1970,
        base_norm_name="robert smith",
        base_aliases=(),
        base_birth_year=1970,
    ) is True
    # P2-5: _normalize_external_id strips ?query and #fragment!
    from spicyentities.connectors.openstates import (
        _normalize_external_id,
        _probe_base_external_people,
    )

    assert _normalize_external_id("wikidata", "https://www.wikidata.org/wiki/Q472385?uselang=en#sitelinks") == "Q472385"
    assert _normalize_external_id("ballotpedia", "https://ballotpedia.org/Jane_Doe?ref=1#bio") == "Jane_Doe"
    assert _normalize_external_id("votesmart", "https://justfacts.votesmart.org/candidate/12345?tab=bio#top") == "12345"

    # P1-2 regression 5: _probe_base_external_people deterministic redirect primary + collision ambiguity!
    probe_dir = tmp_path / "probe_base"
    probe_dir.mkdir(parents=True, exist_ok=True)
    p_ppl = probe_dir / "people.parquet"
    p_ids = probe_dir / "ids.parquet"
    p_red = probe_dir / "redir.parquet"
    pq.write_table(
        pa.Table.from_pylist(
            [
                {"person_id": "person:curr", "canonical_name": "Jane Civic", "normalized_name": "jane civic", "birth_year": 1975, "primary_role": "legislator", "status": "active", "audience": "publishable"},
                {"person_id": "person:dup1", "canonical_name": "Alex Twin", "normalized_name": "alex twin", "birth_year": 1970, "primary_role": "legislator", "status": "active", "audience": "publishable"},
                {"person_id": "person:dup2", "canonical_name": "Alex Twin", "normalized_name": "alex twin", "birth_year": 1970, "primary_role": "legislator", "status": "active", "audience": "publishable"},
            ]
        ),
        p_ppl,
    )
    pq.write_table(
        pa.Table.from_pylist(
            [
                # Superseded person had its own is_primary=True bioguide OLD001 AND wikidata Q777;
                # current person has is_primary=True bioguide NEW001 -> probe MUST choose NEW001!
                {"entity_kind": "person", "person_id": "person:old", "source_system": "bioguide", "source_identifier": "OLD001", "is_primary": True, "audience": "publishable"},
                {"entity_kind": "person", "person_id": "person:old", "source_system": "wikidata", "source_identifier": "Q777", "is_primary": False, "audience": "publishable"},
                {"entity_kind": "person", "person_id": "person:curr", "source_system": "bioguide", "source_identifier": "NEW001", "is_primary": True, "audience": "publishable"},
                # Colliding wikidata Q999 pointing to two distinct base person_ids -> MUST be dropped as ambiguous!
                {"entity_kind": "person", "person_id": "person:dup1", "source_system": "bioguide", "source_identifier": "DUP001", "is_primary": True, "audience": "publishable"},
                {"entity_kind": "person", "person_id": "person:dup1", "source_system": "wikidata", "source_identifier": "Q999", "is_primary": False, "audience": "publishable"},
                {"entity_kind": "person", "person_id": "person:dup2", "source_system": "bioguide", "source_identifier": "DUP002", "is_primary": True, "audience": "publishable"},
                {"entity_kind": "person", "person_id": "person:dup2", "source_system": "wikidata", "source_identifier": "Q999", "is_primary": False, "audience": "publishable"},
            ]
        ),
        p_ids,
    )
    pq.write_table(
        pa.Table.from_pylist(
            [{"superseded_id": "person:old", "current_id": "person:curr"}]
        ),
        p_red,
    )
    probed = _probe_base_external_people(
        {
            "linked/people": p_ppl,
            "linked/entity-identifiers": p_ids,
            "linked/entity-redirects": p_red,
        }
    )
    assert ("wikidata", "Q777") in probed
    assert probed[("wikidata", "Q777")]["person_id"] == "person:curr"
    assert probed[("wikidata", "Q777")]["primary_identifier"] == "NEW001"
    assert ("wikidata", "Q999") not in probed  # Ambiguous collision dropped!

    # Connector end-to-end check with wikidata URL normalization + father/son trap
    base_dir = tmp_path / "base"
    base_dir.mkdir(parents=True, exist_ok=True)
    people_p = base_dir / "people.parquet"
    ids_p = base_dir / "ids.parquet"
    pq.write_table(
        pa.Table.from_pylist(
            [
                {"person_id": "person:1", "canonical_name": "William Nelson", "normalized_name": "william nelson", "birth_year": 1942, "primary_role": "legislator", "status": "active", "audience": "publishable"},
                {"person_id": "person:2", "canonical_name": "John Dingell", "normalized_name": "john dingell", "birth_year": 1926, "primary_role": "legislator", "status": "active", "audience": "publishable"},
            ]
        ),
        people_p,
    )
    pq.write_table(
        pa.Table.from_pylist(
            [
                {"entity_kind": "person", "person_id": "person:1", "source_system": "bioguide", "source_identifier": "N000032", "is_primary": True, "audience": "publishable"},
                {"entity_kind": "person", "person_id": "person:1", "source_system": "wikidata", "source_identifier": "Q472385", "is_primary": False, "audience": "publishable"},
                {"entity_kind": "person", "person_id": "person:2", "source_system": "bioguide", "source_identifier": "D000355", "is_primary": True, "audience": "publishable"},
            ]
        ),
        ids_p,
    )
    p_good = "ocd-person/11111111-1111-4111-8111-111111111111"
    p_son = "ocd-person/22222222-2222-4222-8222-222222222222"
    people_pin = _pin_parquet(
        tmp_path / "os_people.parquet",
        [
            {"ocd_person_id": p_good, "name": "Bill Nelson", "birth_year": 1942, "primary_party": "Democratic", "other_names_json": "[]", "external_ids_json": json.dumps({"wikidata": ["https://www.wikidata.org/entity/Q472385"]}), "state_code": "FL", "record_status": "active", "role_bucket": "legislature"},
            {"ocd_person_id": p_son, "name": "John Dingell Jr.", "birth_year": 1955, "primary_party": "Democratic", "other_names_json": "[]", "external_ids_json": json.dumps({"bioguide": ["D000355"]}), "state_code": "MI", "record_status": "active", "role_bucket": "legislature"},
        ],
        system="ocd_person",
    )
    orgs_pin = _pin_parquet(
        tmp_path / "os_orgs.parquet",
        [{"ocd_organization_id": "ocd-organization/aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa", "name": "Florida Senate", "classification": "upper", "chamber": "upper", "state_code": "FL", "parent_organization_id": None}],
        system="ocd_organization",
    )
    roles_pin = _pin_parquet(
        tmp_path / "os_roles.parquet",
        [{"role_record_id": "r1", "ocd_person_id": p_good, "role_kind": "legislator", "role_type": "upper", "ocd_organization_id": "ocd-organization/aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa", "district": "1", "party": "Democratic", "role_title": None, "start_date": "1972-01-01", "end_date": "1978-12-31"}],
        system="ocd_person",
    )

    out = OpenStatesConnector().extract(
        ConnectorContext(
            as_of=AS_OF,
            base_tables={"linked/people": people_p, "linked/entity-identifiers": ids_p},
            scratch_dir=tmp_path / "sc_os",
            input_pins={
                "openstates_people": people_pin,
                "openstates_organizations": orgs_pin,
                "openstates_roles": roles_pin,
            },
        )
    )
    # Bill Nelson promoted cleanly via Wikidata URL; father/son Dingell BLOCKED and minted separately + held!
    id_claims = out.id_claim.to_pylist()
    assert [(c["anchor_identifier"], c["source_identifier"]) for c in id_claims] == [
        ("N000032", p_good)
    ]
    minted = [o["anchor_identifier"] for o in out.entity_obs.to_pylist() if o["entity_kind"] == "person"]
    assert minted == [p_son]


def test_guards_entity_graph_wavec_lane_b1_and_statutory_wall_invariants() -> None:
    # Relaxed multiplicity on sec_adv_file and npi; once_per_entity preserved on nppes, sec, state_charter!
    assert guards.system_multiplicity("sec_adv_file") == "multiple"
    assert guards.system_multiplicity("npi") == "multiple"
    assert guards.system_multiplicity("nppes") == "once_per_entity"
    assert guards.system_multiplicity("sec") == "once_per_entity"
    assert guards.system_multiplicity("state_charter") == "once_per_entity"

    # Lane B1 hooks
    for sys_name in ("irs_eo_bmf", "sec_adv_owner", "cms_ma_plan"):
        assert sys_name in guards.SYSTEM_DEFINITIONS
        assert guards.system_pattern(sys_name) is not None
    assert "pudl_ex21_sub" in guards.RELATIONSHIP_TYPES["epa_tri_parent_of"][1]
    assert "cms_ma_plan" in guards.RELATIONSHIP_TYPES["cms_ma_parent_of"][0]
    assert "sec_adv_owner" in guards.RELATIONSHIP_TYPES["sec_adv_direct_owner_of"][0]

    # GLEIF fund + state charter merger + all 26 Wave C predicates registered in guards & entity_graph!
    expected_new_preds = {
        "gleif_fund_managed_by",
        "gleif_subfund_of",
        "state_charter_merged_into",
        "granted_to",
        "lobbied_agency",
        "lobbyist_conviction_recorded",
        "commented_on_agency",
        "represented_commenter",
        "pharma_payment_to_hospital",
        "manufactures_covered_drug",
        "supports_candidate",
        "opposes_candidate",
        "electioneering_about_candidate",
        "fec_enforcement_respondent",
        "lobbyist_connected_pac",
        "paid_vendor",
        "educated_at",
        "panel_colleague_of",
        "litigated_in_court",
        "law_firm_appeared_in_court",
        "filed_at_fcc",
        "represented_before_fcc",
        "protested_procurement_at",
        "election_vendor_paid_by",
        "state_lobbies_for",
        "state_lobbyist_at",
        "state_lobbied_bill",
        "state_official_dual_employment",
        "sponsored_official_travel",
    }
    assert expected_new_preds <= set(guards.RELATIONSHIP_TYPES)
    all_graph_preds = {
        pred
        for preds in entity_graph._FAMILY_PREDICATES.values()
        for pred in preds
    }
    assert expected_new_preds <= all_graph_preds
    assert "cms:open-payments-hospital-payments" in guards.RELATIONSHIP_ASSERTERS
    assert "irs527_org" in guards.SYSTEM_DEFINITIONS
    assert "state_bill" not in guards.SYSTEM_DEFINITIONS

    # Statutory wall scoping: Wave C institutional tables allowed; 52 U.S.C. 30111(a)(4) & 5 U.S.C. 13107 permanently forbidden!
    contrib_pats = set(guards.CONTRIBUTION_TABLE_PATTERNS)
    assert "fec_independent_expenditure%" not in contrib_pats
    assert "comments%" not in contrib_pats
    assert "irs527_expenditure%" not in contrib_pats
    assert {
        "fec_receipts%",
        "fec_inaugural_donations%",
        "irs527_contribution%",
        "fec_intercommittee_transactions%",
        "fec_bundled_contribution%",
    } <= contrib_pats
    assert {
        "house_disclosure%",
        "senate_disclosure%",
        "executive_disclosure%",
        "court_financial_disclosure%",
    } <= set(guards.DISCLOSURE_TABLE_PATTERNS)


def test_j1_4_expanded_crosswalk_sql_and_coverage_ledger_pending_review_counts(
    tmp_path: Path,
) -> None:
    """Execute expanded organization_crosswalk.sql & person_crosswalk.sql live in DuckDB and verify audience walls."""
    org_sql = (REPO_ROOT / "datamap/answers/sql/organization_crosswalk.sql").read_text(encoding="utf-8")
    person_sql = (REPO_ROOT / "datamap/answers/sql/person_crosswalk.sql").read_text(encoding="utf-8")
    org_sql_run = org_sql.replace("$as_of", "'2026-12-24'")
    person_sql_run = person_sql.replace("$as_of", "'2026-12-24'")

    con = duckdb.connect(":memory:")
    try:
        con.execute(
            """
            CREATE TABLE organizations (org_id VARCHAR, canonical_name VARCHAR, org_kind VARCHAR, parent_org_id VARCHAR, state VARCHAR, country VARCHAR, status VARCHAR, audience VARCHAR);
            CREATE TABLE people (person_id VARCHAR, canonical_name VARCHAR, primary_role VARCHAR, birth_year BIGINT, status VARCHAR, audience VARCHAR);
            CREATE TABLE entity_identifiers (entity_kind VARCHAR, person_id VARCHAR, org_id VARCHAR, source_system VARCHAR, source_identifier VARCHAR, valid_from DATE, valid_through DATE, audience VARCHAR);
            CREATE TABLE projected_relationships (as_of DATE, audience VARCHAR, subject_kind VARCHAR, subject_entity_id VARCHAR, object_kind VARCHAR, object_entity_id VARCHAR, relationship_key VARCHAR);
            INSERT INTO organizations VALUES ('org:1', 'Acme Multi System Inc', 'sec_registrant', NULL, 'TX', 'US', 'active', 'publishable');
            INSERT INTO people VALUES ('person:1', 'Jane Civic', 'state_legislator', 1978, 'active', 'publishable');
            INSERT INTO entity_identifiers VALUES
                ('organization', NULL, 'org:1', 'sam', 'UEI123456789', NULL, NULL, 'publishable'),
                ('organization', NULL, 'org:1', 'state_charter', 'US-TX|0803713083', NULL, NULL, 'publishable'),
                ('organization', NULL, 'org:1', 'lei', '5493001KJTIIGC8Y1R12', NULL, NULL, 'publishable'),
                ('organization', NULL, 'org:1', 'cms_pac_id', '1234567890', NULL, NULL, 'publishable'),
                ('organization', NULL, 'org:1', 'sec_crd', '12345', NULL, NULL, 'publishable'),
                ('organization', NULL, 'org:1', 'sec_adv_file', '801-12345', NULL, NULL, 'publishable'),
                ('organization', NULL, 'org:1', 'npi', '1234567893', NULL, NULL, 'publishable'),
                ('organization', NULL, 'org:1', 'fcc_frn', '0001234567', NULL, NULL, 'publishable'),
                ('organization', NULL, 'org:1', 'gleif_ra_entity', 'RA000637|US-TX|0803713083', NULL, NULL, 'internal_evidence_only'),
                ('person', 'person:1', NULL, 'ocd_person', 'ocd-person/11111111-1111-4111-8111-111111111111', NULL, NULL, 'publishable'),
                ('person', 'person:1', NULL, 'wikidata', 'Q12345', NULL, NULL, 'publishable'),
                ('person', 'person:1', NULL, 'opm_plum_appointee', 'plum:2024:0123456789abcdef', NULL, NULL, 'publishable'),
                ('person', 'person:1', NULL, 'ct_witness_appearance', 'deadbeef01234567', NULL, NULL, 'internal_evidence_only');
            """
        )
        org_df = con.execute(org_sql_run).to_arrow_table().to_pylist()
        assert len(org_df) == 1
        row_o = org_df[0]
        assert row_o["state_charter_id"] == "US-TX|0803713083"
        assert row_o["lei"] == "5493001KJTIIGC8Y1R12"
        assert row_o["cms_pac_id"] == "1234567890"
        assert row_o["sec_crd"] == "12345"
        assert row_o["sec_adv_file"] == "801-12345"
        assert row_o["org_npi"] == "1234567893"
        assert row_o["fcc_frn"] == "0001234567"
        # Internal-only gleif_ra_entity MUST NOT leak onto publishable org_crosswalk row!
        assert row_o["gleif_ra_entity"] is None
        assert row_o["identifier_count"] == 8

        ppl_df = con.execute(person_sql_run).to_arrow_table().to_pylist()
        assert len(ppl_df) == 1
        row_p = ppl_df[0]
        assert row_p["ocd_person_id"] == "ocd-person/11111111-1111-4111-8111-111111111111"
        assert row_p["wikidata_id"] == "Q12345"
        assert row_p["opm_plum_appointee_id"] == "plum:2024:0123456789abcdef"
        # Internal-only witness key MUST NOT leak onto publishable person_crosswalk row!
        assert row_p["ct_witness_appearance_key"] is None
        assert row_p["identifier_count"] == 3
    finally:
        con.close()

    # Verify aggregate-only pending_review_counts helper & fail-closed coverage_ledger validation!
    data_dir = tmp_path / "catalog-data"
    rq_p = data_dir / "tables" / "linked" / "review-queue.parquet"
    rq_p.parent.mkdir(parents=True, exist_ok=True)
    pq.write_table(
        pa.Table.from_pylist(
            [
                {"queue_id": "rq-1111111111111111", "category": "cross-connector-name-state", "disposition": "held", "detail": "org:secret123"},
                {"queue_id": "rq-2222222222222222", "category": "cross-connector-name-state", "disposition": "held", "detail": "org:secret456"},
                {"queue_id": "rq-3333333333333333", "category": "openstates-external-id", "disposition": "held", "detail": "person:secret789"},
                {"queue_id": "rq-4444444444444444", "category": "resolved-cat", "disposition": "closed", "detail": "done"},
            ]
        ),
        rq_p,
    )
    prc = publish_public._aggregate_pending_review_counts(data_dir)
    assert prc == {
        "total": 3,
        "byCategory": {
            "cross-connector-name-state": 2,
            "openstates-external-id": 1,
        },
    }
    doc = publish_public._build_coverage_ledger(
        release_id="seed-v71",
        lock_sha256="a" * 64,
        as_of="2026-12-24",
        generated_at="2026-12-24T00:00:00Z",
        people_total=10,
        people_publishable=8,
        people_by_role={"legislator": {"total": 10, "publishable": 8, "internal": 2}},
        orgs_total=20,
        orgs_publishable=18,
        orgs_by_kind={"sec_registrant": {"total": 20, "publishable": 18, "internal": 2}},
        identifiers_total=30,
        identifiers_publishable=25,
        held_witness_revision_keys=0,
        relationships_total=5,
        relationships_publishable=4,
        relationships_by_type={"director_of": {"total": 5, "publishable": 4, "internal": 1}},
        episodes_counts={"total": 5, "publishable": 4, "internal": 1},
        synthetic_internal_rows=1,
        ein_total=2,
        ein_publishable=1,
        pending_review_counts=prc,
    )
    raw_text = json.dumps(doc, indent=2, sort_keys=True)
    assert "secret" not in raw_text and "rq-" not in raw_text
    publish_public._validate_coverage_ledger_doc(
        doc, raw_text, expected_release_id="seed-v71", expected_lock_sha256="a" * 64
    )

    # Corrupt sum -> MUST fail closed!
    bad_doc = json.loads(raw_text)
    bad_doc["pending_review_counts"]["total"] = 99
    with pytest.raises(ValueError, match="pending_review_counts"):
        publish_public._validate_coverage_ledger_doc(bad_doc, json.dumps(bad_doc))
