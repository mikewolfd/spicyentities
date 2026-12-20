"""Unit and live-catalog tests for `spicyentities.sec_owner_kind` (ss-szz0, seed-v32)."""

from __future__ import annotations

import os
from pathlib import Path

import pytest

from _artifacts import require_phase2_bundles
from spicyentities.bundles import load_pins
from spicyentities.landing import _sha16
from spicyentities.paths import REPO_ROOT
from spicyentities.relationships import RL4_EDGES, RL4_METHOD
from spicyentities.rulings import S8_CONFIRMED_PERSONS
from spicyentities.sec_owner_kind import (
    INTERNAL,
    KIND_CORP,
    KIND_HELD,
    KIND_SLASH_PERSON,
    KIND_TRUST,
    PORTUGUESE_SA_TRAP_CIKS,
    PUBLISHABLE,
    RL4_STANDING_EDGES_SHA256,
    RULING_CORP_LANDED,
    RULING_OWNER_KIND_HELD,
    RULING_SLASH_PERSON_LANDED,
    RULING_TRUST_LANDED,
    classify_pinned_sec_owner_kind,
    classify_sec_owner,
    make_rl4_owner_claim,
    rl4_owner_org_classification,
)


def _resolve_live_cat_dir() -> Path:
    """Resolve `spicyentities-cat-data/tables/linked` via env var, bundles sibling, or REPO_ROOT."""
    if override := os.environ.get("SPICYENTITIES_CAT_DATA_DIR"):
        return Path(override)
    if bundles_root := os.environ.get("SPICYENTITIES_BUNDLES_ROOT"):
        # e.g. <artifacts>/spicyentities-phase2-20261204/acquisitions -> <artifacts>/spicyentities-cat-20261204/...
        candidate = Path(bundles_root).resolve().parent.parent / "spicyentities-cat-20261204/spicyentities-cat-data/tables/linked"
        if candidate.is_dir():
            return candidate
    return (REPO_ROOT / "../artifacts/spicyentities-cat-20261204/spicyentities-cat-data/tables/linked").resolve()


# --- Synthetic unit tests: fail-closed precedence & privacy guards --------------------------------


@pytest.mark.parametrize(
    "cik,name,rels,known_issuers",
    [
        ("0001558737", "Matthew M Rankin & James T. Rankin Co-Trustees for Mary M. Rankin U/A/D May 10, 2007", ["other"], set()),
        ("0002006151", "Ergen Two-Year December 2023 SATS GRAT", ["ten_percent_owner_of"], set()),
        ("0002034100", "John T. Kim 2024 GRAT #2 dtd. 08/09/2024", ["other"], set()),
        ("0001496916", "Radoff Family Foundation", ["other"], set()),
        ("0002087825", "Maurice Marciano Family Foundation", ["other"], set()),
        ("0002146175", "Rice Family Foundation", ["other"], set()),
        # CRITICAL precedence check: Family LP / Partners / Capital / Holdings / LLC / Estate / Irrevocable / FBO
        ("0002133650", "E.J. Elliott Family Limited Partnership", ["ten_percent_owner_of"], set()),
        ("0009999901", "Smith Family Trust", ["ten_percent_owner_of"], {"0009999901"}),
        ("0009999902", "Jane Doe Revocable Agreement U/T/A 2022", ["other"], set()),
        ("0009999903", "SMITH FAMILY PARTNERS", ["ten_percent_owner_of"], set()),
        ("0009999904", "SMITH FAMILY CAPITAL", ["ten_percent_owner_of"], set()),
        ("0009999905", "SMITH FAMILY HOLDINGS", ["ten_percent_owner_of"], set()),
        ("0009999906", "SMITH FAMILY LLC", ["ten_percent_owner_of"], set()),
        ("0009999907", "ESTATE OF JOHN DOE GROUP", ["ten_percent_owner_of"], set()),
        ("0009999908", "JOHN DOE IRREVOCABLE CAPITAL LP", ["ten_percent_owner_of"], set()),
        ("0009999909", "FBO JANE DOE HOLDINGS", ["ten_percent_owner_of"], set()),
        ("0009999910", "F/B/O JANE DOE PARTNERS", ["ten_percent_owner_of"], set()),
        ("0009999911", "DOE 2024 CRUT", ["ten_percent_owner_of"], set()),
    ],
)
def test_tier1_trusts_grats_estates_and_family_vehicles_never_publishable(
    cik: str, name: str, rels: list[str], known_issuers: set[str]
) -> None:
    res = classify_sec_owner(
        cik,
        [name],
        rels,
        known_issuer_ciks=known_issuers,
        known_sec_org_ciks=set(),
    )
    assert res.classification == KIND_TRUST
    assert res.entity_kind == "organization"
    assert res.source_system == "sec"
    assert res.org_kind == KIND_TRUST
    assert res.audience == INTERNAL
    assert res.ruling == RULING_TRUST_LANDED
    assert res.disposition == "closed"
    # Shared helper agrees 100%
    assert rl4_owner_org_classification(name) == (KIND_TRUST, INTERNAL)


@pytest.mark.parametrize(
    "cik,name",
    [
        ("0000905631", "JONES DAVID A /WI"),
        ("0000929131", "POWER JOHN C /CA/"),
        ("0001023582", "OBRIEN JAMES J /KY"),
        ("0001030151", "SMITH GARY L /NC/"),
        ("0001106145", "MCCONNELL JOHN P/OH"),
        ("0001222699", "FREEMAN KENNETH W/NJ"),
        ("0001228380", "JONES WILLIAM D /CA/"),
        # P1-3 & P2: bare surname `CO` MUST NOT override `/ST/`, and `/ca/` is case-insensitive!
        ("0009998801", "DAVID CO /CA/"),
        ("0009998802", "david co /ca/"),
    ],
)
def test_tier2_slash_state_natural_persons_land_internal_sec_person(cik: str, name: str) -> None:
    res = classify_sec_owner(
        cik,
        [name],
        ["director_of"],
        known_issuer_ciks=set(),
        known_sec_org_ciks=set(),
    )
    assert res.classification == KIND_SLASH_PERSON
    assert res.entity_kind == "person"
    assert res.source_system == "sec_person"
    assert res.primary_role == "sec_insider"
    assert res.audience == INTERNAL
    assert res.ruling == RULING_SLASH_PERSON_LANDED
    assert res.disposition == "closed"


def test_tier2_does_not_capture_corporations_with_state_suffixes() -> None:
    for cik, name, known in (
        ("0000072971", "WELLS FARGO & COMPANY/MN", {"0000072971"}),
        ("0000726865", "LINCOLN NATIONAL LIFE INSURANCE CO /IN/", set()),
        ("0000915519", "NATIONWIDE LIFE INSURANCE CO /OH", set()),
    ):
        res = classify_sec_owner(
            cik,
            [name],
            ["ten_percent_owner_of"],
            known_issuer_ciks=known,
            known_sec_org_ciks=known,
        )
        assert res.classification == KIND_CORP
        assert res.audience == PUBLISHABLE
        assert res.ruling == RULING_CORP_LANDED


@pytest.mark.parametrize("cik,name", sorted(PORTUGUESE_SA_TRAP_CIKS.items()))
def test_mandatory_privacy_guard_portuguese_sa_individuals_never_publishable(cik: str, name: str) -> None:
    for rels in (["director_of"], ["officer_of"], ["ten_percent_owner_of"]):
        res = classify_sec_owner(
            cik,
            [name],
            rels,
            known_issuer_ciks=set(),
            known_sec_org_ciks=set(),
        )
        assert res.classification == KIND_HELD
        assert res.audience == INTERNAL
        assert res.ruling == RULING_OWNER_KIND_HELD


@pytest.mark.parametrize("cik,name", sorted(S8_CONFIRMED_PERSONS.items()))
def test_confirmed_s8_holding_surname_persons_never_publishable(cik: str, name: str) -> None:
    res = classify_sec_owner(
        cik,
        [name],
        ["director_of"],
        known_issuer_ciks=set(),
        known_sec_org_ciks=set(),
    )
    assert res.classification == KIND_HELD
    assert res.audience == INTERNAL
    assert res.ruling == RULING_OWNER_KIND_HELD


@pytest.mark.parametrize(
    "cik,names,rels",
    [
        # P1-3 adversarial fail-open regex probes
        ("0009997701", ["HENRY CO"], ["ten_percent_owner_of"]),
        ("0009997702", ["DAVID A CO"], ["ten_percent_owner_of"]),
        ("0009997703", ["ROBERT BANK"], ["ten_percent_owner_of"]),
        ("0009997704", ["ROBERT A BANK"], ["ten_percent_owner_of"]),
        ("0009997705", ["KIM SE"], ["ten_percent_owner_of"]),
        ("0009997706", ["JONES JOHN NV"], ["ten_percent_owner_of"]),
        ("0009997707", ["JONES JOHN A NV"], ["ten_percent_owner_of"]),
        ("0009997708", ["JOHN HOLDING II"], ["ten_percent_owner_of"]),
        # Multi-name individuals (distinct_names > 1)
        ("0001321557", ["Bohl Kathryn V", "Roedel Kathryn V"], ["director_of"]),
        ("0002035862", ["Price Craig C", "Price Michael Craig"], ["officer_of"]),
        ("0002105018", ["Faw Benjamin", "Faw Benjamin Taylor"], ["director_of"]),
        # Non-state slash suffixes (/ADV, / FA, trailing /)
        ("0000216309", ["KELLEHER THOMAS J /ADV"], ["officer_of"]),
        ("0001020741", ["JONES EVAN/ FA"], ["director_of"]),
        ("0001090394", ["BROWN ROBERT G/"], ["ten_percent_owner_of"]),
        ("0001205376", ["BANNISTER DAVID G/"], ["director_of"]),
        # Numeric tags and N/A individuals
        ("0001506375", ["TEUNISSEN ERNST 02494"], ["director_of"]),
        ("0002117487", ["Oveissi Shahryar N/A"], ["officer_of"]),
        ("0002119352", ["Kapoor Rohit (RK2)"], ["officer_of"]),
        ("0002124398", ["Xu Lin 1962"], ["director_of"]),
        ("0002152340", ["Burns Patrick Joseph (2026)"], ["director_of"]),
        # Private foundations without family keyword stay safely held (non-publishable)
        ("0001599858", ["Michael & Susan Dell Foundation"], ["ten_percent_owner_of"]),
        ("0002127253", ["Heising-Simons Foundation"], ["ten_percent_owner_of"]),
        # Bare SA without corporate marker stays safely held
        ("0001731118", ["Bpifrance SA"], ["other"]),
        ("0002149544", ["GPI SA"], ["ten_percent_owner_of"]),
        # Officer relationship blocks corporate-marker heuristic unless CIK is a known issuer/org
        ("0009991234", ["John Capital"], ["officer_of"]),
        ("0009991235", ["Jane Bank"], ["officer_of"]),
        # Invalid CIK or blank names
        ("BADCIK", ["Acme Capital"], ["ten_percent_owner_of"]),
        ("0009991236", ["   "], ["ten_percent_owner_of"]),
    ],
)
def test_privacy_guards_hold_ambiguous_individuals_and_foundations(
    cik: str, names: list[str], rels: list[str]
) -> None:
    res = classify_sec_owner(
        cik,
        names,
        rels,
        known_issuer_ciks=set(),
        known_sec_org_ciks=set(),
    )
    assert res.classification == KIND_HELD
    assert res.audience == INTERNAL
    assert res.ruling == RULING_OWNER_KIND_HELD


@pytest.mark.parametrize(
    "cik,name",
    [
        ("0000005108", "AMERICAN GENERAL LIFE INSURANCE CO"),
        ("0000009631", "BANK OF NOVA SCOTIA"),
        ("0000312069", "BARCLAYS PLC"),
        ("0000940418", "SIEMENS AG"),
        ("0000947263", "TORONTO DOMINION BANK"),
        ("0001187388", "GAPCO GMBH & CO KG"),
        ("0001206715", "Enterprise Products Co"),
        ("0001434265", "GENMAB A/S"),
        ("0001569821", "OrbiMed Israel BioFund GP Limited Partnership"),
        ("0001606683", "BP4 S.r.l."),
        ("0001834600", "Mithaq Capital SPC"),
        ("0001876264", "LSP 7 Cooperative UA"),
        ("0001884066", "Allseas Group S.A."),
        ("0001885449", "PayU Fintech Investments B.V."),
        ("0001915431", "Insight Associates (EU) XII, S.a.r.l."),
        ("0001956510", "Argentum Cedit Virtuti NV"),
        ("0002000835", "KKR Associates North America XIII SCSp"),
        ("0002008723", "Southern Region Workers United/SEIU"),
        ("0002049832", "Tether Investments, S.A. de C.V."),
        ("0002099035", "HB&Q NV (HB&Q COMPARTMENT III)"),
        ("0002138248", "AI Alpine Parent & Cy S.C.A."),
    ],
)
def test_tier3_institutional_corporate_markers_land_publishable_sec_registrant(cik: str, name: str) -> None:
    res = classify_sec_owner(
        cik,
        [name],
        ["ten_percent_owner_of"],
        known_issuer_ciks=set(),
        known_sec_org_ciks=set(),
    )
    assert res.classification == KIND_CORP
    assert res.entity_kind == "organization"
    assert res.source_system == "sec"
    assert res.org_kind == KIND_CORP
    assert res.audience == PUBLISHABLE
    assert res.ruling == RULING_CORP_LANDED
    assert res.disposition == "closed"


def test_l1_claim_recipe_matches_landing_py_verbatim() -> None:
    cik = "0000205695"
    claim = make_rl4_owner_claim(cik, entity_kind="organization", source_system="sec")
    locator = f"rl4_standing_role_edges.parquet owner_cik={cik}"
    expected_id = f"clm-{_sha16(RL4_EDGES, locator, 'sec', cik, None, None, None)}"
    assert claim == {
        "claim_id": expected_id,
        "source_system": "sec",
        "source_identifier": cik,
        "raw_value": cik,
        "entity_kind": "organization",
        "holder_system": None,
        "holder_identifier": None,
        "claim_source": RL4_METHOD,
        "upstream_status": None,
        "valid_from": None,
        "valid_through": None,
        "locator": locator,
        "source_sha256": RL4_STANDING_EDGES_SHA256,
    }


# --- Live pinned-bundle verification across all 212 `sec-owner-kind` rows -------------------------


def test_live_pinned_sec_owner_kind_212_rows_and_100pct_privacy_audit() -> None:
    require_phase2_bundles("rl4-standing-edges", "rl4-issuer-ciks")
    cat_dir = _resolve_live_cat_dir()
    rq_path = cat_dir / "review-queue.parquet"
    eid_path = cat_dir / "entity-identifiers.parquet"
    if not (rq_path.is_file() and eid_path.is_file()):
        pytest.skip("requires local spicyentities-cat-data linked tables")

    pins = load_pins()
    landing = classify_pinned_sec_owner_kind(
        pins,
        review_queue_path=rq_path,
        # Replay the original decision before the new SEC identifiers landed.
        # Feeding the output back here makes all promoted owners look preexisting.
        known_sec_org_ciks=frozenset(),
    )
    landed = classify_pinned_sec_owner_kind(pins, review_queue_path=rq_path, entity_identifiers_path=eid_path)
    assert landed.counts["publishable_corp_known_org"] == 150
    assert landed.counts["publishable_corp_new_org"] == 0
    assert landed.owner_kind_by_cik == landing.owner_kind_by_cik

    assert landing.counts["total"] == 212
    assert landing.counts["publishable_corp"] == 150
    assert landing.counts["publishable_corp_known_org"] == 18
    assert landing.counts["publishable_corp_new_org"] == 132
    assert landing.counts["internal_trust"] == 12
    assert landing.counts["internal_slash_person"] == 7
    assert landing.counts["held"] == 43
    assert landing.counts["closed_total"] == 169
    assert landing.counts["claims"] == 151
    assert landing.counts["audience_publishable"] == 150
    assert landing.counts["audience_internal"] == 62

    # P0-3: Every newly minted org/person spec has its exact L1 claim (144 orgs + 7 persons = 151 claims)
    assert len(landing.org_specs) == 144
    assert len(landing.person_specs) == 7
    assert len(landing.claims) == 151
    claim_keys = {(c["entity_kind"], c["source_system"], c["source_identifier"]) for c in landing.claims}
    spec_keys = {
        (s["kind"], s["anchor"][0], s["anchor"][1])
        for s in (*landing.org_specs, *landing.person_specs)
    }
    assert claim_keys == spec_keys

    # P0-3: Lockstep maps (`owner_kind_by_cik`, `org_classification_by_cik`, `rl4_owner_org_classification`)
    assert len(landing.owner_kind_by_cik) == 212
    assert sum(v == "organization" for v in landing.owner_kind_by_cik.values()) == 162
    assert sum(v == "person" for v in landing.owner_kind_by_cik.values()) == 7
    assert sum(v == "ambiguous" for v in landing.owner_kind_by_cik.values()) == 43
    assert len(landing.org_classification_by_cik) == 162
    for cik, (okind, aud) in landing.org_classification_by_cik.items():
        name = landing.by_cik[cik].canonical_name
        assert name is not None
        assert rl4_owner_org_classification(name) == (okind, aud)

    # Mandatory privacy guard: ALL 5 Portuguese SA trap individuals are strictly non-publishable
    for cik, expected_name in PORTUGUESE_SA_TRAP_CIKS.items():
        res = landing.by_cik[cik]
        assert res.canonical_name == expected_name
        assert res.classification == KIND_HELD
        assert res.audience == INTERNAL

    # Exhaustive audit of EVERY SINGLE ONE of the 150 promoted publishable rows
    for c in landing.classifications:
        if len(c.owner_names) > 1:
            assert c.classification == KIND_HELD and c.audience == INTERNAL
        if c.audience == PUBLISHABLE:
            assert c.classification == KIND_CORP
            assert c.ruling == RULING_CORP_LANDED
            assert c.canonical_name is not None
            lowered = c.canonical_name.lower()
            assert "trust" not in lowered
            assert "grat" not in lowered
            assert "foundation" not in lowered
            assert "family" not in lowered
            assert "estate" not in lowered
            assert "u/a/d" not in lowered
            assert "dtd." not in lowered
            assert c.owner_cik not in PORTUGUESE_SA_TRAP_CIKS
            assert c.owner_cik not in S8_CONFIRMED_PERSONS
            assert "officer_of" not in c.rel_types or c.already_known_org
