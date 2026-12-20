"""Checks for the sealed approval and repeatable release reconciliation."""

from copy import deepcopy

import duckdb
import pytest

from spicyentities import comment_nonprofits as filers
from spicyentities.nonprofit_review import _BRIDGE_MACROS


def _packet():
    ein = "112345678"
    name = "Local Valley Foundation"
    return {
        "version": filers.VERSION, "scope_sha256": "e" * 64, "held": [],
        "decisions": [{
            "target": "nonprofit:" + ein, "ein": ein, "anchor": ["ein", ein], "uei": None,
            "internal": False, "existing": None, "registration": None,
            "labels": [["canonical", name, None, None]],
            "roster": dict(ein=ein, name=name, locator="line", status="01", source_sha256="a" * 64),
            "returns": [dict(ein=ein, name=name, period_begin="2020-01-01", period_end="2020-12-31",
                             source_sha256="b" * 64, member_sha256="c" * 64, archive_sha256="d" * 64, record="filing")],
        }],
    }


@pytest.mark.parametrize("change", [
    {"period_end": None}, {"period_begin": "2021-01-01"}, {"ein": "888888888"}, {"name": "Other Valley Foundation"},
    {"member_sha256": None}, {"archive_sha256": None}, {"record": ""},
])
def test_each_filing_must_reopen_for_this_roster_name_and_period(change):
    packet = _packet()
    packet["decisions"][0]["returns"][0].update(change)
    with pytest.raises(ValueError, match="filing"):
        filers.validate(packet)


def test_cannot_land_a_hold_even_if_another_decision_approves_it():
    packet = _packet()
    held = deepcopy(packet["decisions"][0])
    held.pop("anchor")
    held["reason"] = "competing registration"
    packet["held"].append(held)
    with pytest.raises(ValueError, match="duplicate"):
        filers.validate(packet)


@pytest.fixture
def db():
    with duckdb.connect(config={"threads": 1}) as con:
        con.execute(_BRIDGE_MACROS)
        con.execute("""
            CREATE TABLE tax_evidence AS
              SELECT 'ein' AS system, '112345678' AS source_id, 'Local Valley Foundation' AS name,
                     'filer' AS role, DATE '2020-01-01' AS start_on, DATE '2020-12-31' AS end_on,
                     NULL::VARCHAR AS org_id, 'corroborated' AS tier,
                     to_json(struct_pack(record:='filing',roster:='line',source_sha256:=repeat('b',64))) AS locator;
            CREATE TABLE identifiers(source_system VARCHAR,source_identifier VARCHAR,org_id VARCHAR,is_primary BOOLEAN);
            CREATE TABLE organizations(org_id VARCHAR,status VARCHAR,audience VARCHAR);
            CREATE TABLE sam(source_id VARCHAR, source_sha256 VARCHAR, source_system VARCHAR,
                             kind VARCHAR,role VARCHAR,value VARCHAR);
        """)
        yield con


@pytest.mark.parametrize("landed", [False, True])
def test_repeat_reconciliation_rechecks_scope_before_and_after_issuance(db, landed):
    if landed:
        db.execute("""INSERT INTO identifiers VALUES ('ein','112345678','org:123',true);
                      UPDATE tax_evidence SET tier='catalog',org_id='org:123'""")
    assert filers.reconcile(db, _packet(), landed=landed) == {"new": 1}
    assert db.execute("SELECT verified,filings FROM nonprofit_decisions").fetchone() == (True, 1)


@pytest.mark.parametrize("change", [
    "UPDATE tax_evidence SET role='recipient'",
    "UPDATE tax_evidence SET start_on=DATE '2019-01-01'",
    "UPDATE tax_evidence SET tier='review'",
    "UPDATE tax_evidence SET org_id='org:other',tier='catalog'",
    "DELETE FROM tax_evidence",
    "INSERT INTO identifiers VALUES ('ein','112345678','org:other',true)",
])
def test_cannot_issue_against_missing_or_conflicting_evidence(db, change):
    db.execute(change)
    with pytest.raises(ValueError, match="evidence or owner changed"):
        filers.reconcile(db, _packet(), landed=False)


def test_changed_registration_owner_refuses(db):
    packet = _packet()
    row = packet["decisions"][0]
    row["labels"][0][0] = "alias"
    row.update(existing="org:123", anchor=["sam", "example"],
               registration=dict(org_id="org:123", uei="example", name="Example Valley",
                                 match_basis="verified local name", source_sha256="e" * 64, recheck_on_refresh=True))
    db.execute("""INSERT INTO organizations VALUES ('org:changed','active','publishable');
                  INSERT INTO identifiers VALUES ('sam','example','org:changed',true);
                  INSERT INTO sam VALUES ('example',repeat('e',64),'sam','name','legal','Example Valley')""")
    with pytest.raises(ValueError, match="evidence or owner changed"):
        filers.reconcile(db, packet, landed=False)


def test_confirmation_cannot_create_another_anchor():
    packet = _packet()
    packet["confirmed"] = [dict(packet["decisions"][0], existing="org:123")]
    with pytest.raises(ValueError, match="confirmation"):
        filers.validate(packet)


def test_joined_words_can_document_a_hold_but_cannot_issue():
    packet = _packet()
    row = deepcopy(packet["decisions"][0])
    ein = "223456789"
    row.update(ein=ein, target="nonprofit:" + ein, anchor=["ein", ein])
    row["roster"].update(ein=ein)
    row["returns"][0].update(ein=ein, name="Local ValleyFoundation")
    packet["decisions"].append(row)
    with pytest.raises(ValueError, match="filing"):
        filers.validate(packet)

    del row["anchor"]
    row["reason"] = "Joined words in the return"
    packet["held"] = [packet["decisions"].pop()]
    filers.validate(packet)
    row["returns"][0]["name"] = "Unrelated Foundation"
    with pytest.raises(ValueError, match="filing"):
        filers.validate(packet)


def test_existing_exact_canonical_name_does_not_create_an_alias():
    packet = _packet()
    row = packet["decisions"][0]
    name = row["roster"]["name"]
    row.update(existing="org:123", anchor=["sam", "example"], labels=[],
               registration=dict(org_id="org:123", uei="example", name=name, canonical_name=name,
                                 match_basis="verified local name", source_sha256="e" * 64, recheck_on_refresh=True))
    filers.validate(packet)
    row["registration"]["canonical_name"] = "The Local Valley Foundation"
    with pytest.raises(ValueError, match="reviewed nonprofit name"):
        filers.validate(packet)


def test_each_cohort_keeps_its_own_pin_and_prior_approval(monkeypatch):
    import json
    from types import SimpleNamespace

    from spicyentities import comment_organizations as reviewed

    def cohort(ein):
        packet = _packet()
        row = packet["decisions"][0]
        row.update(ein=ein, target="nonprofit:" + ein, anchor=["ein", ein])
        row["roster"]["ein"] = row["returns"][0]["ein"] = ein
        row["roster"]["state"] = "PA"
        return packet

    initial, leads, elections = map(cohort, ["112345678", "223456789", "334567890"])
    leads.update(confirmed=[], registration_sha256="b" * 64)
    leads["decisions"][0]["comparisons"] = ["prior"]
    existing = deepcopy(initial["decisions"][0])
    existing.pop("anchor")
    elections["already_reviewed"] = [existing]
    additions = cohort("445678901")
    sources = {filers.SOURCE: initial, filers.LEADS: leads, filers.ELECTION: elections, filers.FILERS: additions}
    pins = SimpleNamespace(key=object(), bytes=lambda key: json.dumps(sources[key]).encode())
    approvals = filers.review(pins)["decisions"]
    assert len(approvals) == len(sources)
    monkeypatch.setattr(reviewed, "decisions", lambda _: approvals)
    ids = {tuple(r["anchor"]): "org:" + r["ein"] for r in approvals}
    digests = {key: SimpleNamespace(sha256=str(i) * 64) for i, key in enumerate(sources)}
    claims = reviewed.land(digests, ids, [], [], [])
    assert [(r["locator"].split(":")[0], r["source_sha256"]) for r in claims] == [
        (name, pin.sha256) for name, pin in digests.items()
    ]
    sources[filers.FILERS] = cohort("112345678")
    pins.key = object()
    with pytest.raises(ValueError, match="duplicate"):
        filers.review(pins)
    sources[filers.FILERS] = additions
    existing["roster"]["locator"] = "unapproved"
    pins.key = object()
    with pytest.raises(ValueError, match="Previously approved"):
        filers.review(pins)


@pytest.mark.parametrize("landed", [False, True])
def test_one_valid_period_cannot_cover_another_missing_return(db, landed):
    packet = _packet()
    returns = packet["decisions"][0]["returns"]
    returns.append(dict(returns[0], record="other", period_begin="2019-01-01", period_end="2019-12-31"))
    if landed:
        db.execute("""INSERT INTO identifiers VALUES ('ein','112345678','org:123',true);
                      UPDATE tax_evidence SET tier='catalog',org_id='org:123'""")
    with pytest.raises(ValueError, match="evidence or owner changed"):
        filers.reconcile(db, packet, landed=landed)
