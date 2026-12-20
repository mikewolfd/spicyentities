"""Rebuilds must reuse approved owners and refuse incomplete identity evidence."""
from types import SimpleNamespace

import duckdb
import pytest

from spicyentities import comment_organizations as reviewed
from spicyentities.guards import anchor_recovery_systems
from spicyentities.names import normalize_name, registered_key, registered_sql


def _packet():
    registration = dict(uei="ABCDEFGH1234", name="Example Energy Corporation", city="St. Louis", state="MO",
                        zip="63101", recheck_on_refresh=True)
    issuer = dict(name="EXAMPLE ENERGY CORP.", city="Saint Louis", state="MO", zip="63101", accession="filing-a")
    filing = dict(ein="123456789", name_relation="legal_suffix_variant", filing_id="99", member_sha256="a" * 64,
                  name="Early Trust", period_begin="2018-01-01", period_end="2018-12-31")
    filer = dict(anchor=["ein", filing["ein"]], ein=filing["ein"], uei=None, existing=None, registration=None,
                 roster=dict(ein=filing["ein"], state="MD", source_row_number=2), returns=[filing],
                 labels=[["canonical", "Example Trust", None, None],
                         ["former", "Early Trust", "2018-01-01", "2018-12-31"]], internal=False, target="a")
    company = dict(anchor=["sec", "0001234567"], uei=registration["uei"], ein=None, existing="org:1111111111111111",
                   registration=registration, roster=None, returns=[], sec_evidence=issuer,
                   labels=[["alias", registration["name"], None, None]], internal=False, target="b")
    return {"version": reviewed.VERSION, "decisions": [filer, company]}


def test_dated_label_and_existing_issuer_replay(monkeypatch):
    first, second = reviewed.validate(_packet())
    monkeypatch.setattr(reviewed, "decisions", lambda _: [first, second])
    pins = {reviewed.SOURCE: SimpleNamespace(sha256="e" * 64)}
    assert [claim.anchor for claim in reviewed.claims(pins)] == [("ein", first["ein"])]
    assert "ein" not in anchor_recovery_systems()
    ids = {tuple(first["anchor"]): "org:2222222222222222", tuple(second["anchor"]): second["existing"]}
    orgs, keys, labels = [], [], []
    evidence = reviewed.land(pins, ids, orgs, keys, labels)
    assert len(orgs) == 1 and orgs[0]["canonical_name"] == "Example Trust"
    assert [(i["source_system"], i["is_primary"]) for i in keys] == [("ein", True), ("sam", False)]
    assert keys[1]["org_id"] == second["existing"]
    assert labels[1]["valid_through"].isoformat() == "2018-12-31"
    assert evidence[1]["holder_system"] == "sec" and evidence[1]["upstream_status"] == "recheck_on_refresh"
    ids[tuple(second["anchor"])] = "org:3333333333333333"
    with pytest.raises(ValueError, match="owner changed"):
        reviewed.land(pins, ids, [], [], [])


@pytest.mark.parametrize("missing", ["roster", "returns"])
def test_bare_ein_and_grant_only_number_refuse(missing):
    packet = _packet()
    packet["decisions"][0][missing] = []
    with pytest.raises(ValueError, match="own return"):
        reviewed.validate(packet)
    packet = _packet()
    packet["decisions"][0]["returns"][0]["ein"] = "987654321"
    with pytest.raises(ValueError, match="own return"):
        reviewed.validate(packet)


@pytest.mark.parametrize("field,value", [
    ("name", "Example Energy LLC"), ("name", "Example Energy Services Corp."), ("zip", "63102"),
    ("city", "Clayton"), ("state", "IL"), ("accession", None),
])
def test_name_or_location_alone_never_reuses_an_issuer(field, value):
    packet = _packet()
    packet["decisions"][1]["sec_evidence"][field] = value
    with pytest.raises(ValueError, match="issuer corroboration"):
        reviewed.validate(packet)


def test_filer_registration_agrees_after_spacing_and_suffix_changes():
    reg = dict(name="U.S. Example Cooperative", city="Mc Lean", state="VA", zip="22102")
    other = dict(name="US Example Co-operative Inc", city="McLean", state="VA", zip="22102-1234")
    assert reviewed.corroborates(reg, other, issuer=False)
    for changes in ({"name": "US Example Cooperative Foundation"}, {"zip": ""}, {"city": "Another City"}):
        assert not reviewed.corroborates(reg, other | changes, issuer=False)


def test_duplicate_or_unsafe_decision_refuses():
    packet = _packet()
    packet["decisions"].append(packet["decisions"][0])
    with pytest.raises(ValueError, match="Duplicate"):
        reviewed.validate(packet)
    packet = _packet()
    packet["decisions"][0]["labels"].append(["dba", "US DEPARTMENT OF ENERGY", None, None])
    with pytest.raises(ValueError, match="Unsafe public"):
        reviewed.validate(packet)
    packet = _packet()
    packet["decisions"][0]["labels"][1][-1] = None
    with pytest.raises(ValueError, match="Undated"):
        reviewed.validate(packet)


def test_registered_name_sql_preserves_legal_form():
    with duckdb.connect() as db:
        for value in ["Inc.", "Incorporated", "Corp", "Corporation", "L.L.C.", "LLC", "Corporation Fund"]:
            key = normalize_name("Example " + value)
            assert db.execute(f"select {registered_sql('?')}", [key]).fetchone() == (registered_key(key),)


def test_missing_filing_year_stays_out_of_the_former_name(monkeypatch):
    packet = _packet()
    first = packet["decisions"][0]
    filing = first["returns"][0]
    first["returns"] += [dict(filing, name="EARLY TRUST ", period_begin=f"{year}-01-01",
                              period_end=f"{year}-12-31") for year in [2019, 2021]]
    periods = reviewed.filing_periods(first["returns"], "Early Trust")
    assert periods == [("2018-01-01", "2019-12-31"), ("2021-01-01", "2021-12-31")]
    first["labels"][1][-1] = "2021-12-31"
    with pytest.raises(ValueError, match="former name"):
        reviewed.validate(packet)
    first["labels"][1:] = [["former", "Early Trust", start, end] for start, end in periods]
    reviewed.validate(packet)
    monkeypatch.setattr(reviewed, "decisions", lambda _: [first])
    labels = []
    reviewed.land({reviewed.SOURCE: SimpleNamespace(sha256="e" * 64)},
                  {tuple(first["anchor"]): "org:2222222222222222"}, [], [], labels)
    assert [entry["tenure"] for entry in labels if entry["label_kind"] == "former"] == [0, 1]


def test_production_claims_cannot_silently_omit_the_review():
    from spicyentities.bundles import Pins

    with pytest.raises(KeyError, match="comment-organizations"):
        list(reviewed.claims(Pins({}, ("missing-review", "0" * 64))))

def _noncommittee_packet():
    packet = _packet()
    row = packet["decisions"][0]
    row["returns"].append(dict(row["returns"][0], name="Example Trust", period_begin="2020-01-01",
                               period_end="2020-12-31", filing_id="100"))
    row["filer_resolution"] = {
        "primary": ["fec_committee", "C90000001"], "org_id": "org:1212121212121212",
        "duplicate_id": "org:3434343434343434", "source_name": "EXAMPLE TRUST",
        "registry": ["C90000001", "Independent expenditure filer (not a committee)", "2020-01-02", "2020-08-01",
                     "101 Test Street", "Baltimore", "MD", "21201"],
        "supported_addresses": [["Example Trust", ref, 1, 2020, "101 Test Street, Baltimore, MD, 21201", reporter]
                                for ref, reporter in (("200", "234567891"), ("201", "234567892"))],
        "registry_digests": {"registry": "a" * 64}, "grant_sources": [{"name": "grants", "sha256": "b" * 64}],
        "reviewed_on": "2026-12-15",
    }
    packet["decisions"] = [row]
    return packet


def test_reviewed_noncommittee_preserves_incumbent_and_original_evidence(monkeypatch):
    import pyarrow as pa

    (row,) = reviewed.validate(_noncommittee_packet())
    monkeypatch.setattr(reviewed, "decisions", lambda _: [row])
    pins = {reviewed.SOURCE: SimpleNamespace(sha256="e" * 64)}
    link = row["filer_resolution"]
    owner, duplicate = link["org_id"], link["duplicate_id"]
    ids = {tuple(link["primary"]): owner, tuple(row["anchor"]): duplicate}
    orgs = pa.table(dict(org_id=[owner, "other"], canonical_name=["EXAMPLE TRUST", "Other"],
                         org_kind=["fec_noncommittee_filer", "political_committee"], status=["active"] * 2))
    labs = pa.table(dict(entity_id=[owner, "other"], label=["EXAMPLE TRUST", "Other"], label_kind=["canonical"] * 2))
    redirects, events, additional, identifiers, labels = [], [], [], [], []
    updated, retained = reviewed.resolve_filers(pins, ids, orgs, labs, redirects, events)
    evidence = reviewed.land(pins, ids, additional, identifiers, labels)
    assert updated["org_kind"].to_pylist() == ["irs_exempt_organization", "political_committee"]
    assert updated["canonical_name"].to_pylist() == ["Example Trust", "Other"]
    assert retained["label_kind"].to_pylist() == ["alias", "canonical"]
    assert retained["label"].to_pylist() == ["EXAMPLE TRUST", "Other"]
    assert redirects[0]["superseded_id"] == events[0]["entity_id"] == additional[0]["org_id"] == duplicate
    assert redirects[0]["current_id"] == events[0]["related_entity_id"] == identifiers[0]["org_id"] == owner
    assert redirects[0]["reason"] == events[0]["event_kind"] == additional[0]["status"] == "duplicate"
    assert (evidence[0]["holder_system"], evidence[0]["holder_identifier"]) == tuple(link["primary"])
    assert not identifiers[0]["is_primary"]
    assert {entry["entity_id"] for entry in labels if entry["label_kind"] == "canonical"} == {owner, duplicate}
    committee = orgs.set_column(orgs.schema.get_field_index("org_kind"), "org_kind",
                                pa.array(["political_committee"] * 2))
    with pytest.raises(ValueError, match="FEC owner"):
        reviewed.resolve_filers(pins, ids, committee, labs, [], [])
    ids[tuple(link["primary"])] = "other"
    with pytest.raises(ValueError, match="FEC owner"):
        reviewed.resolve_filers(pins, ids, orgs, labs, [], [])


@pytest.mark.parametrize("failure", ["committee", "one_reporter", "location", "different_name", "outside_period"])
def test_noncommittee_resolution_refuses_conflicting_or_weak_evidence(failure):
    packet = _noncommittee_packet()
    link = packet["decisions"][0]["filer_resolution"]
    if failure == "committee":
        link["registry"][1] = "Political Action Committee"
    elif failure == "one_reporter":
        link["supported_addresses"][1][-1] = link["supported_addresses"][0][-1]
    elif failure == "location":
        link["registry"][4] = "201 Test Street"
    elif failure == "different_name":
        link["source_name"] = "Other Trust"
    else:
        packet["decisions"][0]["returns"].pop()
    with pytest.raises(ValueError, match="noncommittee"):
        reviewed.validate(packet)


def test_ledger_preflight_detects_new_missing_or_ambiguous_issuers(monkeypatch):
    _, registration = reviewed.validate(_packet())
    monkeypatch.setattr(reviewed, "decisions", lambda pins: [registration])
    issuer = dict(kind="organization", anchor=tuple(registration["anchor"]), row={"status": "active"},
                  labels=[("canonical", "Example Energy Corp", None, None)])
    competing = dict(issuer, anchor=("sec", "0001234568"))
    reviewed.check_issuers({}, [issuer])
    reviewed.check_issuers({}, [issuer, dict(competing, row={"status": "inactive"})])
    for specs in ([], [competing], [issuer, competing]):
        with pytest.raises(ValueError, match="SEC issuer match changed"):
            reviewed.check_issuers({}, specs)
    registration["anchor"] = ["sam", registration["uei"]]
    registration["existing"] = None
    with pytest.raises(ValueError, match="SEC issuer match changed"):
        reviewed.check_issuers({}, [issuer])
    reviewed.check_issuers({}, [dict(issuer, labels=[("canonical", "Example Energy LLC", None, None)])])


def test_exact_office_needs_same_suite_mailbox_and_independent_report():
    packet = _noncommittee_packet()
    row = packet["decisions"][0]
    link = row["filer_resolution"]
    link["registry"][4] = "101 Test Road Suite 17-42"
    link["source_name"] = "EXAMPLE TRUST; THE"
    link["supported_addresses"] = [
        ["Example Trust", "200", 1, 2023, "101 Test Rd Ste 17-42 Baltimore MD 21201", "234567891"]
    ]
    row["roster"].update(street="101 TEST RD STE 17 PMB 42", city="Baltimore", state="MD", zip="21201-3456",
                         source_sha256="c" * 64)
    reviewed.validate(packet)
    for field, wrong in (("street", "101 TEST RD STE 17 PMB 43"), ("state", "VA"), ("zip", "20113")):
        original = row["roster"][field]
        row["roster"][field] = wrong
        with pytest.raises(ValueError, match="noncommittee"):
            reviewed.validate(packet)
        row["roster"][field] = original
    link["supported_addresses"][0][-1] = row["ein"]
    with pytest.raises(ValueError, match="noncommittee"):
        reviewed.validate(packet)
