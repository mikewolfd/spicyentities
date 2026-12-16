"""A noncommittee filing is not a source of additional organization identifiers."""

import json
from hashlib import sha256

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from spicyentities import guards
from spicyentities.bundles import BundleFile, Pins
from spicyentities.landing_registrants import EIN_SOURCE, SOURCE, land_registrants


def _pins(root):
    candidates, master, history, files = [], [], [], {}
    descriptions = {"I": "Independent expenditure filer (not a committee)", "E": "Electioneering Communication",
                    "Q": "PAC - Qualified"}

    def add(key, code="I", *, codes=None, designation="U", candidate=None, name="Registry Association",
            raw=None, duplicate=False, flags="", description=None):
        attributes = dict(committee_type=code, designation="U", candidate_ids=[], state="VA")
        candidates.append(dict(source_system="fec_committee", source_identifier=key, source_identifier_raw=key,
                               name=name, attributes=json.dumps(attributes), flags=flags, locator=key,
                               provenance_version="spicy-regs generations/fec-committees/0123456789ab"))
        master.append(dict(committee_id=key, name=raw or name, committee_type=code, designation="U",
                           committee_type_full=description or descriptions[code], cycles=[2024, 2022],
                           candidate_ids=[] if candidate is None else [candidate]))
        if duplicate:
            master.append(master[-1])
        for i, value in enumerate([code, code] if codes is None else codes):
            history.append(dict(committee_id=key, cycle=2022 + i * 2, committee_type=value,
                                designation=designation if i == 0 else "U", candidate_id=candidate))

    add("C90000001", raw=" Registry Association ")
    add("C30000002", "E")
    add("C00000003", "Q")
    add("C90000004", codes=["Q", "I"])
    add("C90000005", codes=[None, "I"])
    add("C90000006", codes=[])
    add("C90000007", codes=["I"])
    add("C90000008", designation="A")
    add("C90000009", candidate="H2XX00001")
    add("C90000010", raw="Different association")
    add("C90000011", duplicate=True)
    add("C90000012", flags="upstream_hold")
    add("C90000013", name=" ")
    add("C90000014")
    add("C90000015", description="PAC - Qualified")
    add("C90000016", codes=["E", "E"])
    add("C90000017", designation=None)
    add("C90000018", codes=["I", "I", "I"])
    ein = pa.table({k: pa.array([], pa.string()) for k in ("source_identifier", "name", "attributes", "flags", "locator")})
    for key, table in ((SOURCE, pa.Table.from_pylist(candidates)), (EIN_SOURCE, ein),
                       ("p4-fec-master", pa.Table.from_pylist(master)), ("p4-fec-history", pa.Table.from_pylist(history))):
        path = root / (key + ".parquet")
        pq.write_table(table, path)
        files[key] = BundleFile(key, "P4", path, sha256(path.read_bytes()).hexdigest(), path.stat().st_size, None, "")
    return Pins(files, (str(root), "test"))


def test_only_confirmed_noncommittee_records_change_kind(tmp_path):
    pins = _pins(tmp_path)
    landing = land_registrants({"fec_committee": guards.system_pattern("fec_committee")},
                               {("fec_committee", "C90000014")}, pins)
    records = landing.entities.to_pylist()
    assert len(records) == 16
    assert {(r["anchor_system"], r["status"], r["audience"]) for r in records} == {
        ("fec_committee", "active", "publishable")}
    assert {r["anchor_identifier"] for r in records if r["org_kind"] == "fec_noncommittee_filer"} == {
        "C90000001", "C30000002"}
    assert sum(r["org_kind"] == "political_committee" for r in records) == 14
    assert set(landing.labels["label"].to_pylist()) == {"Registry Association"}
    assert landing.labels.num_rows == 16
    assert landing.claims.num_rows == 18
    assert set(landing.claims["source_sha256"].to_pylist()) == {pins[SOURCE].sha256}
    assert [r["left_source_identifier"] for r in landing.queue] == ["C90000013"]


@pytest.mark.parametrize("source", ["p4-fec-master", "p4-fec-history"])
def test_fec_evidence_substitution_refuses_instead_of_silently_reclassifying(tmp_path, source):
    pins = _pins(tmp_path)
    pins[source].path.write_bytes(b"changed")
    with pytest.raises(ValueError, match=source):
        land_registrants({}, set(), pins)
