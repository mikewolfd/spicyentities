"""Regression tests for I1 pin-snapshot threading, single agency_view load, registrant cache, and owner-pair queue."""

from __future__ import annotations

import inspect
import json
from dataclasses import dataclass, field
from hashlib import sha256
from pathlib import Path
from typing import Any

import pyarrow as pa
import pytest

from spicyentities import _seed_data, agencies, build, bundles, irs_roster, landing, landing_registrants, relationships
from spicyentities.bundles import Pins, load_pins, pinned_once
from spicyentities.landing import Landing
from spicyentities.landing_registrants import RegistrantLanding
from spicyentities.relationships import RelationshipLanding
from spicyentities.witnesses import WitnessLanding
from tests._roster import write_generation


def test_internal_helpers_require_pins_by_signature() -> None:
    """ss-98gw (I1): internal helpers require an explicit Pins snapshot (no None -> load_pins() fallback)."""
    internal_helpers: list[tuple[str, Any]] = [
        ("_seed_data._entity_specs", _seed_data._entity_specs),
        ("_seed_data._registrants", _seed_data._registrants),
        ("_seed_data._claims", _seed_data._claims),
        ("_seed_data._with_insider_edges", _seed_data._with_insider_edges),
        ("_seed_data._seed_rows_by_dataset", _seed_data._seed_rows_by_dataset),
        ("agencies.agency_records", agencies.agency_records),
        ("landing._Lander.__init__", landing._Lander.__init__),
        ("landing_registrants.landed_registrants", landing_registrants.landed_registrants),
        ("relationships.pinned_publication_index_sha256", relationships.pinned_publication_index_sha256),
        ("relationships.committee_era_corroboration", relationships.committee_era_corroboration),
    ]
    for label, fn in internal_helpers:
        sig = inspect.signature(fn)
        assert "pins" in sig.parameters, f"{label} missing pins parameter"
        assert sig.parameters["pins"].default is inspect.Parameter.empty, (
            f"{label} must require pins (no silent None -> load_pins() default)"
        )

    # Calling without pins fails immediately with TypeError instead of reading phase2.pin.json.
    with pytest.raises(TypeError):
        landing._Lander(frozenset())  # type: ignore[call-arg]
    with pytest.raises(TypeError):
        relationships.pinned_publication_index_sha256()  # type: ignore[call-arg]
    with pytest.raises(TypeError):
        relationships.committee_era_corroboration()  # type: ignore[call-arg]
    with pytest.raises(TypeError):
        landing_registrants.landed_registrants((), frozenset())  # type: ignore[call-arg]
    with pytest.raises(TypeError):
        _seed_data._registrants([])  # type: ignore[call-arg]
    with pytest.raises(TypeError):
        _seed_data._claims([])  # type: ignore[call-arg]
    with pytest.raises(TypeError):
        _seed_data._with_insider_edges(RelationshipLanding(None, None, frozenset()))  # type: ignore[call-arg]


def test_instrumented_flipped_manifest_harness_detects_internal_reread(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    """ss-98gw (I1): instrumenting BOTH the original and flipped manifests genuinely catches any internal re-read."""
    orig = tmp_path / "orig.pin.json"
    flipped = tmp_path / "flipped.pin.json"
    orig_body = json.dumps({"root": ".", "files": []}).encode()
    flipped_body = json.dumps({"root": ".", "files": [], "generation": 2}).encode()
    orig.write_bytes(orig_body)
    flipped.write_bytes(flipped_body)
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
            monkeypatch.setattr(bundles, "PIN_PATH", instrumented_flipped)
            return body

    @pinned_once
    def good_helper(pins: Pins) -> str:
        return pins.key[1]

    @pinned_once
    def buggy_helper(pins: Pins) -> str:
        # Simulates an internal helper silently re-reading bundles.PIN_PATH via load_pins()
        return bundles.load_pins().key[1]

    monkeypatch.setattr(bundles, "PIN_PATH", RePinnedAfterRead(orig))
    assert good_helper() == sha256(orig_body).hexdigest()
    assert len(reads) == 1

    reads.clear()
    monkeypatch.setattr(bundles, "PIN_PATH", RePinnedAfterRead(orig))
    got = buggy_helper()
    assert got == sha256(flipped_body).hexdigest()
    assert len(reads) == 2  # caught! Previously uninstrumented `flipped` hid this second read


@dataclass
class _FakeLedger:
    """Minimal in-memory Ledger stand-in for testing _materialize_seed without external artifacts."""

    by_anchor: dict[tuple[str, str, str], str] = field(default_factory=dict)

    def resolve(self, claims: Any, *, recovery_systems: Any = ()) -> tuple[dict[tuple[str, str], str], list[Any]]:
        ids: dict[tuple[str, str], str] = {}
        for i, claim in enumerate(claims):
            ids[claim.anchor] = f"{claim.kind}:{i:016d}"
        return ids, []


def _minimal_registrant_landing() -> RegistrantLanding:
    return RegistrantLanding(
        entities=pa.table({
            "anchor_system": pa.array(["sam"], pa.string()),
            "anchor_identifier": pa.array(["TESTUEI00001"], pa.string()),
            "canonical_name": pa.array(["Test Registrant LLC"], pa.string()),
            "org_kind": pa.array(["sam_registrant"], pa.string()),
            "state": pa.array(["VA"], pa.string()),
            "country": pa.array([None], pa.string()),
            "status": pa.array(["active"], pa.string()),
            "audience": pa.array(["publishable"], pa.string()),
        }),
        labels=pa.table({
            "anchor_system": pa.array(["sam"], pa.string()),
            "anchor_identifier": pa.array(["TESTUEI00001"], pa.string()),
            "label_kind": pa.array(["canonical"], pa.string()),
            "label": pa.array(["Test Registrant LLC"], pa.string()),
        }),
        claims=pa.table({
            "claim_id": pa.array(["clm-0000000000000001"], pa.string()),
            "source_system": pa.array(["sam"], pa.string()),
            "source_identifier": pa.array(["TESTUEI00001"], pa.string()),
            "raw_value": pa.array(["TESTUEI00001"], pa.string()),
            "entity_kind": pa.array(["organization"], pa.string()),
            "holder_system": pa.array([None], pa.string()),
            "holder_identifier": pa.array([None], pa.string()),
            "claim_source": pa.array(["test@1"], pa.string()),
            "upstream_status": pa.array([None], pa.string()),
            "valid_from": pa.array([None], pa.date32()),
            "valid_through": pa.array([None], pa.date32()),
            "locator": pa.array(["row 1"], pa.string()),
            "source_sha256": pa.array(["0" * 64], pa.string()),
        }),
        ein_attributes=pa.table({
            "ein": pa.array([], pa.string()),
            "org_name": pa.array([], pa.string()),
            "form8871_filings": pa.array([], pa.int64()),
            "distinct_names": pa.array([], pa.int64()),
            "names": pa.array([], pa.string()),
            "shared_ein_multiple_names": pa.array([], pa.bool_()),
            "locator": pa.array([], pa.string()),
            "source_sha256": pa.array([], pa.string()),
        }),
    )


def _stub_empty_phase2(monkeypatch: pytest.MonkeyPatch) -> None:
    """Stub Phase 2 bundle landings to minimal objects so _materialize_seed runs fast without external artifacts."""
    from spicyentities import government

    monkeypatch.setattr(government, "load_data", lambda pins: None)
    monkeypatch.setattr(government, "materialize", lambda data, ledger: {table: [] for table in government.TABLES})
    monkeypatch.setattr(_seed_data, "landed", lambda ledger, pins: Landing())
    monkeypatch.setattr(_seed_data.comment_organizations, "decisions", lambda pins: [])
    monkeypatch.setattr(_seed_data, "landed_witnesses", lambda pins, ledger=None: WitnessLanding())
    monkeypatch.setattr(_seed_data, "landed_registrants", lambda patterns, reserved, pins: _minimal_registrant_landing())
    monkeypatch.setattr(_seed_data, "landed_relationships", lambda pins: RelationshipLanding(None, None, frozenset()))
    monkeypatch.setattr(_seed_data, "landed_insiders", lambda pins: None)
    monkeypatch.setattr(_seed_data, "landed_ultimate_parents", lambda pins: None)
    monkeypatch.setattr(build, "load_ledger", lambda *a, **kw: _FakeLedger())


class _StopAfterSeedRows(RuntimeError):
    """Sentinel raised once _seed_rows_by_dataset returns inside _materialize_seed."""


def test_materialize_seed_loads_agency_view_and_pins_strictly_once(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    """ss-98gw: _materialize_seed (called by build_seed_release) loads & verifies agency_view strictly ONCE
    and reads phase2.pin.json strictly ONCE, threading both snapshots into _seed_rows_by_dataset."""
    _stub_empty_phase2(monkeypatch)
    # ss-c56x: a production build reads the pinned IRS roster; a synthetic snapshot stands in for it here.
    monkeypatch.setenv(irs_roster.ROOT_ENV, str(tmp_path / "roster"))
    monkeypatch.setattr(irs_roster, "PIN_PATH", irs_roster.write_pin(write_generation(tmp_path / "roster"),
                                                                    tmp_path / "irs-eo-bmf.pin.json"))
    real_load_agency_view = agencies.load_agency_view
    view_calls = 0
    pin_calls = 0

    def spy_load_agency_view(*args: Any, **kwargs: Any) -> Any:
        nonlocal view_calls
        view_calls += 1
        return real_load_agency_view(*args, **kwargs)

    def spy_load_pins(*args: Any, **kwargs: Any) -> Pins:
        nonlocal pin_calls
        pin_calls += 1
        return Pins({}, (str(tmp_path), "0" * 64))

    for mod in (agencies, build, _seed_data):
        monkeypatch.setattr(mod, "load_agency_view", spy_load_agency_view)
    for mod in (bundles, build, _seed_data):
        monkeypatch.setattr(mod, "load_pins", spy_load_pins)

    # Intercept right after _seed_rows_by_dataset completes inside _materialize_seed (before parquet/DocSpec).
    real_seed_rows = build._seed_rows_by_dataset
    captured_rows: dict[str, Any] = {}

    def spy_seed_rows(*args: Any, **kwargs: Any) -> Any:
        assert kwargs.get("agency_view") is not None, "_materialize_seed must pass agency_view explicitly"
        rows = real_seed_rows(*args, **kwargs)
        captured_rows.update(rows)
        raise _StopAfterSeedRows

    monkeypatch.setattr(build, "_seed_rows_by_dataset", spy_seed_rows)
    with pytest.raises(_StopAfterSeedRows):
        build._materialize_seed(
            tmp_path / "backing",
            {},
            {},
            backend=None,  # type: ignore[arg-type]
            docspec_bin="",
            prior=build._PriorRelease(None, None, None),
            fixture_only=False,
        )

    assert view_calls == 1, f"expected load_agency_view once, got {view_calls}"
    assert pin_calls == 1, f"expected load_pins once, got {pin_calls}"
    assert "source/federal-agencies" in captured_rows
    assert len(captured_rows["source/federal-agencies"]) == 473


def test_seed_rows_by_dataset_reuses_passed_agency_view_and_keeps_unit_default(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """ss-98gw: _seed_data._seed_rows_by_dataset reuses an explicit agency_view (0 reloads) while keeping an
    optional default that loads agency_view once for direct unit-test callers."""
    _stub_empty_phase2(monkeypatch)
    real_view = agencies.load_agency_view()
    agency_list = agencies.seed_agencies(real_view)
    view_calls = 0

    def spy_load_agency_view(*args: Any, **kwargs: Any) -> Any:
        nonlocal view_calls
        view_calls += 1
        return real_view

    monkeypatch.setattr(_seed_data, "load_agency_view", spy_load_agency_view)
    sha_by_system = {
        s: "0" * 64
        for s in ("federal_agencies", "sam", "irs_eo", "bioguide", "fec_candidate", "fjc", "nppes", "sec",
                  "fec_committee", "lda_registrant", "lda_client")
    }
    sam_row = {
        "uei": "YLQMY5SGNE55",
        "legal_business_name": "3M COMPANY",
        "cage_code": "76381",
        "ein": None,
        "registration_status": "active",
        "source_sha256": "0" * 64,
    }
    empty_pins = Pins({}, ("test", "0" * 64))

    _seed_data._seed_rows_by_dataset(
        sha_by_system, agency_list, sam_row, _FakeLedger(), empty_pins, agency_view=real_view,  # type: ignore[arg-type]
    )
    assert view_calls == 0

    _seed_data._seed_rows_by_dataset(
        sha_by_system, agency_list, sam_row, _FakeLedger(), empty_pins,  # type: ignore[arg-type]
    )
    assert view_calls == 1


# ---------------------------------------------------------------------------
# ss-xkvv: Registrant-cache slot alignment & live re-pin eviction
# ---------------------------------------------------------------------------


def _write_registrant_pins(root: Path, *, uei: str, name: str, tag: str) -> Pins:
    """Write minimal valid p4-identifiers and p4-ein-irs527 parquets under `root` and return a Pins snapshot."""
    import pyarrow.parquet as pq

    cand_path = root / f"p4-identifiers-{tag}.parquet"
    ein_path = root / f"p4-ein-{tag}.parquet"
    cand_tbl = pa.table({
        "source_system": pa.array(["sam"], pa.string()),
        "source_identifier": pa.array([uei], pa.string()),
        "source_identifier_raw": pa.array([uei], pa.string()),
        "name": pa.array([name], pa.string()),
        "attributes": pa.array(['{"state":"VA"}'], pa.string()),
        "flags": pa.array([""], pa.string()),
        "locator": pa.array([f"row-{tag}"], pa.string()),
        "provenance_version": pa.array(["spicy-regs generations/sam/0123456789ab"], pa.string()),
    })
    ein_tbl = pa.table({
        "source_identifier": pa.array([], pa.string()),
        "name": pa.array([], pa.string()),
        "attributes": pa.array([], pa.string()),
        "flags": pa.array([], pa.string()),
        "locator": pa.array([], pa.string()),
    })
    pq.write_table(cand_tbl, cand_path)
    pq.write_table(ein_tbl, ein_path)
    cand_bytes = cand_path.read_bytes()
    ein_bytes = ein_path.read_bytes()
    files = {
        landing_registrants.SOURCE: bundles.BundleFile(
            landing_registrants.SOURCE, "P4", cand_path, sha256(cand_bytes).hexdigest(),
            len(cand_bytes), None, "2026-12-06T00:00:00Z",
        ),
        landing_registrants.EIN_SOURCE: bundles.BundleFile(
            landing_registrants.EIN_SOURCE, "P4", ein_path, sha256(ein_bytes).hexdigest(),
            len(ein_bytes), None, "2026-12-06T00:00:00Z",
        ),
    }
    return Pins(files, (str(root), sha256(f"manifest-{tag}".encode()).hexdigest()))


def test_landed_registrants_drops_prior_cached_values_on_repin_and_caps_at_one_slot(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    """ss-xkvv(a): directly exercises landed_registrants(...) through _REGISTRANTS (Slots(1)):
    - caches repeat hits under the same pins + reserved set;
    - drops prior cached values immediately on a re-pin and serves the new manifest's rows;
    - caps live entries at 1 slot even when reserved changes under the same pins."""
    assert landing_registrants._REGISTRANTS._size == 1
    saved_slots = landing_registrants._REGISTRANTS._slots.copy()
    landing_registrants._REGISTRANTS._slots.clear()

    real_land = landing_registrants.land_registrants
    compute_calls = 0

    def spy_land(*args: Any, **kwargs: Any) -> RegistrantLanding:
        nonlocal compute_calls
        compute_calls += 1
        return real_land(*args, **kwargs)

    monkeypatch.setattr(landing_registrants, "land_registrants", spy_land)
    patterns = (("sam", r"^[A-Z0-9]{12}$"),)
    reserved_empty: frozenset[tuple[str, str]] = frozenset()
    reserved_b = frozenset({("sam", "BBBBBBBBBBBB")})

    pins_a = _write_registrant_pins(tmp_path, uei="AAAAAAAAAAAA", name="Alpha Corp", tag="a")
    pins_b = _write_registrant_pins(tmp_path, uei="BBBBBBBBBBBB", name="Beta Corp", tag="b")

    try:
        r_a1 = landing_registrants.landed_registrants(patterns, reserved_empty, pins_a)
        assert r_a1.entities["anchor_identifier"].to_pylist() == ["AAAAAAAAAAAA"]
        assert compute_calls == 1
        assert len(landing_registrants._REGISTRANTS.keys) == 1
        assert landing_registrants._REGISTRANTS.keys[0][2] == pins_a.key

        # Cache hit on identical inputs
        r_a2 = landing_registrants.landed_registrants(patterns, reserved_empty, pins_a)
        assert r_a2 is r_a1
        assert compute_calls == 1

        # Re-pin to pins_b: drops pins_a from _REGISTRANTS and computes pins_b
        r_b1 = landing_registrants.landed_registrants(patterns, reserved_empty, pins_b)
        assert r_b1 is not r_a1
        assert r_b1.entities["anchor_identifier"].to_pylist() == ["BBBBBBBBBBBB"]
        assert compute_calls == 2
        assert len(landing_registrants._REGISTRANTS.keys) == 1
        assert landing_registrants._REGISTRANTS.keys[0][2] == pins_b.key
        assert all(k[2] != pins_a.key for k in landing_registrants._REGISTRANTS.keys)

        # Different reserved set under pins_b: Slots(1) evicts previous entry instead of holding two tables
        r_b_reserved = landing_registrants.landed_registrants(patterns, reserved_b, pins_b)
        assert r_b_reserved.entities.num_rows == 0
        assert compute_calls == 3
        assert len(landing_registrants._REGISTRANTS.keys) == 1
        assert landing_registrants._REGISTRANTS.keys[0][1] == reserved_b
    finally:
        landing_registrants._REGISTRANTS._slots.clear()
        landing_registrants._REGISTRANTS._slots.update(saved_slots)


# ---------------------------------------------------------------------------
# ss-xkvv: Owner-pair review queue capture time & source disambiguation
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("reverse_order", [False, True])
@pytest.mark.parametrize("pair_kind", ["owner-positive", "owner-negative"])
def test_owner_pair_captures_differing_only_in_capture_time_are_distinguishable_in_detail(
    reverse_order: bool, pair_kind: str,
) -> None:
    """ss-xkvv(b): two post-ruling captures of an owner-ruled pair differing ONLY in created_at produce two
    distinct queue rows whose `detail` column visibly carries their capture timestamps (not identical in every
    column except queue_id)."""
    from datetime import UTC, datetime

    pins = load_pins()
    lander = landing._Lander(frozenset(), pins)
    lander.owner_negatives()
    if pair_kind == "owner-positive":
        left, right = ("ipeds_unitid", "251242"), ("opeid", "02608500")
        expected_cat = "owner-adjudicated-pair"
    else:
        left, right = ("ror", "https://ror.org/036554539"), ("wikidata_org", "Q7895038")
        expected_cat = "contradicts-negative"

    t1 = datetime(2027, 2, 1, 8, 30, tzinfo=UTC)
    t2 = datetime(2027, 3, 15, 14, 45, tzinfo=UTC)
    a1 = landing.Assertion("organization", left, right, "E2", "upstream-crosswalk@scorecard-2027",
                           t1, "same rationale text", "Crosswalk row 42", "p5-judgements")
    a2 = landing.Assertion("organization", left, right, "E2", "upstream-crosswalk@scorecard-2027",
                           t2, "same rationale text", "Crosswalk row 42", "p5-judgements")
    for a in ([a2, a1] if reverse_order else [a1, a2]):
        lander.assert_pair(a)

    assert len(lander.landing.queue) == 2
    assert {q["category"] for q in lander.landing.queue} == {expected_cat}
    assert len({q["queue_id"] for q in lander.landing.queue}) == 2
    details = sorted(q["detail"] for q in lander.landing.queue)
    assert details == [
        "captured_at=2027-02-01T08:30:00Z; same rationale text",
        "captured_at=2027-03-15T14:45:00Z; same rationale text",
    ]
    assert len(set(details)) == 2


@pytest.mark.parametrize("reverse_order", [False, True])
@pytest.mark.parametrize("pair_kind", ["owner-positive", "owner-negative"])
def test_same_capture_in_two_source_files_preserves_both_source_digests(
    reverse_order: bool, pair_kind: str,
) -> None:
    """ss-xkvv(b): an identical capture arriving from two different pinned files produces two distinct queue rows
    citing BOTH files' source_sha256 digests (order-independent), rather than silently colliding on only the
    first file's digest; repeating the same file remains idempotent."""
    from datetime import UTC, datetime

    pins = load_pins()
    assert pins["p5-judgements"].sha256 != pins["p2-judgements"].sha256
    lander = landing._Lander(frozenset(), pins)
    lander.owner_negatives()
    if pair_kind == "owner-positive":
        left, right = ("ipeds_unitid", "251242"), ("opeid", "02608500")
        expected_cat = "owner-adjudicated-pair"
    else:
        left, right = ("ror", "https://ror.org/036554539"), ("wikidata_org", "Q7895038")
        expected_cat = "contradicts-negative"

    at = datetime(2027, 4, 1, 12, 0, tzinfo=UTC)
    from_p5 = landing.Assertion("organization", left, right, "E3", "upstream-crosswalk@shared-2027",
                                at, "same capture text", "shared row 9", "p5-judgements")
    from_p2 = landing.Assertion("organization", left, right, "E3", "upstream-crosswalk@shared-2027",
                                at, "same capture text", "shared row 9", "p2-judgements")
    stream = [from_p2, from_p5, from_p2] if reverse_order else [from_p5, from_p2, from_p5]
    for a in stream:
        lander.assert_pair(a)

    assert len(lander.landing.queue) == 2
    assert {q["category"] for q in lander.landing.queue} == {expected_cat}
    assert len({q["queue_id"] for q in lander.landing.queue}) == 2
    assert {q["source_sha256"] for q in lander.landing.queue} == {
        pins["p5-judgements"].sha256,
        pins["p2-judgements"].sha256,
    }

