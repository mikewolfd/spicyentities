"""ss-hbtj. A spelling change alone must never cause another agency issuance."""

from pathlib import Path

import pytest

from spicyentities.guards import anchor_recovery_systems
from spicyentities.ledger import EntityClaim, Ledger, _issued_agency_slugs


def agency(slug, *numbers):
    return EntityClaim("organization", ("federal_agencies", slug),
                       tuple(("federal_register_agency", n) for n in numbers))


def test_corrected_slug_recovers_issued_id_without_an_event_or_prior_slug(tmp_path: Path):
    prior = ("organization", "federal_agencies", "centers-for-medicare-medicaid-services")
    ledger = Ledger(tmp_path, {prior: "org:1111111111111111"}, "")
    new = agency("corrected-slug", "45")
    unknown = agency("unseen", "99999")
    outside = EntityClaim("organization", ("sam", "OTHER"), new.identifiers)
    recovered, missing = ledger.resolve([new, unknown, outside], recovery_systems=anchor_recovery_systems())
    assert recovered == {new.anchor: ledger.by_anchor[prior]}
    assert missing == [unknown, outside]
    assert ledger.resolve([new], recovery_systems=()) == ({}, [new])
    assert list(ledger.by_anchor) == [prior]


def test_numeric_recovery_refuses_competing_owners(tmp_path: Path):
    slugs = _issued_agency_slugs()
    ledger = Ledger(tmp_path, {("organization", "federal_agencies", slugs[n]): f"org:{int(n):016x}"
                               for n in ("45", "2")}, "")
    with pytest.raises(ValueError, match="several issued IDs"):
        ledger.resolve([agency("correction", "45", "2")], recovery_systems=anchor_recovery_systems())
    with pytest.raises(ValueError, match="already has a current owner"):
        ledger.resolve([agency(slugs["45"], "45"), agency("copy", "45")], recovery_systems=anchor_recovery_systems())
    with pytest.raises(ValueError, match="Two seed entities"):
        ledger.resolve([agency("copy", "45"), agency("copy-two", "45")], recovery_systems=anchor_recovery_systems())
    with pytest.raises(ValueError, match="already has a current owner"):
        ledger.resolve([agency(slugs["45"], "2"), agency(slugs["2"], "45")],
                       recovery_systems=anchor_recovery_systems())
