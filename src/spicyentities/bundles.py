"""Digest-pinned Phase 2 acquisition bundles: the inputs the landing reads.

`bundles/phase2.pin.json` names each consumed bundle file (a normalized
parquet table or a bundle's receipts file) by path, byte size and SHA-256,
with the upstream URL and capture time its receipts record. The bundles live
outside the repository, under the acquisition folder the pin names
(relative to the repository root; `SPICYENTITIES_BUNDLES_ROOT` overrides it).
Reading a file checks its bytes against the pin: a missing or changed file
refuses, as the RefSpec registry pins do. Replace a bundle file only together
with its pin (`python -m spicyentities.bundles pin`).
"""

from __future__ import annotations

import argparse
import io
import json
import os
import threading
from collections.abc import Callable, Hashable, Mapping, Sequence
from dataclasses import dataclass
from functools import wraps
from hashlib import sha256
from pathlib import Path
from typing import Any

from spicyentities.paths import REPO_ROOT

PIN_PATH = REPO_ROOT / "bundles/phase2.pin.json"
DEFAULT_ROOT = "../artifacts/spicyentities-phase2-20261204/acquisitions"

# name -> (bundle, path under the root, upstream URL or None, earliest capture its receipts record). None marks a
# file with no publisher endpoint: its origin is OWNER_FILES' provenance, never a guessed URL.
_P1_URL = "https://raw.githubusercontent.com/unitedstates/congress-legislators/feb08e19f01fbdb257645874b700e6f5ed24ccec/"
_P2_URL = "https://voteview.com/static/data/out/members/HSall_members.csv"
_P3_URL = "https://query.wikidata.org/sparql"
_P5_URL = "https://nces.ed.gov/ipeds/datacenter/data/"
_P4_GLEIF_URL = "https://api.gleif.org/api/v1/lei-records"
_P4_STACK_URL = "https://data.spicygov.ai/generations/"
_RL_INDEX_URL = "https://data.spicygov.ai/publication.v2.json"
_RL_OUT = "out-fix1"
_GB_WIKIDATA_URL = "https://qlever.dev/api/wikidata"
_USASPENDING_URL = "https://api.usaspending.gov/api/v2/recipient/"
_SEC_INSIDER_URL = "https://www.sec.gov/data-research/sec-markets-data/insider-transactions-data-sets"
_GB_CONGRESS_URL = "https://data.spicygov.ai/generations/committee-rosters/"
_GB_COURTS_URL = "https://raw.githubusercontent.com/freelawproject/courts-db/152dd09f55a920c8a176d2c092765521698a228a/"  # the relationship bundle of the latest landed package (each package keeps its own folder)
BUNDLE_FILES: Mapping[str, tuple[str, str, str | None, str]] = {
    "p1-receipts": ("P1", "P1/RECEIPTS.json", _P1_URL, "2026-12-04T19:29:43Z"),
    "p1-people": ("P1", "P1/bundle/people.parquet", _P1_URL, "2026-12-04T19:29:43Z"),
    "p1-identifiers": ("P1", "P1/bundle/entity_identifiers.parquet", _P1_URL, "2026-12-04T19:29:43Z"),
    "p1-judgements": ("P1", "P1/bundle/crosswalk_judgements.parquet", _P1_URL, "2026-12-04T19:29:43Z"),
    "p1-judgements-held": ("P1", "P1/bundle/crosswalk_judgements_held.parquet", _P1_URL, "2026-12-04T19:29:43Z"),
    "p2-receipts": ("P2", "P2/RECEIPTS.json", _P2_URL, "2026-12-04T19:29:44Z"),
    "p2-identifiers": ("P2", "P2/out/entity_identifiers_candidates.parquet", _P2_URL, "2026-12-04T19:29:44Z"),
    "p2-judgements": ("P2", "P2/out/judgement_candidates.parquet", _P2_URL, "2026-12-04T19:29:44Z"),
    # P2's hand check of DIME's ICPSRs against Voteview (the ICPSR issuer): the evidence for the negatives.
    "p2-voteview-dime-flags": ("P2", "P2/out/flag_voteview_vs_dime_icpsr.csv", _P2_URL, "2026-12-04T19:29:44Z"),
    "p3-receipts": ("P3", "P3/RECEIPTS.json", _P3_URL, "2026-12-04T19:35:44Z"),
    "p3-identifiers": ("P3", "P3/bundle/entity_identifiers.parquet", _P3_URL, "2026-12-04T19:35:44Z"),
    "p3-identifiers-held": ("P3", "P3/bundle/entity_identifiers_held.parquet", _P3_URL, "2026-12-04T19:35:44Z"),
    "p3-judgements": ("P3", "P3/bundle/crosswalk_judgements.parquet", _P3_URL, "2026-12-04T19:35:44Z"),
    "p3-judgements-held": ("P3", "P3/bundle/crosswalk_judgements_held.parquet", _P3_URL, "2026-12-04T19:35:44Z"),
    "p5-receipts": ("P5", "P5/receipts.jsonl", _P5_URL, "2026-12-04T19:30:12Z"),
    "p5-institutions": ("P5", "P5/tables/institutions.parquet", _P5_URL, "2026-12-04T19:30:12Z"),
    "p5-identifiers": ("P5", "P5/tables/identifiers.parquet", _P5_URL, "2026-12-04T19:30:12Z"),
    "p5-aliases": ("P5", "P5/tables/aliases.parquet", _P5_URL, "2026-12-04T19:30:12Z"),
    "p5-edges": ("P5", "P5/tables/edges.parquet", _P5_URL, "2026-12-04T19:30:12Z"),
    "p5-lifecycle": ("P5", "P5/tables/lifecycle.parquet", _P5_URL, "2026-12-04T19:30:12Z"),
    "p5-judgements": ("P5", "P5/tables/crosswalk_judgements.parquet", _P5_URL, "2026-12-04T19:30:12Z"),
    "p5-transitive": ("P5", "P5/tables/transitive_ror_ipeds_via_wikidata.parquet", _P5_URL, "2026-12-04T19:30:12Z"),
    "p5-reuse": ("P5", "P5/tables/ipeds_unitid_reuse_candidates.parquet", _P5_URL, "2026-12-04T19:30:12Z"),
    "p4-receipts-edgar": ("P4", "P4/raw/gleif-RA000665-edgar-20261204/receipts.jsonl", _P4_GLEIF_URL,
                          "2026-12-04T19:31:38Z"),
    "p4-receipts-fdic": ("P4", "P4/raw/gleif-RA000744-fdic-20261204/receipts.jsonl", _P4_GLEIF_URL,
                         "2026-12-04T19:31:03Z"),
    "p4-receipts-stack": ("P4", "P4/raw/spicyregs-parquet-20261204/receipts.jsonl", _P4_STACK_URL,
                          "2026-12-04T19:32:29Z"),
    "p4-identifiers": ("P4", "P4/out/entity_identifiers_candidates.parquet", _P4_STACK_URL, "2026-12-04T19:31:03Z"),
    "p4-judgements": ("P4", "P4/out/crosswalk_judgement_candidates.parquet", _P4_GLEIF_URL, "2026-12-04T19:31:03Z"),
    "p4-gleif": ("P4", "P4/out/gleif_records_flat.parquet", _P4_GLEIF_URL, "2026-12-04T19:31:03Z"),
    "p4-ein-irs527": ("P4", "P4/out/ein_entity_identifiers_irs527.parquet", _P4_STACK_URL, "2026-12-04T19:32:29Z"),
    # Standing relationships (RL0-RL3): the spicy-regs publication index and the receipts that tie each
    # consumed table to its index entry, then the extraction's edges and mentions (relationships.extract).
    "rl-publication-index": ("RL0", "RL0/raw/spicyregs-parquet-20261204/publication.v2.json", _RL_INDEX_URL,
                             "2026-12-05T04:11:22Z"),
    "rl-receipts": ("RL0", "RL0/raw/spicyregs-parquet-20261204/receipts.jsonl", _P4_STACK_URL, "2026-12-05T04:11:22Z"),
    "rl-edges": ("RL0", f"RL0/{_RL_OUT}/relationship_edges.parquet", _P4_STACK_URL, "2026-12-05T04:11:22Z"),
    "rl-mentions": ("RL0", f"RL0/{_RL_OUT}/relationship_mentions.parquet", _P4_STACK_URL, "2026-12-05T04:11:22Z"),
    # Pre-resolution review rows (principal-committee conflicts, LDA termination anomalies, unnormalizable names).
    "rl-review": ("RL0", f"RL0/{_RL_OUT}/relationship_review.parquet", _P4_STACK_URL, "2026-12-05T04:11:22Z"),
    # Government bodies (GOV-B, plans/gov-bodies.md GB3/GB4): the agency LCNAF batch the view seals 79 of.
    "gb-receipts": ("GOV-B", "GOV-B/RECEIPTS.json", _GB_WIKIDATA_URL, "2026-12-05T01:44:00Z"),
    "gb-agency-lcnaf-batch1": ("GOV-B", "GOV-B/bundle/agency-lcnaf/agency_lcnaf_batch1_top100.parquet",
                               _GB_WIKIDATA_URL, "2026-12-05T01:44:00Z"),
    # Committees (congress.gov systemCodes, D9) and courts (CourtListener ids, D8).
    "gb-committee-entities": ("GOV-B", "GOV-B/bundle/committees/committee_entities.parquet", _GB_CONGRESS_URL, "2026-12-05T01:44:00Z"),
    "gb-committee-labels": ("GOV-B", "GOV-B/bundle/committees/committee_labels.parquet", _GB_CONGRESS_URL, "2026-12-05T01:44:00Z"),
    "gb-committee-judgements": ("GOV-B", "GOV-B/bundle/committees/crosswalk_judgements.parquet", _GB_CONGRESS_URL, "2026-12-05T01:44:00Z"),
    "gb-committee-lcnaf-multi": ("GOV-B", "GOV-B/bundle/committees/lcnaf_multi_id_codes.parquet", _GB_CONGRESS_URL, "2026-12-05T01:44:00Z"),
    "gb-committee-parents": ("GOV-B", "GOV-B/bundle/committees/parent_disagreements.parquet", _GB_CONGRESS_URL, "2026-12-05T01:44:00Z"),
    "gb-committee-queue": ("GOV-B", "GOV-B/bundle/committees/review_queue.parquet", _GB_CONGRESS_URL, "2026-12-05T01:44:00Z"),
    "gb-committee-exceptions": ("GOV-B", "GOV-B/bundle/committees/derivation_exceptions.parquet", _GB_CONGRESS_URL, "2026-12-05T01:44:00Z"),
    "gb-committee-era": ("GOV-B", "GOV-B/bundle/committees/era_corroboration.parquet", _GB_CONGRESS_URL, "2026-12-05T01:44:00Z"),
    "gb-court-entities": ("GOV-B", "GOV-B/bundle/courts/court_entities.parquet", _GB_COURTS_URL, "2026-12-05T01:44:00Z"),
    "gb-court-judgements": ("GOV-B", "GOV-B/bundle/courts/crosswalk_judgements.parquet", _GB_COURTS_URL, "2026-12-05T01:44:00Z"),
    "gb-court-fjc-labels": ("GOV-B", "GOV-B/bundle/courts/fjc_label_mapping.parquet", _GB_COURTS_URL, "2026-12-05T01:44:00Z"),
    "gb-court-queue": ("GOV-B", "GOV-B/bundle/courts/review_queue.parquet", _GB_COURTS_URL, "2026-12-05T01:44:00Z"),
    # R14: the owner's Category A re-verification, the evidence its adjudicated rows cite. F5: an owner
    # adjudication file, not a fetch: it has no publisher URL (the FEC page it once named is one of its citations).
    "est-a-reverify": ("EST", "EST/A-REVERIFY.md", None, "2026-12-05T12:00:00Z"),
    # RL5: USAspending ultimate parents (ACQ-RL5 landing bundle; its RECEIPTS.json pins every input and output).
    "rl5-receipts": ("ACQ-RL5", "ACQ-RL5/out/RECEIPTS.json", _USASPENDING_URL, "2026-12-05T04:17:14Z"),
    "rl5-edges": ("ACQ-RL5", "ACQ-RL5/out/rl5_ultimate_parent_edges.parquet", _USASPENDING_URL, "2026-12-05T04:17:14Z"),
    "rl5-held": ("ACQ-RL5", "ACQ-RL5/out/rl5_held_edges.parquet", _USASPENDING_URL, "2026-12-05T04:17:14Z"),
    "rl5-review": ("ACQ-RL5", "ACQ-RL5/out/rl5_review_queue.parquet", _USASPENDING_URL, "2026-12-05T04:17:14Z"),
    "rl5-endpoints": ("ACQ-RL5", "ACQ-RL5/out/rl5_endpoint_ueis.parquet", _USASPENDING_URL, "2026-12-05T04:17:14Z"),
    "rl5-summary": ("ACQ-RL5", "ACQ-RL5/out/rl5_summary.json", _USASPENDING_URL, "2026-12-05T04:17:14Z"),
    # RL4: SEC Forms 3/4/5 standing roles, four quarters 2025q4-2026q3 (ACQ-RL4).
    "rl4-receipts": ("ACQ-RL4", "ACQ-RL4/RECEIPTS.json", _SEC_INSIDER_URL, "2026-12-05T04:21:55Z"),
    "rl4-standing-edges": ("ACQ-RL4", "ACQ-RL4/out/rl4_standing_role_edges.parquet", _SEC_INSIDER_URL,
                           "2026-12-05T04:21:55Z"),
    "rl4-issuer-ciks": ("ACQ-RL4", "ACQ-RL4/out/rl4_issuer_ciks.parquet", _SEC_INSIDER_URL, "2026-12-05T04:21:55Z"),
    "rl4-filing-edges": ("ACQ-RL4", "ACQ-RL4/out/rl4_filing_role_edges.parquet", _SEC_INSIDER_URL,
                         "2026-12-05T04:21:55Z"),
}


# Pinned files that are owner adjudications rather than acquisitions, by name -> provenance the release records.
OWNER_FILES: Mapping[str, str] = {"est-a-reverify": "owner_adjudication_file"}


@dataclass(frozen=True, slots=True)
class BundleFile:
    """One pinned bundle file and the receipt facts the release carries for it."""

    name: str
    bundle: str
    path: Path
    sha256: str
    byte_size: int
    source_url: str | None
    fetched_at: str

    def read_bytes(self) -> bytes:
        try:
            body = self.path.read_bytes()
        except OSError as exc:
            raise ValueError(f"Pinned bundle file {self.name} is missing: {self.path}") from exc
        if len(body) != self.byte_size or sha256(body).hexdigest() != self.sha256:
            raise ValueError(f"Bundle file {self.name} differs from its pin: {self.path}")
        return body


def _root(pin: Mapping[str, Any]) -> Path:
    return Path(os.environ.get("SPICYENTITIES_BUNDLES_ROOT") or (REPO_ROOT / pin["root"])).resolve()


def load_pins(path: Path | None = None) -> dict[str, BundleFile]:
    """The pinned bundle files by name (no bytes read yet), from `path` or the manifest PIN_PATH names now."""
    pin = json.loads((path or PIN_PATH).read_bytes())
    root = _root(pin)
    return {entry["name"]: BundleFile(entry["name"], entry["bundle"], root / entry["path"], entry["sha256"],
                                      entry["bytes"], entry["sourceUrl"], entry["fetchedAt"])
            for entry in pin["files"]}


def pins_key(path: Path | None = None) -> tuple[str, str]:
    """H3: the identity of the pins in force: the bundles root and the pin manifest's content digest."""
    body = (path or PIN_PATH).read_bytes()
    return str(_root(json.loads(body))), sha256(body).hexdigest()


class OneSlot:
    """H3/H5: one cached value under the key it was computed for. A call with another key (a re-pin, a new ledger
    head) recomputes and replaces it, so a warm process re-checks what changed. Check, compute and insert run
    under one lock: concurrent callers never hold two values, never lose theirs between check and lookup, and
    misses are serialized (one computation in flight, never two landings alive at once)."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._slot: tuple[Hashable, Any] | None = None

    def get(self, key: Hashable, compute: Callable[[], Any]) -> Any:
        with self._lock:
            if self._slot is None or self._slot[0] != key:
                self._slot = None  # release the old value before computing the new one
                self._slot = (key, compute())
            return self._slot[1]

    @property
    def key(self) -> Hashable | None:
        return None if self._slot is None else self._slot[0]


def pinned_once(fn: Callable[[], Any]) -> Callable[[], Any]:
    """H3: fn() cached for the pins in force (pins_key), in one slot; a re-pin in the same process recomputes it."""
    slot = OneSlot()

    @wraps(fn)
    def once() -> Any:
        return slot.get(pins_key(), fn)

    once.slot = slot  # type: ignore[attr-defined]
    return once


_BYTES: dict[str, OneSlot] = {}


def bundle_bytes(name: str) -> bytes:
    """A pinned bundle file's verified bytes, read once per pinned identity (H3: path, digest and size; a re-pin
    re-reads and re-verifies, and replaces the bytes held for that name)."""
    pinned = load_pins()[name]
    return _BYTES.setdefault(name, OneSlot()).get((str(pinned.path), pinned.sha256, pinned.byte_size),
                                                  pinned.read_bytes)


def bundle_table(name: str, columns: Sequence[str] | None = None, *, systems: Sequence[str] | None = None) -> Any:
    """A pinned parquet table as Arrow, read from its verified bytes (optionally only some `source_system`s)."""
    import pyarrow.parquet as pq

    return pq.read_table(io.BytesIO(bundle_bytes(name)), columns=list(columns) if columns else None,
                         filters=[("source_system", "in", list(systems))] if systems else None)


def bundle_csv_rows(name: str) -> list[dict[str, str]]:
    """A pinned CSV file's rows, read from its verified bytes."""
    import csv

    return list(csv.DictReader(io.StringIO(bundle_bytes(name).decode("utf-8"))))


def bundle_rows(name: str, columns: Sequence[str] | None = None) -> list[dict[str, Any]]:
    """A pinned parquet table's rows, read from its verified bytes."""
    return bundle_table(name, columns).to_pylist()


def write_pin(root: str = DEFAULT_ROOT, path: Path = PIN_PATH) -> Path:
    """Pin every bundle file in BUNDLE_FILES at its current bytes."""
    base = (REPO_ROOT / root).resolve()
    files = []
    for name, (bundle, rel, url, fetched_at) in BUNDLE_FILES.items():
        body = (base / rel).read_bytes()
        files.append({"name": name, "bundle": bundle, "path": rel, "bytes": len(body),
                      "sha256": sha256(body).hexdigest(), "sourceUrl": url, "fetchedAt": fetched_at})
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps({"root": root, "ticket": "ss-kssi", "files": files}, indent=2) + "\n")
    return path


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("command", choices=["pin", "verify"])
    args = parser.parse_args(argv)
    if args.command == "pin":
        print(write_pin())
    for name, pinned in load_pins().items():
        pinned.read_bytes()
        print(f"{name}: {pinned.sha256[:16]} {pinned.byte_size}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
