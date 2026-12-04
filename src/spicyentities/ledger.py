"""Entity ID issuance ledger: opaque IDs issued once, never name-derived, never reused.

`ledger/entity-ids.jsonl` is append-only. Each line issues one ID
(`person:<16 hex>` or `org:<16 hex>`, drawn from `secrets`) for one issuance
anchor, the `(source_system, source_identifier)` the entity was first issued
for. The anchor is a lookup key only: an entity's current primary identifier
lives in `linked/entity-identifiers` and may differ after a rename, so an entity
resolves through its own anchor first and then through any identifier it has
ever held before a new ID is minted.

Each line carries the SHA-256 of the previous line's bytes, so editing an
issued line breaks the chain. `entity-ids.head.json` pins the accepted line
count and head digest, so a shortened (or unpinned extended) file refuses to
load, except for the one shape an interrupted issuance leaves (one synced line
beyond the pin), which is repaired and logged. Issuance holds an exclusive lock
from read through append, syncs the lines, then replaces the pin; readers take
a shared lock. Builds only read the ledger;
`python -m spicyentities.ledger issue-seed` appends IDs for new seed entities.
"""

from __future__ import annotations

import argparse
import fcntl
import json
import logging
import os
import re
import secrets
from collections.abc import Iterable, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from hashlib import sha256
from pathlib import Path

from spicyentities.paths import REPO_ROOT

LEDGER_PATH = REPO_ROOT / "ledger/entity-ids.jsonl"
PREFIXES = {"person": "person", "organization": "org"}
ID_PATTERN = re.compile(r"^(person|org):[0-9a-f]{16}$")
GENESIS = "0" * 64
LOG = logging.getLogger(__name__)

Anchor = tuple[str, str, str]  # (entity_kind, source_system, source_identifier)


@dataclass(frozen=True, slots=True)
class EntityClaim:
    """An entity the seed needs an ID for: its issuance anchor and every identifier it has held."""

    kind: str
    anchor: tuple[str, str]
    identifiers: tuple[tuple[str, str], ...]


def head_path_for(path: Path) -> Path:
    return path.with_name(path.name.removesuffix(".jsonl") + ".head.json")


@dataclass(frozen=True, slots=True)
class Ledger:
    """Issued IDs by issuance anchor; loading verifies the chain against the pinned head."""

    path: Path
    by_anchor: dict[Anchor, str]
    head_sha256: str

    def id_for(self, entity_kind: str, source_system: str, source_identifier: str) -> str:
        try:
            return self.by_anchor[(entity_kind, source_system, source_identifier)]
        except KeyError:
            raise KeyError(
                f"No entity ID issued for {entity_kind} anchor {source_system}:{source_identifier}; "
                "run `python -m spicyentities.ledger issue-seed`"
            ) from None

    def resolve(self, claims: Sequence[EntityClaim], *, recovery_systems: Iterable[str]
                ) -> tuple[dict[tuple[str, str], str], list[EntityClaim]]:
        """Map each claim's anchor to its issued ID; return the claims that need a new ID.

        A claim resolves through its own anchor first. Otherwise it resolves
        through an identifier it has held in one of `recovery_systems` (schemes
        whose values name one entity, so a rename keeps its entity) that is the
        anchor of an ID no other claim resolves directly. A shared scheme such
        as EIN never recovers an ID. Two candidate IDs for one claim refuse.
        """
        recovery = frozenset(recovery_systems)
        direct = {claim.anchor: self.by_anchor.get((claim.kind, *claim.anchor)) for claim in claims}
        taken = {entity_id for entity_id in direct.values() if entity_id is not None}
        resolved: dict[tuple[str, str], str] = {}
        missing: list[EntityClaim] = []
        for claim in claims:
            if (entity_id := direct[claim.anchor]) is None:
                found = {self.by_anchor[(claim.kind, *ident)] for ident in claim.identifiers
                         if ident[0] in recovery and (claim.kind, *ident) in self.by_anchor} - taken
                if len(found) > 1:
                    raise ValueError(f"{claim.kind} {claim.anchor} matches several issued IDs {sorted(found)}")
                entity_id = next(iter(found), None)
            if entity_id is None:
                missing.append(claim)
            else:
                resolved[claim.anchor] = entity_id
        if len(set(resolved.values())) != len(resolved):
            raise ValueError("Two seed entities resolve to one issued ID")
        return resolved, missing


def _read(path: Path, lines: Sequence[bytes]) -> Ledger:
    by_anchor: dict[Anchor, str] = {}
    issued: set[str] = set()
    prev = GENESIS
    for seq, line in enumerate(lines, 1):
        record = json.loads(line)
        if record.get("seq") != seq or record.get("prev_sha256") != prev:
            raise ValueError(f"Ledger chain broken at line {seq} of {path}")
        kind, entity_id = record["entity_kind"], record["entity_id"]
        anchor = (kind, record["anchor"]["source_system"], record["anchor"]["source_identifier"])
        if not ID_PATTERN.fullmatch(entity_id) or not entity_id.startswith(f"{PREFIXES[kind]}:"):
            raise ValueError(f"Ledger line {seq} issues a malformed {kind} ID {entity_id!r}")
        if entity_id in issued or anchor in by_anchor:
            raise ValueError(f"Ledger line {seq} reissues an ID or anchor: {entity_id} {anchor}")
        issued.add(entity_id)
        by_anchor[anchor] = entity_id
        prev = sha256(line).hexdigest()
    return Ledger(path, by_anchor, prev)


def _pin(head_path: Path) -> tuple[int, str]:
    pin = json.loads(head_path.read_bytes()) if head_path.exists() else {"seq": 0, "sha256": GENESIS}
    return pin["seq"], pin["sha256"]


def _write_pin(head_path: Path, seq: int, head: str) -> None:
    staged = head_path.with_name(head_path.name + ".tmp")
    with staged.open("wb") as handle:
        handle.write((json.dumps({"seq": seq, "sha256": head}, sort_keys=True) + "\n").encode("utf-8"))
        handle.flush()
        os.fsync(handle.fileno())
    os.replace(staged, head_path)
    directory = os.open(head_path.parent, os.O_RDONLY)
    try:
        os.fsync(directory)
    finally:
        os.close(directory)


def _verify(path: Path, lines: Sequence[bytes], head_path: Path, *, repair: bool) -> Ledger | None:
    """The verified ledger; None when it is exactly one interrupted append ahead and repair is not allowed.

    The one recoverable shape: the file holds the pinned prefix plus exactly one
    more chained line (issuance wrote and synced the line, then stopped before
    replacing the pin). With `repair`, the pin is advanced and the repair logged.
    """
    ledger = _read(path, lines)
    seq, head = _pin(head_path)
    if (seq, head) == (len(lines), ledger.head_sha256):
        return ledger
    if len(lines) == seq + 1 and _read(path, lines[:seq]).head_sha256 == head:
        if not repair:
            return None
        _write_pin(head_path, len(lines), ledger.head_sha256)
        LOG.warning("Ledger %s: repaired head pin from line %d to %d after an interrupted issuance",
                    path, seq, len(lines))
        return ledger
    raise ValueError(
        f"Ledger {path} ends at line {len(lines)} ({ledger.head_sha256}); its pinned head is line {seq} ({head})"
    )


def load_ledger(path: Path = LEDGER_PATH) -> Ledger:
    """Read and verify the ledger under a shared lock: contiguous, chained, unique, ending at the pinned head."""
    head_path = head_path_for(path)
    if not path.exists():
        return _verify(path, [], head_path, repair=False)  # type: ignore[return-value]
    with path.open("rb") as handle:
        fcntl.flock(handle, fcntl.LOCK_SH)
        ledger = _verify(path, handle.read().splitlines(keepends=True), head_path, repair=False)
    if ledger is None:
        with path.open("a+b") as handle:
            fcntl.flock(handle, fcntl.LOCK_EX)
            handle.seek(0)
            ledger = _verify(path, handle.read().splitlines(keepends=True), head_path, repair=True)
    return ledger


def issue(anchors: Iterable[Anchor], path: Path = LEDGER_PATH, *, now: datetime | None = None) -> list[str]:
    """Append one new ID for each anchor that has none, under an exclusive lock; return the new IDs."""
    path.parent.mkdir(parents=True, exist_ok=True)
    head_path = head_path_for(path)
    with path.open("a+b") as handle:
        fcntl.flock(handle, fcntl.LOCK_EX)
        handle.seek(0)
        ledger = _verify(path, handle.read().splitlines(keepends=True), head_path, repair=True)
        issued = set(ledger.by_anchor.values())
        issued_at = (now or datetime.now(UTC)).isoformat().replace("+00:00", "Z")
        prev, seq = ledger.head_sha256, len(ledger.by_anchor)
        lines: list[bytes] = []
        new: list[str] = []
        for kind, system, identifier in dict.fromkeys(anchors):
            if (kind, system, identifier) in ledger.by_anchor:
                continue
            while (entity_id := f"{PREFIXES[kind]}:{secrets.token_hex(8)}") in issued:
                pass
            issued.add(entity_id)
            seq += 1
            line = (json.dumps({
                "seq": seq,
                "entity_id": entity_id,
                "entity_kind": kind,
                "anchor": {"source_system": system, "source_identifier": identifier},
                "issued_at": issued_at,
                "prev_sha256": prev,
            }, sort_keys=True) + "\n").encode("utf-8")
            prev = sha256(line).hexdigest()
            lines.append(line)
            new.append(entity_id)
        if lines:
            handle.writelines(lines)
            handle.flush()
            os.fsync(handle.fileno())  # the lines are durable before the pin moves
            _write_pin(head_path, seq, prev)
    load_ledger(path)
    return new


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("command", choices=["issue-seed", "verify"])
    args = parser.parse_args(argv)
    if args.command == "issue-seed":
        from spicyentities.build import seed_entity_anchors

        for entity_id in issue(seed_entity_anchors()):
            print(entity_id)
    ledger = load_ledger()
    print(f"{len(ledger.by_anchor)} IDs issued; head {ledger.head_sha256}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
