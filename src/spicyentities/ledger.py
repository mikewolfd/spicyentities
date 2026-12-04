"""Entity ID issuance ledger: opaque IDs issued once, never name-derived, never reused.

`ledger/entity-ids.jsonl` is append-only. Each line issues one ID
(`person:<16 hex>` or `org:<16 hex>`, drawn from `secrets`) for one issuance
anchor, the `(source_system, source_identifier)` the entity was first issued
for. The anchor is a lookup key only: an entity's current primary identifier
lives in `linked/entity-identifiers` and may differ after a rename. Each line
carries the SHA-256 of the previous line's bytes, so editing or deleting an
issued line breaks the chain and the ledger refuses to load. Builds only read
the ledger; `python -m spicyentities.ledger issue-seed` appends IDs for new
seed anchors.
"""

from __future__ import annotations

import argparse
import json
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

Anchor = tuple[str, str, str]  # (entity_kind, source_system, source_identifier)


@dataclass(frozen=True, slots=True)
class Ledger:
    """Issued IDs by issuance anchor; loading verifies the append-only chain."""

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


def load_ledger(path: Path = LEDGER_PATH) -> Ledger:
    """Read and verify the ledger: contiguous sequence, intact chain, unique IDs and anchors."""
    by_anchor: dict[Anchor, str] = {}
    issued: set[str] = set()
    prev = GENESIS
    lines = path.read_bytes().splitlines(keepends=True) if path.exists() else []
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


def issue(anchors: Iterable[Anchor], path: Path = LEDGER_PATH, *, now: datetime | None = None) -> list[str]:
    """Append one new ID for each anchor that has none; return the new IDs."""
    ledger = load_ledger(path)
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
        path.parent.mkdir(parents=True, exist_ok=True)
        with path.open("ab") as handle:
            handle.writelines(lines)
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
