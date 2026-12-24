"""Entity ID issuance ledger: opaque IDs issued once, never name-derived, never reused.

The ledger is one append-only JSONL hash chain. Each line issues one ID
(`person:<16 hex>`, `org:<16 hex>` or `gov_unit:<16 hex>`, drawn from `secrets`) for one issuance
anchor, the `(source_system, source_identifier)` the entity was first issued
for. The anchor is a lookup key only: an entity's current primary identifier
lives in `linked/entity-identifiers` and may differ after a rename, so an entity
resolves through its own anchor first and then through any identifier it has
ever held before a new ID is minted.

Each line carries the SHA-256 of the previous line's bytes, so editing an
issued line breaks the chain. The chain is stored in shards (ss-9vzn): sealed
shards of at most `shardLines` lines live outside git in a content-addressed
store (`<store>/shards/`, named by line range and SHA-256), and git keeps the
active tail (`ledger/entity-ids.jsonl`), the shard manifest
(`ledger/shards.json`: each shard's line range, byte length, digest and last
line hash) and the head pin (`ledger/head.json`: accepted line count and head
digest). The chain runs across shards: a shard's first `prev_sha256` is the
prior shard's last line hash. A missing or changed shard refuses to load, as
does a shortened (or corrupted/unpinned extended) chain, except two shapes an
interrupted write leaves: one or more complete, newline-terminated,
hash-chain-valid synced tail lines beyond the pin (an interrupted batch
issuance) and a tail still holding lines a shard already sealed (an interrupted
rotation). Both are repaired and logged by the next writer, or by a reader that
takes the exclusive lock to do so.

Issuance holds an exclusive lock on the ledger directory from read through
append, syncs the lines, replaces the pin, then rotates: once the tail reaches
`shardLines`, its first `shardLines` lines are written to the store, the
manifest names them, and the tail is rewritten without them. Readers take a
shared lock. Builds only read the ledger; `python -m spicyentities.ledger
issue-seed` appends IDs for new seed entities and `upload-shards` copies the
sealed shards to the R2 backup bucket.
"""

from __future__ import annotations

import argparse
import fcntl
import json
import logging
import os
import re
import secrets
import tempfile
import threading
from collections.abc import Iterable, Iterator, Sequence
from contextlib import contextmanager
from dataclasses import dataclass, field
from datetime import UTC, date, datetime
from hashlib import blake2b, sha256
from pathlib import Path
from typing import Any

from spicyentities.paths import REPO_ROOT

LEDGER_PATH = REPO_ROOT / "ledger/entity-ids.jsonl"
# The shard store the committed manifest names, relative to the ledger directory.
DEFAULT_STORE = "../../artifacts/spicyentities-ledger"
STORE_ENV = "SPICYENTITIES_LEDGER_STORE"
INDEX_CACHE_ENV = "SPICYENTITIES_LEDGER_INDEX_CACHE"
LEDGER_INDEX_FILENAME = "ledger_index.parquet"
LEDGER_INDEX_VERSION = "1"
_INDEX_META_PREFIX = "spicyentities.ledger_index."
_INDEX_CHUNK_ROWS = 100_000
_INDEX_ROW_GROUP_SIZE = 32_768
SHARD_LINES = 100_000
PREFIXES = {"person": "person", "organization": "org", "gov_unit": "gov_unit"}
REFERENCE_PREFIXES = {"person": "ref_person", "organization": "ref_org"}
ID_PATTERN = re.compile(r"^(person|org|gov_unit):[0-9a-f]{16}$")
REFERENCE_ID_PATTERN = re.compile(r"^(ref_person|ref_org):[0-9a-f]{16}$")
SOURCE_SYSTEM_PATTERN = re.compile(r"^[a-z][a-z0-9_]{1,63}$")
TIER2_PROMOTION_REASON = "tier2_promotion"
REFERENCE_ID_DOMAIN = "spicyentities.tier2.reference_id.v1"
_REFERENCE_ID_PERSON = b"spicyent:t2:v1\x00\x00"
# EIN is a crosswalk attribute shared across related filers, never a merge key or standalone identity anchor.
DISALLOWED_IDENTITY_SYSTEMS = frozenset({"ein", "org_mention", "person_mention"})
GENESIS = "0" * 64
LOG = logging.getLogger(__name__)

Anchor = tuple[str, str, str]  # (entity_kind, source_system, source_identifier)


def is_canonical_id(entity_id: Any) -> bool:
    """True when `entity_id` is a valid Tier-1 canonical ID (`person:`, `org:`, or `gov_unit:` + 16 hex)."""
    return isinstance(entity_id, str) and bool(ID_PATTERN.fullmatch(entity_id))


def is_reference_id(entity_id: Any) -> bool:
    """True when `entity_id` is a valid Tier-2 reference-scoped ID (`ref_person:` or `ref_org:` + 16 hex)."""
    return isinstance(entity_id, str) and bool(REFERENCE_ID_PATTERN.fullmatch(entity_id))


def entity_kind_for_id(entity_id: str) -> str:
    """Return the canonical entity kind (`person`, `organization`, `gov_unit`) for a Tier-1 or Tier-2 ID."""
    if not isinstance(entity_id, str):
        raise ValueError(f"Expected string entity_id, got {type(entity_id).__name__}")
    if is_canonical_id(entity_id):
        prefix = entity_id.split(":", 1)[0]
        return {"person": "person", "org": "organization", "gov_unit": "gov_unit"}[prefix]
    if is_reference_id(entity_id):
        prefix = entity_id.split(":", 1)[0]
        return {"ref_person": "person", "ref_org": "organization"}[prefix]
    raise ValueError(f"Malformed entity_id {entity_id!r}")


def _validate_source_anchor_parts(
    entity_kind: str,
    source_system: str,
    source_identifier: str,
    *,
    allowed_kinds: Iterable[str],
    context: str,
) -> None:
    """Enforce RefSpec naming, single-kind, grammar, and `EIN != merge key` invariants."""
    if not isinstance(entity_kind, str) or entity_kind not in allowed_kinds:
        raise ValueError(
            f"{context}: unsupported entity_kind {entity_kind!r}; expected one of {sorted(allowed_kinds)}"
        )
    if not isinstance(source_system, str) or not SOURCE_SYSTEM_PATTERN.fullmatch(source_system):
        raise ValueError(
            f"{context}: invalid source_system {source_system!r}; expected lowercase RefSpec snake_case identifier"
        )

    from spicyentities.guards import (
        MENTION_SYSTEMS,
        NON_MERGE_KEY_SYSTEMS,
        SYSTEM_DEFINITIONS,
        SYSTEM_KINDS,
        system_pattern,
    )

    if source_system in DISALLOWED_IDENTITY_SYSTEMS or source_system in NON_MERGE_KEY_SYSTEMS:
        if source_system == "ein" or source_system in NON_MERGE_KEY_SYSTEMS:
            raise ValueError(
                f"{context}: source_system {source_system!r} is a non-merge-key attribute (EIN != merge key) "
                "and cannot anchor a Tier-2 reference ID or canonical promotion; use a source-scoped system "
                "(e.g. 'irs_eo_bmf') for Tier-2 or a corroborated once_per_entity anchor for Tier-1 promotion"
            )
        raise ValueError(
            f"{context}: mention system {source_system!r} cannot anchor an entity ID"
        )
    if source_system in MENTION_SYSTEMS:
        raise ValueError(f"{context}: mention system {source_system!r} cannot anchor an entity ID")
    if source_system in SYSTEM_KINDS and SYSTEM_KINDS[source_system] != entity_kind:
        raise ValueError(
            f"{context}: source_system {source_system!r} keys {SYSTEM_KINDS[source_system]!r}, "
            f"not {entity_kind!r}"
        )
    if (
        not isinstance(source_identifier, str)
        or not source_identifier
        or source_identifier != source_identifier.strip()
        or any(ord(ch) < 0x20 or ord(ch) == 0x7F for ch in source_identifier)
    ):
        raise ValueError(
            f"{context}: source_identifier must be a non-empty trimmed string without control characters"
        )
    if source_system in SYSTEM_DEFINITIONS:
        pattern = system_pattern(source_system)
        if pattern and not re.fullmatch(pattern, source_identifier):
            raise ValueError(
                f"{context}: source_identifier {source_identifier!r} does not match "
                f"RefSpec grammar for {source_system!r} ({pattern})"
            )


def mint_reference_id(entity_kind: str, source_system: str, source_identifier: str) -> str:
    """Deterministically mint a Tier-2 reference-scoped ID (`ref_org:<16-hex>` or `ref_person:<16-hex>`).

    Uses domain-separated BLAKE2b-64 over length-prefixed `(domain, entity_kind, source_system, source_identifier)`
    so millions of uncorroborated source roster rows (IRS EO BMF, Exhibit 21, state charters) can be addressed
    stably without bloating the sequential Tier-1 JSONL hash chain. Enforces `EIN != merge key` and RefSpec
    system naming/kind/grammar invariants.
    """
    _validate_source_anchor_parts(
        entity_kind,
        source_system,
        source_identifier,
        allowed_kinds=REFERENCE_PREFIXES,
        context="mint_reference_id",
    )
    hasher = blake2b(digest_size=8, person=_REFERENCE_ID_PERSON)
    for part in (
        REFERENCE_ID_DOMAIN.encode("utf-8"),
        entity_kind.encode("utf-8"),
        source_system.encode("utf-8"),
        source_identifier.encode("utf-8"),
    ):
        hasher.update(len(part).to_bytes(4, "big"))
        hasher.update(part)
    return f"{REFERENCE_PREFIXES[entity_kind]}:{hasher.hexdigest()}"


_CTRL_RE = re.compile(r"[\x00-\x1f\x7f]")


def mint_reference_ids_batch(
    kinds: Sequence[str],
    systems: Sequence[str],
    identifiers: Sequence[str],
) -> list[str]:
    """Batch version of ``mint_reference_id()`` with identical validation and bit-identical digests.

    Caches per-``(entity_kind, source_system)`` prefix state and compiled RefSpec regex so multi-million-row
    Tier-2 connectors (state charters, Exhibit 21) run ~50x faster while enforcing every check fail-closed.
    """
    from spicyentities.guards import SYSTEM_DEFINITIONS, system_pattern

    domain_bytes = REFERENCE_ID_DOMAIN.encode("utf-8")
    domain_chunk = len(domain_bytes).to_bytes(4, "big") + domain_bytes
    cache: dict[tuple[str, str], tuple[str, Any, re.Pattern[str] | None]] = {}
    out: list[str] = []
    ctrl_search = _CTRL_RE.search
    for k, s, ident in zip(kinds, systems, identifiers, strict=True):
        entry = cache.get((k, s))
        if entry is None:
            # Run full single-item validation once for the (kind, system) pair + compile grammar regex.
            _validate_source_anchor_parts(
                k, s, ident, allowed_kinds=REFERENCE_PREFIXES, context="mint_reference_id"
            )
            kb = k.encode("utf-8")
            sb = s.encode("utf-8")
            base_hasher = blake2b(digest_size=8, person=_REFERENCE_ID_PERSON)
            base_hasher.update(domain_chunk)
            base_hasher.update(len(kb).to_bytes(4, "big"))
            base_hasher.update(kb)
            base_hasher.update(len(sb).to_bytes(4, "big"))
            base_hasher.update(sb)
            pat = system_pattern(s) if s in SYSTEM_DEFINITIONS else None
            compiled = re.compile(pat) if pat else None
            entry = (f"{REFERENCE_PREFIXES[k]}:", base_hasher, compiled)
            cache[(k, s)] = entry
        prefix, base_hasher, compiled = entry
        if (
            not isinstance(ident, str)
            or not ident
            or ident != ident.strip()
            or ctrl_search(ident) is not None
        ):
            raise ValueError(f"mint_reference_id: invalid source_identifier {ident!r}")
        if compiled is not None and not compiled.fullmatch(ident):
            raise ValueError(
                f"mint_reference_id: source_identifier {ident!r} does not match "
                f"RefSpec grammar for {s!r} ({compiled.pattern})"
            )
        ib = ident.encode("utf-8")
        h = base_hasher.copy()
        h.update(len(ib).to_bytes(4, "big"))
        h.update(ib)
        out.append(prefix + h.hexdigest())
    return out


@dataclass(frozen=True, slots=True)
class PromotionRedirect:
    """Structured redirect emitted when a Tier-2 reference ID is promoted to a canonical Tier-1 ID."""

    from_id: str
    to_id: str
    entity_kind: str
    source_system: str
    source_identifier: str
    reason: str = TIER2_PROMOTION_REASON
    since: str = ""
    promoted_at: str = ""
    reference_source_system: str | None = None
    reference_source_identifier: str | None = None
    evidence: str | None = None

    def __post_init__(self) -> None:
        if not is_reference_id(self.from_id):
            raise ValueError(f"PromotionRedirect.from_id must be a Tier-2 reference ID, got {self.from_id!r}")
        if not is_canonical_id(self.to_id):
            raise ValueError(f"PromotionRedirect.to_id must be a Tier-1 canonical ID, got {self.to_id!r}")
        if self.entity_kind not in REFERENCE_PREFIXES:
            raise ValueError(f"PromotionRedirect.entity_kind must be 'person' or 'organization', got {self.entity_kind!r}")
        if entity_kind_for_id(self.from_id) != self.entity_kind:
            raise ValueError(
                f"PromotionRedirect.from_id {self.from_id!r} disagrees with entity_kind {self.entity_kind!r}"
            )
        if entity_kind_for_id(self.to_id) != self.entity_kind:
            raise ValueError(
                f"PromotionRedirect.to_id {self.to_id!r} disagrees with entity_kind {self.entity_kind!r}"
            )
        if self.reason != TIER2_PROMOTION_REASON:
            raise ValueError(
                f"PromotionRedirect.reason must be {TIER2_PROMOTION_REASON!r}, got {self.reason!r}"
            )
        if self.from_id == self.to_id:
            raise ValueError("PromotionRedirect.from_id and to_id must differ")
        _validate_source_anchor_parts(
            self.entity_kind,
            self.source_system,
            self.source_identifier,
            allowed_kinds=REFERENCE_PREFIXES,
            context="PromotionRedirect",
        )
        if self.since:
            date.fromisoformat(self.since)
        if (self.reference_source_system is None) != (self.reference_source_identifier is None):
            raise ValueError(
                "PromotionRedirect requires both reference_source_system and reference_source_identifier or neither"
            )
        if self.reference_source_system is not None and self.reference_source_identifier is not None:
            expected = mint_reference_id(
                self.entity_kind,
                self.reference_source_system,
                self.reference_source_identifier,
            )
            if expected != self.from_id:
                raise ValueError(
                    f"PromotionRedirect.from_id {self.from_id!r} does not match deterministic Tier-2 ID "
                    f"{expected!r} for ({self.entity_kind}, {self.reference_source_system}, {self.reference_source_identifier})"
                )

    def as_dict(self) -> dict[str, Any]:
        doc: dict[str, Any] = {
            "from_id": self.from_id,
            "to_id": self.to_id,
            "entity_kind": self.entity_kind,
            "source_system": self.source_system,
            "source_identifier": self.source_identifier,
            "reason": self.reason,
            "since": self.since,
            "promoted_at": self.promoted_at,
        }
        if self.reference_source_system is not None:
            doc["reference_source_system"] = self.reference_source_system
            doc["reference_source_identifier"] = self.reference_source_identifier
        if self.evidence is not None:
            doc["evidence"] = self.evidence
        return doc

    def as_entity_redirect_row(self) -> dict[str, Any]:
        """Return a row shaped for `linked/entity-redirects` (`superseded_id`, `entity_kind`, `current_id`, `reason`, `since`)."""
        if not self.since:
            raise ValueError("PromotionRedirect.since must be set before exporting an entity_redirects row")
        return {
            "superseded_id": self.from_id,
            "entity_kind": self.entity_kind,
            "current_id": self.to_id,
            "reason": self.reason,
            "since": date.fromisoformat(self.since),
        }


@dataclass(frozen=True, slots=True)
class PromotionResult:
    """Outcome of promoting a Tier-2 reference ID into the canonical Tier-1 ledger."""

    reference_id: str
    canonical_id: str
    entity_kind: str
    anchor: Anchor
    newly_issued: bool
    redirect: PromotionRedirect


@dataclass(frozen=True, slots=True)
class EntityClaim:
    """An entity the seed needs an ID for: its issuance anchor and every identifier it has held."""

    kind: str
    anchor: tuple[str, str]
    identifiers: tuple[tuple[str, str], ...]


def head_path_for(path: Path) -> Path:
    return path.with_name("head.json")


def manifest_path_for(path: Path) -> Path:
    return path.with_name("shards.json")


@dataclass(frozen=True, slots=True)
class Shard:
    """One sealed shard as the manifest names it."""

    first: int
    last: int
    byte_size: int
    sha256: str
    head_sha256: str  # SHA-256 of the shard's last line: the next line's prev_sha256

    @property
    def file_name(self) -> str:
        return f"entity-ids.{self.first:09d}-{self.last:09d}.{self.sha256}.jsonl"

    def as_json(self) -> dict[str, Any]:
        return {"first": self.first, "last": self.last, "bytes": self.byte_size, "sha256": self.sha256,
                "headSha256": self.head_sha256, "file": self.file_name}


@dataclass(frozen=True, slots=True)
class Manifest:
    store: str
    shard_lines: int
    shards: tuple[Shard, ...]

    @property
    def sealed(self) -> int:
        return self.shards[-1].last if self.shards else 0

    def store_dir(self, manifest_path: Path) -> Path:
        override = os.environ.get(STORE_ENV)
        return (Path(override) if override else manifest_path.parent / self.store).resolve()

    def shard_path(self, manifest_path: Path, shard: Shard) -> Path:
        return self.store_dir(manifest_path) / "shards" / shard.file_name

    def to_bytes(self) -> bytes:
        return (json.dumps({"store": self.store, "shardLines": self.shard_lines,
                            "shards": [s.as_json() for s in self.shards]}, indent=1) + "\n").encode("utf-8")


def read_manifest(path: Path) -> Manifest:
    """The manifest beside the tail `path`; a ledger without one has no sealed shards."""
    manifest_path = manifest_path_for(path)
    if not manifest_path.exists():
        return Manifest(DEFAULT_STORE, SHARD_LINES, ())
    data = json.loads(manifest_path.read_bytes())
    shards = tuple(Shard(s["first"], s["last"], s["bytes"], s["sha256"], s["headSha256"]) for s in data["shards"])
    expected = 1
    for shard in shards:
        if shard.first != expected or shard.last < shard.first:
            raise ValueError(f"Ledger manifest {manifest_path}: shard {shard.file_name} breaks the line ranges")
        expected = shard.last + 1
    return Manifest(data["store"], data["shardLines"], shards)


def _stream_file_sha256(path: Path) -> str:
    hasher = sha256()
    with path.open("rb") as handle:
        while chunk := handle.read(1 << 20):
            hasher.update(chunk)
    return hasher.hexdigest()


def _finish_shard_digest(handle: Any, shard: Shard, hasher: Any, byte_size: int) -> None:
    """Drain an open shard handle to verify its manifest digest before surfacing a mid-shard error."""
    while chunk := handle.read(1 << 20):
        hasher.update(chunk)
        byte_size += len(chunk)
    if byte_size != shard.byte_size or hasher.hexdigest() != shard.sha256:
        raise ValueError(f"Ledger shard {shard.file_name} differs from its manifest digest")


def _verify_sealed_shards(path: Path, manifest: Manifest) -> None:
    """Stream every sealed shard to verify its manifest byte size, digest, line count, and head hash."""
    manifest_path = manifest_path_for(path)
    for shard in manifest.shards:
        shard_path = manifest.shard_path(manifest_path, shard)
        try:
            handle = shard_path.open("rb")
        except OSError as exc:
            raise ValueError(f"Ledger shard {shard.file_name} is missing from {shard_path.parent}") from exc
        with handle:
            hasher = sha256()
            byte_size = 0
            line_count = 0
            last_sha: str | None = None
            for line in handle:
                hasher.update(line)
                byte_size += len(line)
                line_count += 1
                last_sha = sha256(line).hexdigest()
            if byte_size != shard.byte_size or hasher.hexdigest() != shard.sha256:
                raise ValueError(f"Ledger shard {shard.file_name} differs from its manifest digest")
            if line_count != shard.last - shard.first + 1 or last_sha != shard.head_sha256:
                raise ValueError(f"Ledger shard {shard.file_name} does not hold lines {shard.first}-{shard.last}")


def _issued_agency_slugs() -> dict[str, str]:
    """Recover historical issuance anchors from a fixed view, independent of the incoming registry."""
    from spicyentities.agencies import load_agency_view

    fixtures = REPO_ROOT / "fixtures"
    view = load_agency_view(fixtures / "agency-registry-view-1.7", fixtures / "agency-registry-view-1.7.pin.json")
    if view.organizations_sha256 != "ec03d4b2e99a9147bf55878064e0e24735a2dcf4eb18b2477fe6044d226bdfa8":
        raise ValueError("Historical Federal Register issuance view changed")
    return {str(row["fr_id"]): row["slug"] for row in view.rows}


@dataclass(frozen=True, slots=True)
class Ledger:
    """Issued IDs by issuance anchor; loading verifies the chain across shards against the pinned head."""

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
        prior_slugs = None
        direct = {claim.anchor: self.by_anchor.get((claim.kind, *claim.anchor)) for claim in claims}
        taken = {entity_id for entity_id in direct.values() if entity_id is not None}
        resolved: dict[tuple[str, str], str] = {}
        missing: list[EntityClaim] = []
        for claim in claims:
            entity_id = direct[claim.anchor]
            agency_ids = None
            # ss-hbtj. A spelling correction may drop the old slug entirely.
            # Check numbers even on direct hits to catch swapped slugs.
            if (claim.kind == "organization" and claim.anchor[0] == "federal_agencies"
                    and "federal_agencies" in recovery):
                if prior_slugs is None:
                    prior_slugs = _issued_agency_slugs()
                agency_ids = set()
                for system, number in claim.identifiers:
                    if system != "federal_register_agency" or number not in prior_slugs:
                        continue
                    prior = self.by_anchor.get((claim.kind, "federal_agencies", prior_slugs[number]))
                    if prior is None or prior == entity_id:
                        continue
                    if entity_id is not None or prior in taken:
                        raise ValueError(f"Federal Register agency {number} already has a current owner")
                    agency_ids.add(prior)
            if entity_id is None:
                found = {self.by_anchor[(claim.kind, *ident)] for ident in claim.identifiers
                         if ident[0] in recovery and (claim.kind, *ident) in self.by_anchor} - taken
                if agency_ids:
                    found.update(agency_ids)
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


def _parse_line(path: Path, seq: int, line: bytes, prev: str) -> tuple[str, str, str, str, str]:
    """Validate one JSONL ledger line against its expected `seq` and `prev_sha256`."""
    if not line.endswith(b"\n"):
        raise ValueError(f"Ledger line {seq} of {path} is missing a trailing newline")
    try:
        record = json.loads(line)
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise ValueError(f"Ledger line {seq} of {path} is malformed JSON: {exc}") from exc
    if not isinstance(record, dict):
        raise ValueError(f"Ledger line {seq} of {path} is not a JSON object")
    raw_seq = record.get("seq")
    if type(raw_seq) is not int or raw_seq != seq or record.get("prev_sha256") != prev:
        raise ValueError(f"Ledger chain broken at line {seq} of {path}")
    kind = record.get("entity_kind")
    entity_id = record.get("entity_id")
    raw_anchor = record.get("anchor")
    if (
        not isinstance(kind, str)
        or kind not in PREFIXES
        or not isinstance(entity_id, str)
        or not isinstance(raw_anchor, dict)
        or not isinstance(raw_anchor.get("source_system"), str)
        or not isinstance(raw_anchor.get("source_identifier"), str)
    ):
        raise ValueError(f"Ledger line {seq} of {path} has malformed fields")
    if not ID_PATTERN.fullmatch(entity_id) or not entity_id.startswith(f"{PREFIXES[kind]}:"):
        raise ValueError(f"Ledger line {seq} issues a malformed {kind} ID {entity_id!r}")
    return kind, raw_anchor["source_system"], raw_anchor["source_identifier"], entity_id, sha256(line).hexdigest()


def _consume_line(
    path: Path,
    seq: int,
    line: bytes,
    prev: str,
    by_anchor: dict[Anchor, str],
    issued: set[str],
) -> str:
    kind, source_system, source_identifier, entity_id, line_sha = _parse_line(path, seq, line, prev)
    anchor = (kind, source_system, source_identifier)
    if entity_id in issued or anchor in by_anchor:
        raise ValueError(f"Ledger line {seq} reissues an ID or anchor: {entity_id} {anchor}")
    issued.add(entity_id)
    by_anchor[anchor] = entity_id
    return line_sha


def _pin(head_path: Path) -> tuple[int, str]:
    pin = json.loads(head_path.read_bytes()) if head_path.exists() else {"seq": 0, "sha256": GENESIS}
    seq, head = pin["seq"], pin["sha256"]
    if not isinstance(seq, int) or isinstance(seq, bool) or seq < 0 or not isinstance(head, str):
        raise ValueError(f"Ledger head pin {head_path} is malformed")
    return seq, head


def _replace(path: Path, body: bytes) -> None:
    """Write `body` to `path` atomically and durably (unique temp file, fsync, rename, directory fsync)."""
    staged: Path | None = None
    try:
        with tempfile.NamedTemporaryFile(
            mode="wb",
            dir=path.parent,
            prefix=f".{path.name}.",
            suffix=".tmp",
            delete=False,
        ) as handle:
            staged = Path(handle.name)
            handle.write(body)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(staged, path)
        directory = os.open(path.parent, os.O_RDONLY)
        try:
            os.fsync(directory)
        finally:
            os.close(directory)
    except BaseException:
        if staged is not None:
            try:
                staged.unlink(missing_ok=True)
            except OSError:
                pass
        raise


def _write_pin(head_path: Path, seq: int, head: str) -> None:
    _replace(head_path, (json.dumps({"seq": seq, "sha256": head}, sort_keys=True) + "\n").encode("utf-8"))


@dataclass(slots=True)
class _State:
    """The verified chain as the files hold it, and what a writer must repair."""

    ledger: Ledger
    manifest: Manifest
    tail_lines: list[bytes]  # unsealed tail lines beyond manifest.sealed
    total_lines: int  # manifest.sealed + len(tail_lines)
    tail_overlap: int  # tail lines a shard already sealed (an interrupted rotation)
    pin_seq: int  # accepted line count recorded in head.json
    pin_behind: bool  # one or more complete, hash-chained tail lines beyond head.json (interrupted issuance)


def _verify(path: Path) -> _State:
    manifest = read_manifest(path)
    manifest_path = manifest_path_for(path)
    pin_seq, pin_head = _pin(head_path_for(path))

    tail: list[bytes] = []
    if path.exists():
        with path.open("rb") as handle:
            tail = list(handle)

    overlap = 0
    overlap_start = 0
    if tail:
        if not tail[0].endswith(b"\n"):
            raise ValueError(f"Ledger tail {path} first line is missing a trailing newline")
        try:
            first_record = json.loads(tail[0])
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise ValueError(f"Ledger tail {path} has malformed JSON at first line: {exc}") from exc
        if not isinstance(first_record, dict):
            raise ValueError(f"Ledger tail {path} has malformed record at first line")
        first_seq = first_record.get("seq")
        if isinstance(first_seq, int) and not isinstance(first_seq, bool) and 1 <= first_seq <= manifest.sealed:
            overlap_start = first_seq
            overlap = min(manifest.sealed - first_seq + 1, len(tail))

    by_anchor: dict[Anchor, str] = {}
    issued: set[str] = set()
    prev = GENESIS
    seq = 0
    head_at_pin: str | None = GENESIS if pin_seq == 0 else None

    # Stream sealed shards line-by-line instead of loading all shards into memory simultaneously.
    for shard in manifest.shards:
        shard_path = manifest.shard_path(manifest_path, shard)
        try:
            handle = shard_path.open("rb")
        except OSError as exc:
            raise ValueError(f"Ledger shard {shard.file_name} is missing from {shard_path.parent}") from exc
        with handle:
            hasher = sha256()
            byte_size = 0
            line_count = 0
            last_sha: str | None = None
            overlap_mismatch = False
            for line in handle:
                hasher.update(line)
                byte_size += len(line)
                line_count += 1
                seq += 1
                if overlap and overlap_start <= seq < overlap_start + overlap:
                    if tail[seq - overlap_start] != line:
                        overlap_mismatch = True
                try:
                    prev = _consume_line(path, seq, line, prev, by_anchor, issued)
                except ValueError:
                    _finish_shard_digest(handle, shard, hasher, byte_size)
                    raise
                last_sha = prev
                if seq == pin_seq:
                    head_at_pin = prev
            if byte_size != shard.byte_size or hasher.hexdigest() != shard.sha256:
                raise ValueError(f"Ledger shard {shard.file_name} differs from its manifest digest")
            if line_count != shard.last - shard.first + 1 or last_sha != shard.head_sha256:
                raise ValueError(f"Ledger shard {shard.file_name} does not hold lines {shard.first}-{shard.last}")
            if overlap_mismatch:
                raise ValueError(f"Ledger tail {path} rewrites lines the shards sealed")

    tail_unsealed = tail[overlap:]
    for line in tail_unsealed:
        seq += 1
        prev = _consume_line(path, seq, line, prev, by_anchor, issued)
        if seq == pin_seq:
            head_at_pin = prev

    ledger = Ledger(path, by_anchor, prev)
    if (pin_seq, pin_head) == (seq, prev):
        return _State(ledger, manifest, tail_unsealed, seq, overlap, pin_seq, False)
    if seq > pin_seq and pin_seq >= manifest.sealed and head_at_pin == pin_head:
        return _State(ledger, manifest, tail_unsealed, seq, overlap, pin_seq, True)
    raise ValueError(
        f"Ledger {path} ends at line {seq} ({prev}); its pinned head is line {pin_seq} ({pin_head})"
    )


def _drop_sealed(path: Path, state: _State) -> None:
    """Rewrite the tail without the lines the manifest's shards now hold."""
    _replace(path, b"".join(state.tail_lines))
    state.tail_overlap = 0


def _repair(path: Path, state: _State) -> None:
    if state.pin_behind:
        prior_seq = state.pin_seq
        _write_pin(head_path_for(path), state.total_lines, state.ledger.head_sha256)
        LOG.warning("Ledger %s: repaired head pin from line %d to %d after an interrupted issuance",
                    path, prior_seq, state.total_lines)
        state.pin_seq = state.total_lines
        state.pin_behind = False
    if state.tail_overlap:
        LOG.warning("Ledger %s: dropped %d tail lines shard-sealed before an interrupted rotation",
                    path, state.tail_overlap)
        _drop_sealed(path, state)


@contextmanager
def _locked(path: Path, mode: int) -> Iterator[None]:
    """Lock the ledger directory: the tail and manifest are replaced whole during rotation."""
    path.parent.mkdir(parents=True, exist_ok=True)
    directory = os.open(path.parent, os.O_RDONLY)
    try:
        fcntl.flock(directory, mode)
        yield
    finally:
        os.close(directory)


def load_ledger(path: Path = LEDGER_PATH) -> Ledger:
    """Read and verify the ledger under a shared lock: shards match the manifest, chained, ending at the pin."""
    with _locked(path, fcntl.LOCK_SH):
        state = _verify(path)
    if state.pin_behind or state.tail_overlap:
        with _locked(path, fcntl.LOCK_EX):
            state = _verify(path)
            _repair(path, state)
    return state.ledger


def index_cache_path_for(path: Path = LEDGER_PATH, *, cache_path: Path | None = None) -> Path:
    """Resolve the verified Parquet index cache path for `path` (never defaults into the git-tracked `ledger/` dir)."""
    if cache_path is not None:
        return Path(cache_path)
    env_override = os.environ.get(INDEX_CACHE_ENV)
    if env_override:
        return Path(env_override)
    manifest_path = manifest_path_for(path)
    if manifest_path.exists():
        manifest = read_manifest(path)
        return manifest.store_dir(manifest_path) / LEDGER_INDEX_FILENAME
    return path.with_name(LEDGER_INDEX_FILENAME)


def index_checksum_path_for(cache_path: Path) -> Path:
    """Sidecar integrity/checksum manifest paired with `ledger_index.parquet`."""
    return cache_path.with_name(cache_path.name + ".sha256.json")


def index_lock_path_for(cache_path: Path) -> Path:
    """Sibling flock file serializing atomic `(parquet, sidecar)` cache updates."""
    return cache_path.with_name(cache_path.name + ".lock")


_CACHE_THREAD_LOCKS_GUARD = threading.Lock()
_CACHE_THREAD_LOCKS: dict[Path, threading.Lock] = {}


def _cache_thread_lock_for(lock_path: Path) -> threading.Lock:
    key = lock_path.resolve()
    with _CACHE_THREAD_LOCKS_GUARD:
        lock = _CACHE_THREAD_LOCKS.get(key)
        if lock is None:
            lock = threading.Lock()
            _CACHE_THREAD_LOCKS[key] = lock
        return lock


@contextmanager
def _cache_write_lock(cache_path: Path) -> Iterator[None]:
    """Serialize concurrent thread and process writers updating `(cache_path, checksum_path)`."""
    cache_path.parent.mkdir(parents=True, exist_ok=True)
    lock_path = index_lock_path_for(cache_path)
    tlock = _cache_thread_lock_for(lock_path)
    with tlock:
        fd = os.open(lock_path, os.O_CREAT | os.O_RDWR, 0o644)
        try:
            fcntl.flock(fd, fcntl.LOCK_EX)
            yield
        finally:
            os.close(fd)


@contextmanager
def _cache_read_lock(cache_path: Path) -> Iterator[None]:
    """Acquire a shared flock on the sibling cache lock when present (degrades gracefully on read-only dirs)."""
    lock_path = index_lock_path_for(cache_path)
    try:
        fd = os.open(lock_path, os.O_RDONLY)
    except OSError:
        yield
        return
    try:
        fcntl.flock(fd, fcntl.LOCK_SH)
        yield
    finally:
        os.close(fd)


def _register_parquet_literal(con: Any, view_name: str, parquet_path: Path) -> None:
    """Register one Parquet file by exact literal path without expanding DuckDB glob metacharacters (`*`, `?`, `[`, `]`)."""
    raw = str(parquet_path)
    if any(ch in raw for ch in "*?[]"):
        import pyarrow.dataset as ds

        con.register(view_name, ds.dataset(parquet_path, format="parquet"))
    else:
        con.register(view_name, con.read_parquet(raw))


def _index_arrow_schema() -> Any:
    import pyarrow as pa

    return pa.schema([
        ("entity_kind", pa.string()),
        ("source_system", pa.string()),
        ("source_identifier", pa.string()),
        ("entity_id", pa.string()),
        ("seq", pa.int64()),
    ])


def _ledger_fingerprint(path: Path, *, verify_shards: bool = False) -> tuple[int, str, str, int, str]:
    """Return `(pin_seq, pin_head, manifest_sha256, tail_size, tail_sha256)` after verifying shard presence/size."""
    manifest = read_manifest(path)
    manifest_path = manifest_path_for(path)
    manifest_sha256 = sha256(manifest_path.read_bytes()).hexdigest() if manifest_path.exists() else ""
    pin_seq, pin_head = _pin(head_path_for(path))
    for shard in manifest.shards:
        shard_path = manifest.shard_path(manifest_path, shard)
        try:
            st = shard_path.stat()
        except OSError as exc:
            raise ValueError(f"Ledger shard {shard.file_name} is missing from {shard_path.parent}") from exc
        if st.st_size != shard.byte_size:
            raise ValueError(f"Ledger shard {shard.file_name} differs from its manifest digest")
    if verify_shards and manifest.shards:
        _verify_sealed_shards(path, manifest)
    if path.exists():
        tail_size = path.stat().st_size
        tail_sha256 = _stream_file_sha256(path)
    else:
        tail_size = 0
        tail_sha256 = ""
    return pin_seq, pin_head, manifest_sha256, tail_size, tail_sha256


def _index_schema_metadata(
    *,
    head_seq: int,
    head_sha256: str,
    manifest_sha256: str,
    tail_size: int,
    tail_sha256: str,
) -> dict[bytes, bytes]:
    raw = {
        "version": LEDGER_INDEX_VERSION,
        "head_seq": str(head_seq),
        "head_sha256": head_sha256,
        "row_count": str(head_seq),
        "manifest_sha256": manifest_sha256,
        "tail_size": str(tail_size),
        "tail_sha256": tail_sha256,
    }
    return {f"{_INDEX_META_PREFIX}{k}".encode("utf-8"): v.encode("utf-8") for k, v in raw.items()}


def _meta_get(metadata: dict[bytes, bytes] | None, key: str) -> str | None:
    if not metadata:
        return None
    raw = metadata.get(f"{_INDEX_META_PREFIX}{key}".encode("utf-8"))
    return raw.decode("utf-8") if raw is not None else None


@dataclass(frozen=True, slots=True)
class LedgerIndex:
    """Columnar index over the verified entity ID ledger (Parquet cache or read-only Arrow fallback)."""

    path: Path
    cache_path: Path | None
    head_seq: int
    head_sha256: str
    parquet_sha256: str | None = None
    from_cache: bool = False
    read_only_fallback: bool = False
    _memory_table: Any = field(default=None, repr=False, compare=False)

    def __len__(self) -> int:
        return self.head_seq

    def _lookup_parquet_pruned(self, unique_anchors: list[Anchor]) -> dict[Anchor, str]:
        """Arrow columnar lookup using Parquet row-group statistics pruning (avoids DuckDB init on small queries)."""
        import pyarrow as pa
        import pyarrow.compute as pc
        import pyarrow.parquet as pq

        assert self.cache_path is not None
        pf = pq.ParquetFile(self.cache_path)
        meta = pf.metadata
        if meta.num_rows == 0:
            return {}

        # Group requested anchors by (entity_kind, source_system) for exact per-system min/max pruning.
        by_ks: dict[tuple[str, str], set[str]] = {}
        for kind, system, ident in unique_anchors:
            by_ks.setdefault((kind, system), set()).add(ident)

        # Resolve column indices once.
        col_names = pf.schema_arrow.names
        c_kind = col_names.index("entity_kind")
        c_sys = col_names.index("source_system")
        c_id = col_names.index("source_identifier")

        selected_rgs: list[tuple[int, dict[tuple[str, str], set[str]]]] = []
        for rg_idx in range(meta.num_row_groups):
            rg = meta.row_group(rg_idx)
            s_kind = rg.column(c_kind).statistics
            s_sys = rg.column(c_sys).statistics
            s_id = rg.column(c_id).statistics
            rg_matches: dict[tuple[str, str], set[str]] = {}
            for (kind, system), idents in by_ks.items():
                if s_kind is not None and s_kind.has_min_max:
                    if kind < s_kind.min or kind > s_kind.max:
                        continue
                if s_sys is not None and s_sys.has_min_max:
                    if system < s_sys.min or system > s_sys.max:
                        continue
                if s_id is not None and s_id.has_min_max:
                    min_id, max_id = s_id.min, s_id.max
                    matched_idents = {ident for ident in idents if min_id <= ident <= max_id}
                    if not matched_idents:
                        continue
                    rg_matches[(kind, system)] = matched_idents
                else:
                    rg_matches[(kind, system)] = idents
            if rg_matches:
                selected_rgs.append((rg_idx, rg_matches))

        found: dict[Anchor, str] = {}
        cols = ["entity_kind", "source_system", "source_identifier", "entity_id"]
        for rg_idx, rg_matches in selected_rgs:
            tbl = pf.read_row_group(rg_idx, columns=cols)
            wanted_ids = sorted({ident for idents in rg_matches.values() for ident in idents})
            mask = pc.is_in(tbl["source_identifier"], value_set=pa.array(wanted_ids, type=pa.string()))
            filtered = tbl.filter(mask)
            if filtered.num_rows == 0:
                continue
            for k, s, i, eid in zip(
                filtered["entity_kind"].to_pylist(),
                filtered["source_system"].to_pylist(),
                filtered["source_identifier"].to_pylist(),
                filtered["entity_id"].to_pylist(),
                strict=True,
            ):
                idents = rg_matches.get((k, s))
                if idents is not None and i in idents:
                    found[(k, s, i)] = eid
        return found

    def _lookup_duckdb(self, unique_anchors: list[Anchor]) -> dict[Anchor, str]:
        """Vectorized DuckDB columnar join lookup for larger batches or in-memory Arrow fallback."""
        import duckdb
        import pyarrow as pa

        req_table = pa.table({
            "entity_kind": pa.array([a[0] for a in unique_anchors], type=pa.string()),
            "source_system": pa.array([a[1] for a in unique_anchors], type=pa.string()),
            "source_identifier": pa.array([a[2] for a in unique_anchors], type=pa.string()),
        })
        con = duckdb.connect(":memory:", config={"threads": 2})
        try:
            if self._memory_table is not None:
                con.register("ledger_idx", self._memory_table)
            else:
                assert self.cache_path is not None
                _register_parquet_literal(con, "ledger_idx", self.cache_path)
            con.register("req_anchors", req_table)
            rows = con.execute(
                """
                SELECT idx.entity_kind, idx.source_system, idx.source_identifier, idx.entity_id
                FROM ledger_idx AS idx
                INNER JOIN req_anchors AS req
                  ON idx.entity_kind = req.entity_kind
                 AND idx.source_system = req.source_system
                 AND idx.source_identifier = req.source_identifier
                """
            ).fetchall()
        finally:
            con.close()
        return {(k, s, i): eid for k, s, i, eid in rows}

    def lookup(self, anchors: Iterable[Anchor]) -> dict[Anchor, str]:
        """Look up a collection of `(entity_kind, source_system, source_identifier)` anchors via columnar scan."""
        unique_anchors = list(dict.fromkeys(anchors))
        if not unique_anchors or self.head_seq == 0:
            return {}
        if self._memory_table is None and self.cache_path is not None and len(unique_anchors) <= 2_048:
            return self._lookup_parquet_pruned(unique_anchors)
        return self._lookup_duckdb(unique_anchors)

    def lookup_by_entity_ids(self, entity_ids: Iterable[str]) -> dict[str, Anchor]:
        """Reverse-look up canonical Tier-1 entity IDs to their issuance anchors without loading a full dict."""
        unique_ids = list(dict.fromkeys(entity_ids))
        if not unique_ids or self.head_seq == 0:
            return {}
        import duckdb
        import pyarrow as pa

        req_table = pa.table({"entity_id": pa.array(unique_ids, type=pa.string())})
        con = duckdb.connect(":memory:", config={"threads": 2})
        try:
            if self._memory_table is not None:
                con.register("ledger_idx", self._memory_table)
            else:
                assert self.cache_path is not None
                _register_parquet_literal(con, "ledger_idx", self.cache_path)
            con.register("req_ids", req_table)
            rows = con.execute(
                """
                SELECT idx.entity_id, idx.entity_kind, idx.source_system, idx.source_identifier
                FROM ledger_idx AS idx
                INNER JOIN req_ids AS req
                  ON idx.entity_id = req.entity_id
                """
            ).fetchall()
        finally:
            con.close()
        return {eid: (k, s, i) for eid, k, s, i in rows}

    def get(self, entity_kind: str, source_system: str, source_identifier: str) -> str | None:
        return self.lookup([(entity_kind, source_system, source_identifier)]).get(
            (entity_kind, source_system, source_identifier)
        )

    def id_for(self, entity_kind: str, source_system: str, source_identifier: str) -> str:
        entity_id = self.get(entity_kind, source_system, source_identifier)
        if entity_id is None:
            raise KeyError(
                f"No entity ID issued for {entity_kind} anchor {source_system}:{source_identifier}; "
                "run `python -m spicyentities.ledger issue-seed`"
            )
        return entity_id

    def resolve(
        self,
        claims: Sequence[EntityClaim],
        *,
        recovery_systems: Iterable[str],
    ) -> tuple[dict[tuple[str, str], str], list[EntityClaim]]:
        """Resolve claims identically to `Ledger.resolve`, loading only the anchors referenced by `claims`."""
        recovery = frozenset(recovery_systems)
        needed: set[Anchor] = set()
        prior_slugs: dict[str, str] | None = None
        for claim in claims:
            needed.add((claim.kind, *claim.anchor))
            for ident in claim.identifiers:
                if ident[0] in recovery:
                    needed.add((claim.kind, *ident))
            if (
                claim.kind == "organization"
                and claim.anchor[0] == "federal_agencies"
                and "federal_agencies" in recovery
            ):
                if prior_slugs is None:
                    prior_slugs = _issued_agency_slugs()
                for system, number in claim.identifiers:
                    if system == "federal_register_agency" and number in prior_slugs:
                        needed.add((claim.kind, "federal_agencies", prior_slugs[number]))

        by_anchor = self.lookup(needed)
        return Ledger(self.path, by_anchor, self.head_sha256).resolve(claims, recovery_systems=recovery)


def _inspect_on_disk_cache(cache_path: Path) -> tuple[int, str, str, int, str, str] | None:
    """Return verified `(head_seq, head_sha256, manifest_sha256, tail_size, tail_sha256, parquet_sha256)` or `None`."""
    import pyarrow.parquet as pq

    checksum_path = index_checksum_path_for(cache_path)
    if not cache_path.is_file() or not checksum_path.is_file():
        return None
    try:
        sidecar = json.loads(checksum_path.read_bytes())
    except (OSError, UnicodeDecodeError, json.JSONDecodeError):
        return None
    if not isinstance(sidecar, dict):
        return None
    head_seq = sidecar.get("head_seq")
    head_sha256 = sidecar.get("head_sha256")
    row_count = sidecar.get("row_count")
    manifest_sha256 = sidecar.get("manifest_sha256")
    tail_size = sidecar.get("tail_size")
    tail_sha256 = sidecar.get("tail_sha256")
    parquet_bytes = sidecar.get("parquet_bytes")
    parquet_sha256 = sidecar.get("parquet_sha256")
    if (
        sidecar.get("version") != LEDGER_INDEX_VERSION
        or type(head_seq) is not int
        or head_seq < 0
        or not isinstance(head_sha256, str)
        or type(row_count) is not int
        or row_count != head_seq
        or not isinstance(manifest_sha256, str)
        or type(tail_size) is not int
        or tail_size < 0
        or not isinstance(tail_sha256, str)
        or type(parquet_bytes) is not int
        or parquet_bytes < 0
        or not isinstance(parquet_sha256, str)
    ):
        return None
    try:
        if cache_path.stat().st_size != parquet_bytes:
            return None
        actual_parquet_sha256 = _stream_file_sha256(cache_path)
    except OSError:
        return None
    if actual_parquet_sha256 != parquet_sha256:
        return None
    try:
        pf = pq.ParquetFile(cache_path)
        schema = pf.schema_arrow
        num_rows = pf.metadata.num_rows
    except Exception:
        return None
    expected_schema = _index_arrow_schema()
    if schema.names != expected_schema.names or [f.type for f in schema] != [f.type for f in expected_schema]:
        return None
    meta = schema.metadata
    if (
        num_rows != head_seq
        or _meta_get(meta, "version") != LEDGER_INDEX_VERSION
        or _meta_get(meta, "head_seq") != str(head_seq)
        or _meta_get(meta, "head_sha256") != head_sha256
        or _meta_get(meta, "row_count") != str(head_seq)
        or _meta_get(meta, "manifest_sha256") != manifest_sha256
        or _meta_get(meta, "tail_size") != str(tail_size)
        or _meta_get(meta, "tail_sha256") != tail_sha256
    ):
        return None
    return head_seq, head_sha256, manifest_sha256, tail_size, tail_sha256, actual_parquet_sha256


def _try_open_verified_cache(
    path: Path,
    cache_path: Path,
    *,
    verify_shards: bool = False,
) -> LedgerIndex | None:
    """Open `cache_path` iff its Parquet schema metadata, checksum sidecar, and ledger head/manifest/tail all match."""
    pin_seq, pin_head, manifest_sha256, tail_size, tail_sha256 = _ledger_fingerprint(
        path, verify_shards=verify_shards
    )
    with _cache_read_lock(cache_path):
        inspected = _inspect_on_disk_cache(cache_path)
    if inspected is None:
        return None
    (
        cached_seq,
        cached_head,
        cached_manifest,
        cached_tail_size,
        cached_tail_sha,
        actual_parquet_sha256,
    ) = inspected
    if (cached_seq, cached_head, cached_manifest, cached_tail_size, cached_tail_sha) != (
        pin_seq,
        pin_head,
        manifest_sha256,
        tail_size,
        tail_sha256,
    ):
        return None
    return LedgerIndex(
        path=path,
        cache_path=cache_path,
        head_seq=pin_seq,
        head_sha256=pin_head,
        parquet_sha256=actual_parquet_sha256,
        from_cache=True,
        read_only_fallback=False,
    )


def _stream_verify_to_unsorted_parquet(
    path: Path,
    scratch_parquet: Path,
) -> tuple[int, str, bool, int, Manifest, list[bytes], int]:
    """Verify the entire sharded JSONL hash chain in bounded memory, streaming rows to `scratch_parquet`."""
    import pyarrow as pa
    import pyarrow.parquet as pq

    manifest = read_manifest(path)
    manifest_path = manifest_path_for(path)
    pin_seq, pin_head = _pin(head_path_for(path))

    tail: list[bytes] = []
    if path.exists():
        with path.open("rb") as handle:
            tail = list(handle)

    overlap = 0
    overlap_start = 0
    if tail:
        if not tail[0].endswith(b"\n"):
            raise ValueError(f"Ledger tail {path} first line is missing a trailing newline")
        try:
            first_record = json.loads(tail[0])
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise ValueError(f"Ledger tail {path} has malformed JSON at first line: {exc}") from exc
        if not isinstance(first_record, dict):
            raise ValueError(f"Ledger tail {path} has malformed record at first line")
        first_seq = first_record.get("seq")
        if isinstance(first_seq, int) and not isinstance(first_seq, bool) and 1 <= first_seq <= manifest.sealed:
            overlap_start = first_seq
            overlap = min(manifest.sealed - first_seq + 1, len(tail))

    schema = _index_arrow_schema()
    prev = GENESIS
    seq = 0
    head_at_pin: str | None = GENESIS if pin_seq == 0 else None

    kinds: list[str] = []
    systems: list[str] = []
    identifiers: list[str] = []
    entity_ids: list[str] = []
    seqs: list[int] = []

    with pq.ParquetWriter(scratch_parquet, schema, compression="zstd") as writer:
        def _flush() -> None:
            if not seqs:
                return
            writer.write_table(
                pa.table(
                    {
                        "entity_kind": pa.array(kinds, type=pa.string()),
                        "source_system": pa.array(systems, type=pa.string()),
                        "source_identifier": pa.array(identifiers, type=pa.string()),
                        "entity_id": pa.array(entity_ids, type=pa.string()),
                        "seq": pa.array(seqs, type=pa.int64()),
                    },
                    schema=schema,
                )
            )
            kinds.clear()
            systems.clear()
            identifiers.clear()
            entity_ids.clear()
            seqs.clear()

        for shard in manifest.shards:
            shard_path = manifest.shard_path(manifest_path, shard)
            try:
                handle = shard_path.open("rb")
            except OSError as exc:
                raise ValueError(f"Ledger shard {shard.file_name} is missing from {shard_path.parent}") from exc
            with handle:
                hasher = sha256()
                byte_size = 0
                line_count = 0
                last_sha: str | None = None
                overlap_mismatch = False
                for line in handle:
                    hasher.update(line)
                    byte_size += len(line)
                    line_count += 1
                    seq += 1
                    if overlap and overlap_start <= seq < overlap_start + overlap:
                        if tail[seq - overlap_start] != line:
                            overlap_mismatch = True
                    try:
                        kind, system, ident, eid, prev = _parse_line(path, seq, line, prev)
                    except ValueError:
                        _finish_shard_digest(handle, shard, hasher, byte_size)
                        raise
                    kinds.append(kind)
                    systems.append(system)
                    identifiers.append(ident)
                    entity_ids.append(eid)
                    seqs.append(seq)
                    if len(seqs) >= _INDEX_CHUNK_ROWS:
                        _flush()
                    last_sha = prev
                    if seq == pin_seq:
                        head_at_pin = prev
                if byte_size != shard.byte_size or hasher.hexdigest() != shard.sha256:
                    raise ValueError(f"Ledger shard {shard.file_name} differs from its manifest digest")
                if line_count != shard.last - shard.first + 1 or last_sha != shard.head_sha256:
                    raise ValueError(f"Ledger shard {shard.file_name} does not hold lines {shard.first}-{shard.last}")
                if overlap_mismatch:
                    raise ValueError(f"Ledger tail {path} rewrites lines the shards sealed")

        tail_unsealed = tail[overlap:]
        for line in tail_unsealed:
            seq += 1
            kind, system, ident, eid, prev = _parse_line(path, seq, line, prev)
            kinds.append(kind)
            systems.append(system)
            identifiers.append(ident)
            entity_ids.append(eid)
            seqs.append(seq)
            if len(seqs) >= _INDEX_CHUNK_ROWS:
                _flush()
            if seq == pin_seq:
                head_at_pin = prev
        _flush()

    if (pin_seq, pin_head) == (seq, prev):
        pin_behind = False
    elif seq > pin_seq and pin_seq >= manifest.sealed and head_at_pin == pin_head:
        pin_behind = True
    else:
        raise ValueError(
            f"Ledger {path} ends at line {seq} ({prev}); its pinned head is line {pin_seq} ({pin_head})"
        )
    return seq, prev, pin_behind, overlap, manifest, tail_unsealed, pin_seq


def _assert_unique_and_sort_parquet(scratch_parquet: Path) -> Any:
    """Verify global uniqueness of `entity_id` and `(entity_kind, source_system, source_identifier)` and return sorted Arrow table."""
    import duckdb

    con = duckdb.connect(":memory:", config={"threads": 2})
    try:
        _register_parquet_literal(con, "raw_ledger", scratch_parquet)
        dup_id = con.execute(
            """
            WITH dups AS (
              SELECT entity_id, MIN(seq) AS first_seq
              FROM raw_ledger
              GROUP BY entity_id
              HAVING COUNT(*) > 1
            )
            SELECT MIN(r.seq) AS dup_seq, r.entity_id
            FROM raw_ledger AS r
            JOIN dups AS d ON d.entity_id = r.entity_id
            WHERE r.seq > d.first_seq
            GROUP BY r.entity_id
            ORDER BY dup_seq
            LIMIT 1
            """
        ).fetchone()
        if dup_id is not None:
            raise ValueError(f"Ledger line {dup_id[0]} reissues an ID or anchor: {dup_id[1]}")
        dup_anchor = con.execute(
            """
            WITH dups AS (
              SELECT entity_kind, source_system, source_identifier, MIN(seq) AS first_seq
              FROM raw_ledger
              GROUP BY entity_kind, source_system, source_identifier
              HAVING COUNT(*) > 1
            )
            SELECT MIN(r.seq) AS dup_seq, r.entity_kind, r.source_system, r.source_identifier
            FROM raw_ledger AS r
            JOIN dups AS d
              ON d.entity_kind = r.entity_kind
             AND d.source_system = r.source_system
             AND d.source_identifier = r.source_identifier
            WHERE r.seq > d.first_seq
            GROUP BY r.entity_kind, r.source_system, r.source_identifier
            ORDER BY dup_seq
            LIMIT 1
            """
        ).fetchone()
        if dup_anchor is not None:
            raise ValueError(
                f"Ledger line {dup_anchor[0]} reissues an ID or anchor: "
                f"({dup_anchor[1]!r}, {dup_anchor[2]!r}, {dup_anchor[3]!r})"
            )
        return con.execute(
            """
            SELECT entity_kind, source_system, source_identifier, entity_id, seq
            FROM raw_ledger
            ORDER BY entity_kind, source_system, source_identifier
            """
        ).to_arrow_table()
    finally:
        con.close()


def _write_verified_index_parquet(
    path: Path,
    sorted_table: Any,
    cache_path: Path,
    *,
    head_seq: int,
    head_sha256: str,
    manifest_sha256: str,
    tail_size: int,
    tail_sha256: str,
) -> tuple[str | None, bool]:
    """Atomically write `ledger_index.parquet` + `.sha256.json` under an exclusive sibling cache lock.

    Returns `(parquet_sha256, skipped_newer)`:
    - If a concurrent writer already published an identical verified cache for `(head_seq, head_sha256, ...)`,
      returns `(existing_parquet_sha256, False)` without redundant writes.
    - If a concurrent writer already published a strictly newer verified cache matching current `head.json`,
      preserves that newer cache on disk and returns `(None, True)`.
    """
    import pyarrow.parquet as pq

    meta = _index_schema_metadata(
        head_seq=head_seq,
        head_sha256=head_sha256,
        manifest_sha256=manifest_sha256,
        tail_size=tail_size,
        tail_sha256=tail_sha256,
    )
    schema = _index_arrow_schema().with_metadata(meta)
    table_with_meta = sorted_table.cast(schema)
    checksum_path = index_checksum_path_for(cache_path)

    with _cache_write_lock(cache_path):
        existing = _inspect_on_disk_cache(cache_path)
        if existing is not None:
            ex_seq, ex_head, ex_manifest, ex_tail_size, ex_tail_sha, ex_parquet_sha = existing
            if (ex_seq, ex_head, ex_manifest, ex_tail_size, ex_tail_sha) == (
                head_seq,
                head_sha256,
                manifest_sha256,
                tail_size,
                tail_sha256,
            ):
                return ex_parquet_sha, False
            if ex_seq > head_seq:
                try:
                    cur_seq, cur_head = _pin(head_path_for(path))
                except (OSError, ValueError, json.JSONDecodeError):
                    cur_seq, cur_head = -1, ""
                if (ex_seq, ex_head) == (cur_seq, cur_head):
                    return None, True

        staged_parquet: Path | None = None
        staged_sidecar: Path | None = None
        try:
            with tempfile.NamedTemporaryFile(
                dir=cache_path.parent,
                prefix=f".{cache_path.name}.",
                suffix=".tmp",
                delete=False,
            ) as tmp_pq:
                staged_parquet = Path(tmp_pq.name)
            pq.write_table(
                table_with_meta,
                staged_parquet,
                compression="zstd",
                row_group_size=_INDEX_ROW_GROUP_SIZE,
                use_dictionary=["entity_kind", "source_system"],
                write_statistics=True,
            )
            with staged_parquet.open("rb") as handle:
                os.fsync(handle.fileno())
            parquet_bytes = staged_parquet.stat().st_size
            parquet_sha256 = _stream_file_sha256(staged_parquet)

            sidecar = {
                "version": LEDGER_INDEX_VERSION,
                "head_seq": head_seq,
                "head_sha256": head_sha256,
                "row_count": head_seq,
                "manifest_sha256": manifest_sha256,
                "tail_size": tail_size,
                "tail_sha256": tail_sha256,
                "parquet_bytes": parquet_bytes,
                "parquet_sha256": parquet_sha256,
            }
            sidecar_bytes = (json.dumps(sidecar, sort_keys=True) + "\n").encode("utf-8")
            with tempfile.NamedTemporaryFile(
                mode="wb",
                dir=checksum_path.parent,
                prefix=f".{checksum_path.name}.",
                suffix=".tmp",
                delete=False,
            ) as tmp_sc:
                staged_sidecar = Path(tmp_sc.name)
                tmp_sc.write(sidecar_bytes)
                tmp_sc.flush()
                os.fsync(tmp_sc.fileno())

            os.replace(staged_parquet, cache_path)
            staged_parquet = None
            os.replace(staged_sidecar, checksum_path)
            staged_sidecar = None
            directory = os.open(cache_path.parent, os.O_RDONLY)
            try:
                os.fsync(directory)
            finally:
                os.close(directory)
        except BaseException:
            for leftover in (staged_parquet, staged_sidecar):
                if leftover is not None:
                    try:
                        leftover.unlink(missing_ok=True)
                    except OSError:
                        pass
            raise
    return parquet_sha256, False


def _build_verified_index(
    path: Path,
    cache_path: Path,
    *,
    allow_readonly_fallback: bool,
) -> LedgerIndex:
    """Verify the JSONL hash chain in bounded memory and build `ledger_index.parquet` (or fallback in memory)."""
    with tempfile.TemporaryDirectory(prefix="spicyentities-ledger-idx-") as scratch_dir:
        scratch_parquet = Path(scratch_dir) / "raw.parquet"
        with _locked(path, fcntl.LOCK_SH):
            seq, head_sha, pin_behind, overlap, _, _, _ = _stream_verify_to_unsorted_parquet(path, scratch_parquet)
            sorted_table = _assert_unique_and_sort_parquet(scratch_parquet)
            if not pin_behind and not overlap:
                _, _, manifest_sha256, tail_size, tail_sha256 = _ledger_fingerprint(path, verify_shards=False)
        if pin_behind or overlap:
            with _locked(path, fcntl.LOCK_EX):
                seq, head_sha, pin_behind, overlap, manifest, tail_unsealed, pin_seq = _stream_verify_to_unsorted_parquet(
                    path, scratch_parquet
                )
                sorted_table = _assert_unique_and_sort_parquet(scratch_parquet)
                if pin_behind:
                    _write_pin(head_path_for(path), seq, head_sha)
                    LOG.warning(
                        "Ledger %s: repaired head pin from line %d to %d after an interrupted issuance",
                        path,
                        pin_seq,
                        seq,
                    )
                if overlap:
                    LOG.warning(
                        "Ledger %s: dropped %d tail lines shard-sealed before an interrupted rotation",
                        path,
                        overlap,
                    )
                    _replace(path, b"".join(tail_unsealed))
                _, _, manifest_sha256, tail_size, tail_sha256 = _ledger_fingerprint(path, verify_shards=False)

    try:
        parquet_sha256, skipped_newer = _write_verified_index_parquet(
            path,
            sorted_table,
            cache_path,
            head_seq=seq,
            head_sha256=head_sha,
            manifest_sha256=manifest_sha256,
            tail_size=tail_size,
            tail_sha256=tail_sha256,
        )
    except OSError as exc:
        if not allow_readonly_fallback:
            raise
        LOG.warning(
            "Ledger index cache at %s is not writable (%s); using verified in-memory Arrow fallback",
            cache_path,
            exc,
        )
        return LedgerIndex(
            path=path,
            cache_path=None,
            head_seq=seq,
            head_sha256=head_sha,
            parquet_sha256=None,
            from_cache=False,
            read_only_fallback=True,
            _memory_table=sorted_table,
        )

    if skipped_newer:
        return LedgerIndex(
            path=path,
            cache_path=None,
            head_seq=seq,
            head_sha256=head_sha,
            parquet_sha256=None,
            from_cache=False,
            read_only_fallback=False,
            _memory_table=sorted_table,
        )

    return LedgerIndex(
        path=path,
        cache_path=cache_path,
        head_seq=seq,
        head_sha256=head_sha,
        parquet_sha256=parquet_sha256,
        from_cache=False,
        read_only_fallback=False,
    )


def build_ledger_index_cache(
    path: Path = LEDGER_PATH,
    *,
    cache_path: Path | None = None,
) -> LedgerIndex:
    """Verify the JSONL hash chain and build a verified `ledger_index.parquet` keyed to `(head_seq, head_sha256)`."""
    resolved_cache = index_cache_path_for(path, cache_path=cache_path)
    return _build_verified_index(path, resolved_cache, allow_readonly_fallback=False)


def load_ledger_index(
    path: Path = LEDGER_PATH,
    *,
    cache_path: Path | None = None,
    verify_shards: bool = False,
) -> LedgerIndex:
    """Load the verified Parquet index cache when it matches `head.json`; otherwise verify chain and rebuild.

    On a cache hit (matching `head.json` seq/sha256, manifest digest, tail digest, Parquet schema metadata, and
    file checksum), queries run directly over Parquet/Arrow/DuckDB without allocating a full Python dict.
    When `cache_path` is read-only/unwritable on a cache miss, falls back cleanly to a verified in-memory Arrow table.
    """
    resolved_cache = index_cache_path_for(path, cache_path=cache_path)
    with _locked(path, fcntl.LOCK_SH):
        cached = _try_open_verified_cache(path, resolved_cache, verify_shards=verify_shards)
    if cached is not None:
        return cached
    return _build_verified_index(path, resolved_cache, allow_readonly_fallback=True)


def lookup_ledger_anchors(
    anchors: Iterable[Anchor],
    path: Path = LEDGER_PATH,
    *,
    cache_path: Path | None = None,
    index: LedgerIndex | None = None,
    verify_shards: bool = False,
) -> dict[Anchor, str]:
    """Look up issuance anchors via the verified Parquet index cache without allocating a full-ledger Python dict."""
    active_index = index if index is not None else load_ledger_index(
        path, cache_path=cache_path, verify_shards=verify_shards
    )
    return active_index.lookup(anchors)


def _seal(path: Path, state: _State) -> None:
    """Rotate full shards out of the tail: store first, then manifest, then the shortened tail."""
    manifest_path = manifest_path_for(path)
    manifest = state.manifest
    shards = list(manifest.shards)
    while len(state.tail_lines) >= manifest.shard_lines:
        first = manifest.sealed + 1
        body_lines = state.tail_lines[:manifest.shard_lines]
        body = b"".join(body_lines)
        shard = Shard(first, first + len(body_lines) - 1, len(body), sha256(body).hexdigest(),
                      sha256(body_lines[-1]).hexdigest())
        target = manifest.shard_path(manifest_path, shard)
        target.parent.mkdir(parents=True, exist_ok=True)
        if not (target.exists() and _stream_file_sha256(target) == shard.sha256):
            _replace(target, body)
        shards.append(shard)
        manifest = Manifest(manifest.store, manifest.shard_lines, tuple(shards))
        _replace(manifest_path, manifest.to_bytes())
        state.manifest = manifest
        state.tail_lines = state.tail_lines[manifest.shard_lines:]
        _drop_sealed(path, state)


def issue(anchors: Iterable[Anchor], path: Path = LEDGER_PATH, *, now: datetime | None = None,
          shard_lines: int | None = None, store: Path | None = None) -> list[str]:
    """Append one new ID for each anchor that has none, under an exclusive lock; return the new IDs.

    `shard_lines` and `store` start a ledger that has no manifest yet (tests);
    an existing manifest keeps its own.
    """
    with _locked(path, fcntl.LOCK_EX):
        state = _verify(path)
        _repair(path, state)
        if shard_lines is not None and not manifest_path_for(path).exists():
            state.manifest = Manifest(str(store) if store else state.manifest.store, shard_lines, ())
            _replace(manifest_path_for(path), state.manifest.to_bytes())
        ledger = state.ledger
        issued = set(ledger.by_anchor.values())
        issued_at = (now or datetime.now(UTC)).isoformat().replace("+00:00", "Z")
        prev, seq = ledger.head_sha256, state.total_lines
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
            with path.open("ab") as handle:
                handle.writelines(lines)
                handle.flush()
                os.fsync(handle.fileno())  # the lines are durable before the pin moves
            _write_pin(head_path_for(path), seq, prev)
            state.tail_lines += lines
            state.total_lines = seq
            state.pin_seq = seq
        _seal(path, state)
    return new


def promote_reference_id(
    reference_id: str,
    *,
    entity_kind: str,
    source_system: str,
    source_identifier: str,
    path: Path = LEDGER_PATH,
    reference_source_system: str | None = None,
    reference_source_identifier: str | None = None,
    now: datetime | None = None,
    evidence: str | None = None,
    shard_lines: int | None = None,
    store: Path | None = None,
) -> PromotionResult:
    """Promote a Tier-2 reference ID (`ref_org:` / `ref_person:`) to a canonical Tier-1 ledger ID.

    Enforces `EIN != merge key` and RefSpec invariants on the canonical anchor, issues (or reuses) a canonical
    Tier-1 ledger entry (`org:<16-hex>` / `person:<16-hex>`) under the exclusive ledger lock, and returns both
    the canonical entry outcome and a verified `PromotionRedirect` (`reason="tier2_promotion"`).
    """
    if not is_reference_id(reference_id):
        raise ValueError(
            f"promote_reference_id requires a Tier-2 reference ID (ref_org:/ref_person:), got {reference_id!r}"
        )
    if entity_kind not in REFERENCE_PREFIXES:
        raise ValueError(
            f"promote_reference_id: unsupported entity_kind {entity_kind!r}; expected 'person' or 'organization'"
        )
    if entity_kind_for_id(reference_id) != entity_kind:
        raise ValueError(
            f"promote_reference_id: reference_id {reference_id!r} disagrees with entity_kind {entity_kind!r}"
        )
    if (reference_source_system is None) != (reference_source_identifier is None):
        raise ValueError(
            "promote_reference_id requires both reference_source_system and reference_source_identifier or neither"
        )
    if reference_source_system is not None and reference_source_identifier is not None:
        expected_ref = mint_reference_id(entity_kind, reference_source_system, reference_source_identifier)
        if expected_ref != reference_id:
            raise ValueError(
                f"promote_reference_id: reference_id {reference_id!r} does not match deterministic Tier-2 ID "
                f"{expected_ref!r} for ({entity_kind}, {reference_source_system}, {reference_source_identifier})"
            )

    _validate_source_anchor_parts(
        entity_kind,
        source_system,
        source_identifier,
        allowed_kinds=REFERENCE_PREFIXES,
        context="promote_reference_id",
    )

    ts = now or datetime.now(UTC)
    issued_at = ts.isoformat().replace("+00:00", "Z")
    anchor: Anchor = (entity_kind, source_system, source_identifier)

    with _locked(path, fcntl.LOCK_EX):
        state = _verify(path)
        _repair(path, state)
        if shard_lines is not None and not manifest_path_for(path).exists():
            state.manifest = Manifest(str(store) if store else state.manifest.store, shard_lines, ())
            _replace(manifest_path_for(path), state.manifest.to_bytes())
        ledger = state.ledger
        existing = ledger.by_anchor.get(anchor)
        if existing is not None:
            canonical_id = existing
            newly_issued = False
        else:
            issued = set(ledger.by_anchor.values())
            while (canonical_id := f"{PREFIXES[entity_kind]}:{secrets.token_hex(8)}") in issued:
                pass
            seq = state.total_lines + 1
            line = (json.dumps({
                "seq": seq,
                "entity_id": canonical_id,
                "entity_kind": entity_kind,
                "anchor": {"source_system": source_system, "source_identifier": source_identifier},
                "issued_at": issued_at,
                "prev_sha256": ledger.head_sha256,
            }, sort_keys=True) + "\n").encode("utf-8")
            prev = sha256(line).hexdigest()
            with path.open("ab") as handle:
                handle.write(line)
                handle.flush()
                os.fsync(handle.fileno())
            _write_pin(head_path_for(path), seq, prev)
            state.tail_lines.append(line)
            state.total_lines = seq
            state.pin_seq = seq
            _seal(path, state)
            newly_issued = True

    redirect = PromotionRedirect(
        from_id=reference_id,
        to_id=canonical_id,
        entity_kind=entity_kind,
        source_system=source_system,
        source_identifier=source_identifier,
        reason=TIER2_PROMOTION_REASON,
        since=ts.date().isoformat(),
        promoted_at=issued_at,
        reference_source_system=reference_source_system,
        reference_source_identifier=reference_source_identifier,
        evidence=evidence,
    )
    return PromotionResult(
        reference_id=reference_id,
        canonical_id=canonical_id,
        entity_kind=entity_kind,
        anchor=anchor,
        newly_issued=newly_issued,
        redirect=redirect,
    )


def seal_prefix(through: int, path: Path = LEDGER_PATH, *, store: str = DEFAULT_STORE,
                shard_lines: int = SHARD_LINES) -> Manifest:
    """Seal lines 1..`through` of an unsharded ledger as its first shard (the one-time migration)."""
    with _locked(path, fcntl.LOCK_EX):
        state = _verify(path)
        if state.manifest.shards or not 0 < through <= state.total_lines or through > shard_lines:
            raise ValueError("seal_prefix migrates an unsharded ledger; through must lie within it and one shard")
        state.manifest = Manifest(store, through, ())
        _seal(path, state)
        state.manifest = Manifest(store, shard_lines, state.manifest.shards)
        _replace(manifest_path_for(path), state.manifest.to_bytes())
        return state.manifest


def copy_ledger(dest: Path, path: Path = LEDGER_PATH) -> Path:
    """Copy the ledger's git-kept files into `dest`, with a store of links to its sealed shards; return the tail.

    Writes to the copy (issuance, rotation) stay under `dest`.
    """
    dest.mkdir(parents=True, exist_ok=True)
    tail = dest / path.name
    for source, target in ((path, tail), (head_path_for(path), head_path_for(tail))):
        if source.exists():
            target.write_bytes(source.read_bytes())
    manifest = read_manifest(path)
    store = dest / "store"
    (store / "shards").mkdir(parents=True, exist_ok=True)
    for shard in manifest.shards:
        (store / "shards" / shard.file_name).symlink_to(manifest.shard_path(manifest_path_for(path), shard))
    if manifest_path_for(path).exists():
        manifest_path_for(tail).write_bytes(Manifest("store", manifest.shard_lines, manifest.shards).to_bytes())
    return tail


def upload_shards(path: Path = LEDGER_PATH, *, client: Any, bucket: str, prefix: str = "spicyentities-ledger"
                  ) -> list[str]:
    """Copy every sealed shard to `bucket` under `<prefix>/sha256/<hex>`; verify each by listing. Returns new keys.

    The key is the shard's digest, so an upload is idempotent and a stored
    object can be checked against the manifest by name and size alone.
    """
    manifest_path = manifest_path_for(path)
    manifest = read_manifest(path)
    _verify_sealed_shards(path, manifest)  # refuse before uploading anything a shard does not match

    def listed() -> dict[str, int]:
        found: dict[str, int] = {}
        token: str | None = None
        while True:
            page = client.list_objects_v2(Bucket=bucket, Prefix=f"{prefix}/sha256/",
                                          **({"ContinuationToken": token} if token else {}))
            found.update({item["Key"]: item["Size"] for item in page.get("Contents", ())})
            if not page.get("IsTruncated"):
                return found
            token = page["NextContinuationToken"]

    present = listed()
    uploaded = []
    for shard in manifest.shards:
        key = f"{prefix}/sha256/{shard.sha256}"
        if present.get(key) == shard.byte_size:
            continue
        body = manifest.shard_path(manifest_path, shard).read_bytes()
        client.put_object(Bucket=bucket, Key=key, Body=body, ContentType="application/jsonl",
                          Metadata={"lines": f"{shard.first}-{shard.last}", "head-sha256": shard.head_sha256})
        uploaded.append(key)
    present = listed()
    absent = [s.file_name for s in manifest.shards if present.get(f"{prefix}/sha256/{s.sha256}") != s.byte_size]
    if absent:
        raise ValueError(f"Shards not listed in {bucket}/{prefix} after upload: {absent}")
    return uploaded


def r2_client(endpoint: str, key_id_env: str, secret_env: str) -> Any:
    """An S3 client for an R2 endpoint; the credentials are read from the named environment variables only.

    boto3 >= 1.36 defaults to sending CRC32 trailing checksums that hang Cloudflare R2 PUTs; `when_required`
    with `s3v4` avoids it."""
    import boto3
    from botocore.config import Config

    return boto3.client(
        "s3",
        endpoint_url=endpoint,
        region_name="auto",
        aws_access_key_id=os.environ[key_id_env],
        aws_secret_access_key=os.environ[secret_env],
        config=Config(
            signature_version="s3v4",
            request_checksum_calculation="when_required",
            response_checksum_validation="when_required",
        ),
    )


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("command", choices=["issue-seed", "verify", "upload-shards"])
    backup = parser.add_argument_group("upload-shards: a PRIVATE R2 bucket (never one that serves public URLs)")
    backup.add_argument("--endpoint", help="R2 S3 endpoint URL")
    backup.add_argument("--bucket", help="Private bucket name")
    backup.add_argument("--key-id-env", help="Name of the environment variable holding the access key id")
    backup.add_argument("--secret-env", help="Name of the environment variable holding the secret access key")
    args = parser.parse_args(argv)
    if args.command == "issue-seed":
        from spicyentities.build import seed_entity_anchors

        for entity_id in issue(seed_entity_anchors()):
            print(entity_id)
    if args.command == "upload-shards":
        if not all((args.endpoint, args.bucket, args.key_id_env, args.secret_env)):
            parser.error("upload-shards needs --endpoint, --bucket, --key-id-env and --secret-env")
        client = r2_client(args.endpoint, args.key_id_env, args.secret_env)
        for key in upload_shards(client=client, bucket=args.bucket):
            print(f"uploaded {key}")
        print(f"{len(read_manifest(LEDGER_PATH).shards)} shards listed in {args.bucket}")
    ledger = load_ledger()
    manifest = read_manifest(LEDGER_PATH)
    print(f"{len(ledger.by_anchor)} IDs issued; {len(manifest.shards)} sealed shards through line "
          f"{manifest.sealed}; head {ledger.head_sha256}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
