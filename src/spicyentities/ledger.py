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
does a shortened (or unpinned extended) chain, except two shapes an interrupted
write leaves: one synced line beyond the pin (an interrupted issuance) and a
tail still holding lines a shard already sealed (an interrupted rotation). Both
are repaired and logged by the next writer, or by a reader that takes the
exclusive lock to do so.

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
from collections.abc import Iterable, Iterator, Sequence
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import UTC, datetime
from hashlib import sha256
from pathlib import Path
from typing import Any

from spicyentities.paths import REPO_ROOT

LEDGER_PATH = REPO_ROOT / "ledger/entity-ids.jsonl"
# The shard store the committed manifest names, relative to the ledger directory.
DEFAULT_STORE = "../../artifacts/spicyentities-ledger"
STORE_ENV = "SPICYENTITIES_LEDGER_STORE"
SHARD_LINES = 100_000
PREFIXES = {"person": "person", "organization": "org", "gov_unit": "gov_unit"}
ID_PATTERN = re.compile(r"^(person|org|gov_unit):[0-9a-f]{16}$")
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


def _sealed_lines(path: Path, manifest: Manifest) -> list[bytes]:
    """Every sealed shard's lines, each shard checked against its manifest digest and length."""
    manifest_path = manifest_path_for(path)
    lines: list[bytes] = []
    for shard in manifest.shards:
        shard_path = manifest.shard_path(manifest_path, shard)
        try:
            body = shard_path.read_bytes()
        except OSError as exc:
            raise ValueError(f"Ledger shard {shard.file_name} is missing from {shard_path.parent}") from exc
        if len(body) != shard.byte_size or sha256(body).hexdigest() != shard.sha256:
            raise ValueError(f"Ledger shard {shard.file_name} differs from its manifest digest")
        part = body.splitlines(keepends=True)
        if len(part) != shard.last - shard.first + 1 or sha256(part[-1]).hexdigest() != shard.head_sha256:
            raise ValueError(f"Ledger shard {shard.file_name} does not hold lines {shard.first}-{shard.last}")
        lines += part
    return lines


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


def _replace(path: Path, body: bytes) -> None:
    """Write `body` to `path` atomically and durably (staged file, fsync, rename, directory fsync)."""
    staged = path.with_name(path.name + ".tmp")
    with staged.open("wb") as handle:
        handle.write(body)
        handle.flush()
        os.fsync(handle.fileno())
    os.replace(staged, path)
    directory = os.open(path.parent, os.O_RDONLY)
    try:
        os.fsync(directory)
    finally:
        os.close(directory)


def _write_pin(head_path: Path, seq: int, head: str) -> None:
    _replace(head_path, (json.dumps({"seq": seq, "sha256": head}, sort_keys=True) + "\n").encode("utf-8"))


@dataclass(slots=True)
class _State:
    """The verified chain as the files hold it, and what a writer must repair."""

    ledger: Ledger
    manifest: Manifest
    lines: list[bytes]  # sealed + tail, without overlap
    tail_overlap: int  # tail lines a shard already sealed (an interrupted rotation)
    pin_behind: bool  # one synced line beyond the pin (an interrupted issuance)


def _verify(path: Path) -> _State:
    manifest = read_manifest(path)
    sealed = _sealed_lines(path, manifest)
    tail = path.read_bytes().splitlines(keepends=True) if path.exists() else []
    overlap = 0
    if tail:
        first_seq = json.loads(tail[0]).get("seq")
        if isinstance(first_seq, int) and 1 <= first_seq <= len(sealed):
            overlap = min(len(sealed) - first_seq + 1, len(tail))
            if tail[:overlap] != sealed[first_seq - 1:first_seq - 1 + overlap]:
                raise ValueError(f"Ledger tail {path} rewrites lines the shards sealed")
    lines = sealed + tail[overlap:]
    ledger = _read(path, lines)
    seq, head = _pin(head_path_for(path))
    if (seq, head) == (len(lines), ledger.head_sha256):
        return _State(ledger, manifest, lines, overlap, False)
    if len(lines) == seq + 1 and seq >= len(sealed) and (sha256(lines[seq - 1]).hexdigest() if seq else GENESIS) == head:
        return _State(ledger, manifest, lines, overlap, True)
    raise ValueError(
        f"Ledger {path} ends at line {len(lines)} ({ledger.head_sha256}); its pinned head is line {seq} ({head})"
    )


def _drop_sealed(path: Path, state: _State) -> None:
    """Rewrite the tail without the lines the manifest's shards now hold."""
    _replace(path, b"".join(state.lines[state.manifest.sealed:]))
    state.tail_overlap = 0


def _repair(path: Path, state: _State) -> None:
    if state.pin_behind:
        seq = len(state.lines) - 1
        _write_pin(head_path_for(path), len(state.lines), state.ledger.head_sha256)
        LOG.warning("Ledger %s: repaired head pin from line %d to %d after an interrupted issuance",
                    path, seq, len(state.lines))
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


def _seal(path: Path, state: _State) -> None:
    """Rotate full shards out of the tail: store first, then manifest, then the shortened tail."""
    manifest_path = manifest_path_for(path)
    manifest = state.manifest
    shards = list(manifest.shards)
    while len(state.lines) - manifest.sealed >= manifest.shard_lines:
        first = manifest.sealed + 1
        body_lines = state.lines[first - 1:first - 1 + manifest.shard_lines]
        body = b"".join(body_lines)
        shard = Shard(first, first + len(body_lines) - 1, len(body), sha256(body).hexdigest(),
                      sha256(body_lines[-1]).hexdigest())
        target = manifest.shard_path(manifest_path, shard)
        target.parent.mkdir(parents=True, exist_ok=True)
        if not (target.exists() and sha256(target.read_bytes()).hexdigest() == shard.sha256):
            _replace(target, body)
        shards.append(shard)
        manifest = Manifest(manifest.store, manifest.shard_lines, tuple(shards))
        _replace(manifest_path, manifest.to_bytes())
        state.manifest = manifest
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
        prev, seq = ledger.head_sha256, len(state.lines)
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
            state.lines += lines
        _seal(path, state)
    load_ledger(path)
    return new


def seal_prefix(through: int, path: Path = LEDGER_PATH, *, store: str = DEFAULT_STORE,
                shard_lines: int = SHARD_LINES) -> Manifest:
    """Seal lines 1..`through` of an unsharded ledger as its first shard (the one-time migration)."""
    with _locked(path, fcntl.LOCK_EX):
        state = _verify(path)
        if state.manifest.shards or not 0 < through <= len(state.lines) or through > shard_lines:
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
    _sealed_lines(path, manifest)  # refuse before uploading anything a shard does not match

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
