"""Declarative connector protocol, attestations, and Arrow schemas for SpicyEntities.

Connectors declare their export tier, identity minting tier, statutory-wall
attestations, raw visual-review receipt, lineage reference, and registered
vocabularies upfront, and emit strictly typed Arrow tables via ``extract()``.
The streaming engine (``spicyentities.connector_engine``) validates every gate
fail-closed and merges outputs into a verified frozen base snapshot without
mutating the Tier-1 issuance ledger.
"""

from __future__ import annotations

import re
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from datetime import date, datetime
from hashlib import sha256
from pathlib import Path
from typing import Literal, Protocol, runtime_checkable

import pyarrow as pa

from spicyentities.guards import (
    RELATIONSHIP_ASSERTERS,
    RELATIONSHIP_TYPES,
    SYSTEM_DEFINITIONS,
)

ExportTier = Literal["public_clean", "enclave_only"]
MintTier = Literal["tier1_minted", "tier2_ref", "hybrid"]
VisualReviewDisposition = Literal["valid", "corrected", "unresolved_gap"]

EXPORT_TIERS: frozenset[str] = frozenset({"public_clean", "enclave_only"})
MINT_TIERS: frozenset[str] = frozenset({"tier1_minted", "tier2_ref", "hybrid"})
ENTITY_OBS_MINT_TIERS: frozenset[str] = frozenset({"tier1_minted", "tier2_ref"})
INPUT_PIN_PROVENANCES: frozenset[str] = frozenset({"retained", "catalog", "derived_pinned"})
VISUAL_REVIEW_DISPOSITIONS: frozenset[str] = frozenset({"valid", "corrected", "unresolved_gap"})

HEX64_RE = re.compile(r"^[0-9a-f]{64}$")
CONNECTOR_NAME_RE = re.compile(r"^[a-z][a-z0-9_.-]{1,63}$")


def is_hex64(value: object) -> bool:
    """Return True iff ``value`` is a lowercase 64-character hexadecimal SHA-256 string."""
    return isinstance(value, str) and bool(HEX64_RE.fullmatch(value))


def is_safe_relative_path(value: object) -> bool:
    """Return True iff ``value`` is a non-empty normalized relative POSIX path without traversal."""
    if not isinstance(value, str) or not value.strip() or value != value.strip():
        return False
    if value.startswith("/") or "\\" in value or "\x00" in value:
        return False
    parts = value.split("/")
    return all(part not in ("", ".", "..") for part in parts)


def stream_file_sha256_and_size(path: Path) -> tuple[str, int]:
    """Stream ``path`` in 1 MiB chunks and return ``(sha256_hex, byte_size)``."""
    hasher = sha256()
    total = 0
    with path.open("rb") as handle:
        while chunk := handle.read(1 << 20):
            hasher.update(chunk)
            total += len(chunk)
    return hasher.hexdigest(), total


# ---------------------------------------------------------------------------
# Exact 5 Connector Arrow Schemas (aligned 1:1 with linked.odcs.json & guards)
# ---------------------------------------------------------------------------

ENTITY_OBS_SCHEMA: pa.Schema = pa.schema([
    pa.field("obs_key", pa.string(), nullable=False),
    pa.field("entity_kind", pa.string(), nullable=False),
    pa.field("anchor_system", pa.string(), nullable=False),
    pa.field("anchor_identifier", pa.string(), nullable=False),
    pa.field("canonical_name", pa.string(), nullable=False),
    pa.field("normalized_name", pa.string(), nullable=False),
    pa.field("role_or_kind", pa.string(), nullable=False),
    pa.field("parent_anchor_system", pa.string(), nullable=True),
    pa.field("parent_anchor_identifier", pa.string(), nullable=True),
    pa.field("state", pa.string(), nullable=True),
    pa.field("country", pa.string(), nullable=True),
    pa.field("birth_year", pa.int64(), nullable=True),
    pa.field("status", pa.string(), nullable=False),
    pa.field("audience", pa.string(), nullable=False),
    pa.field("mint_tier", pa.string(), nullable=False),
    pa.field("source_sha256", pa.string(), nullable=False),
    pa.field("evidence_locator", pa.string(), nullable=False),
])

ID_CLAIM_SCHEMA: pa.Schema = pa.schema([
    pa.field("entity_kind", pa.string(), nullable=False),
    pa.field("anchor_system", pa.string(), nullable=False),
    pa.field("anchor_identifier", pa.string(), nullable=False),
    pa.field("source_system", pa.string(), nullable=False),
    pa.field("source_identifier", pa.string(), nullable=False),
    pa.field("is_primary", pa.bool_(), nullable=False),
    pa.field("valid_from", pa.date32(), nullable=True),
    pa.field("valid_through", pa.date32(), nullable=True),
    pa.field("audience", pa.string(), nullable=False),
    pa.field("evidence_grade", pa.string(), nullable=False),
    pa.field("method_version", pa.string(), nullable=False),
    pa.field("source_sha256", pa.string(), nullable=False),
    pa.field("evidence_locator", pa.string(), nullable=False),
])

REL_CLAIM_SCHEMA: pa.Schema = pa.schema([
    pa.field("relationship_type", pa.string(), nullable=False),
    pa.field("subject_kind", pa.string(), nullable=False),
    pa.field("subject_system", pa.string(), nullable=False),
    pa.field("subject_identifier", pa.string(), nullable=False),
    pa.field("subject_mention_text", pa.string(), nullable=True),
    pa.field("object_kind", pa.string(), nullable=False),
    pa.field("object_system", pa.string(), nullable=False),
    pa.field("object_identifier", pa.string(), nullable=False),
    pa.field("object_mention_text", pa.string(), nullable=True),
    pa.field("valid_from", pa.date32(), nullable=False),
    pa.field("valid_through", pa.date32(), nullable=True),
    pa.field("validity_basis", pa.string(), nullable=False),
    pa.field("first_observed_on", pa.date32(), nullable=True),
    pa.field("last_observed_on", pa.date32(), nullable=True),
    pa.field("observation_count", pa.int64(), nullable=False),
    pa.field("role_detail", pa.string(), nullable=True),
    pa.field("asserted_by", pa.string(), nullable=False),
    pa.field("method_version", pa.string(), nullable=False),
    pa.field("evidence_locator", pa.string(), nullable=False),
    pa.field("assertion_basis", pa.string(), nullable=False),
    pa.field("audience", pa.string(), nullable=False),
    pa.field("source_sha256", pa.string(), nullable=False),
])

LABEL_CLAIM_SCHEMA: pa.Schema = pa.schema([
    pa.field("entity_kind", pa.string(), nullable=False),
    pa.field("anchor_system", pa.string(), nullable=False),
    pa.field("anchor_identifier", pa.string(), nullable=False),
    pa.field("label_kind", pa.string(), nullable=False),
    pa.field("label", pa.string(), nullable=False),
    pa.field("tenure", pa.int64(), nullable=False),
    pa.field("valid_from", pa.date32(), nullable=True),
    pa.field("valid_through", pa.date32(), nullable=True),
    pa.field("source_sha256", pa.string(), nullable=False),
])

JUDGEMENT_OR_QUEUE_SCHEMA: pa.Schema = pa.schema([
    pa.field("record_kind", pa.string(), nullable=False),
    pa.field("entity_kind", pa.string(), nullable=False),
    pa.field("left_source_system", pa.string(), nullable=False),
    pa.field("left_source_identifier", pa.string(), nullable=False),
    pa.field("right_source_system", pa.string(), nullable=True),
    pa.field("right_source_identifier", pa.string(), nullable=True),
    pa.field("verdict_or_proposed", pa.string(), nullable=False),
    pa.field("evidence_grade", pa.string(), nullable=True),
    pa.field("method_version", pa.string(), nullable=False),
    pa.field("actor", pa.string(), nullable=False),
    pa.field("created_at", pa.timestamp("us", tz="UTC"), nullable=False),
    pa.field("retracted_at", pa.timestamp("us", tz="UTC"), nullable=True),
    pa.field("rationale_or_detail", pa.string(), nullable=True),
    pa.field("audience", pa.string(), nullable=False),
    pa.field("category", pa.string(), nullable=True),
    pa.field("reason", pa.string(), nullable=True),
    pa.field("locator", pa.string(), nullable=False),
    pa.field("disposition", pa.string(), nullable=True),
    pa.field("ruling", pa.string(), nullable=True),
    pa.field("source_sha256", pa.string(), nullable=False),
])

CONNECTOR_SCHEMAS: Mapping[str, pa.Schema] = {
    "entity_obs": ENTITY_OBS_SCHEMA,
    "id_claim": ID_CLAIM_SCHEMA,
    "rel_claim": REL_CLAIM_SCHEMA,
    "label_claim": LABEL_CLAIM_SCHEMA,
    "judgement_or_queue": JUDGEMENT_OR_QUEUE_SCHEMA,
}


# ---------------------------------------------------------------------------
# Declarative Dataclasses & Protocol
# ---------------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class RawVisualReviewRef:
    """Required visual-review provenance linking an acquired source to original-bytes inspection."""

    ticket_id: str
    review_doc_path: str
    original_path: str
    original_sha256: str
    locator_or_page: str
    viewed_image_path: str
    sample_limits: str
    disposition: VisualReviewDisposition


@dataclass(frozen=True, slots=True)
class StatutoryWallAttestation:
    """Explicit statutory-wall attestation required on every connector (all five flags must be True)."""

    excludes_52_usc_30111_a_4: bool
    excludes_5_usc_13107: bool
    excludes_daniel_anderl_pii: bool
    ein_never_merge_key: bool
    private_individuals_internal: bool
    notes: str = ""


@dataclass(frozen=True, slots=True)
class ConnectorInputPin:
    """Digest-pinned input artifact consumed by a connector."""

    system: str
    provenance: str
    path: Path
    sha256: str
    observed_at: str
    scope: str
    source_url: str | None = None


@dataclass(frozen=True, slots=True)
class ConnectorOutput:
    """Strictly typed 5-table Arrow output plus verified source pins returned by ``ConnectorSpec.extract()``."""

    entity_obs: pa.Table
    id_claim: pa.Table
    rel_claim: pa.Table
    label_claim: pa.Table
    judgement_or_queue: pa.Table
    source_pins: tuple[ConnectorInputPin, ...]


@dataclass(frozen=True, slots=True)
class ConnectorContext:
    """Read-only execution context passed to ``ConnectorSpec.extract(ctx)``."""

    as_of: date
    base_tables: Mapping[str, Path]
    scratch_dir: Path
    include_enclave_sources: bool = False
    allow_tier2_mint: bool = True
    base_release_id: str = ""
    base_lock_sha256: str = ""
    input_pins: Mapping[str, ConnectorInputPin] = field(default_factory=dict)


@runtime_checkable
class ConnectorSpec(Protocol):
    """Declarative protocol implemented by every SpicyEntities data-source connector."""

    name: str
    version: str
    export_tier: ExportTier
    mint_tier: MintTier
    statutory_wall_attestation: StatutoryWallAttestation
    raw_visual_review_ref: RawVisualReviewRef
    lineage_entry_ref: str
    identifier_systems: tuple[str, ...]
    relationship_types: tuple[str, ...]
    asserters: tuple[str, ...]

    def extract(self, ctx: ConnectorContext) -> ConnectorOutput: ...


def empty_connector_output(source_pins: Sequence[ConnectorInputPin] = ()) -> ConnectorOutput:
    """Return a valid empty ``ConnectorOutput`` conforming to all five Arrow schemas."""
    return ConnectorOutput(
        entity_obs=ENTITY_OBS_SCHEMA.empty_table(),
        id_claim=ID_CLAIM_SCHEMA.empty_table(),
        rel_claim=REL_CLAIM_SCHEMA.empty_table(),
        label_claim=LABEL_CLAIM_SCHEMA.empty_table(),
        judgement_or_queue=JUDGEMENT_OR_QUEUE_SCHEMA.empty_table(),
        source_pins=tuple(source_pins),
    )


# ---------------------------------------------------------------------------
# Fail-Closed Validation Helpers
# ---------------------------------------------------------------------------


def validate_arrow_table_schema(table: pa.Table, expected: pa.Schema, *, label: str) -> None:
    """Verify exact column order, exact Arrow types, and non-nullability constraints."""
    if not isinstance(table, pa.Table):
        raise ValueError(f"{label}: expected pyarrow.Table, got {type(table).__name__}")
    actual_names = table.schema.names
    expected_names = expected.names
    if actual_names != expected_names:
        raise ValueError(
            f"{label}: schema columns {actual_names!r} do not match expected {expected_names!r}"
        )
    for expected_field in expected:
        actual_field = table.schema.field(expected_field.name)
        if actual_field.type != expected_field.type:
            raise ValueError(
                f"{label}.{expected_field.name}: expected Arrow type {expected_field.type}, "
                f"got {actual_field.type}"
            )
        if not expected_field.nullable and table[expected_field.name].null_count > 0:
            raise ValueError(
                f"{label}.{expected_field.name}: non-nullable column contains "
                f"{table[expected_field.name].null_count} NULL value(s)"
            )


def verify_input_pin(pin: ConnectorInputPin) -> tuple[str, int]:
    """Verify a ``ConnectorInputPin``'s metadata, file existence, and exact SHA-256 digest."""
    if not isinstance(pin, ConnectorInputPin):
        raise ValueError(f"Expected ConnectorInputPin, got {type(pin).__name__}")
    if not isinstance(pin.system, str) or not pin.system.strip():
        raise ValueError("ConnectorInputPin.system must be a non-empty string")
    if pin.provenance not in INPUT_PIN_PROVENANCES:
        raise ValueError(
            f"ConnectorInputPin({pin.system!r}): invalid provenance {pin.provenance!r}; "
            f"expected one of {sorted(INPUT_PIN_PROVENANCES)}"
        )
    if not is_hex64(pin.sha256):
        raise ValueError(
            f"ConnectorInputPin({pin.system!r}): sha256 must be 64 lowercase hex chars, got {pin.sha256!r}"
        )
    if not isinstance(pin.scope, str) or not pin.scope.strip():
        raise ValueError(f"ConnectorInputPin({pin.system!r}): scope must be a non-empty string")
    if not isinstance(pin.observed_at, str) or not pin.observed_at.strip():
        raise ValueError(f"ConnectorInputPin({pin.system!r}): observed_at must be an ISO-8601 UTC string")
    try:
        parsed_ts = datetime.fromisoformat(pin.observed_at.replace("Z", "+00:00"))
    except ValueError as exc:
        raise ValueError(
            f"ConnectorInputPin({pin.system!r}): malformed observed_at {pin.observed_at!r}"
        ) from exc
    if parsed_ts.tzinfo is None:
        raise ValueError(
            f"ConnectorInputPin({pin.system!r}): observed_at {pin.observed_at!r} must include UTC timezone"
        )
    pin_path = Path(pin.path)
    if not pin_path.is_file():
        raise ValueError(f"ConnectorInputPin({pin.system!r}): pinned file missing: {pin_path}")
    actual_sha, byte_size = stream_file_sha256_and_size(pin_path)
    if actual_sha != pin.sha256:
        raise ValueError(
            f"ConnectorInputPin({pin.system!r}): SHA-256 mismatch for {pin_path} "
            f"(expected {pin.sha256}, got {actual_sha})"
        )
    return actual_sha, byte_size


def _require_string_tuple(value: object, *, field_name: str, connector_name: str) -> tuple[str, ...]:
    if not isinstance(value, tuple) or not all(isinstance(item, str) and item for item in value):
        raise ValueError(
            f"Connector {connector_name!r}.{field_name} must be a tuple[str, ...] of non-empty strings"
        )
    return value


def validate_connector_registration(
    connector: ConnectorSpec,
    *,
    include_enclave_sources: bool = False,
    allow_tier2_mint: bool = True,
) -> list[str]:
    """Validate a connector's metadata, attestations, visual review ref, lineage ref, and registries.

    Returns a list of human-readable violation strings (empty iff valid).
    """
    violations: list[str] = []
    if not isinstance(connector, ConnectorSpec):
        return [f"Object {connector!r} does not satisfy ConnectorSpec protocol"]

    name = getattr(connector, "name", "")
    if not isinstance(name, str) or not CONNECTOR_NAME_RE.fullmatch(name):
        violations.append(
            f"Connector name {name!r} must match {CONNECTOR_NAME_RE.pattern}"
        )
        name = repr(name)

    version = getattr(connector, "version", "")
    if not isinstance(version, str) or not version.strip() or version != version.strip():
        violations.append(f"Connector {name}: version must be a non-empty trimmed string")

    export_tier = getattr(connector, "export_tier", None)
    if export_tier not in EXPORT_TIERS:
        violations.append(
            f"Connector {name}: invalid export_tier {export_tier!r}; expected one of {sorted(EXPORT_TIERS)}"
        )
    elif export_tier == "enclave_only" and not include_enclave_sources:
        violations.append(
            f"Connector {name}: export_tier='enclave_only' refused unless EngineOptions.include_enclave_sources=True"
        )

    mint_tier = getattr(connector, "mint_tier", None)
    if mint_tier not in MINT_TIERS:
        violations.append(
            f"Connector {name}: invalid mint_tier {mint_tier!r}; expected one of {sorted(MINT_TIERS)}"
        )
    elif mint_tier == "tier2_ref" and not allow_tier2_mint:
        violations.append(
            f"Connector {name}: mint_tier='tier2_ref' refused because EngineOptions.allow_tier2_mint=False"
        )

    att = getattr(connector, "statutory_wall_attestation", None)
    if not isinstance(att, StatutoryWallAttestation):
        violations.append(f"Connector {name}: missing StatutoryWallAttestation")
    else:
        for flag_name in (
            "excludes_52_usc_30111_a_4",
            "excludes_5_usc_13107",
            "excludes_daniel_anderl_pii",
            "ein_never_merge_key",
            "private_individuals_internal",
        ):
            val = getattr(att, flag_name)
            if val is not True:
                violations.append(
                    f"Connector {name}: statutory_wall_attestation.{flag_name} must be strictly True"
                )

    vref = getattr(connector, "raw_visual_review_ref", None)
    if not isinstance(vref, RawVisualReviewRef):
        violations.append(f"Connector {name}: missing RawVisualReviewRef")
    else:
        if not is_hex64(vref.original_sha256):
            violations.append(
                f"Connector {name}: raw_visual_review_ref.original_sha256 must be 64 lowercase hex chars"
            )
        for text_field in (
            "ticket_id",
            "original_path",
            "locator_or_page",
            "viewed_image_path",
            "sample_limits",
        ):
            val = getattr(vref, text_field)
            if not isinstance(val, str) or not val.strip():
                violations.append(
                    f"Connector {name}: raw_visual_review_ref.{text_field} must be non-empty"
                )
        if not is_safe_relative_path(vref.review_doc_path):
            violations.append(
                f"Connector {name}: raw_visual_review_ref.review_doc_path must be a safe repo-relative path"
            )
        if vref.disposition not in VISUAL_REVIEW_DISPOSITIONS:
            violations.append(
                f"Connector {name}: raw_visual_review_ref.disposition {vref.disposition!r} "
                f"must be one of {sorted(VISUAL_REVIEW_DISPOSITIONS)}"
            )

    lineage_ref = getattr(connector, "lineage_entry_ref", None)
    if not isinstance(lineage_ref, str) or not lineage_ref.strip():
        violations.append(f"Connector {name}: lineage_entry_ref must be a non-empty string")

    try:
        id_systems = _require_string_tuple(
            connector.identifier_systems, field_name="identifier_systems", connector_name=name
        )
        unregistered_sys = sorted(set(id_systems) - set(SYSTEM_DEFINITIONS))
        if unregistered_sys:
            violations.append(
                f"Connector {name}: unregistered identifier_systems in guards.SYSTEM_DEFINITIONS: {unregistered_sys}"
            )
    except ValueError as exc:
        violations.append(str(exc))

    try:
        rel_types = _require_string_tuple(
            connector.relationship_types, field_name="relationship_types", connector_name=name
        )
        unregistered_rels = sorted(set(rel_types) - set(RELATIONSHIP_TYPES))
        if unregistered_rels:
            violations.append(
                f"Connector {name}: unregistered relationship_types in guards.RELATIONSHIP_TYPES: {unregistered_rels}"
            )
    except ValueError as exc:
        violations.append(str(exc))

    try:
        asserters = _require_string_tuple(
            connector.asserters, field_name="asserters", connector_name=name
        )
        unregistered_asserters = sorted(set(asserters) - set(RELATIONSHIP_ASSERTERS))
        if unregistered_asserters:
            violations.append(
                f"Connector {name}: unregistered asserters in guards.RELATIONSHIP_ASSERTERS: {unregistered_asserters}"
            )
    except ValueError as exc:
        violations.append(str(exc))

    return violations


__all__ = [
    "CONNECTOR_NAME_RE",
    "CONNECTOR_SCHEMAS",
    "ENTITY_OBS_MINT_TIERS",
    "ENTITY_OBS_SCHEMA",
    "EXPORT_TIERS",
    "ExportTier",
    "HEX64_RE",
    "ID_CLAIM_SCHEMA",
    "INPUT_PIN_PROVENANCES",
    "JUDGEMENT_OR_QUEUE_SCHEMA",
    "LABEL_CLAIM_SCHEMA",
    "MINT_TIERS",
    "MintTier",
    "REL_CLAIM_SCHEMA",
    "VISUAL_REVIEW_DISPOSITIONS",
    "VisualReviewDisposition",
    "ConnectorContext",
    "ConnectorInputPin",
    "ConnectorOutput",
    "ConnectorSpec",
    "RawVisualReviewRef",
    "StatutoryWallAttestation",
    "empty_connector_output",
    "is_hex64",
    "is_safe_relative_path",
    "stream_file_sha256_and_size",
    "validate_arrow_table_schema",
    "validate_connector_registration",
    "verify_input_pin",
]
