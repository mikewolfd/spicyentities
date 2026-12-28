"""Canonical single-source schema contract loader, validator, and codegen helpers (ss-np0z).

Reads ``spicyentities/data/schema_contract.v1.json`` as a read-only, validated singleton covering:
- All 6 canonical relationship families (including ``grants_payments``),
- All 102 canonical relationship predicates (87 ``v72`` + 12 ``v73`` + 3 ``v74``, with user-approved
  ``bank_holding_subsidiary_of`` and ``telecom_holding_subsidiary_of`` renames),
- Predicate temporality (``standing`` | ``periodic_filing`` | ``dated_event``),
- Unified ownership/succession orientation and Phase 3B Tarjan SCC quarantine membership,
- Canonical dossier buckets, hub classes, CSR edge flags bitmask invariants, and
- The union of forbidden internal table names across ``spicyentities``, ``spicy-regs``,
  ``spicydash``, and ``spicygov``.
"""

from __future__ import annotations

import argparse
from collections.abc import Mapping, Sequence
import fnmatch
from functools import lru_cache
from importlib import resources
import json
from pathlib import Path
import re
import sys
from types import MappingProxyType
from typing import Any

SCHEMA_CONTRACT_VERSION = "spicyentities.schema_contract.v1"
SCHEMA_CONTRACT_FILENAME = "schema_contract.v1.json"
SCHEMA_CONTRACT_PATH = Path(__file__).resolve().parent / "data" / SCHEMA_CONTRACT_FILENAME

CANONICAL_RELATIONSHIP_FAMILIES: tuple[str, ...] = (
    "lobbying_fara",
    "boards_leadership",
    "ownership_control",
    "grants_payments",
    "sanctions_exclusions",
    "revolving_door_hearings",
)
CANONICAL_RELATIONSHIP_FAMILY_SET: frozenset[str] = frozenset(CANONICAL_RELATIONSHIP_FAMILIES)

GRANTS_PAYMENTS_REQUIRED_PREDICATES: frozenset[str] = frozenset(
    {
        "granted_to",
        "paid_vendor",
        "pharma_payment_to_hospital",
        "manufactures_covered_drug",
        "election_vendor_paid_by",
    }
)

VALID_TEMPORALITIES: frozenset[str] = frozenset(
    {"standing", "periodic_filing", "dated_event"}
)
VALID_OWNERSHIP_ORIENTATIONS: frozenset[str] = frozenset(
    {
        "child_to_parent",
        "parent_to_child",
        "predecessor_to_successor",
        "successor_to_predecessor",
    }
)
SCC_ELIGIBLE_ORIENTATIONS: frozenset[str] = frozenset(
    {"child_to_parent", "parent_to_child"}
)
VALID_DOSSIER_BUCKETS: frozenset[str] = frozenset(
    {
        "leadership",
        "ownership",
        "lobbying",
        "grants_payments",
        "sanctions",
        "revolving_door",
        "other",
    }
)
VALID_INTRODUCED_IN: frozenset[str] = frozenset({"v72", "v73", "v74"})

CANONICAL_HUB_CLASSES: tuple[str, ...] = (
    "none",
    "daf_conduit",
    "gov_chamber",
    "registered_agent",
    "fund_custodian",
)
CANONICAL_CONDUIT_HUB_CLASSES: tuple[str, ...] = (
    "daf_conduit",
    "gov_chamber",
    "registered_agent",
    "fund_custodian",
)

EXPECTED_EDGE_FLAG_BITS: Mapping[str, int] = MappingProxyType(
    {
        "is_current": 1,
        "assumed_open": 2,
        "source_conflict": 4,
        "cycle_quarantined": 8,
        "conflict": 16,
        "is_link": 32,
        "is_strict_link": 64,
        "forbidden_reserved": 128,
    }
)
EXPECTED_CONFLICT_MASK = 28  # source_conflict (4) | cycle_quarantined (8) | conflict (16)
EXPECTED_RESERVED_BIT7_MASK = 128  # forbidden_reserved (128)
EXPECTED_HARD_NEVER_TRAVERSE_MASK = 156  # conflictMask (28) | reservedBit7Mask (128)

# Retired holding-company names replaced by *_subsidiary_of (NEVER allowed as live predicates).
RETIRED_DISALLOWED_PREDICATES: frozenset[str] = frozenset(
    {
        "bank_holding_parent_of",
        "telecom_holding_parent_of",
    }
)

# Statutorily forbidden predicate patterns (52 U.S.C. 30111(a)(4), 5 U.S.C. 13107).
STATUTORILY_FORBIDDEN_PREDICATE_PATTERNS: tuple[str, ...] = (
    "*contribut*",
    "*donor*",
    "*donation*",
    "*financial_disclosure*",
    "*disclosure*",
    "*receipt*",
    "*itcont*",
    "*small_donor*",
    "*campaign_gift*",
)

# Floor of mandatory internal/private tables across publish_public, ddk_sidecar,
# dossier, spicy-regs, spicydash, and spicygov (prevents silent table drops).
REQUIRED_FORBIDDEN_INTERNAL_TABLES: frozenset[str] = frozenset(
    {
        "acquisitions",
        "bundle-identifier-claims",
        "bundle_identifier_claims",
        "ct-meetings",
        "ct-witness-appearances",
        "ct_meetings",
        "ct_witness_appearances",
        "entity-matches",
        "entity-overrides",
        "entity-relationships",
        "entity_matches",
        "entity_overrides",
        "entity_relationships",
        "identifier-attributes",
        "identifier_attributes",
        "identity-review-events",
        "identity_review_events",
        "normalized-entity-names",
        "normalized_entity_names",
        "originals",
        "relationship-mentions",
        "relationship_mentions",
        "review-queue",
        "review_queue",
        "witness-public-mint-admissions",
        "witness_public_mint_admissions",
    }
)

PUBLIC_PUBLISHABLE_TABLE_NAMES: frozenset[str] = frozenset(
    {
        "people",
        "organizations",
        "entity_resolution",
        "person_crosswalk",
        "organization_crosswalk",
        "entity_identifiers",
        "entity_labels",
        "entity_lifecycle_events",
        "entity_redirects",
        "entity_judgements",
        "projected_relationships",
        "relationship_episodes",
        "witness_appearance_decisions",
        "government_units",
        "government_unit_codes",
        "government_unit_events",
    }
)

_PREDICATE_NAME_RE = re.compile(r"^[a-z][a-z0-9_]{1,63}$")
_TABLE_NAME_RE = re.compile(r"^[a-z][a-z0-9_-]{1,63}$")

_TOP_LEVEL_REQUIRED_KEYS: frozenset[str] = frozenset(
    {
        "schemaVersion",
        "relationshipFamilies",
        "predicates",
        "hubClasses",
        "conduitHubClasses",
        "edgeFlags",
        "forbiddenInternalTables",
        "forbiddenTablePrefixes",
    }
)
_TOP_LEVEL_ALLOWED_KEYS: frozenset[str] = _TOP_LEVEL_REQUIRED_KEYS | frozenset(
    {
        "legacyDisplayAliases",
        "hubClassCodes",
        "conduitHubClassLabels",
    }
)
_PREDICATE_REQUIRED_KEYS: frozenset[str] = frozenset(
    {
        "family",
        "temporality",
        "ownershipOrientation",
        "includeInOwnershipScc",
        "dossierBucket",
        "introducedIn",
    }
)
_PREDICATE_ALLOWED_KEYS: frozenset[str] = _PREDICATE_REQUIRED_KEYS | frozenset(
    {"deprecatedAliases"}
)
_FAMILY_META_REQUIRED_KEYS: frozenset[str] = frozenset(
    {"id", "label", "shortLabel", "description"}
)
_EDGE_FLAGS_REQUIRED_KEYS: frozenset[str] = frozenset(
    {"bits", "conflictMask", "reservedBit7Mask", "hardNeverTraverseMask"}
)
_LEGACY_ALIAS_REQUIRED_KEYS: frozenset[str] = frozenset(
    {"name", "family", "dossierBucket"}
)
_LEGACY_ALIAS_ALLOWED_KEYS: frozenset[str] = _LEGACY_ALIAS_REQUIRED_KEYS | frozenset({"note"})


class SchemaContractError(ValueError):
    """Raised fail-closed when a schema contract document fails validation or parity checks."""


def _is_strict_int(value: Any) -> bool:
    return isinstance(value, int) and not isinstance(value, bool)


def _is_nonempty_str(value: Any) -> bool:
    return isinstance(value, str) and bool(value.strip()) and value == value.strip()


def _matches_forbidden_predicate_pattern(name: str) -> bool:
    return any(fnmatch.fnmatchcase(name, pat) for pat in STATUTORILY_FORBIDDEN_PREDICATE_PATTERNS)


def _reject_duplicate_json_keys(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    obj: dict[str, Any] = {}
    for key, value in pairs:
        if key in obj:
            raise SchemaContractError(f"Duplicate JSON object key in schema contract: {key!r}")
        obj[key] = value
    return obj


def _reject_json_constant(token: str) -> Any:
    raise SchemaContractError(f"Disallowed JSON constant in schema contract: {token!r}")


def parse_schema_contract_json(raw: str | bytes) -> Any:
    """Parse schema contract JSON fail-closed, rejecting duplicate keys and NaN/Infinity constants."""
    try:
        text = raw.decode("utf-8") if isinstance(raw, bytes) else raw
    except UnicodeDecodeError as exc:
        raise SchemaContractError(f"Invalid UTF-8 in schema contract JSON: {exc}") from exc
    try:
        return json.loads(
            text,
            object_pairs_hook=_reject_duplicate_json_keys,
            parse_constant=_reject_json_constant,
        )
    except SchemaContractError:
        raise
    except json.JSONDecodeError as exc:
        raise SchemaContractError(f"Failed to parse schema contract JSON: {exc}") from exc


def _freeze(value: Any) -> Any:
    """Recursively convert parsed JSON values into deeply immutable Python objects."""
    if isinstance(value, Mapping):
        return MappingProxyType({k: _freeze(v) for k, v in value.items()})
    if isinstance(value, list):
        return tuple(_freeze(item) for item in value)
    return value


def _unfreeze(value: Any) -> Any:
    """Convert immutable contract views back to plain JSON-serializable Python structures."""
    if isinstance(value, Mapping):
        return {k: _unfreeze(v) for k, v in value.items()}
    if isinstance(value, tuple):
        return [_unfreeze(item) for item in value]
    return value


def _read_contained_contract_bytes(file_path: Path, *, pkg_root: Path) -> bytes:
    """Read a regular schema contract file while refusing symlinks and root escapes fail-closed."""
    pkg_root_resolved = pkg_root.resolve()
    data_dir = file_path.parent
    if data_dir.is_symlink():
        raise SchemaContractError(f"Refusing symlink schema contract directory: {data_dir}")
    if file_path.is_symlink():
        raise SchemaContractError(f"Refusing symlink schema contract file: {file_path}")
    if not file_path.is_file():
        raise SchemaContractError(f"Missing schema contract file: {file_path}")
    resolved_dir = data_dir.resolve()
    resolved_file = file_path.resolve()
    if not resolved_dir.is_relative_to(pkg_root_resolved) or not resolved_file.is_relative_to(
        pkg_root_resolved
    ):
        raise SchemaContractError(f"Schema contract path escapes package root: {file_path}")
    try:
        return resolved_file.read_bytes()
    except OSError as exc:
        raise SchemaContractError(f"Failed to read schema contract file {file_path}: {exc}") from exc


def _read_packaged_contract_bytes() -> bytes:
    """Read schema_contract.v1.json via importlib.resources with fail-closed symlink/containment guards."""
    pkg_root = Path(__file__).resolve().parent
    pkg_file: Any = None
    try:
        pkg_file = resources.files("spicyentities").joinpath("data", SCHEMA_CONTRACT_FILENAME)
    except (FileNotFoundError, ModuleNotFoundError):
        pkg_file = None

    if isinstance(pkg_file, Path):
        return _read_contained_contract_bytes(pkg_file, pkg_root=pkg_root)
    if pkg_file is not None and pkg_file.is_file():
        try:
            return pkg_file.read_bytes()
        except OSError as exc:
            raise SchemaContractError(
                f"Failed to read packaged schema contract resource: {exc}"
            ) from exc
    return _read_contained_contract_bytes(SCHEMA_CONTRACT_PATH, pkg_root=pkg_root)


def validate_schema_contract(doc: Any) -> None:
    """Validate a parsed schema contract document fail-closed.

    Raises :class:`SchemaContractError` on any structural, semantic, orientation,
    bitmask, naming, or forbidden-table violation.
    """
    if not isinstance(doc, Mapping):
        raise SchemaContractError("Schema contract root must be a JSON object")

    keys = set(doc.keys())
    missing_top = sorted(_TOP_LEVEL_REQUIRED_KEYS - keys)
    if missing_top:
        raise SchemaContractError(f"Schema contract missing required top-level key(s): {missing_top}")
    extra_top = sorted(keys - _TOP_LEVEL_ALLOWED_KEYS)
    if extra_top:
        raise SchemaContractError(f"Schema contract contains unknown top-level key(s): {extra_top}")

    if doc["schemaVersion"] != SCHEMA_CONTRACT_VERSION:
        raise SchemaContractError(
            f"Unsupported schemaVersion {doc['schemaVersion']!r}; expected {SCHEMA_CONTRACT_VERSION!r}"
        )

    # 1. Validate relationshipFamilies (exact 6 canonical wire keys in canonical order + strict metadata keys)
    families_raw = doc["relationshipFamilies"]
    if not isinstance(families_raw, Mapping):
        raise SchemaContractError("relationshipFamilies must be a JSON object")
    if set(families_raw.keys()) != CANONICAL_RELATIONSHIP_FAMILY_SET:
        raise SchemaContractError(
            "relationshipFamilies must define exact 6 canonical families "
            f"{list(CANONICAL_RELATIONSHIP_FAMILIES)}; found {list(families_raw.keys())}"
        )
    if tuple(families_raw.keys()) != CANONICAL_RELATIONSHIP_FAMILIES:
        raise SchemaContractError(
            "relationshipFamilies must preserve canonical display order "
            f"{list(CANONICAL_RELATIONSHIP_FAMILIES)}; found {list(families_raw.keys())}"
        )
    for fam_key, fam_meta in families_raw.items():
        if not isinstance(fam_meta, Mapping):
            raise SchemaContractError(f"relationshipFamilies[{fam_key!r}] must be an object")
        fam_meta_keys = set(fam_meta.keys())
        missing_fm = sorted(_FAMILY_META_REQUIRED_KEYS - fam_meta_keys)
        if missing_fm:
            raise SchemaContractError(
                f"relationshipFamilies[{fam_key!r}] missing required field(s): {missing_fm}"
            )
        extra_fm = sorted(fam_meta_keys - _FAMILY_META_REQUIRED_KEYS)
        if extra_fm:
            raise SchemaContractError(
                f"relationshipFamilies[{fam_key!r}] has unknown field(s): {extra_fm}"
            )
        if fam_meta.get("id") != fam_key:
            raise SchemaContractError(
                f"relationshipFamilies[{fam_key!r}].id must equal {fam_key!r}, got {fam_meta.get('id')!r}"
            )
        for field_name in ("label", "shortLabel", "description"):
            if not _is_nonempty_str(fam_meta.get(field_name)):
                raise SchemaContractError(
                    f"relationshipFamilies[{fam_key!r}].{field_name} must be a non-empty string"
                )

    # 2. Validate predicates (canonical keys, enums, SCC/orientation coupling, no retired duplicates)
    predicates_raw = doc["predicates"]
    if not isinstance(predicates_raw, Mapping) or not predicates_raw:
        raise SchemaContractError("predicates must be a non-empty JSON object")

    pred_keys = list(predicates_raw.keys())
    if pred_keys != sorted(pred_keys):
        raise SchemaContractError("predicates keys must be sorted lexicographically for deterministic diffs")

    family_members: dict[str, set[str]] = {fam: set() for fam in CANONICAL_RELATIONSHIP_FAMILIES}
    deprecated_alias_owners: dict[str, str] = {}

    for pred, entry in predicates_raw.items():
        if not isinstance(pred, str) or not _PREDICATE_NAME_RE.fullmatch(pred):
            raise SchemaContractError(f"Invalid canonical predicate name {pred!r}")
        if pred in RETIRED_DISALLOWED_PREDICATES:
            raise SchemaContractError(
                f"Retired holding predicate {pred!r} must NOT appear as an active canonical predicate; "
                "use bank_holding_subsidiary_of / telecom_holding_subsidiary_of instead"
            )
        if _matches_forbidden_predicate_pattern(pred):
            raise SchemaContractError(
                f"Statutorily forbidden predicate pattern matched by {pred!r}"
            )
        if not isinstance(entry, Mapping):
            raise SchemaContractError(f"predicates[{pred!r}] must be a JSON object")

        entry_keys = set(entry.keys())
        missing_fields = sorted(_PREDICATE_REQUIRED_KEYS - entry_keys)
        if missing_fields:
            raise SchemaContractError(f"predicates[{pred!r}] missing required field(s): {missing_fields}")
        extra_fields = sorted(entry_keys - _PREDICATE_ALLOWED_KEYS)
        if extra_fields:
            raise SchemaContractError(f"predicates[{pred!r}] has unknown field(s): {extra_fields}")

        fam = entry["family"]
        if not isinstance(fam, str) or fam not in CANONICAL_RELATIONSHIP_FAMILY_SET:
            raise SchemaContractError(f"predicates[{pred!r}].family invalid: {fam!r}")

        temp = entry["temporality"]
        if not isinstance(temp, str) or temp not in VALID_TEMPORALITIES:
            raise SchemaContractError(f"predicates[{pred!r}].temporality invalid: {temp!r}")

        orient = entry["ownershipOrientation"]
        if orient is not None and (not isinstance(orient, str) or orient not in VALID_OWNERSHIP_ORIENTATIONS):
            raise SchemaContractError(f"predicates[{pred!r}].ownershipOrientation invalid: {orient!r}")

        in_scc = entry["includeInOwnershipScc"]
        if not isinstance(in_scc, bool):
            raise SchemaContractError(
                f"predicates[{pred!r}].includeInOwnershipScc must be a boolean, got {in_scc!r}"
            )
        if in_scc and orient is None:
            raise SchemaContractError(
                f"predicates[{pred!r}]: includeInOwnershipScc=true requires non-null ownershipOrientation"
            )
        if in_scc and orient not in SCC_ELIGIBLE_ORIENTATIONS:
            raise SchemaContractError(
                f"predicates[{pred!r}]: includeInOwnershipScc=true requires ownershipOrientation in "
                f"{sorted(SCC_ELIGIBLE_ORIENTATIONS)}, got {orient!r}"
            )

        bucket = entry["dossierBucket"]
        if not isinstance(bucket, str) or bucket not in VALID_DOSSIER_BUCKETS:
            raise SchemaContractError(f"predicates[{pred!r}].dossierBucket invalid: {bucket!r}")

        intro = entry["introducedIn"]
        if not isinstance(intro, str) or intro not in VALID_INTRODUCED_IN:
            raise SchemaContractError(f"predicates[{pred!r}].introducedIn invalid: {intro!r}")

        if "deprecatedAliases" in entry:
            aliases = entry["deprecatedAliases"]
            if not isinstance(aliases, (list, tuple)) or not aliases:
                raise SchemaContractError(
                    f"predicates[{pred!r}].deprecatedAliases must be a non-empty list when present"
                )
            seen_local: set[str] = set()
            for alias in aliases:
                if not isinstance(alias, str) or not _PREDICATE_NAME_RE.fullmatch(alias):
                    raise SchemaContractError(
                        f"predicates[{pred!r}].deprecatedAliases contains invalid alias {alias!r}"
                    )
                if _matches_forbidden_predicate_pattern(alias):
                    raise SchemaContractError(
                        f"Statutorily forbidden predicate pattern matched by deprecatedAliases entry {alias!r}"
                    )
                if alias in seen_local:
                    raise SchemaContractError(
                        f"predicates[{pred!r}].deprecatedAliases contains duplicate alias {alias!r}"
                    )
                if alias in predicates_raw:
                    raise SchemaContractError(
                        f"Deprecated alias {alias!r} on {pred!r} also exists as an active canonical predicate"
                    )
                if alias in deprecated_alias_owners:
                    raise SchemaContractError(
                        f"Deprecated alias {alias!r} claimed by both {deprecated_alias_owners[alias]!r} and {pred!r}"
                    )
                seen_local.add(alias)
                deprecated_alias_owners[alias] = pred

        family_members[fam].add(pred)

    # Verify every family is populated and pairwise-disjoint, and grants_payments has exact 5 moved predicates.
    for fam, members in family_members.items():
        if not members:
            raise SchemaContractError(f"relationship family {fam!r} has zero assigned predicates")

    seen_across_families: set[str] = set()
    for fam, members in family_members.items():
        overlap = seen_across_families & members
        if overlap:
            raise SchemaContractError(
                f"Relationship families are not pairwise disjoint; overlap in {fam!r}: {sorted(overlap)}"
            )
        seen_across_families.update(members)

    missing_grants = sorted(GRANTS_PAYMENTS_REQUIRED_PREDICATES - family_members["grants_payments"])
    if missing_grants:
        raise SchemaContractError(
            f"grants_payments family missing required moved predicate(s): {missing_grants}"
        )
    grants_in_ownership = sorted(GRANTS_PAYMENTS_REQUIRED_PREDICATES & family_members["ownership_control"])
    if grants_in_ownership:
        raise SchemaContractError(
            f"grants_payments predicate(s) illegally assigned to ownership_control: {grants_in_ownership}"
        )

    # Verify user-approved holding renames exist and carry child_to_parent orientation + SCC inclusion.
    for renamed_pred, old_alias in (
        ("bank_holding_subsidiary_of", "bank_holding_parent_of"),
        ("telecom_holding_subsidiary_of", "telecom_holding_parent_of"),
    ):
        if renamed_pred not in predicates_raw:
            raise SchemaContractError(f"Missing required renamed predicate {renamed_pred!r}")
        rec = predicates_raw[renamed_pred]
        if rec["ownershipOrientation"] != "child_to_parent":
            raise SchemaContractError(
                f"{renamed_pred!r} must have ownershipOrientation='child_to_parent', "
                f"got {rec['ownershipOrientation']!r}"
            )
        if not rec["includeInOwnershipScc"]:
            raise SchemaContractError(f"{renamed_pred!r} must have includeInOwnershipScc=true")
        if deprecated_alias_owners.get(old_alias) != renamed_pred:
            raise SchemaContractError(
                f"{renamed_pred!r} must record deprecated alias {old_alias!r}"
            )

    # Verify faca_committee_member_of family/dossierBucket consistency.
    if "faca_committee_member_of" in predicates_raw:
        faca = predicates_raw["faca_committee_member_of"]
        if faca["family"] != "revolving_door_hearings" or faca["dossierBucket"] != "revolving_door":
            raise SchemaContractError(
                "faca_committee_member_of must consistently carry "
                "family='revolving_door_hearings' and dossierBucket='revolving_door'"
            )

    # 3. Validate optional legacyDisplayAliases (cleanly separated from canonical predicates)
    if "legacyDisplayAliases" in doc:
        legacy_raw = doc["legacyDisplayAliases"]
        if not isinstance(legacy_raw, (list, tuple)):
            raise SchemaContractError("legacyDisplayAliases must be a list")
        seen_legacy: set[str] = set()
        for idx, item in enumerate(legacy_raw):
            if not isinstance(item, Mapping):
                raise SchemaContractError(f"legacyDisplayAliases[{idx}] must be an object")
            item_keys = set(item.keys())
            missing_lk = sorted(_LEGACY_ALIAS_REQUIRED_KEYS - item_keys)
            if missing_lk:
                raise SchemaContractError(
                    f"legacyDisplayAliases[{idx}] missing required field(s): {missing_lk}"
                )
            extra_lk = sorted(item_keys - _LEGACY_ALIAS_ALLOWED_KEYS)
            if extra_lk:
                raise SchemaContractError(
                    f"legacyDisplayAliases[{idx}] has unknown field(s): {extra_lk}"
                )
            lname = item.get("name")
            if not isinstance(lname, str) or not _PREDICATE_NAME_RE.fullmatch(lname):
                raise SchemaContractError(f"legacyDisplayAliases[{idx}].name invalid: {lname!r}")
            if _matches_forbidden_predicate_pattern(lname):
                raise SchemaContractError(
                    f"Statutorily forbidden predicate pattern matched by legacyDisplayAliases entry {lname!r}"
                )
            if lname in seen_legacy:
                raise SchemaContractError(f"Duplicate legacyDisplayAliases entry {lname!r}")
            if lname in predicates_raw:
                raise SchemaContractError(
                    f"legacyDisplayAliases entry {lname!r} collides with canonical predicates"
                )
            if lname in deprecated_alias_owners or lname in RETIRED_DISALLOWED_PREDICATES:
                raise SchemaContractError(
                    f"legacyDisplayAliases entry {lname!r} collides with retired/deprecated alias"
                )
            lfam = item.get("family")
            if not isinstance(lfam, str) or lfam not in CANONICAL_RELATIONSHIP_FAMILY_SET:
                raise SchemaContractError(f"legacyDisplayAliases[{lname!r}].family invalid: {lfam!r}")
            lbucket = item.get("dossierBucket")
            if not isinstance(lbucket, str) or lbucket not in VALID_DOSSIER_BUCKETS:
                raise SchemaContractError(
                    f"legacyDisplayAliases[{lname!r}].dossierBucket invalid: {lbucket!r}"
                )
            if "note" in item and not _is_nonempty_str(item["note"]):
                raise SchemaContractError(
                    f"legacyDisplayAliases[{lname!r}].note must be a non-empty string when present"
                )
            seen_legacy.add(lname)

    # 4. Validate hubClasses & conduitHubClasses
    hub_classes_raw = doc["hubClasses"]
    if not isinstance(hub_classes_raw, (list, tuple)) or tuple(hub_classes_raw) != CANONICAL_HUB_CLASSES:
        raise SchemaContractError(
            f"hubClasses must equal {list(CANONICAL_HUB_CLASSES)!r}, got {hub_classes_raw!r}"
        )
    conduit_raw = doc["conduitHubClasses"]
    if not isinstance(conduit_raw, (list, tuple)) or tuple(conduit_raw) != CANONICAL_CONDUIT_HUB_CLASSES:
        raise SchemaContractError(
            f"conduitHubClasses must equal {list(CANONICAL_CONDUIT_HUB_CLASSES)!r}, got {conduit_raw!r}"
        )
    if "hubClassCodes" in doc:
        codes = doc["hubClassCodes"]
        if not isinstance(codes, Mapping):
            raise SchemaContractError("hubClassCodes must be an object")
        expected_codes = {name: idx for idx, name in enumerate(CANONICAL_HUB_CLASSES)}
        if set(codes.keys()) != set(expected_codes.keys()):
            raise SchemaContractError(f"hubClassCodes keys mismatch: {sorted(codes.keys())}")
        for cls_name, exp_code in expected_codes.items():
            got = codes[cls_name]
            if not _is_strict_int(got) or got != exp_code:
                raise SchemaContractError(
                    f"hubClassCodes[{cls_name!r}] must be {exp_code}, got {got!r}"
                )
    if "conduitHubClassLabels" in doc:
        labels = doc["conduitHubClassLabels"]
        if not isinstance(labels, Mapping) or set(labels.keys()) != set(CANONICAL_CONDUIT_HUB_CLASSES):
            raise SchemaContractError(
                f"conduitHubClassLabels keys must equal {sorted(CANONICAL_CONDUIT_HUB_CLASSES)}"
            )
        for cls_name, lbl in labels.items():
            if not _is_nonempty_str(lbl):
                raise SchemaContractError(f"conduitHubClassLabels[{cls_name!r}] must be a non-empty string")

    # 5. Validate edgeFlags bitmask invariants (exact keys + conflictMask=28, bit7=128, hardNeverTraverseMask=156)
    edge_flags_raw = doc["edgeFlags"]
    if not isinstance(edge_flags_raw, Mapping):
        raise SchemaContractError("edgeFlags must be a JSON object")
    ef_keys = set(edge_flags_raw.keys())
    missing_ef = sorted(_EDGE_FLAGS_REQUIRED_KEYS - ef_keys)
    if missing_ef:
        raise SchemaContractError(f"edgeFlags missing required key(s): {missing_ef}")
    extra_ef = sorted(ef_keys - _EDGE_FLAGS_REQUIRED_KEYS)
    if extra_ef:
        raise SchemaContractError(f"edgeFlags has unknown key(s): {extra_ef}")

    bits_raw = edge_flags_raw["bits"]
    if not isinstance(bits_raw, Mapping):
        raise SchemaContractError("edgeFlags.bits must be a JSON object")
    if set(bits_raw.keys()) != set(EXPECTED_EDGE_FLAG_BITS.keys()):
        raise SchemaContractError(
            f"edgeFlags.bits keys must equal {sorted(EXPECTED_EDGE_FLAG_BITS.keys())}; "
            f"found {sorted(bits_raw.keys())}"
        )
    combined_bits = 0
    for flag_name, expected_val in EXPECTED_EDGE_FLAG_BITS.items():
        val = bits_raw[flag_name]
        if not _is_strict_int(val) or val != expected_val:
            raise SchemaContractError(
                f"edgeFlags.bits[{flag_name!r}] must equal {expected_val}, got {val!r}"
            )
        if combined_bits & val:
            raise SchemaContractError(f"Overlapping bitmask value for edgeFlags.bits[{flag_name!r}]")
        combined_bits |= val
    if combined_bits != 0xFF:
        raise SchemaContractError(f"edgeFlags.bits must span bits 0..7 (0xFF), got {combined_bits:#x}")

    conflict_mask = edge_flags_raw["conflictMask"]
    if not _is_strict_int(conflict_mask) or conflict_mask != EXPECTED_CONFLICT_MASK:
        raise SchemaContractError(
            f"edgeFlags.conflictMask must equal {EXPECTED_CONFLICT_MASK}, got {conflict_mask!r}"
        )
    computed_conflict = (
        bits_raw["source_conflict"] | bits_raw["cycle_quarantined"] | bits_raw["conflict"]
    )
    if conflict_mask != computed_conflict:
        raise SchemaContractError("edgeFlags.conflictMask disagrees with conflict/quarantine bits")

    bit7_mask = edge_flags_raw["reservedBit7Mask"]
    if not _is_strict_int(bit7_mask) or bit7_mask != EXPECTED_RESERVED_BIT7_MASK:
        raise SchemaContractError(
            f"edgeFlags.reservedBit7Mask must equal {EXPECTED_RESERVED_BIT7_MASK}, got {bit7_mask!r}"
        )
    if bit7_mask != bits_raw["forbidden_reserved"]:
        raise SchemaContractError("edgeFlags.reservedBit7Mask must equal edgeFlags.bits.forbidden_reserved")

    hard_mask = edge_flags_raw["hardNeverTraverseMask"]
    if not _is_strict_int(hard_mask) or hard_mask != EXPECTED_HARD_NEVER_TRAVERSE_MASK:
        raise SchemaContractError(
            f"edgeFlags.hardNeverTraverseMask must equal {EXPECTED_HARD_NEVER_TRAVERSE_MASK}, got {hard_mask!r}"
        )
    if hard_mask != (conflict_mask | bit7_mask):
        raise SchemaContractError(
            "edgeFlags.hardNeverTraverseMask must equal conflictMask | reservedBit7Mask"
        )

    traversable_bits = bits_raw["is_link"] | bits_raw["is_strict_link"]
    if (
        (conflict_mask & traversable_bits) != 0
        or (bit7_mask & traversable_bits) != 0
        or (hard_mask & traversable_bits) != 0
    ):
        raise SchemaContractError("Never-traverse masks must be disjoint from is_link / is_strict_link")

    # 6. Validate forbiddenInternalTables & forbiddenTablePrefixes
    forb_tables_raw = doc["forbiddenInternalTables"]
    if not isinstance(forb_tables_raw, (list, tuple)) or not forb_tables_raw:
        raise SchemaContractError("forbiddenInternalTables must be a non-empty list")
    forb_list = list(forb_tables_raw)
    for tname in forb_list:
        if not isinstance(tname, str) or not _TABLE_NAME_RE.fullmatch(tname):
            raise SchemaContractError(f"Invalid forbiddenInternalTables entry {tname!r}")
    if len(set(forb_list)) != len(forb_list):
        raise SchemaContractError("forbiddenInternalTables contains duplicate entries")
    if forb_list != sorted(forb_list):
        raise SchemaContractError("forbiddenInternalTables must be sorted lexicographically")

    forb_set = set(forb_list)
    missing_forb = sorted(REQUIRED_FORBIDDEN_INTERNAL_TABLES - forb_set)
    if missing_forb:
        raise SchemaContractError(
            f"forbiddenInternalTables missing required internal table(s): {missing_forb}"
        )
    for tname in forb_list:
        if "_" in tname and tname.replace("_", "-") not in forb_set:
            raise SchemaContractError(
                f"forbiddenInternalTables has {tname!r} without hyphen counterpart {tname.replace('_', '-')!r}"
            )
        if "-" in tname and tname.replace("-", "_") not in forb_set:
            raise SchemaContractError(
                f"forbiddenInternalTables has {tname!r} without underscore counterpart {tname.replace('-', '_')!r}"
            )
    pub_overlap = sorted(forb_set & PUBLIC_PUBLISHABLE_TABLE_NAMES)
    if pub_overlap:
        raise SchemaContractError(
            f"forbiddenInternalTables overlaps public publishable table(s): {pub_overlap}"
        )

    forb_prefixes_raw = doc["forbiddenTablePrefixes"]
    if not isinstance(forb_prefixes_raw, (list, tuple)) or not forb_prefixes_raw:
        raise SchemaContractError("forbiddenTablePrefixes must be a non-empty list")
    prefixes = list(forb_prefixes_raw)
    if any(not isinstance(p, str) or not _TABLE_NAME_RE.fullmatch(p) for p in prefixes):
        raise SchemaContractError(f"Invalid forbiddenTablePrefixes entry in {prefixes!r}")
    if len(set(prefixes)) != len(prefixes) or prefixes != sorted(prefixes):
        raise SchemaContractError("forbiddenTablePrefixes must be unique and sorted")
    if "quarantine" not in prefixes:
        raise SchemaContractError("forbiddenTablePrefixes must include 'quarantine'")


@lru_cache(maxsize=1)
def load_schema_contract() -> Mapping[str, Any]:
    """Load, fail-closed validate, and cache the immutable canonical schema contract."""
    raw = parse_schema_contract_json(_read_packaged_contract_bytes())
    validate_schema_contract(raw)
    return _freeze(raw)


def _resolve_contract(contract: Mapping[str, Any] | None) -> Mapping[str, Any]:
    if contract is None:
        return load_schema_contract()
    validate_schema_contract(contract)
    return contract


def relationship_families(contract: Mapping[str, Any] | None = None) -> tuple[str, ...]:
    """Return the canonical 6 relationship family wire keys in display order."""
    doc = _resolve_contract(contract)
    return tuple(doc["relationshipFamilies"].keys())


def predicate_to_family(contract: Mapping[str, Any] | None = None) -> Mapping[str, str]:
    """Return an immutable mapping of canonical predicate -> canonical family key."""
    doc = _resolve_contract(contract)
    return MappingProxyType({pred: meta["family"] for pred, meta in doc["predicates"].items()})


def family_predicates(contract: Mapping[str, Any] | None = None) -> Mapping[str, frozenset[str]]:
    """Return an immutable mapping of canonical family key -> frozenset of canonical predicates."""
    doc = _resolve_contract(contract)
    grouped: dict[str, set[str]] = {fam: set() for fam in doc["relationshipFamilies"]}
    for pred, meta in doc["predicates"].items():
        grouped[meta["family"]].add(pred)
    return MappingProxyType({fam: frozenset(preds) for fam, preds in grouped.items()})


def predicate_temporality(contract: Mapping[str, Any] | None = None) -> Mapping[str, str]:
    """Return an immutable mapping of canonical predicate -> temporality class."""
    doc = _resolve_contract(contract)
    return MappingProxyType({pred: meta["temporality"] for pred, meta in doc["predicates"].items()})


def predicate_dossier_bucket(contract: Mapping[str, Any] | None = None) -> Mapping[str, str]:
    """Return an immutable mapping of canonical predicate -> canonical dossier bucket."""
    doc = _resolve_contract(contract)
    return MappingProxyType({pred: meta["dossierBucket"] for pred, meta in doc["predicates"].items()})


def ownership_predicate_orientation(contract: Mapping[str, Any] | None = None) -> Mapping[str, str]:
    """Return an immutable mapping of every ownership/succession predicate -> orientation."""
    doc = _resolve_contract(contract)
    return MappingProxyType(
        {
            pred: meta["ownershipOrientation"]
            for pred, meta in doc["predicates"].items()
            if meta["ownershipOrientation"] is not None
        }
    )


def scc_ownership_predicates(contract: Mapping[str, Any] | None = None) -> frozenset[str]:
    """Return the canonical set of ownership/control predicates included in Tarjan SCC quarantine."""
    doc = _resolve_contract(contract)
    return frozenset(
        pred for pred, meta in doc["predicates"].items() if meta["includeInOwnershipScc"] is True
    )


def deprecated_predicate_aliases(contract: Mapping[str, Any] | None = None) -> Mapping[str, str]:
    """Return an immutable mapping of retired predicate alias -> canonical replacement name."""
    doc = _resolve_contract(contract)
    aliases: dict[str, str] = {}
    for pred, meta in doc["predicates"].items():
        for alias in meta.get("deprecatedAliases", ()):
            aliases[alias] = pred
    return MappingProxyType(dict(sorted(aliases.items())))


def legacy_display_aliases(contract: Mapping[str, Any] | None = None) -> Mapping[str, str]:
    """Return an immutable mapping of legacy UI-only display alias -> canonical family."""
    doc = _resolve_contract(contract)
    return MappingProxyType(
        {item["name"]: item["family"] for item in doc.get("legacyDisplayAliases", ())}
    )


def hub_classes(contract: Mapping[str, Any] | None = None) -> tuple[str, ...]:
    """Return the ordered canonical hub_class vocabulary (starting with 'none')."""
    doc = _resolve_contract(contract)
    return tuple(doc["hubClasses"])


def conduit_hub_classes(contract: Mapping[str, Any] | None = None) -> tuple[str, ...]:
    """Return the ordered pass-through conduit hub classes (excluding 'none')."""
    doc = _resolve_contract(contract)
    return tuple(doc["conduitHubClasses"])


def edge_flags(contract: Mapping[str, Any] | None = None) -> Mapping[str, int]:
    """Return an immutable mapping of CSR edge flag bit constants and derived masks."""
    doc = _resolve_contract(contract)
    ef = doc["edgeFlags"]
    bits = ef["bits"]
    return MappingProxyType(
        {
            **{k: int(v) for k, v in bits.items()},
            "conflict_mask": int(ef["conflictMask"]),
            "reserved_bit7_mask": int(ef["reservedBit7Mask"]),
            "hard_never_traverse_mask": int(ef["hardNeverTraverseMask"]),
        }
    )


def forbidden_internal_tables(contract: Mapping[str, Any] | None = None) -> frozenset[str]:
    """Return the canonical union of forbidden internal table names."""
    doc = _resolve_contract(contract)
    return frozenset(doc["forbiddenInternalTables"])


def forbidden_table_prefixes(contract: Mapping[str, Any] | None = None) -> tuple[str, ...]:
    """Return the canonical forbidden internal table prefixes."""
    doc = _resolve_contract(contract)
    return tuple(doc["forbiddenTablePrefixes"])


def verify_against_guards(contract: Mapping[str, Any] | None = None) -> None:
    """Verify 100% parity between ``guards.RELATIONSHIP_TYPES`` and the schema contract.

    Raises :class:`SchemaContractError` if any predicate in ``guards.RELATIONSHIP_TYPES``
    is missing from ``contract["predicates"]`` or uses a retired holding-company alias.
    """
    from . import guards

    doc = _resolve_contract(contract)
    contract_preds = set(doc["predicates"].keys())
    guard_preds = set(guards.RELATIONSHIP_TYPES.keys())

    missing_from_contract = sorted(guard_preds - contract_preds)
    if missing_from_contract:
        raise SchemaContractError(
            f"Schema contract drift: guards.RELATIONSHIP_TYPES predicate(s) missing from contract: "
            f"{missing_from_contract}"
        )

    retired_in_guards = sorted(guard_preds & RETIRED_DISALLOWED_PREDICATES)
    if retired_in_guards:
        raise SchemaContractError(
            f"guards.RELATIONSHIP_TYPES contains retired holding predicate(s): {retired_in_guards}"
        )


def format_schema_contract_json(contract: Mapping[str, Any] | None = None) -> str:
    """Render a validated schema contract in canonical deterministic JSON format."""
    doc = _resolve_contract(contract)
    plain = _unfreeze(doc)
    plain["predicates"] = {k: plain["predicates"][k] for k in sorted(plain["predicates"])}
    plain["forbiddenInternalTables"] = sorted(plain["forbiddenInternalTables"])
    plain["forbiddenTablePrefixes"] = sorted(plain["forbiddenTablePrefixes"])
    return json.dumps(plain, indent=2, ensure_ascii=True) + "\n"


def _ts_str(value: str) -> str:
    return json.dumps(value, ensure_ascii=True)


def _ts_set_block(values: Sequence[str], *, indent: str = "  ") -> str:
    inner = "\n".join(f"{indent}{_ts_str(v)}," for v in values)
    return f"new Set([\n{inner}\n])"


def render_typescript_constants(contract: Mapping[str, Any] | None = None) -> str:
    """Render deterministic TypeScript constants from the canonical schema contract.

    Intended for offline codegen / CI drift-checking in ``spicydash`` and ``spicygov``.
    """
    doc = _resolve_contract(contract)
    families = doc["relationshipFamilies"]
    preds = doc["predicates"]
    ef = doc["edgeFlags"]
    bits = ef["bits"]
    hub_cls = tuple(doc["hubClasses"])
    conduit_cls = tuple(doc["conduitHubClasses"])
    hub_codes = doc.get("hubClassCodes", {name: idx for idx, name in enumerate(hub_cls)})
    conduit_labels = doc.get("conduitHubClassLabels", {})
    by_family = family_predicates(doc)
    orientations = ownership_predicate_orientation(doc)
    child_to_parent = sorted(p for p, o in orientations.items() if o == "child_to_parent")
    parent_to_child = sorted(p for p, o in orientations.items() if o == "parent_to_child")
    pred_to_succ = sorted(p for p, o in orientations.items() if o == "predecessor_to_successor")
    succ_to_pred = sorted(p for p, o in orientations.items() if o == "successor_to_predecessor")
    scc_preds = sorted(scc_ownership_predicates(doc))
    dep_aliases = deprecated_predicate_aliases(doc)
    legacy_aliases = legacy_display_aliases(doc)

    fam_union = "\n  | ".join(_ts_str(fid) for fid in families)
    temp_union = " | ".join(_ts_str(t) for t in sorted(VALID_TEMPORALITIES))
    orient_union = " | ".join(_ts_str(o) for o in sorted(VALID_OWNERSHIP_ORIENTATIONS))
    bucket_union = " | ".join(_ts_str(b) for b in sorted(VALID_DOSSIER_BUCKETS))
    hub_union = " | ".join(_ts_str(h) for h in hub_cls)
    conduit_union = " | ".join(_ts_str(h) for h in conduit_cls)

    lines: list[str] = [
        "// AUTO-GENERATED from spicyentities/data/schema_contract.v1.json — DO NOT EDIT BY HAND.",
        "",
        f"export const SCHEMA_CONTRACT_VERSION = {_ts_str(doc['schemaVersion'])} as const;",
        "",
        f"export type RelationshipFamily =\n  | {fam_union};",
        f"export type PredicateTemporality = {temp_union};",
        f"export type OwnershipOrientation = {orient_union};",
        f"export type DossierBucket = {bucket_union};",
        f"export type HubClass = {hub_union};",
        f"export type ConduitHubClass = {conduit_union};",
        "",
        "export interface RelationshipFamilyMeta {",
        "  readonly id: RelationshipFamily;",
        "  readonly label: string;",
        "  readonly shortLabel: string;",
        "  readonly description: string;",
        "}",
        "",
        f"export const FLAG_IS_CURRENT = {bits['is_current']} as const;",
        f"export const FLAG_ASSUMED_OPEN = {bits['assumed_open']} as const;",
        f"export const FLAG_SOURCE_CONFLICT = {bits['source_conflict']} as const;",
        f"export const FLAG_CYCLE_QUARANTINED = {bits['cycle_quarantined']} as const;",
        f"export const FLAG_CONFLICT = {bits['conflict']} as const;",
        f"export const FLAG_IS_LINK = {bits['is_link']} as const;",
        f"export const FLAG_IS_STRICT_LINK = {bits['is_strict_link']} as const;",
        f"export const FLAG_RESERVED_BIT7 = {bits['forbidden_reserved']} as const;",
        f"export const CONFLICT_MASK = {ef['conflictMask']} as const;",
        f"export const RESERVED_BIT7_MASK = {ef['reservedBit7Mask']} as const;",
        f"export const HARD_NEVER_TRAVERSE_MASK = {ef['hardNeverTraverseMask']} as const;",
        "",
        "export const HUB_CLASSES: readonly HubClass[] = [",
        *[f"  {_ts_str(h)}," for h in hub_cls],
        "] as const;",
        "",
        "export const CONDUIT_HUB_CLASSES: readonly ConduitHubClass[] = [",
        *[f"  {_ts_str(h)}," for h in conduit_cls],
        "] as const;",
        "",
        "export const CONDUIT_HUB_CLASS_CODES: Readonly<Record<ConduitHubClass, number>> = {",
        *[f"  {h}: {hub_codes[h]}," for h in conduit_cls],
        "};",
        "",
        "export const CONDUIT_HUB_CLASS_FROM_CODE: readonly (ConduitHubClass | null)[] = [",
        "  null,",
        *[f"  {_ts_str(h)}," for h in conduit_cls],
        "] as const;",
    ]

    if conduit_labels:
        lines.extend(
            [
                "",
                "export const CONDUIT_HUB_CLASS_LABELS: Readonly<Record<ConduitHubClass, string>> = {",
                *[f"  {h}: {_ts_str(conduit_labels[h])}," for h in conduit_cls],
                "};",
            ]
        )

    lines.extend(["", "export const RELATIONSHIP_FAMILIES: readonly RelationshipFamilyMeta[] = ["])
    for fid, meta in families.items():
        lines.extend(
            [
                "  {",
                f"    id: {_ts_str(fid)},",
                f"    label: {_ts_str(meta['label'])},",
                f"    shortLabel: {_ts_str(meta['shortLabel'])},",
                f"    description: {_ts_str(meta['description'])},",
                "  },",
            ]
        )
    lines.extend(
        [
            "] as const;",
            "",
            "export const RELATIONSHIP_FAMILY_IDS: ReadonlySet<RelationshipFamily> = new Set(",
            "  RELATIONSHIP_FAMILIES.map((f) => f.id)",
            ");",
            "",
            "export const RELATIONSHIP_FAMILY_PREDICATES: Readonly<Record<RelationshipFamily, ReadonlySet<string>>> = {",
        ]
    )
    for fid in families:
        members = sorted(by_family[fid])
        lines.append(f"  {fid}: new Set([")
        lines.extend(f"    {_ts_str(p)}," for p in members)
        lines.append("  ]),")
    lines.extend(
        [
            "};",
            "",
            "export const GRANTS_AND_PAYMENTS_PREDICATES: ReadonlySet<string> =",
            "  RELATIONSHIP_FAMILY_PREDICATES.grants_payments;",
            "",
            "export const PREDICATE_TEMPORALITY: Readonly<Record<string, PredicateTemporality>> = {",
            *[f"  {p}: {_ts_str(preds[p]['temporality'])}," for p in sorted(preds)],
            "};",
            "",
            "export const PREDICATE_DOSSIER_BUCKET: Readonly<Record<string, DossierBucket>> = {",
            *[f"  {p}: {_ts_str(preds[p]['dossierBucket'])}," for p in sorted(preds)],
            "};",
            "",
            "export const OWNERSHIP_PREDICATE_ORIENTATION: Readonly<Record<string, OwnershipOrientation>> = {",
            *[f"  {p}: {_ts_str(orientations[p])}," for p in sorted(orientations)],
            "};",
            "",
            f"export const OWNERSHIP_CHILD_TO_PARENT: ReadonlySet<string> = {_ts_set_block(child_to_parent)};",
            "",
            f"export const OWNERSHIP_PARENT_TO_CHILD: ReadonlySet<string> = {_ts_set_block(parent_to_child)};",
            "",
            f"export const OWNERSHIP_PREDECESSOR_TO_SUCCESSOR: ReadonlySet<string> = {_ts_set_block(pred_to_succ)};",
            "",
            f"export const OWNERSHIP_SUCCESSOR_TO_PREDECESSOR: ReadonlySet<string> = {_ts_set_block(succ_to_pred)};",
            "",
            f"export const OWNERSHIP_SCC_PREDICATES: ReadonlySet<string> = {_ts_set_block(scc_preds)};",
            "",
            "export const DEPRECATED_PREDICATE_ALIASES: Readonly<Record<string, string>> = {",
            *[f"  {alias}: {_ts_str(target)}," for alias, target in dep_aliases.items()],
            "};",
            "",
            "export const LEGACY_DISPLAY_ALIAS_FAMILIES: Readonly<Record<string, RelationshipFamily>> = {",
            *[f"  {alias}: {_ts_str(fam)}," for alias, fam in sorted(legacy_aliases.items())],
            "};",
            "",
            f"export const FORBIDDEN_INTERNAL_TABLES: ReadonlySet<string> = {_ts_set_block(doc['forbiddenInternalTables'])};",
            "",
            "export const FORBIDDEN_TABLE_PREFIXES: readonly string[] = [",
            *[f"  {_ts_str(pref)}," for pref in doc["forbiddenTablePrefixes"]],
            "] as const;",
            "",
        ]
    )
    return "\n".join(lines)


def main(argv: Sequence[str] | None = None) -> int:
    """CLI drift check and TypeScript constant preview entrypoint."""
    parser = argparse.ArgumentParser(description="Validate or render the SpicyEntities v1 schema contract.")
    parser.add_argument(
        "--check",
        action="store_true",
        help="Validate schema_contract.v1.json, deterministic formatting, and guards.RELATIONSHIP_TYPES parity.",
    )
    parser.add_argument(
        "--emit-ts",
        action="store_true",
        help="Print generated TypeScript constants to stdout.",
    )
    args = parser.parse_args(argv)
    contract = load_schema_contract()
    if args.check:
        verify_against_guards(contract)
        actual_text = _read_packaged_contract_bytes().decode("utf-8")
        expected_text = format_schema_contract_json(contract)
        if actual_text != expected_text:
            raise SchemaContractError(
                f"{SCHEMA_CONTRACT_PATH} is not canonically formatted (differs from format_schema_contract_json)"
            )
    if args.emit_ts:
        sys.stdout.write(render_typescript_constants(contract))
    return 0


__all__ = [
    "CANONICAL_CONDUIT_HUB_CLASSES",
    "CANONICAL_HUB_CLASSES",
    "CANONICAL_RELATIONSHIP_FAMILIES",
    "CANONICAL_RELATIONSHIP_FAMILY_SET",
    "EXPECTED_CONFLICT_MASK",
    "EXPECTED_EDGE_FLAG_BITS",
    "EXPECTED_HARD_NEVER_TRAVERSE_MASK",
    "EXPECTED_RESERVED_BIT7_MASK",
    "GRANTS_PAYMENTS_REQUIRED_PREDICATES",
    "PUBLIC_PUBLISHABLE_TABLE_NAMES",
    "REQUIRED_FORBIDDEN_INTERNAL_TABLES",
    "RETIRED_DISALLOWED_PREDICATES",
    "SCC_ELIGIBLE_ORIENTATIONS",
    "SCHEMA_CONTRACT_FILENAME",
    "SCHEMA_CONTRACT_PATH",
    "SCHEMA_CONTRACT_VERSION",
    "STATUTORILY_FORBIDDEN_PREDICATE_PATTERNS",
    "VALID_DOSSIER_BUCKETS",
    "VALID_INTRODUCED_IN",
    "VALID_OWNERSHIP_ORIENTATIONS",
    "VALID_TEMPORALITIES",
    "SchemaContractError",
    "conduit_hub_classes",
    "deprecated_predicate_aliases",
    "edge_flags",
    "family_predicates",
    "forbidden_internal_tables",
    "forbidden_table_prefixes",
    "format_schema_contract_json",
    "hub_classes",
    "legacy_display_aliases",
    "load_schema_contract",
    "main",
    "ownership_predicate_orientation",
    "parse_schema_contract_json",
    "predicate_dossier_bucket",
    "predicate_temporality",
    "predicate_to_family",
    "relationship_families",
    "render_typescript_constants",
    "scc_ownership_predicates",
    "validate_schema_contract",
    "verify_against_guards",
]


if __name__ == "__main__":
    raise SystemExit(main())
