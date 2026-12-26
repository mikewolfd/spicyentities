"""Declarative, versioned, host-path-free release runner for SpicyEntities.

Replaces out-of-Git ad-hoc release scripts (``v72_config.py`` / ``step2c_build_*.py`` /
``step34_export_and_verify_*.py``) with a single fail-closed, JSON/TOML-loadable
``ReleaseConfig`` contract and CLI entrypoint:

- ``python -m spicyentities.release_runner validate-config <cfg.json|cfg.toml>``
- ``python -m spicyentities.release_runner plan <cfg.json|cfg.toml>``

Security & Governance Guarantees:
1. ZERO hardcoded developer host paths (refuses developer home-directory prefixes in
   config fields and environment-resolved paths unless explicitly externalized via
   ``$ENV_VAR`` or ``--root`` substitution).
2. Fail-closed validation of all ``pinned_inputs`` (file existence, symlink refusal,
   exact 64-hex SHA-256 verification via ``hashlib.file_digest``, UTC ISO-8601 timestamps,
   and valid provenance enum).
3. Hardcoded production/GA ban on synthetic/unit-test ``ErCascade`` calibration
   (``allow_synthetic_calibration: bool = False`` — setting ``True`` in a release config
   or referencing ``tests.*`` / synthetic calibration datasets raises ``ValueError``
   fail-closed!).
4. Deterministic multi-phase execution planning matching ``connector_engine.py``'s
   ``(0,0) -> (1,0) -> (1,1) -> (2,0)`` phase partition and content-addressed
   ``phase_cache_dir`` SHA-256 keys (zero ``TemporaryDirectory`` rebuild waste on retry).
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import re
import sys
import tomllib
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from datetime import date, datetime
from pathlib import Path
from typing import Any

from spicyentities.base_snapshot import (
    MANIFEST_FILENAME as BASE_SNAPSHOT_MANIFEST_FILENAME,
    load_base_snapshot,
)
from spicyentities.connector_engine import (
    PHASE_CACHE_SCHEMA_VERSION,
    EngineOptions,
    connector_phase,
    plan_connector_phases,
    resolve_ledger_head_sha256,
    run_connectors,
    verify_phase_cache_entry,
    verify_phase_cache_external_sidecars,
)
from spicyentities.connector_spec import (
    CONNECTOR_NAME_RE,
    INPUT_PIN_PROVENANCES,
    VISUAL_REVIEW_DISPOSITIONS,
    ConnectorInputPin,
    ConnectorSpec,
    RawVisualReviewRef,
    is_hex64,
    is_safe_relative_path,
    validate_connector_registration,
)
from spicyentities.connectors import (
    ALL_CONNECTOR_CLASSES,
    JUICE_TIER0_CONNECTOR_CLASSES,
    LEGISCAN_CONNECTOR_CLASSES,
    SEED_V73_CONNECTOR_CLASSES,
    StateLobbying40Connector,
)
from spicyentities.connectors.state_lobbying_40 import GovSpotReconciliationReceipt
from spicyentities.connectors.wavec_registry import WAVEC_CONNECTOR_CLASSES
from spicyentities.er_cascade.runner import (
    CascadeConfig,
    ErCascadeConnector,
    is_synthetic_calibration_source,
    load_verified_calibration_artifact,
    validate_calibration_provenance,
)

RELEASE_CONFIG_SCHEMA_VERSION = "spicyentities.release_config.v1"

DEFAULT_GA_GATES: tuple[str, ...] = (
    "docspec_odcs_guards_zero_violations",
    "ddk_project_check",
    "challenge_zero_regressions",
    "spine_brake_continuity",
    "precision_gate_people_and_org",
    "privacy_and_statutory_wall_audit",
    "publication_v2_64mib_shards",
    "csr_graph_and_family_shards",
    "duckdb_iceberg_v2_parity",
    "r2_publish_dry_run",
)

_HOST_HOME_PREFIXES: tuple[str, ...] = (
    "/" + "Users/",
    "/" + "home/",
    "C:\\" + "Users\\",
)
_ENV_TOKEN_RE = re.compile(r"\$\{([A-Z0-9_]+)\}")
_ISO_DATE_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")
_RELEASE_ID_RE = re.compile(r"^[a-z0-9][a-z0-9._-]{1,63}$")
_RESERVED_ER_CASCADE_OPTION_KEYS: frozenset[str] = frozenset(
    {
        "allow_synthetic_calibration",
        "require_calibration_provenance",
        "calibration_artifact",
        "calibration_artifact_pin",
        "calibration_source",
        "config",
        "auto_load_max_cards",
    }
)


def _require_str(value: Any, *, field_name: str) -> str:
    if not isinstance(value, str):
        raise ReleaseConfigError(
            f"{field_name} must be a string, got {type(value).__name__} ({value!r})"
        )
    return value


def _require_optional_str(value: Any, *, field_name: str) -> str | None:
    if value is None:
        return None
    return _require_str(value, field_name=field_name)


def _require_int_not_bool(value: Any, *, field_name: str) -> int:
    if isinstance(value, bool) or not isinstance(value, int):
        raise ReleaseConfigError(
            f"{field_name} must be an integer (not bool), got {type(value).__name__} ({value!r})"
        )
    return value


def _require_float_not_bool(value: Any, *, field_name: str) -> float:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise ReleaseConfigError(
            f"{field_name} must be a number (not bool), got {type(value).__name__} ({value!r})"
        )
    return float(value)


def _reject_host_paths_recursive(value: Any, *, field_name: str) -> None:
    """Recursively reject hardcoded developer host paths inside nested dicts/lists/tuples."""
    if isinstance(value, str):
        _reject_host_path(value, field_name=field_name)
    elif isinstance(value, Mapping):
        for k, v in value.items():
            if isinstance(k, str):
                _reject_host_path(k, field_name=f"{field_name}.<key>")
            _reject_host_paths_recursive(v, field_name=f"{field_name}.{k}")
    elif isinstance(value, (list, tuple, set, frozenset)):
        for idx, item in enumerate(value):
            _reject_host_paths_recursive(item, field_name=f"{field_name}[{idx}]")


class ReleaseConfigError(ValueError):
    """Raised fail-closed when a declarative release config or its pinned inputs are invalid."""


def _build_connector_registry() -> dict[str, type[ConnectorSpec]]:
    """Return canonical connector-name -> ConnectorSpec class map across all waves."""
    registry: dict[str, type[ConnectorSpec]] = {}
    for cls in (
        *ALL_CONNECTOR_CLASSES,
        *JUICE_TIER0_CONNECTOR_CLASSES,
        *LEGISCAN_CONNECTOR_CLASSES,
        *WAVEC_CONNECTOR_CLASSES,
        *SEED_V73_CONNECTOR_CLASSES,
    ):
        inst = cls()
        registry[inst.name] = cls
    return registry


CONNECTOR_CLASS_REGISTRY: Mapping[str, type[ConnectorSpec]] = _build_connector_registry()


def _reject_host_path(raw: str, *, field_name: str) -> None:
    """Refuse hardcoded developer home-directory paths in declarative release configs."""
    for prefix in _HOST_HOME_PREFIXES:
        if prefix in raw:
            raise ReleaseConfigError(
                f"{field_name}: hardcoded host path ({prefix!r}) is forbidden in declarative "
                f"release configs (use relative paths or ${{ENV_VAR}} placeholders): {raw!r}"
            )


def _reject_symlinks_on_path(path: Path, *, field_name: str, must_exist: bool) -> Path:
    """Refuse symlinks on the target path or any existing ancestor component within it."""
    if path.is_symlink():
        raise ReleaseConfigError(f"{field_name}: symbolic link refused: {path}")
    # Inspect existing path components up from path without tripping macOS /var
    # or /tmp system-root symlinks.
    system_symlink_roots = frozenset({Path("/var"), Path("/tmp"), Path("/etc")})
    probe = path
    checked: list[Path] = []
    while True:
        checked.append(probe)
        parent = probe.parent
        if parent == probe:
            break
        probe = parent
    for candidate in reversed(checked):
        if candidate in system_symlink_roots:
            continue
        if candidate.is_symlink():
            raise ReleaseConfigError(
                f"{field_name}: symbolic link component refused at {candidate} (in {path})"
            )
    if must_exist and not path.exists():
        raise ReleaseConfigError(f"{field_name}: required path does not exist: {path}")
    return path


def _expand_path_template(
    raw: str,
    *,
    field_name: str,
    base_dir: Path,
    env: Mapping[str, str],
    reject_raw_host_paths: bool = True,
) -> Path:
    """Expand ``${ENV_VAR}`` placeholders and resolve relative paths against ``base_dir``."""
    if not isinstance(raw, str) or not raw.strip():
        raise ReleaseConfigError(f"{field_name} must be a non-empty path string")
    if "\x00" in raw:
        raise ReleaseConfigError(f"{field_name} contains NUL byte")
    if reject_raw_host_paths:
        _reject_host_path(raw, field_name=field_name)

    def _sub(match: re.Match[str]) -> str:
        var_name = match.group(1)
        val = env.get(var_name)
        if val is None or not val.strip():
            raise ReleaseConfigError(
                f"{field_name}: required environment variable ${{{var_name}}} is unset or empty"
            )
        return val

    expanded = _ENV_TOKEN_RE.sub(_sub, raw.strip())
    candidate = Path(expanded)
    if not candidate.is_absolute():
        candidate = base_dir / candidate
    return candidate


def _verify_file_pin_strict(
    pin: ConnectorInputPin,
    *,
    label: str,
) -> tuple[str, int]:
    """Fail-closed verification of a pinned file: symlink refusal + exact SHA-256 via ``file_digest``."""
    if not isinstance(pin.system, str) or not pin.system.strip():
        raise ReleaseConfigError(f"{label}: system must be a non-empty string")
    if pin.provenance not in INPUT_PIN_PROVENANCES:
        raise ReleaseConfigError(
            f"{label}: invalid provenance {pin.provenance!r}; "
            f"expected one of {sorted(INPUT_PIN_PROVENANCES)}"
        )
    if not is_hex64(pin.sha256):
        raise ReleaseConfigError(
            f"{label}: sha256 must be 64 lowercase hex chars, got {pin.sha256!r}"
        )
    if not isinstance(pin.scope, str) or not pin.scope.strip():
        raise ReleaseConfigError(f"{label}: scope must be a non-empty string")
    if not isinstance(pin.observed_at, str) or not pin.observed_at.strip():
        raise ReleaseConfigError(f"{label}: observed_at must be an ISO-8601 UTC timestamp")
    try:
        parsed_ts = datetime.fromisoformat(pin.observed_at.replace("Z", "+00:00"))
    except ValueError as exc:
        raise ReleaseConfigError(
            f"{label}: malformed observed_at timestamp {pin.observed_at!r}"
        ) from exc
    if parsed_ts.tzinfo is None:
        raise ReleaseConfigError(
            f"{label}: observed_at {pin.observed_at!r} must include explicit UTC timezone"
        )

    pin_path = Path(pin.path)
    _reject_symlinks_on_path(pin_path, field_name=label, must_exist=True)
    if not pin_path.is_file():
        raise ReleaseConfigError(f"{label}: pinned path is not a regular file: {pin_path}")
    byte_size = pin_path.stat().st_size
    with pin_path.open("rb") as fh:
        actual_sha = hashlib.file_digest(fh, "sha256").hexdigest()
    if actual_sha != pin.sha256:
        raise ReleaseConfigError(
            f"{label}: SHA-256 mismatch for {pin_path} "
            f"(expected {pin.sha256}, got {actual_sha})"
        )
    return actual_sha, int(byte_size)


@dataclass(frozen=True, slots=True)
class PinnedInputConfig:
    """Declarative digest-pinned input artifact entry inside ``ReleaseConfig``."""

    system: str
    path: str
    sha256: str
    provenance: str = "retained"
    observed_at: str = "2026-12-24T00:00:00Z"
    scope: str = "ga-release"
    source_url: str | None = None

    def __post_init__(self) -> None:
        if not isinstance(self.system, str) or not self.system.strip():
            raise ReleaseConfigError("PinnedInputConfig.system must be a non-empty string")
        if not isinstance(self.path, str) or not self.path.strip():
            raise ReleaseConfigError(
                f"PinnedInputConfig({self.system!r}).path must be a non-empty string"
            )
        _reject_host_path(self.path, field_name=f"pinned_inputs[{self.system!r}].path")
        if not is_hex64(self.sha256):
            raise ReleaseConfigError(
                f"PinnedInputConfig({self.system!r}).sha256 must be 64 lowercase hex chars"
            )
        if self.provenance not in INPUT_PIN_PROVENANCES:
            raise ReleaseConfigError(
                f"PinnedInputConfig({self.system!r}).provenance {self.provenance!r} "
                f"not in {sorted(INPUT_PIN_PROVENANCES)}"
            )
        if not isinstance(self.scope, str) or not self.scope.strip():
            raise ReleaseConfigError(
                f"PinnedInputConfig({self.system!r}).scope must be a non-empty string"
            )
        if not isinstance(self.observed_at, str) or not self.observed_at.strip():
            raise ReleaseConfigError(
                f"PinnedInputConfig({self.system!r}).observed_at must be an ISO-8601 UTC string"
            )
        try:
            parsed = datetime.fromisoformat(self.observed_at.replace("Z", "+00:00"))
        except ValueError as exc:
            raise ReleaseConfigError(
                f"PinnedInputConfig({self.system!r}).observed_at malformed: {self.observed_at!r}"
            ) from exc
        if parsed.tzinfo is None:
            raise ReleaseConfigError(
                f"PinnedInputConfig({self.system!r}).observed_at must include UTC timezone"
            )
        if self.source_url is not None:
            if not isinstance(self.source_url, str) or not self.source_url.strip():
                raise ReleaseConfigError(
                    f"PinnedInputConfig({self.system!r}).source_url must be a non-empty string or None"
                )
            _reject_host_path(
                self.source_url, field_name=f"pinned_inputs[{self.system!r}].source_url"
            )

    def to_connector_pin(self, *, base_dir: Path, env: Mapping[str, str]) -> ConnectorInputPin:
        resolved_path = _expand_path_template(
            self.path,
            field_name=f"pinned_inputs[{self.system!r}].path",
            base_dir=base_dir,
            env=env,
        )
        return ConnectorInputPin(
            system=self.system,
            provenance=self.provenance,
            path=resolved_path,
            sha256=self.sha256,
            observed_at=self.observed_at,
            scope=self.scope,
            source_url=self.source_url,
        )


@dataclass(frozen=True, slots=True)
class ErCascadeReleaseConfig:
    """Production/GA calibration provenance block for ``er-cascade`` inside ``ReleaseConfig``."""

    calibration_artifact_path: str
    calibration_artifact_sha256: str
    calibration_source: str
    emit_mode: str = "review_queue"
    max_ece: float = 0.03
    auto_load_max_cards: int = 250_000

    def __post_init__(self) -> None:
        if (
            not isinstance(self.calibration_artifact_path, str)
            or not self.calibration_artifact_path.strip()
        ):
            raise ReleaseConfigError(
                "er_cascade.calibration_artifact_path must be a non-empty path string"
            )
        _reject_host_path(
            self.calibration_artifact_path,
            field_name="er_cascade.calibration_artifact_path",
        )
        if not is_hex64(self.calibration_artifact_sha256):
            raise ReleaseConfigError(
                "er_cascade.calibration_artifact_sha256 must be 64 lowercase hex chars"
            )
        if not isinstance(self.calibration_source, str) or not self.calibration_source.strip():
            raise ReleaseConfigError(
                "er_cascade.calibration_source must be a non-empty string"
            )
        if is_synthetic_calibration_source(self.calibration_source):
            raise ReleaseConfigError(
                "GA release config refuses synthetic or unit-test er_cascade.calibration_source "
                f"{self.calibration_source!r} (allow_synthetic_calibration is hardcoded False)."
            )
        if is_synthetic_calibration_source(Path(self.calibration_artifact_path).name):
            raise ReleaseConfigError(
                "GA release config refuses synthetic or unit-test er_cascade calibration artifact "
                f"filename {self.calibration_artifact_path!r}."
            )
        if self.emit_mode not in ("review_queue", "judgement"):
            raise ReleaseConfigError(
                f"er_cascade.emit_mode must be 'review_queue' or 'judgement', got {self.emit_mode!r}"
            )
        if isinstance(self.max_ece, bool) or not isinstance(self.max_ece, (int, float)):
            raise ReleaseConfigError("er_cascade.max_ece must be a finite float")
        if not (0.0 <= float(self.max_ece) <= 0.03):
            raise ReleaseConfigError(
                f"er_cascade.max_ece must be within [0.0, 0.03], got {self.max_ece!r}"
            )
        if (
            isinstance(self.auto_load_max_cards, bool)
            or not isinstance(self.auto_load_max_cards, int)
            or self.auto_load_max_cards <= 0
        ):
            raise ReleaseConfigError("er_cascade.auto_load_max_cards must be a positive int")


@dataclass(frozen=True, slots=True)
class ConnectorEntryConfig:
    """Declarative entry naming one connector and its optional visual-review override."""

    name: str
    options: Mapping[str, Any] = field(default_factory=dict)
    raw_visual_review_ref: RawVisualReviewRef | None = None

    def __post_init__(self) -> None:
        if not isinstance(self.name, str) or not CONNECTOR_NAME_RE.fullmatch(self.name):
            raise ReleaseConfigError(
                f"ConnectorEntryConfig.name {self.name!r} violates {CONNECTOR_NAME_RE.pattern}"
            )
        if not isinstance(self.options, Mapping):
            raise ReleaseConfigError(
                f"ConnectorEntryConfig({self.name!r}).options must be a mapping"
            )
        for key, val in self.options.items():
            if not isinstance(key, str) or not key.strip():
                raise ReleaseConfigError(
                    f"connectors[{self.name!r}].options keys must be non-empty strings"
                )
            _reject_host_paths_recursive(
                val, field_name=f"connectors[{self.name!r}].options.{key}"
            )
        if self.name == "er-cascade":
            forbidden = sorted(set(self.options.keys()) & _RESERVED_ER_CASCADE_OPTION_KEYS)
            if forbidden:
                raise ReleaseConfigError(
                    "connectors['er-cascade'].options cannot set reserved calibration/config "
                    f"field(s) {forbidden}; configure them via the top-level 'er_cascade' block."
                )
        if self.raw_visual_review_ref is not None and not isinstance(
            self.raw_visual_review_ref, RawVisualReviewRef
        ):
            raise ReleaseConfigError(
                f"ConnectorEntryConfig({self.name!r}).raw_visual_review_ref must be RawVisualReviewRef"
            )


@dataclass(frozen=True, slots=True)
class ReleaseConfig:
    """Declarative, host-path-free release configuration (JSON/TOML-loadable).

    ``allow_synthetic_calibration`` is ALWAYS ``False`` in production/GA release configs
    (attempting to set ``True`` fails closed with ``ReleaseConfigError`` / ``ValueError``).
    """

    release_id: str
    as_of: date
    base_snapshot_dir: str
    output_dir: str
    connectors: tuple[ConnectorEntryConfig, ...]
    pinned_inputs: Mapping[str, Mapping[str, PinnedInputConfig]]
    phase_cache_dir: str | None = None
    ledger_path: str | None = None
    base_lock_sha256: str | None = None
    two_phase: bool = True
    include_enclave_sources: bool = False
    allow_tier2_mint: bool = True
    run_precision_gate: bool = True
    run_phase2_reconciliation: bool = False
    ga_gates: tuple[str, ...] = DEFAULT_GA_GATES
    er_cascade: ErCascadeReleaseConfig | None = None
    allow_synthetic_calibration: bool = False
    schema_version: str = RELEASE_CONFIG_SCHEMA_VERSION

    def __post_init__(self) -> None:
        if self.schema_version != RELEASE_CONFIG_SCHEMA_VERSION:
            raise ReleaseConfigError(
                f"Unsupported ReleaseConfig schema_version {self.schema_version!r}; "
                f"expected {RELEASE_CONFIG_SCHEMA_VERSION!r}"
            )
        if not isinstance(self.release_id, str) or not _RELEASE_ID_RE.fullmatch(self.release_id):
            raise ReleaseConfigError(
                f"ReleaseConfig.release_id {self.release_id!r} must match {_RELEASE_ID_RE.pattern}"
            )
        if not isinstance(self.as_of, date) or isinstance(self.as_of, datetime):
            raise ReleaseConfigError(
                f"ReleaseConfig.as_of must be a datetime.date (not datetime), got {self.as_of!r}"
            )
        for pfield in ("base_snapshot_dir", "output_dir"):
            val = getattr(self, pfield)
            if not isinstance(val, str) or not val.strip():
                raise ReleaseConfigError(f"ReleaseConfig.{pfield} must be a non-empty path string")
            _reject_host_path(val, field_name=pfield)
        for opt_pfield in ("phase_cache_dir", "ledger_path"):
            val = getattr(self, opt_pfield)
            if val is not None:
                if not isinstance(val, str) or not val.strip():
                    raise ReleaseConfigError(
                        f"ReleaseConfig.{opt_pfield} must be a non-empty path string or None"
                    )
                _reject_host_path(val, field_name=opt_pfield)
        if self.base_lock_sha256 is not None and not is_hex64(self.base_lock_sha256):
            raise ReleaseConfigError(
                f"ReleaseConfig.base_lock_sha256 must be 64 lowercase hex chars, "
                f"got {self.base_lock_sha256!r}"
            )
        for flag_name in (
            "two_phase",
            "include_enclave_sources",
            "allow_tier2_mint",
            "run_precision_gate",
            "run_phase2_reconciliation",
            "allow_synthetic_calibration",
        ):
            if not isinstance(getattr(self, flag_name), bool):
                raise ReleaseConfigError(
                    f"ReleaseConfig.{flag_name} must be a bool, "
                    f"got {type(getattr(self, flag_name)).__name__}"
                )
        # Hardcoded fail-closed GA ban on synthetic calibration!
        if self.allow_synthetic_calibration is not False:
            raise ReleaseConfigError(
                "ReleaseConfig.allow_synthetic_calibration is hardcoded False in production/GA "
                "releases; synthetic unit-test calibration datasets are strictly forbidden."
            )
        if not isinstance(self.connectors, tuple):
            raise ReleaseConfigError("ReleaseConfig.connectors must be a tuple")
        seen_names: set[str] = set()
        for entry in self.connectors:
            if not isinstance(entry, ConnectorEntryConfig):
                raise ReleaseConfigError(
                    f"ReleaseConfig.connectors entry must be ConnectorEntryConfig, "
                    f"got {type(entry).__name__}"
                )
            if entry.name in seen_names:
                raise ReleaseConfigError(f"Duplicate connector name in ReleaseConfig: {entry.name!r}")
            seen_names.add(entry.name)
            if entry.name == "er-cascade" and self.er_cascade is None:
                raise ReleaseConfigError(
                    "ReleaseConfig includes 'er-cascade' connector without required "
                    "non-synthetic 'er_cascade' calibration configuration."
                )
        if not isinstance(self.pinned_inputs, Mapping):
            raise ReleaseConfigError("ReleaseConfig.pinned_inputs must be a mapping")
        for cname, cmap in self.pinned_inputs.items():
            if not isinstance(cname, str) or not cname.strip():
                raise ReleaseConfigError(f"Invalid pinned_inputs connector key: {cname!r}")
            if not isinstance(cmap, Mapping):
                raise ReleaseConfigError(
                    f"pinned_inputs[{cname!r}] must be a mapping of pin_key -> PinnedInputConfig"
                )
            for pkey, pin_cfg in cmap.items():
                if not isinstance(pkey, str) or not pkey.strip():
                    raise ReleaseConfigError(f"Invalid pin key under pinned_inputs[{cname!r}]: {pkey!r}")
                if not isinstance(pin_cfg, PinnedInputConfig):
                    raise ReleaseConfigError(
                        f"pinned_inputs[{cname!r}][{pkey!r}] must be PinnedInputConfig"
                    )
        if not isinstance(self.ga_gates, tuple) or not self.ga_gates:
            raise ReleaseConfigError("ReleaseConfig.ga_gates must be a non-empty tuple of gate names")
        unknown_gates = sorted(set(self.ga_gates) - set(DEFAULT_GA_GATES))
        if unknown_gates:
            raise ReleaseConfigError(f"Unknown GA gate(s) in ReleaseConfig.ga_gates: {unknown_gates}")

    def connector_names(self) -> tuple[str, ...]:
        return tuple(c.name for c in self.connectors)


def _parse_visual_review_ref(raw: Mapping[str, Any], *, label: str) -> RawVisualReviewRef:
    if not isinstance(raw, Mapping):
        raise ReleaseConfigError(f"{label}: raw_visual_review_ref must be an object")
    required = (
        "ticket_id",
        "review_doc_path",
        "original_path",
        "original_sha256",
        "locator_or_page",
        "viewed_image_path",
        "sample_limits",
        "disposition",
    )
    missing = [k for k in required if k not in raw]
    if missing:
        raise ReleaseConfigError(f"{label}: raw_visual_review_ref missing keys: {missing}")
    for key in required:
        val = raw[key]
        if not isinstance(val, str) or not val.strip():
            raise ReleaseConfigError(f"{label}: raw_visual_review_ref.{key} must be non-empty")
        _reject_host_path(val, field_name=f"{label}.raw_visual_review_ref.{key}")
    if not is_hex64(raw["original_sha256"]):
        raise ReleaseConfigError(f"{label}: raw_visual_review_ref.original_sha256 must be 64-hex")
    if not is_safe_relative_path(raw["review_doc_path"]):
        raise ReleaseConfigError(
            f"{label}: raw_visual_review_ref.review_doc_path must be a safe relative path"
        )
    if raw["disposition"] not in VISUAL_REVIEW_DISPOSITIONS:
        raise ReleaseConfigError(
            f"{label}: raw_visual_review_ref.disposition {raw['disposition']!r} invalid"
        )
    return RawVisualReviewRef(
        ticket_id=str(raw["ticket_id"]),
        review_doc_path=str(raw["review_doc_path"]),
        original_path=str(raw["original_path"]),
        original_sha256=str(raw["original_sha256"]),
        locator_or_page=str(raw["locator_or_page"]),
        viewed_image_path=str(raw["viewed_image_path"]),
        sample_limits=str(raw["sample_limits"]),
        disposition=raw["disposition"],
    )


def _parse_as_of_date(raw: Any) -> date:
    if isinstance(raw, date) and not isinstance(raw, datetime):
        return raw
    if isinstance(raw, str) and _ISO_DATE_RE.fullmatch(raw.strip()):
        return date.fromisoformat(raw.strip())
    raise ReleaseConfigError(
        f"ReleaseConfig.as_of must be an exact YYYY-MM-DD ISO date, got {raw!r}"
    )


def parse_release_config(doc: Mapping[str, Any]) -> ReleaseConfig:
    """Parse a JSON/TOML dictionary into a validated ``ReleaseConfig`` fail-closed."""
    if not isinstance(doc, Mapping):
        raise ReleaseConfigError("ReleaseConfig root document must be an object/table")

    # Explicit fail-closed rejection if someone tries to pass allow_synthetic_calibration=True!
    raw_allow_synth = doc.get("allow_synthetic_calibration", False)
    if not isinstance(raw_allow_synth, bool):
        raise ReleaseConfigError(
            "ReleaseConfig.allow_synthetic_calibration must be a bool (and strictly False)"
        )
    if raw_allow_synth is not False:
        raise ReleaseConfigError(
            "ReleaseConfig.allow_synthetic_calibration=True is forbidden in production/GA configs."
        )

    required_top = ("release_id", "as_of", "base_snapshot_dir", "output_dir", "connectors")
    missing_top = [k for k in required_top if k not in doc]
    if missing_top:
        raise ReleaseConfigError(f"ReleaseConfig missing required field(s): {missing_top}")

    raw_connectors = doc["connectors"]
    if not isinstance(raw_connectors, list):
        raise ReleaseConfigError("ReleaseConfig.connectors must be a list")
    parsed_connectors: list[ConnectorEntryConfig] = []
    for idx, item in enumerate(raw_connectors):
        if isinstance(item, str):
            parsed_connectors.append(ConnectorEntryConfig(name=item))
        elif isinstance(item, Mapping):
            cname = item.get("name")
            if not isinstance(cname, str) or not cname.strip():
                raise ReleaseConfigError(f"connectors[{idx}].name must be a non-empty string")
            vref_raw = item.get("raw_visual_review_ref")
            vref = (
                _parse_visual_review_ref(vref_raw, label=f"connectors[{cname!r}]")
                if vref_raw is not None
                else None
            )
            opts = item.get("options", {})
            if not isinstance(opts, Mapping):
                raise ReleaseConfigError(f"connectors[{cname!r}].options must be an object")
            parsed_connectors.append(
                ConnectorEntryConfig(name=cname, options=dict(opts), raw_visual_review_ref=vref)
            )
        else:
            raise ReleaseConfigError(
                f"connectors[{idx}] must be a connector name string or object, got {type(item).__name__}"
            )

    raw_pins = doc.get("pinned_inputs", {})
    if not isinstance(raw_pins, Mapping):
        raise ReleaseConfigError("ReleaseConfig.pinned_inputs must be an object/table")
    release_id_str = _require_str(doc["release_id"], field_name="release_id")
    parsed_pins: dict[str, dict[str, PinnedInputConfig]] = {}
    for cname, cmap in raw_pins.items():
        cname_str = _require_str(cname, field_name="pinned_inputs.<connector>")
        if not isinstance(cmap, Mapping):
            raise ReleaseConfigError(f"pinned_inputs[{cname_str!r}] must be an object/table")
        inner: dict[str, PinnedInputConfig] = {}
        for pkey, pdoc in cmap.items():
            pkey_str = _require_str(pkey, field_name=f"pinned_inputs[{cname_str!r}].<key>")
            if not isinstance(pdoc, Mapping):
                raise ReleaseConfigError(
                    f"pinned_inputs[{cname_str!r}][{pkey_str!r}] must be an object/table"
                )
            for req_pin_k in ("system", "path", "sha256"):
                if req_pin_k not in pdoc:
                    raise ReleaseConfigError(
                        f"pinned_inputs[{cname_str!r}][{pkey_str!r}] missing required field {req_pin_k!r}"
                    )
            pin_prefix = f"pinned_inputs[{cname_str!r}][{pkey_str!r}]"
            inner[pkey_str] = PinnedInputConfig(
                system=_require_str(pdoc["system"], field_name=f"{pin_prefix}.system"),
                path=_require_str(pdoc["path"], field_name=f"{pin_prefix}.path"),
                sha256=_require_str(pdoc["sha256"], field_name=f"{pin_prefix}.sha256"),
                provenance=_require_str(
                    pdoc.get("provenance", "retained"),
                    field_name=f"{pin_prefix}.provenance",
                ),
                observed_at=_require_str(
                    pdoc.get("observed_at", "2026-12-24T00:00:00Z"),
                    field_name=f"{pin_prefix}.observed_at",
                ),
                scope=_require_str(
                    pdoc.get("scope", release_id_str),
                    field_name=f"{pin_prefix}.scope",
                ),
                source_url=_require_optional_str(
                    pdoc.get("source_url"),
                    field_name=f"{pin_prefix}.source_url",
                ),
            )
        parsed_pins[cname_str] = inner

    raw_er = doc.get("er_cascade")
    parsed_er: ErCascadeReleaseConfig | None = None
    if raw_er is not None:
        if not isinstance(raw_er, Mapping):
            raise ReleaseConfigError("ReleaseConfig.er_cascade must be an object/table")
        raw_er_allow_synth = raw_er.get("allow_synthetic_calibration", False)
        if not isinstance(raw_er_allow_synth, bool) or raw_er_allow_synth is not False:
            raise ReleaseConfigError(
                "er_cascade.allow_synthetic_calibration must be False in production/GA configs."
            )
        for req_er_k in (
            "calibration_artifact_path",
            "calibration_artifact_sha256",
            "calibration_source",
        ):
            if req_er_k not in raw_er:
                raise ReleaseConfigError(f"er_cascade missing required field {req_er_k!r}")
        parsed_er = ErCascadeReleaseConfig(
            calibration_artifact_path=_require_str(
                raw_er["calibration_artifact_path"],
                field_name="er_cascade.calibration_artifact_path",
            ),
            calibration_artifact_sha256=_require_str(
                raw_er["calibration_artifact_sha256"],
                field_name="er_cascade.calibration_artifact_sha256",
            ),
            calibration_source=_require_str(
                raw_er["calibration_source"],
                field_name="er_cascade.calibration_source",
            ),
            emit_mode=_require_str(
                raw_er.get("emit_mode", "review_queue"),
                field_name="er_cascade.emit_mode",
            ),
            max_ece=_require_float_not_bool(
                raw_er.get("max_ece", 0.03),
                field_name="er_cascade.max_ece",
            ),
            auto_load_max_cards=_require_int_not_bool(
                raw_er.get("auto_load_max_cards", 250_000),
                field_name="er_cascade.auto_load_max_cards",
            ),
        )

    raw_gates = doc.get("ga_gates", list(DEFAULT_GA_GATES))
    if not isinstance(raw_gates, (list, tuple)) or not all(isinstance(g, str) for g in raw_gates):
        raise ReleaseConfigError("ReleaseConfig.ga_gates must be a list of gate name strings")

    return ReleaseConfig(
        release_id=release_id_str,
        as_of=_parse_as_of_date(doc["as_of"]),
        base_snapshot_dir=_require_str(doc["base_snapshot_dir"], field_name="base_snapshot_dir"),
        output_dir=_require_str(doc["output_dir"], field_name="output_dir"),
        connectors=tuple(parsed_connectors),
        pinned_inputs=parsed_pins,
        phase_cache_dir=_require_optional_str(
            doc.get("phase_cache_dir"), field_name="phase_cache_dir"
        ),
        ledger_path=_require_optional_str(doc.get("ledger_path"), field_name="ledger_path"),
        base_lock_sha256=_require_optional_str(
            doc.get("base_lock_sha256"), field_name="base_lock_sha256"
        ),
        two_phase=doc.get("two_phase", True),
        include_enclave_sources=doc.get("include_enclave_sources", False),
        allow_tier2_mint=doc.get("allow_tier2_mint", True),
        run_precision_gate=doc.get("run_precision_gate", True),
        run_phase2_reconciliation=doc.get("run_phase2_reconciliation", False),
        ga_gates=tuple(raw_gates),
        er_cascade=parsed_er,
        allow_synthetic_calibration=False,
        schema_version=_require_str(
            doc.get("schema_version", RELEASE_CONFIG_SCHEMA_VERSION),
            field_name="schema_version",
        ),
    )


def load_release_config(config_path: Path) -> ReleaseConfig:
    """Load and parse a JSON or TOML ``ReleaseConfig`` file fail-closed (refusing symlinks)."""
    cfg_path = Path(config_path)
    _reject_symlinks_on_path(cfg_path, field_name="config_path", must_exist=True)
    if not cfg_path.is_file():
        raise ReleaseConfigError(f"Release config is not a regular file: {cfg_path}")

    suffix = cfg_path.suffix.lower()
    raw_bytes = cfg_path.read_bytes()
    try:
        if suffix == ".json":
            doc = json.loads(raw_bytes.decode("utf-8"))
        elif suffix == ".toml":
            doc = tomllib.loads(raw_bytes.decode("utf-8"))
        else:
            raise ReleaseConfigError(
                f"Unsupported release config extension {suffix!r}; expected '.json' or '.toml'"
            )
    except (UnicodeDecodeError, json.JSONDecodeError, tomllib.TOMLDecodeError) as exc:
        raise ReleaseConfigError(f"Failed to parse release config {cfg_path}: {exc}") from exc

    return parse_release_config(doc)


def instantiate_connectors(
    config: ReleaseConfig,
    *,
    base_dir: Path,
    env: Mapping[str, str],
    connector_registry: Mapping[str, type[ConnectorSpec]] | None = None,
) -> tuple[ConnectorSpec, ...]:
    """Instantiate declarative connectors from ``config`` with fail-closed calibration validation."""
    reg = CONNECTOR_CLASS_REGISTRY if connector_registry is None else connector_registry
    instances: list[ConnectorSpec] = []
    for entry in config.connectors:
        cls = reg.get(entry.name)
        if cls is None:
            raise ReleaseConfigError(
                f"Unknown connector {entry.name!r}; not registered in release_runner"
            )
        kwargs: dict[str, Any] = dict(entry.options)
        if entry.raw_visual_review_ref is not None:
            kwargs["raw_visual_review_ref"] = entry.raw_visual_review_ref

        for dir_opt_name in ("ring2_export_dir", "attribution_export_dir"):
            if dir_opt_name in kwargs and kwargs[dir_opt_name] is not None:
                raw_dir = kwargs[dir_opt_name]
                if not isinstance(raw_dir, str):
                    raise ReleaseConfigError(
                        f"connectors[{entry.name!r}].options.{dir_opt_name} must be a path string or None"
                    )
                expanded_dir = _expand_path_template(
                    raw_dir,
                    field_name=f"connectors[{entry.name!r}].options.{dir_opt_name}",
                    base_dir=base_dir,
                    env=env,
                )
                _reject_symlinks_on_path(
                    expanded_dir,
                    field_name=f"connectors[{entry.name!r}].options.{dir_opt_name}",
                    must_exist=False,
                )
                kwargs[dir_opt_name] = expanded_dir

        if entry.name == "state_lobbying_40" or cls is StateLobbying40Connector:
            if "mirror_pin_keys" in kwargs and kwargs["mirror_pin_keys"] is not None:
                raw_mpk = kwargs["mirror_pin_keys"]
                if (
                    isinstance(raw_mpk, (str, bytes))
                    or not isinstance(raw_mpk, (list, tuple, set, frozenset))
                    or not all(isinstance(k, str) and k.strip() and k == k.strip() for k in raw_mpk)
                ):
                    raise ReleaseConfigError(
                        f"connectors[{entry.name!r}].options.mirror_pin_keys must be a list of non-empty trimmed strings"
                    )
                kwargs["mirror_pin_keys"] = frozenset(raw_mpk)
            if "mirror_flags_by_sha256" in kwargs and kwargs["mirror_flags_by_sha256"] is not None:
                raw_mflags = kwargs["mirror_flags_by_sha256"]
                if not isinstance(raw_mflags, Mapping) or not all(
                    isinstance(k, str) and k.strip() and k == k.strip() and isinstance(v, bool)
                    for k, v in raw_mflags.items()
                ):
                    raise ReleaseConfigError(
                        f"connectors[{entry.name!r}].options.mirror_flags_by_sha256 must be a mapping of str -> bool"
                    )
                kwargs["mirror_flags_by_sha256"] = dict(raw_mflags)
            if (
                "mirror_reconciliation_receipts" in kwargs
                and kwargs["mirror_reconciliation_receipts"] is not None
            ):
                raw_mrec = kwargs["mirror_reconciliation_receipts"]
                if not isinstance(raw_mrec, Mapping):
                    raise ReleaseConfigError(
                        f"connectors[{entry.name!r}].options.mirror_reconciliation_receipts "
                        "must be a mapping of key -> receipt path string"
                    )
                parsed_receipts: dict[str, GovSpotReconciliationReceipt] = {}
                for rkey, rval in raw_mrec.items():
                    if not isinstance(rkey, str) or not rkey.strip() or rkey != rkey.strip():
                        raise ReleaseConfigError(
                            f"connectors[{entry.name!r}].options.mirror_reconciliation_receipts "
                            "keys must be non-empty trimmed strings"
                        )
                    if not isinstance(rval, str):
                        raise ReleaseConfigError(
                            f"connectors[{entry.name!r}].options.mirror_reconciliation_receipts"
                            f"[{rkey!r}] must be a path string"
                        )
                    rpath = _expand_path_template(
                        rval,
                        field_name=(
                            f"connectors[{entry.name!r}].options."
                            f"mirror_reconciliation_receipts[{rkey!r}]"
                        ),
                        base_dir=base_dir,
                        env=env,
                    )
                    _reject_symlinks_on_path(
                        rpath,
                        field_name=(
                            f"connectors[{entry.name!r}].options."
                            f"mirror_reconciliation_receipts[{rkey!r}]"
                        ),
                        must_exist=True,
                    )
                    if not rpath.is_file():
                        raise ReleaseConfigError(
                            f"connectors[{entry.name!r}].options."
                            f"mirror_reconciliation_receipts[{rkey!r}] is not a regular file: {rpath}"
                        )
                    try:
                        raw_receipt = json.loads(rpath.read_text(encoding="utf-8"))
                    except (OSError, UnicodeDecodeError, json.JSONDecodeError) as exc:
                        raise ReleaseConfigError(
                            f"connectors[{entry.name!r}].options."
                            f"mirror_reconciliation_receipts[{rkey!r}] unreadable JSON: {exc}"
                        ) from exc
                    if not isinstance(raw_receipt, Mapping):
                        raise ReleaseConfigError(
                            f"connectors[{entry.name!r}].options."
                            f"mirror_reconciliation_receipts[{rkey!r}] must contain a JSON object"
                        )
                    sample_locs = raw_receipt.get("sample_locators")
                    if not isinstance(sample_locs, list) or not all(
                        isinstance(x, str) for x in sample_locs
                    ):
                        raise ReleaseConfigError(
                            f"connectors[{entry.name!r}].options."
                            f"mirror_reconciliation_receipts[{rkey!r}] requires string list 'sample_locators'"
                        )
                    for str_field in (
                        "feed_key",
                        "mirror_sha256",
                        "gov_source_url",
                        "verified_at",
                        "verifier",
                        "status",
                    ):
                        if not isinstance(raw_receipt.get(str_field), str):
                            raise ReleaseConfigError(
                                f"connectors[{entry.name!r}].options."
                                f"mirror_reconciliation_receipts[{rkey!r}] requires string {str_field!r}"
                            )
                    notes_val = raw_receipt.get("notes", "")
                    if not isinstance(notes_val, str):
                        raise ReleaseConfigError(
                            f"connectors[{entry.name!r}].options."
                            f"mirror_reconciliation_receipts[{rkey!r}] requires string 'notes'"
                        )
                    try:
                        parsed_receipts[rkey] = GovSpotReconciliationReceipt(
                            feed_key=raw_receipt["feed_key"],
                            mirror_sha256=raw_receipt["mirror_sha256"],
                            gov_source_url=raw_receipt["gov_source_url"],
                            checked_rows=_require_int_not_bool(
                                raw_receipt.get("checked_rows"),
                                field_name=f"mirror_reconciliation_receipts[{rkey!r}].checked_rows",
                            ),
                            matched_rows=_require_int_not_bool(
                                raw_receipt.get("matched_rows"),
                                field_name=f"mirror_reconciliation_receipts[{rkey!r}].matched_rows",
                            ),
                            mismatch_count=_require_int_not_bool(
                                raw_receipt.get("mismatch_count"),
                                field_name=f"mirror_reconciliation_receipts[{rkey!r}].mismatch_count",
                            ),
                            sample_locators=tuple(x.strip() for x in sample_locs if x.strip()),
                            verified_at=raw_receipt["verified_at"],
                            verifier=raw_receipt["verifier"],
                            status=raw_receipt["status"],
                            notes=notes_val,
                        )
                    except ValueError as exc:
                        raise ReleaseConfigError(
                            f"connectors[{entry.name!r}].options."
                            f"mirror_reconciliation_receipts[{rkey!r}] invalid receipt: {exc}"
                        ) from exc
                kwargs["mirror_reconciliation_receipts"] = parsed_receipts

        if entry.name == "er-cascade" or cls is ErCascadeConnector:
            forbidden = sorted(set(kwargs.keys()) & _RESERVED_ER_CASCADE_OPTION_KEYS)
            if forbidden:
                raise ReleaseConfigError(
                    "connectors['er-cascade'].options cannot set reserved calibration/config "
                    f"field(s) {forbidden}; configure them via the top-level 'er_cascade' block."
                )
            if config.er_cascade is None:
                raise ReleaseConfigError(
                    "Connector 'er-cascade' requires an explicit non-synthetic 'er_cascade' block"
                )
            er_cfg = config.er_cascade
            cal_path = _expand_path_template(
                er_cfg.calibration_artifact_path,
                field_name="er_cascade.calibration_artifact_path",
                base_dir=base_dir,
                env=env,
            )
            _reject_symlinks_on_path(
                cal_path,
                field_name="er_cascade.calibration_artifact_path",
                must_exist=True,
            )
            artifact, verified_source = load_verified_calibration_artifact(
                cal_path,
                expected_file_sha256=er_cfg.calibration_artifact_sha256,
                calibration_source=er_cfg.calibration_source,
                allow_synthetic_calibration=False,
                max_ece=er_cfg.max_ece,
            )
            validate_calibration_provenance(
                calibration_artifact=artifact,
                calibration_source=verified_source,
                allow_synthetic_calibration=False,
                require_calibration_provenance=True,
            )
            kwargs["calibration_artifact"] = artifact
            kwargs["calibration_source"] = verified_source
            kwargs["allow_synthetic_calibration"] = False
            kwargs["require_calibration_provenance"] = True
            kwargs["config"] = CascadeConfig(
                emit_mode=er_cfg.emit_mode,  # type: ignore[arg-type]
                max_ece=er_cfg.max_ece,
            )
            kwargs["auto_load_max_cards"] = er_cfg.auto_load_max_cards

        try:
            inst = cls(**kwargs)
        except (TypeError, ValueError) as exc:
            raise ReleaseConfigError(
                f"Failed to instantiate connector {entry.name!r} with options {sorted(kwargs)}: {exc}"
            ) from exc

        violations = validate_connector_registration(
            inst,
            include_enclave_sources=config.include_enclave_sources,
            allow_tier2_mint=config.allow_tier2_mint,
        )
        if violations:
            raise ReleaseConfigError(
                f"Connector {entry.name!r} failed registration gate: {'; '.join(violations)}"
            )
        instances.append(inst)
    return tuple(instances)


@dataclass(frozen=True, slots=True)
class ValidatedReleaseContext:
    """Fully verified, symlink-free, pin-hashed release context ready for planning or execution."""

    config: ReleaseConfig
    base_dir: Path
    base_snapshot_dir: Path
    base_lock_sha256: str
    output_dir: Path
    phase_cache_dir: Path | None
    ledger_path: Path | None
    connectors: tuple[ConnectorSpec, ...]
    connector_input_pins: Mapping[str, Mapping[str, ConnectorInputPin]]
    verified_pin_count: int
    verified_pin_bytes: int
    base_table_aliases: tuple[str, ...]


def validate_release_config(
    config: ReleaseConfig,
    *,
    base_dir: Path,
    env: Mapping[str, str] | None = None,
    verify_pins: bool = True,
    verify_base_snapshot: bool = True,
    connector_registry: Mapping[str, type[ConnectorSpec]] | None = None,
) -> ValidatedReleaseContext:
    """Validate all paths, symlinks, base snapshot lock, input pin SHA-256 digests, and GA gates."""
    eff_env = os.environ if env is None else env
    base_root = Path(base_dir).resolve()

    base_snap_path = _expand_path_template(
        config.base_snapshot_dir,
        field_name="base_snapshot_dir",
        base_dir=base_root,
        env=eff_env,
    )
    _reject_symlinks_on_path(
        base_snap_path,
        field_name="base_snapshot_dir",
        must_exist=verify_base_snapshot,
    )

    output_path = _expand_path_template(
        config.output_dir,
        field_name="output_dir",
        base_dir=base_root,
        env=eff_env,
    )
    _reject_symlinks_on_path(output_path, field_name="output_dir", must_exist=False)

    phase_cache_path: Path | None = None
    if config.phase_cache_dir is not None:
        phase_cache_path = _expand_path_template(
            config.phase_cache_dir,
            field_name="phase_cache_dir",
            base_dir=base_root,
            env=eff_env,
        )
        _reject_symlinks_on_path(
            phase_cache_path, field_name="phase_cache_dir", must_exist=False
        )
        if phase_cache_path.exists() and not phase_cache_path.is_dir():
            raise ReleaseConfigError(
                f"phase_cache_dir exists and is not a directory: {phase_cache_path}"
            )

    ledger_path: Path | None = None
    if config.ledger_path is not None:
        ledger_path = _expand_path_template(
            config.ledger_path,
            field_name="ledger_path",
            base_dir=base_root,
            env=eff_env,
        )
        _reject_symlinks_on_path(
            ledger_path, field_name="ledger_path", must_exist=verify_pins
        )

    # Verify base snapshot manifest/lock & date monotonicity.
    if verify_base_snapshot:
        if not base_snap_path.is_dir():
            raise ReleaseConfigError(f"base_snapshot_dir is not a directory: {base_snap_path}")
        manifest_file = base_snap_path / BASE_SNAPSHOT_MANIFEST_FILENAME
        _reject_symlinks_on_path(
            manifest_file,
            field_name="base_snapshot_dir/base_snapshot.manifest.json",
            must_exist=True,
        )
        verified_base = load_base_snapshot(
            base_snap_path,
            expected_lock_sha256=config.base_lock_sha256,
        )
        base_as_of = date.fromisoformat(verified_base.manifest.as_of[:10])
        if config.as_of < base_as_of:
            raise ReleaseConfigError(
                f"ReleaseConfig.as_of ({config.as_of.isoformat()}) cannot be earlier than "
                f"base snapshot as_of ({base_as_of.isoformat()})"
            )
        resolved_base_lock = verified_base.manifest.lock_sha256
        base_table_aliases = tuple(sorted(verified_base.tables.keys()))
    else:
        if config.base_lock_sha256 is None:
            raise ReleaseConfigError(
                "base_lock_sha256 is required when verify_base_snapshot=False"
            )
        resolved_base_lock = config.base_lock_sha256
        base_table_aliases = ()

    # Instantiate and validate all connectors (including strict non-synthetic ErCascade check).
    connectors = instantiate_connectors(
        config,
        base_dir=base_root,
        env=eff_env,
        connector_registry=connector_registry,
    )

    # Check pinned_inputs belong to known/configured connectors and verify every pin's bytes + SHA-256.
    configured_names = {c.name for c in connectors}
    resolved_pins: dict[str, dict[str, ConnectorInputPin]] = {}
    verified_pin_count = 0
    verified_pin_bytes = 0
    for cname, cmap in sorted(config.pinned_inputs.items()):
        if cname != "*" and cname not in configured_names:
            raise ReleaseConfigError(
                f"pinned_inputs references connector {cname!r} not declared in connectors"
            )
        inner: dict[str, ConnectorInputPin] = {}
        for pkey, pcfg in sorted(cmap.items()):
            pin = pcfg.to_connector_pin(base_dir=base_root, env=eff_env)
            if verify_pins:
                _, nbytes = _verify_file_pin_strict(
                    pin, label=f"pinned_inputs[{cname!r}][{pkey!r}]"
                )
                verified_pin_count += 1
                verified_pin_bytes += nbytes
            else:
                _reject_symlinks_on_path(
                    pin.path,
                    field_name=f"pinned_inputs[{cname!r}][{pkey!r}]",
                    must_exist=False,
                )
            inner[pkey] = pin
        resolved_pins[cname] = inner

    return ValidatedReleaseContext(
        config=config,
        base_dir=base_root,
        base_snapshot_dir=base_snap_path,
        base_lock_sha256=resolved_base_lock,
        output_dir=output_path,
        phase_cache_dir=phase_cache_path,
        ledger_path=ledger_path,
        connectors=connectors,
        connector_input_pins=resolved_pins,
        verified_pin_count=verified_pin_count,
        verified_pin_bytes=verified_pin_bytes,
        base_table_aliases=base_table_aliases,
    )


def plan_release(ctx: ValidatedReleaseContext) -> dict[str, Any]:
    """Compute a deterministic multi-phase execution & cache-status plan without executing connectors.

    Delegates directly to ``connector_engine.plan_connector_phases()`` so ``plan`` and
    ``execute_release_connectors()`` compute 100% identical phase buckets, shared pin
    propagation, ``run_phase2_reconciliation`` expansion, ledger head binding, and phase keys.
    """
    cfg = ctx.config
    global_pins = ctx.connector_input_pins.get("*", {})
    per_connector_pins = {
        cname: cmap for cname, cmap in ctx.connector_input_pins.items() if cname != "*"
    }
    engine_opts = EngineOptions(
        as_of=cfg.as_of,
        include_enclave_sources=cfg.include_enclave_sources,
        allow_tier2_mint=cfg.allow_tier2_mint,
        run_precision_gate=cfg.run_precision_gate,
        two_phase=cfg.two_phase,
        run_phase2_reconciliation=cfg.run_phase2_reconciliation,
        allow_synthetic_calibration=False,
        require_calibration_provenance=True,
    )
    ledger_head_sha = (
        resolve_ledger_head_sha256(ctx.ledger_path) if ctx.ledger_path is not None else None
    )
    planned = plan_connector_phases(
        base_lock_sha256=ctx.base_lock_sha256,
        connectors=ctx.connectors,
        options=engine_opts,
        ledger=ctx.ledger_path,
        input_pins=global_pins or None,
        connector_input_pins=per_connector_pins or None,
    )

    phases_plan: list[dict[str, Any]] = []
    cached_hits = 0
    for plan in planned:
        cache_state = "disabled"
        cache_entry_dir: str | None = None
        if ctx.phase_cache_dir is not None:
            entry_dir = ctx.phase_cache_dir / plan.phase_key
            cache_entry_dir = str(entry_dir)
            if not entry_dir.exists() and not entry_dir.is_symlink():
                cache_state = "miss"
            elif ctx.base_table_aliases:
                try:
                    cached_manifest = verify_phase_cache_entry(
                        entry_dir,
                        expected_phase_key=plan.phase_key,
                        expected_table_aliases=ctx.base_table_aliases,
                        phase_cache_root=ctx.phase_cache_dir,
                    )
                    sidecars_ok, _ = verify_phase_cache_external_sidecars(
                        plan.connectors,
                        cached_manifest,
                        label=f"phase_cache[{plan.phase_key[:12]}]",
                    )
                    if sidecars_ok:
                        cache_state = "hit"
                        cached_hits += 1
                    else:
                        cache_state = "miss"
                except Exception as exc:  # noqa: BLE001
                    cache_state = f"invalid:{exc}"
            else:
                cache_state = "present_unverified"

        phases_plan.append(
            {
                "phaseIndex": plan.phase_index,
                "phaseBucket": [int(plan.phase_bucket[0]), int(plan.phase_bucket[1])],
                "phaseKey": plan.phase_key,
                "priorKey": plan.prior_key,
                "connectors": [
                    {
                        "name": c.name,
                        "version": c.version,
                        "phase": connector_phase(c),
                        "exportTier": c.export_tier,
                        "mintTier": c.mint_tier,
                    }
                    for c in plan.connectors
                ],
                "inputPinCount": len(plan.input_pin_digests),
                "cacheState": cache_state,
                "cacheDir": cache_entry_dir,
            }
        )

    effective_connector_count = sum(len(p.connectors) for p in planned)
    return {
        "schemaVersion": RELEASE_CONFIG_SCHEMA_VERSION,
        "phaseCacheSchemaVersion": PHASE_CACHE_SCHEMA_VERSION,
        "releaseId": cfg.release_id,
        "asOf": cfg.as_of.isoformat(),
        "baseLockSha256": ctx.base_lock_sha256,
        "ledgerHeadSha256": ledger_head_sha,
        "twoPhase": cfg.two_phase,
        "runPhase2Reconciliation": cfg.run_phase2_reconciliation,
        "allowSyntheticCalibration": False,
        "connectorCount": effective_connector_count,
        "verifiedPinCount": ctx.verified_pin_count,
        "verifiedPinBytes": ctx.verified_pin_bytes,
        "phaseCount": len(phases_plan),
        "cachedPhaseHits": cached_hits,
        "phasesToBuild": len(phases_plan) - cached_hits,
        "gaGates": list(cfg.ga_gates),
        "phases": phases_plan,
    }


def execute_release_connectors(ctx: ValidatedReleaseContext) -> dict[str, Any]:
    """Execute the validated release connectors via ``connector_engine.run_connectors()``."""
    if ctx.ledger_path is None:
        raise ReleaseConfigError("ReleaseConfig.ledger_path is required for execution")
    base = load_base_snapshot(
        ctx.base_snapshot_dir,
        expected_lock_sha256=ctx.base_lock_sha256,
    )
    global_pins = ctx.connector_input_pins.get("*", {})
    per_connector_pins = {
        cname: cmap for cname, cmap in ctx.connector_input_pins.items() if cname != "*"
    }
    cfg = ctx.config
    res = run_connectors(
        base,
        ctx.connectors,
        output_dir=ctx.output_dir,
        ledger=ctx.ledger_path,
        options=EngineOptions(
            as_of=cfg.as_of,
            include_enclave_sources=cfg.include_enclave_sources,
            allow_tier2_mint=cfg.allow_tier2_mint,
            run_precision_gate=cfg.run_precision_gate,
            two_phase=cfg.two_phase,
            run_phase2_reconciliation=cfg.run_phase2_reconciliation,
            allow_synthetic_calibration=False,
            require_calibration_provenance=True,
        ),
        input_pins=global_pins or None,
        connector_input_pins=per_connector_pins or None,
        phase_cache_dir=ctx.phase_cache_dir,
    )
    return {
        "releaseId": cfg.release_id,
        "asOf": cfg.as_of.isoformat(),
        "tablesDir": str(res.tables_dir),
        "l1HolderIndexPath": str(res.l1_holder_index_path),
        "connectorSummaries": [dict(s) for s in res.connector_summaries],
        "phaseCacheEvents": [dict(e) for e in res.phase_cache_events],
    }


def _build_arg_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="python -m spicyentities.release_runner",
        description=(
            "Declarative, versioned SpicyEntities release config validator and "
            "content-addressed multi-phase execution planner."
        ),
    )
    sub = parser.add_subparsers(dest="command", required=True)

    for cmd_name, help_text in (
        ("validate-config", "Validate a release config, all pinned SHA-256 inputs, symlinks, and GA gates"),
        ("plan", "Validate a release config and emit a deterministic multi-phase execution & cache plan"),
    ):
        sp = sub.add_parser(cmd_name, help=help_text)
        sp.add_argument("config", type=Path, help="Path to JSON or TOML ReleaseConfig file")
        sp.add_argument(
            "--root",
            type=Path,
            default=None,
            help="Base directory for resolving relative paths in config (defaults to config parent dir)",
        )
        sp.add_argument(
            "--skip-pin-hashes",
            action="store_true",
            help="Skip reading on-disk pinned input bytes (structural schema & symlink check only)",
        )
        sp.add_argument(
            "--skip-base-snapshot",
            action="store_true",
            help="Skip loading base_snapshot_dir (requires base_lock_sha256 in config)",
        )
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    parser = _build_arg_parser()
    args = parser.parse_args(list(argv) if argv is not None else None)
    cfg_path = Path(args.config)
    base_dir = Path(args.root) if args.root is not None else cfg_path.resolve().parent

    try:
        cfg = load_release_config(cfg_path)
        ctx = validate_release_config(
            cfg,
            base_dir=base_dir,
            verify_pins=not args.skip_pin_hashes,
            verify_base_snapshot=not args.skip_base_snapshot,
        )
        if args.command == "validate-config":
            summary = {
                "valid": True,
                "schemaVersion": cfg.schema_version,
                "releaseId": cfg.release_id,
                "asOf": cfg.as_of.isoformat(),
                "baseLockSha256": ctx.base_lock_sha256,
                "connectors": list(cfg.connector_names()),
                "verifiedPinCount": ctx.verified_pin_count,
                "verifiedPinBytes": ctx.verified_pin_bytes,
                "allowSyntheticCalibration": False,
                "phaseCacheEnabled": ctx.phase_cache_dir is not None,
                "gaGates": list(cfg.ga_gates),
            }
            print(json.dumps(summary, indent=2, sort_keys=True))
            return 0

        if args.command == "plan":
            plan_doc = plan_release(ctx)
            print(json.dumps(plan_doc, indent=2, sort_keys=True))
            return 0
    except (ReleaseConfigError, ValueError, TypeError, OSError) as exc:
        print(json.dumps({"valid": False, "error": str(exc)}, indent=2), file=sys.stderr)
        return 1
    return 2


if __name__ == "__main__":
    raise SystemExit(main())


__all__ = [
    "CONNECTOR_CLASS_REGISTRY",
    "DEFAULT_GA_GATES",
    "RELEASE_CONFIG_SCHEMA_VERSION",
    "ConnectorEntryConfig",
    "ErCascadeReleaseConfig",
    "PinnedInputConfig",
    "ReleaseConfig",
    "ReleaseConfigError",
    "ValidatedReleaseContext",
    "execute_release_connectors",
    "instantiate_connectors",
    "load_release_config",
    "main",
    "parse_release_config",
    "plan_release",
    "validate_release_config",
]
