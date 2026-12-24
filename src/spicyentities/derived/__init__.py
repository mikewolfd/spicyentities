"""Derived analytical tables isolated from primary-source linked/projected relationships."""

from __future__ import annotations

from spicyentities.derived.alpha_icon import (
    ALPHA_ICON_METHOD_VERSION,
    DERIVED_ULTIMATE_CONTROLLERS_SCHEMA,
    AlphaIconConfig,
    compute_alpha_icon,
    extract_ownership_weight,
)

__all__ = [
    "ALPHA_ICON_METHOD_VERSION",
    "DERIVED_ULTIMATE_CONTROLLERS_SCHEMA",
    "AlphaIconConfig",
    "compute_alpha_icon",
    "extract_ownership_weight",
]
