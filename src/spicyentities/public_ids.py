"""Stable public links. Formatting an ID never issues it or asserts that it exists."""

from __future__ import annotations

from .ledger import ID_PATTERN

PUBLIC_BASE = "https://id.spicygov.ai/"


def public_url(entity_id: str) -> str:
    """Use the issuance prefix as the path kind, preserving the exact opaque ID."""
    if not isinstance(entity_id, str) or not ID_PATTERN.fullmatch(entity_id):
        raise ValueError("Expected a canonical entity ID")
    return PUBLIC_BASE + entity_id.replace(":", "/")


def entity_id_from_url(url: str) -> str:
    """Accept only canonical links from this namespace, without query or fragment."""
    if not isinstance(url, str) or not url.startswith(PUBLIC_BASE):
        raise ValueError("Expected a SpicyGov identity link")
    entity_id = url.removeprefix(PUBLIC_BASE).replace("/", ":")
    if public_url(entity_id) != url:
        raise ValueError("Expected a canonical SpicyGov identity link")
    return entity_id
