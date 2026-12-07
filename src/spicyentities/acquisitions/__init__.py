"""Version-controlled upstream acquisition and bundle-builder pipelines for SpicyEntities.

Every module in this package is parameterized via explicit CLI/function arguments or
`SPICYENTITIES_BUNDLES_ROOT`, sets an explicit `User-Agent` on HTTP requests, and performs
zero network or filesystem I/O at import time.

CLI usage:
    python -m spicyentities.acquisitions list
    python -m spicyentities.acquisitions describe <source_id>
    python -m spicyentities.acquisitions run <source_id> --help
"""

from __future__ import annotations

from spicyentities.acquisitions.manifest import (
    BUNDLES_ROOT_ENV,
    USER_AGENT,
    CaptureReceipt,
    HashingReader,
    default_bundles_root,
    read_receipts_jsonl,
    sha256_bytes,
    sha256_file,
    verify_receipt_digests,
    write_receipts_jsonl,
)
from spicyentities.acquisitions.registry import (
    REGISTRY,
    SourceSpec,
    describe_source,
    families,
    get_source,
    list_sources,
)

__all__ = [
    "BUNDLES_ROOT_ENV",
    "CaptureReceipt",
    "HashingReader",
    "REGISTRY",
    "SourceSpec",
    "USER_AGENT",
    "default_bundles_root",
    "describe_source",
    "families",
    "get_source",
    "list_sources",
    "read_receipts_jsonl",
    "sha256_bytes",
    "sha256_file",
    "verify_receipt_digests",
    "write_receipts_jsonl",
]
