"""Strictly read-only, pointer-aware dry-run local artifact GC planner.

Inspects a local artifacts directory (and optional ledger directory and SpicyGov
selection pointers) to classify protected evidence versus safely reclaimable
superseded scratch/build directories.

This module NEVER deletes, moves, or mutates any file or directory on disk.
Every candidate reclaimable entry must pass the fail-closed protection invariant
gate before a report is emitted.
"""

from __future__ import annotations

import argparse
import json
import os
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from spicyentities import ledger
from spicyentities.paths import REPO_ROOT

SCHEMA_VERSION = "spicyentities.artifact_gc.v1"
DEFAULT_ACTIVE_RELEASES: tuple[str, ...] = ("v67", "public67", "side67", "v68", "public68", "side68")
LEDGER_CONTROL_FILES: frozenset[str] = frozenset({"shards.json", "head.json", "entity-ids.jsonl"})
ALLOWED_RECLAIMABLE_BUCKETS: frozenset[str] = frozenset(
    {"unpinned_spicyentities_dir", "phase2_scratch", "orphan_ledger_shard"}
)
_SHARED_PROTECTED_NAMES: Mapping[str, str] = {
    "docspec-runtime": "shared_runtime",
    "irs-eo-bmf": "pinned_irs_eo_bmf",
    "spicyentities-irs-eo-bmf": "pinned_irs_eo_bmf",
    "spicyentities-ledger": "ledger_shard_store",
}
_SELECTION_PATH_KEYS: frozenset[str] = frozenset(
    {
        "catalogDir",
        "catalog_dir",
        "catalog",
        "dataDir",
        "data_dir",
        "releaseDir",
        "release_dir",
        "generationDir",
        "generation_dir",
    }
)
# Always-skipped code/VCS cache directories during bounded pointer discovery walks.
_ALWAYS_SKIP_DIRS: frozenset[str] = frozenset({"__pycache__", ".git", ".venv", "node_modules"})
# Large leaf-data directories skipped only under already-protected/non-candidate roots.
_PINNED_LEAF_SKIP_DIRS: frozenset[str] = frozenset({"acquisitions", "blobs", "objects", "shards", "raw"})
_POINTER_WALK_MAX_DEPTH = 16
_SIBLING_WALK_MAX_DEPTH = 4


class ProtectionInvariantError(RuntimeError):
    """Raised fail-closed if any reclaimable candidate violates a protection invariant."""


@dataclass(frozen=True, slots=True)
class ProtectedEntry:
    path: Path
    resolved_path: Path
    category: str
    reason: str
    byte_size: int | None = None

    def as_json(self) -> dict[str, Any]:
        payload: dict[str, Any] = {
            "path": str(self.path),
            "resolvedPath": str(self.resolved_path),
            "category": self.category,
            "reason": self.reason,
        }
        if self.byte_size is not None:
            payload["bytes"] = self.byte_size
        return payload


@dataclass(frozen=True, slots=True)
class ReclaimableEntry:
    path: Path
    resolved_path: Path
    bucket: str
    byte_size: int
    reason: str

    def as_json(self) -> dict[str, Any]:
        return {
            "path": str(self.path),
            "resolvedPath": str(self.resolved_path),
            "bucket": self.bucket,
            "bytes": self.byte_size,
            "humanBytes": format_bytes(self.byte_size),
            "reason": self.reason,
        }


def _utc_now_iso() -> str:
    return datetime.now(UTC).isoformat(timespec="seconds").replace("+00:00", "Z")


def format_bytes(num_bytes: int) -> str:
    value = float(max(0, num_bytes))
    for unit in ("B", "KiB", "MiB", "GiB", "TiB"):
        if value < 1024.0 or unit == "TiB":
            return f"{int(value)} B" if unit == "B" else f"{value:.2f} {unit}"
        value /= 1024.0
    return f"{num_bytes} B"


def _realpath(path: Path) -> Path:
    return Path(os.path.realpath(path))


def _is_within(child: Path, parent: Path) -> bool:
    try:
        child.relative_to(parent)
        return True
    except ValueError:
        return False


def _is_strict_ancestor(ancestor: Path, descendant: Path) -> bool:
    return ancestor != descendant and _is_within(descendant, ancestor)


def _is_phase2_root_name(name: str) -> bool:
    return name == "phase2" or name.startswith("spicyentities-phase2-")


def _is_comment_protected(path: Path, artifacts_root: Path) -> bool:
    """Return True if `path`, any ancestor inside `artifacts_root`, or any component of its realpath starts with `comment-`."""
    if path.name.startswith("comment-"):
        return True
    real = _realpath(path)
    if any(part.startswith("comment-") for part in real.parts):
        return True
    resolved_root = _realpath(artifacts_root)
    for candidate, root in ((path, artifacts_root), (real, resolved_root)):
        if _is_within(candidate, root):
            rel = candidate.relative_to(root)
            if any(part.startswith("comment-") for part in rel.parts):
                return True
    return False


def _path_size_bytes(path: Path) -> int:
    """Compute byte size of a file or directory without following symlinks (deduping hardlinks)."""
    try:
        st = os.lstat(path)
    except OSError:
        return 0
    if not os.path.isdir(path) or os.path.islink(path):
        return st.st_size

    total = 0
    seen_inodes: set[tuple[int, int]] = set()
    stack: list[Path] = [path]
    while stack:
        current = stack.pop()
        try:
            with os.scandir(current) as entries:
                for entry in entries:
                    try:
                        est = entry.stat(follow_symlinks=False)
                    except OSError:
                        continue
                    if entry.is_dir(follow_symlinks=False):
                        stack.append(Path(entry.path))
                    else:
                        if est.st_nlink > 1:
                            inode = (est.st_dev, est.st_ino)
                            if inode in seen_inodes:
                                continue
                            seen_inodes.add(inode)
                        total += est.st_size
        except OSError:
            continue
    return total


def _enclosing_top_level(path: Path, artifacts_root: Path) -> Path | None:
    """Return the immediate top-level child of `artifacts_root` containing `path`, if any."""
    resolved_root = _realpath(artifacts_root)
    for candidate, root in ((path, artifacts_root), (_realpath(path), resolved_root)):
        if candidate != root and _is_within(candidate, root):
            rel = candidate.relative_to(root)
            if rel.parts:
                return artifacts_root / rel.parts[0]
    return None


def _ancestors_under_root(path: Path, artifacts_root: Path) -> list[Path]:
    """Return all directory ancestors of `path` strictly below `artifacts_root` (inclusive of `path`)."""
    resolved_root = _realpath(artifacts_root)
    resolved_path = _realpath(path)
    if resolved_path == resolved_root or not _is_within(resolved_path, resolved_root):
        return []
    rel = resolved_path.relative_to(resolved_root)
    out: list[Path] = []
    cur = resolved_root
    for part in rel.parts:
        cur = cur / part
        out.append(cur)
    return out


def _extract_selection_targets(selection_path: Path) -> tuple[list[Path], list[str]]:
    """Parse a SpicyGov or comment-follow selection.json and return referenced paths (fail-closed)."""
    if not selection_path.is_file():
        raise FileNotFoundError(f"Selection pointer file not found: {selection_path}")
    try:
        doc = json.loads(selection_path.read_bytes())
    except Exception as exc:
        raise ValueError(f"Failed to parse selection JSON {selection_path}: {exc}") from exc
    if not isinstance(doc, Mapping):
        raise ValueError(f"Selection JSON {selection_path} must be a JSON object")

    raw_paths: list[Path] = []
    warnings: list[str] = []
    base = selection_path.parent

    def _add_path_value(val: Any, anchor: Path) -> None:
        if not isinstance(val, str) or not val.strip():
            return
        candidate = Path(val.strip())
        if not candidate.is_absolute():
            candidate = anchor / candidate
        raw_paths.append(candidate)

    def _walk(obj: Any, anchor: Path) -> None:
        if isinstance(obj, Mapping):
            for key, value in obj.items():
                if key in _SELECTION_PATH_KEYS:
                    _add_path_value(value, anchor)
                elif key == "prefix" and isinstance(value, str) and value.strip():
                    _add_path_value(value, anchor)
                elif isinstance(value, (Mapping, list)):
                    _walk(value, anchor)
        elif isinstance(obj, list):
            for item in obj:
                if isinstance(item, (Mapping, list)):
                    _walk(item, anchor)

    _walk(doc, base)

    # Support comment-follow state/selection.json: {"run": "<id>", "pins": "<id>"} -> runs/<id>/labels/manifest.json
    run_id = doc.get("run")
    if isinstance(run_id, str) and run_id.strip():
        labels_manifest = base / "runs" / run_id.strip() / "labels" / "manifest.json"
        if not labels_manifest.is_file():
            raise ValueError(
                f"Selection pointer {selection_path} references run {run_id!r} "
                f"but labels manifest is missing: {labels_manifest}"
            )
        try:
            labels = json.loads(labels_manifest.read_bytes())
        except Exception as exc:
            raise ValueError(f"Failed to parse selected labels manifest {labels_manifest}: {exc}") from exc
        if not isinstance(labels, Mapping):
            raise ValueError(f"Selected labels manifest {labels_manifest} must be a JSON object")
        selected_key = labels.get("selected")
        inputs_map = labels.get("inputs")
        if not isinstance(inputs_map, Mapping):
            raise ValueError(f"Selected labels manifest {labels_manifest} missing 'inputs' object")
        selected_entry = inputs_map.get(selected_key) if isinstance(selected_key, str) else None
        if isinstance(selected_entry, Mapping):
            _walk(selected_entry, labels_manifest.parent)
        else:
            _walk(inputs_map, labels_manifest.parent)

    # Follow release-summary.json next to any discovered catalog dir to catch its catalogDir / dataDir too.
    expanded: list[Path] = []
    seen: set[Path] = set()
    for p in raw_paths:
        for variant in (p, _realpath(p)):
            if variant not in seen:
                seen.add(variant)
                expanded.append(variant)
            summary_candidates = (
                variant.parent / "data" / "release-summary.json",
                variant / "release-summary.json",
            )
            for summary_path in summary_candidates:
                if summary_path.is_file():
                    try:
                        summary = json.loads(summary_path.read_bytes())
                    except Exception as exc:
                        raise ValueError(f"Failed to parse release-summary.json at {summary_path}: {exc}") from exc
                    if not isinstance(summary, Mapping):
                        raise ValueError(f"release-summary.json at {summary_path} must be a JSON object")
                    for skey in ("catalogDir", "dataDir", "catalogSelector", "dataSelector"):
                        sval = summary.get(skey)
                        if isinstance(sval, str) and sval.strip():
                            sp = Path(sval.strip())
                            if not sp.is_absolute():
                                sp = summary_path.parent / sp
                            for sv in (sp, _realpath(sp)):
                                if sv not in seen:
                                    seen.add(sv)
                                    expanded.append(sv)
    return expanded, warnings


def _discover_live_pointers(
    artifacts_root: Path,
    *,
    active_release_names: frozenset[str],
    selection_jsons: Sequence[Path],
) -> tuple[dict[Path, tuple[str, str]], list[dict[str, Any]], list[str]]:
    """Discover all live pointers under `artifacts_root` and explicit `selection_jsons`.

    Returns:
        protected_targets: mapping of resolved path -> (category, reason)
        pointer_records: structured list of discovered live pointers for the report
        warnings: non-fatal fail-closed diagnostics
    """
    resolved_root = _realpath(artifacts_root)
    protected_targets: dict[Path, tuple[str, str]] = {}
    pointer_records: list[dict[str, Any]] = []
    warnings: list[str] = []

    def _mark_target(raw_path: Path, category: str, reason: str, *, include_generation_parent: bool = False) -> None:
        real = _realpath(raw_path)
        # Never mark `artifacts_root` itself or an ancestor of `artifacts_root` as a live pointer target.
        if real == resolved_root or _is_strict_ancestor(real, resolved_root):
            return
        for target in (raw_path, real):
            t_real = _realpath(target)
            if t_real != resolved_root and not _is_strict_ancestor(t_real, resolved_root):
                protected_targets.setdefault(target, (category, reason))
        if include_generation_parent:
            # Protect the enclosing generation directory if target is `<gen>/catalog` or `<gen>/data`.
            parent = real.parent
            if parent.parent.name == ".generations" or parent.parent.name.endswith(".generations"):
                if parent != resolved_root and not _is_strict_ancestor(parent, resolved_root):
                    protected_targets.setdefault(parent, (category, reason))
                if parent.parent != resolved_root and not _is_strict_ancestor(parent.parent, resolved_root):
                    protected_targets.setdefault(parent.parent, (category, reason))
        for anc in _ancestors_under_root(real, resolved_root):
            protected_targets.setdefault(anc, ("live_pointer_ancestor", f"contains {reason}"))
        top = _enclosing_top_level(raw_path, artifacts_root)
        if top is not None:
            protected_targets.setdefault(_realpath(top), ("live_pointer_ancestor", f"contains {reason}"))

    # 1. Explicit selection.json pointers (fail closed if missing or unreadable).
    for sel_path in selection_jsons:
        sel = Path(sel_path)
        targets, sel_warnings = _extract_selection_targets(sel)
        warnings.extend(sel_warnings)
        _mark_target(sel.parent, "selection_pointer", f"selection.json parent ({sel.name})")
        for target in targets:
            _mark_target(target, "selection_pointer", f"referenced by {sel.name}", include_generation_parent=True)
            pointer_records.append(
                {
                    "kind": "selection.json",
                    "source": str(sel),
                    "target": str(target),
                    "resolvedTarget": str(_realpath(target)),
                }
            )

    def _should_skip_leaf_dir(dir_path: Path, dir_name: str) -> bool:
        if dir_name in _ALWAYS_SKIP_DIRS:
            return True
        if dir_name not in _PINNED_LEAF_SKIP_DIRS:
            return False
        # Never skip leaf dirs inside candidate reclaimable trees (`spicyentities-*` other than shared/phase2,
        # or `<phase2_root>/scratch`) so nested comment-* / active releases / pointers are always discovered.
        rel_parts = dir_path.relative_to(artifacts_root).parts
        if not rel_parts:
            return False
        top_name = rel_parts[0]
        if _is_phase2_root_name(top_name):
            return not (len(rel_parts) >= 2 and rel_parts[1] == "scratch")
        if top_name in _SHARED_PROTECTED_NAMES:
            return True
        if top_name.startswith("spicyentities-"):
            return False
        return True

    def _max_depth_for(dir_path: Path) -> int:
        rel_parts = dir_path.relative_to(artifacts_root).parts
        if not rel_parts:
            return _POINTER_WALK_MAX_DEPTH
        top_name = rel_parts[0]
        if (
            top_name.startswith("spicyentities-")
            or _is_phase2_root_name(top_name)
            or top_name in active_release_names
        ):
            return _POINTER_WALK_MAX_DEPTH
        return _SIBLING_WALK_MAX_DEPTH

    # 2. Directory walk under artifacts_root for comment-* paths, active releases, symlinks,
    #    `.generations/current`, `publication.v1.json`, and `current.json`.
    stack: list[tuple[Path, int]] = [(artifacts_root, 0)]
    while stack:
        current_dir, depth = stack.pop()
        try:
            with os.scandir(current_dir) as entries:
                items = sorted(entries, key=lambda e: e.name)
        except OSError:
            continue

        for entry in items:
            epath = Path(entry.path)
            ename = entry.name
            is_symlink = entry.is_symlink()

            # Unconditional `comment-*` protection (nested dirs, files, symlinks, and external comment-* symlink targets).
            # Non-symlinks encountered while walking from `resolved_root` without following symlinks only need name check
            # because we never descend into any `comment-*` directory.
            if ename.startswith("comment-") or (is_symlink and _is_comment_protected(epath, resolved_root)):
                if depth > 0:
                    _mark_target(
                        epath,
                        "comment_protected",
                        f"nested comment-* path ({epath.relative_to(artifacts_root)})",
                        include_generation_parent=True,
                    )
                elif is_symlink:
                    _mark_target(
                        epath,
                        "comment_protected",
                        f"comment-* symlink ({ename})",
                        include_generation_parent=True,
                    )
                continue

            # Check `.generations/current` or `.<name>.generations/current` symlink targets.
            if (
                ename == "current"
                and is_symlink
                and (current_dir.name == ".generations" or current_dir.name.endswith(".generations"))
            ):
                resolved_target = _realpath(epath)
                reason = f"live generations/current target ({epath.relative_to(artifacts_root)})"
                _mark_target(epath, "generations_current", reason, include_generation_parent=True)
                _mark_target(resolved_target, "generations_current", reason, include_generation_parent=True)
                if not resolved_target.exists():
                    warnings.append(f"Dangling generations/current symlink at {epath} -> {resolved_target}")
                pointer_records.append(
                    {
                        "kind": "generations_current",
                        "source": str(epath),
                        "target": os.readlink(epath),
                        "resolvedTarget": str(resolved_target),
                        "exists": resolved_target.exists(),
                    }
                )
                continue

            # Check `publication.v1.json` or `current.json` (regular files OR symlinks — fail closed on corrupt/non-object).
            if ename in ("publication.v1.json", "current.json") and (
                entry.is_file(follow_symlinks=True) or is_symlink
            ):
                kind_label = "publication.v1.json" if ename == "publication.v1.json" else "current.json"
                cat_label = "publication_manifest" if ename == "publication.v1.json" else "current_pointer"
                pub_reason = f"{kind_label} ({epath.relative_to(artifacts_root)})"
                _mark_target(epath, cat_label, pub_reason)
                _mark_target(epath.parent, cat_label, pub_reason)
                real_manifest = _realpath(epath)
                if is_symlink:
                    _mark_target(real_manifest, cat_label, pub_reason)
                    _mark_target(real_manifest.parent, cat_label, pub_reason)
                if not entry.is_file(follow_symlinks=True):
                    raise ValueError(f"Broken or non-file {kind_label} pointer at {epath}")
                try:
                    pub_doc = json.loads(epath.read_bytes())
                except Exception as exc:
                    raise ValueError(f"Unreadable or malformed {kind_label} at {epath}: {exc}") from exc
                if not isinstance(pub_doc, Mapping):
                    raise ValueError(f"{kind_label} at {epath} must be a JSON object")
                pointer_rec: dict[str, Any] = {
                    "kind": kind_label,
                    "source": str(epath),
                    "resolvedTarget": str(_realpath(epath.parent)),
                    "releaseId": pub_doc.get("releaseId") or pub_doc.get("release_id"),
                }
                prefix = pub_doc.get("prefix")
                if isinstance(prefix, str) and prefix.strip():
                    anchors = [epath.parent]
                    if is_symlink and real_manifest.parent != epath.parent:
                        anchors.append(real_manifest.parent)
                    for anchor in anchors:
                        rel_target = anchor / prefix.strip()
                        _mark_target(
                            rel_target,
                            "publication_release",
                            f"referenced prefix {prefix!r} in {epath.relative_to(artifacts_root)}",
                        )
                    pointer_rec["prefix"] = prefix.strip()
                    pointer_rec["resolvedTarget"] = str(_realpath(epath.parent / prefix.strip()))
                for pkey in ("catalogDir", "releaseDir"):
                    pval = pub_doc.get(pkey)
                    if isinstance(pval, str) and pval.strip():
                        ptarget = Path(pval.strip())
                        if not ptarget.is_absolute():
                            ptarget = epath.parent / ptarget
                        _mark_target(
                            ptarget,
                            "publication_release",
                            f"referenced {pkey} in {epath.relative_to(artifacts_root)}",
                            include_generation_parent=True,
                        )
                pointer_records.append(pointer_rec)
                continue

            # Handle ALL other symlinks before skipping non-directories (active-release symlinks,
            # DDK catalog symlinks, and any symlink resolving inside artifacts_root across boundaries).
            if is_symlink:
                resolved_target = _realpath(epath)
                rel_label = str(epath.relative_to(artifacts_root))
                if ename in active_release_names:
                    reason = f"active release symlink ({rel_label})"
                    _mark_target(epath, "active_release", reason, include_generation_parent=True)
                    _mark_target(resolved_target, "active_release", reason, include_generation_parent=True)
                    pointer_records.append(
                        {
                            "kind": "active_release",
                            "name": ename,
                            "path": str(epath),
                            "target": os.readlink(epath),
                            "resolvedTarget": str(resolved_target),
                        }
                    )
                    continue
                if resolved_target != resolved_root and _is_within(resolved_target, resolved_root):
                    src_top = _enclosing_top_level(epath, artifacts_root)
                    tgt_top = _enclosing_top_level(resolved_target, artifacts_root)
                    tgt_rel = resolved_target.relative_to(resolved_root)
                    targets_phase2_scratch = (
                        len(tgt_rel.parts) >= 2
                        and _is_phase2_root_name(tgt_rel.parts[0])
                        and tgt_rel.parts[1] == "scratch"
                    )
                    escapes_parent = not _is_within(resolved_target, _realpath(epath.parent))
                    if src_top != tgt_top or targets_phase2_scratch or escapes_parent:
                        reason = f"symlink target ({rel_label})"
                        _mark_target(resolved_target, "symlink_target", reason, include_generation_parent=True)
                        pointer_records.append(
                            {
                                "kind": "symlink",
                                "source": str(epath),
                                "target": os.readlink(epath),
                                "resolvedTarget": str(resolved_target),
                                "exists": resolved_target.exists(),
                            }
                        )
                continue

            if not entry.is_dir(follow_symlinks=False):
                continue

            # Check active release directories (top-level or nested, e.g., `v67`, `public67`, `.../v67`).
            if ename in active_release_names:
                rel_label = str(epath.relative_to(artifacts_root))
                _mark_target(epath, "active_release", f"active release directory ({rel_label})")
                pointer_records.append(
                    {
                        "kind": "active_release",
                        "name": ename,
                        "path": str(epath),
                        "resolvedTarget": str(_realpath(epath)),
                    }
                )

            if depth + 1 < _max_depth_for(epath) and not _should_skip_leaf_dir(epath, ename):
                stack.append((epath, depth + 1))

    return protected_targets, pointer_records, warnings


def _is_shard_candidate_name(name: str) -> bool:
    return name.endswith(".jsonl") or name.startswith("entity-ids.")


def _inspect_ledger(
    ledger_dir: Path,
    *,
    artifacts_root: Path,
) -> tuple[list[ProtectedEntry], list[ReclaimableEntry], set[str], set[Path], list[str]]:
    """Inspect ledger control files and shard directories against `ledger/shards.json` (fail-closed)."""
    raw_ledger_dir = Path(ledger_dir)
    if not raw_ledger_dir.exists():
        raise FileNotFoundError(f"Ledger directory does not exist: {raw_ledger_dir}")
    resolved_ledger_dir = raw_ledger_dir.resolve(strict=True)
    if not resolved_ledger_dir.is_dir():
        raise NotADirectoryError(f"Ledger path is not a directory: {resolved_ledger_dir}")

    shards_json = resolved_ledger_dir / "shards.json"
    if not shards_json.is_file():
        raise FileNotFoundError(f"Missing required ledger manifest: {shards_json}")

    try:
        manifest_doc = json.loads(shards_json.read_bytes())
    except Exception as exc:
        raise ValueError(f"Unreadable ledger manifest {shards_json}: {exc}") from exc
    if not isinstance(manifest_doc, Mapping) or not isinstance(manifest_doc.get("shards"), list):
        raise ValueError(f"Invalid ledger manifest schema in {shards_json}")

    store_value = manifest_doc.get("store")
    if store_value is not None and (not isinstance(store_value, str) or not store_value.strip()):
        raise ValueError(
            f"Invalid 'store' value {store_value!r} in {shards_json}; expected a non-empty string or null"
        )

    manifest_shard_names: set[str] = set()
    for entry in manifest_doc["shards"]:
        if not isinstance(entry, Mapping):
            raise ValueError(f"Invalid shard entry in {shards_json}")
        file_name = entry.get("file")
        if not isinstance(file_name, str) or not file_name or "/" in file_name or "\\" in file_name or file_name in (".", ".."):
            raise ValueError(f"Unsafe or missing shard file name {file_name!r} in {shards_json}")
        manifest_shard_names.add(file_name)

    protected: list[ProtectedEntry] = []
    reclaimable: list[ReclaimableEntry] = []
    protected_dirs: set[Path] = {resolved_ledger_dir}
    warnings: list[str] = []

    # Protect ledger control files (`shards.json`, `head.json`, `entity-ids.jsonl`).
    for control_name in sorted(LEDGER_CONTROL_FILES):
        cpath = resolved_ledger_dir / control_name
        if cpath.exists() or cpath.is_symlink():
            protected.append(
                ProtectedEntry(
                    path=cpath,
                    resolved_path=_realpath(cpath),
                    category="ledger_control",
                    reason=f"ledger control file ({control_name})",
                    byte_size=_path_size_bytes(cpath),
                )
            )

    # Resolve all shard directories to inspect:
    # 1. Store declared in `shards.json` (honoring SPICYENTITIES_LEDGER_STORE and resolving relative `store`
    #    from raw `ledger_dir` before dereferencing symlinks for exact parity with `ledger.py:116`).
    # 2. `<ledger_dir>/shards` if present.
    # 3. Direct shard-like files inside `<ledger_dir>` itself.
    shard_dirs: list[Path] = []
    seen_dirs: set[Path] = set()

    store_override = (os.environ.get(ledger.STORE_ENV) or "").strip()
    if store_override:
        store_dir = _realpath(Path(store_override))
        protected_dirs.add(store_dir)
        store_shards = store_dir / "shards"
        if store_shards.is_dir():
            seen_dirs.add(_realpath(store_shards))
            shard_dirs.append(store_shards)
    elif store_value is not None:
        store_dir = _realpath(raw_ledger_dir / store_value.strip())
        protected_dirs.add(store_dir)
        store_shards = store_dir / "shards"
        if store_shards.is_dir():
            seen_dirs.add(_realpath(store_shards))
            shard_dirs.append(store_shards)

    local_shards = resolved_ledger_dir / "shards"
    if local_shards.is_dir() and _realpath(local_shards) not in seen_dirs:
        seen_dirs.add(_realpath(local_shards))
        shard_dirs.append(local_shards)

    found_manifest_shards: set[str] = set()
    protected_symlink_targets: set[Path] = set()
    reclaimable_seen: set[Path] = set()

    def _classify_shard_file(fpath: Path) -> None:
        fname = fpath.name
        real = _realpath(fpath)
        fsize = _path_size_bytes(fpath)
        if fname in LEDGER_CONTROL_FILES or fname.endswith(".lock"):
            protected.append(
                ProtectedEntry(
                    path=fpath,
                    resolved_path=real,
                    category="ledger_control",
                    reason=f"ledger control file ({fname})",
                    byte_size=fsize,
                )
            )
            return
        if _is_comment_protected(fpath, artifacts_root):
            protected.append(
                ProtectedEntry(
                    path=fpath,
                    resolved_path=real,
                    category="comment_protected",
                    reason=f"unconditional comment-* protection ({fname})",
                    byte_size=fsize,
                )
            )
            return
        if fname in manifest_shard_names or real.name in manifest_shard_names:
            if fname in manifest_shard_names:
                found_manifest_shards.add(fname)
            if real.name in manifest_shard_names:
                found_manifest_shards.add(real.name)
            protected.append(
                ProtectedEntry(
                    path=fpath,
                    resolved_path=real,
                    category="ledger_shard",
                    reason="pinned in ledger/shards.json",
                    byte_size=fsize,
                )
            )
            return
        if fpath.is_symlink():
            protected_symlink_targets.add(real)
            protected.append(
                ProtectedEntry(
                    path=fpath,
                    resolved_path=real,
                    category="ledger_symlink",
                    reason=f"symlink in ledger directory left untouched ({fname})",
                    byte_size=fsize,
                )
            )
            return
        if not _is_shard_candidate_name(fname):
            protected.append(
                ProtectedEntry(
                    path=fpath,
                    resolved_path=real,
                    category="ledger_non_shard",
                    reason=f"non-shard file in ledger directory left untouched ({fname})",
                    byte_size=fsize,
                )
            )
            return
        if real in protected_symlink_targets or real in reclaimable_seen:
            return
        reclaimable_seen.add(real)
        reclaimable.append(
            ReclaimableEntry(
                path=fpath,
                resolved_path=real,
                bucket="orphan_ledger_shard",
                byte_size=fsize,
                reason=f"orphan shard file absent from {shards_json.name}",
            )
        )

    # Process symlinks before regular files so any regular file referenced by a symlink in `shards/`
    # is already recorded in `protected_symlink_targets` and never classified as reclaimable.
    shard_entries: list[Path] = []
    for sdir in shard_dirs:
        protected_dirs.add(_realpath(sdir))
        for item in sorted(sdir.iterdir(), key=lambda p: p.name):
            if item.is_file() or item.is_symlink():
                shard_entries.append(item)

    for item in sorted(resolved_ledger_dir.iterdir(), key=lambda p: p.name):
        if not (item.is_file() or item.is_symlink()):
            continue
        if item.name in LEDGER_CONTROL_FILES:
            continue
        if item.name.endswith(".lock") or item.is_symlink() or item.name in manifest_shard_names or _is_shard_candidate_name(item.name):
            shard_entries.append(item)

    for item in shard_entries:
        if item.is_symlink():
            _classify_shard_file(item)
    for item in shard_entries:
        if not item.is_symlink():
            _classify_shard_file(item)

    missing_shards = sorted(manifest_shard_names - found_manifest_shards)
    if missing_shards:
        warnings.append(
            f"{len(missing_shards)} shard(s) listed in {shards_json} not found on disk: {', '.join(missing_shards[:5])}"
        )

    return protected, reclaimable, manifest_shard_names, protected_dirs, warnings


def _assert_protection_invariants(
    *,
    artifacts_root: Path,
    reclaimable: Sequence[ReclaimableEntry],
    protected: Sequence[ProtectedEntry],
    active_release_names: frozenset[str],
    live_pointer_targets: Mapping[Path, tuple[str, str]],
    manifest_shard_names: frozenset[str],
    protected_ledger_dirs: frozenset[Path],
) -> None:
    """Fail-closed invariant gate asserted BEFORE any reclaimable entry is emitted.

    Raises `ProtectionInvariantError` if any candidate violates an unconditional
    protection rule.
    """
    resolved_root = _realpath(artifacts_root)
    protected_resolved = {p.resolved_path for p in protected}
    live_targets_resolved = {_realpath(p) for p in live_pointer_targets}

    for item in reclaimable:
        raw = item.path
        real = item.resolved_path

        # 0. Strict reclaimable bucket & symlink check.
        if item.bucket not in ALLOWED_RECLAIMABLE_BUCKETS:
            raise ProtectionInvariantError(f"Unsupported reclaimable bucket {item.bucket!r} for {raw}")
        if raw.is_symlink():
            raise ProtectionInvariantError(f"Invariant violation: symlink cannot be reclaimable: {raw}")

        # 1. Unconditional `comment-*` protection (path, ancestors inside artifacts_root, or realpath).
        if _is_comment_protected(raw, artifacts_root) or _is_comment_protected(real, resolved_root):
            raise ProtectionInvariantError(f"Invariant violation: comment-* path cannot be reclaimable: {raw}")

        # 2. Never reclaim active release directories, their ancestors, or their descendants.
        for candidate, root in ((raw, artifacts_root), (real, resolved_root)):
            if candidate.name in active_release_names:
                raise ProtectionInvariantError(
                    f"Invariant violation: active release {candidate.name!r} cannot be reclaimable: {raw}"
                )
            if _is_within(candidate, root):
                rel = candidate.relative_to(root)
                if any(part in active_release_names for part in rel.parts):
                    raise ProtectionInvariantError(
                        f"Invariant violation: active release descendant cannot be reclaimable: {raw}"
                    )

        # 3. Never reclaim any live pointer target, its ancestor, or its descendant.
        for ptr in live_targets_resolved:
            if real == ptr or _is_strict_ancestor(real, ptr) or _is_within(real, ptr):
                raise ProtectionInvariantError(
                    f"Invariant violation: live pointer target {ptr} overlaps reclaimable candidate {raw}"
                )

        # 4. Shared runtime & pinned evidence invariants.
        for candidate, root in ((raw, artifacts_root), (real, resolved_root)):
            if _is_within(candidate, root) and candidate != root:
                top_name = candidate.relative_to(root).parts[0]
                if top_name in _SHARED_PROTECTED_NAMES:
                    # Only explicitly classified orphan shard files inside `spicyentities-ledger/shards` are allowed.
                    if not (
                        top_name == "spicyentities-ledger"
                        and item.bucket == "orphan_ledger_shard"
                        and len(candidate.relative_to(root).parts) >= 2
                    ):
                        raise ProtectionInvariantError(
                            f"Invariant violation: shared protected artifact {top_name!r} cannot be reclaimable: {raw}"
                        )
                if _is_phase2_root_name(top_name):
                    rel_parts = candidate.relative_to(root).parts
                    if not (item.bucket == "phase2_scratch" and len(rel_parts) == 2 and rel_parts[1] == "scratch"):
                        raise ProtectionInvariantError(
                            f"Invariant violation: pinned phase2 artifact cannot be reclaimable: {raw}"
                        )

        # 5. Ledger manifest & control file invariants.
        if raw.name in LEDGER_CONTROL_FILES or raw.name.endswith(".lock"):
            raise ProtectionInvariantError(f"Invariant violation: ledger control file cannot be reclaimable: {raw}")
        if raw.name in manifest_shard_names or real.name in manifest_shard_names:
            raise ProtectionInvariantError(
                f"Invariant violation: shard listed in ledger/shards.json cannot be reclaimable: {raw}"
            )
        if real in protected_ledger_dirs:
            raise ProtectionInvariantError(
                f"Invariant violation: ledger directory itself cannot be reclaimable: {raw}"
            )

        # 6. Disjointness: no reclaimable path may equal or contain (be an ancestor of) any protected entry.
        if real in protected_resolved:
            raise ProtectionInvariantError(f"Invariant violation: protected path listed as reclaimable: {raw}")
        for prot in protected_resolved:
            if _is_strict_ancestor(real, prot):
                raise ProtectionInvariantError(
                    f"Invariant violation: reclaimable directory {raw} contains protected path {prot}"
                )

        # 7. Deep directory walk invariant: no reclaimable directory may contain any nested `comment-*`
        #    entry (or symlink resolving to `comment-*`) or any nested active release name.
        if raw.is_dir() and not raw.is_symlink():
            walk_stack: list[Path] = [raw]
            while walk_stack:
                cur = walk_stack.pop()
                try:
                    with os.scandir(cur) as dir_entries:
                        children = list(dir_entries)
                except OSError as exc:
                    raise ProtectionInvariantError(
                        f"Invariant violation: unreadable directory inside reclaimable candidate {cur}: {exc}"
                    ) from exc
                for child in children:
                    cpath = Path(child.path)
                    cname = child.name
                    if cname.startswith("comment-") or (
                        child.is_symlink() and _is_comment_protected(cpath, resolved_root)
                    ):
                        raise ProtectionInvariantError(
                            f"Invariant violation: reclaimable directory {raw} contains comment-* entry {cpath}"
                        )
                    if cname in active_release_names:
                        raise ProtectionInvariantError(
                            f"Invariant violation: reclaimable directory {raw} contains active release {cpath}"
                        )
                    if child.is_dir(follow_symlinks=False):
                        walk_stack.append(cpath)


def plan_gc(
    artifacts_root: Path,
    *,
    ledger_dir: Path | None = None,
    selection_jsons: Sequence[Path] = (),
    active_releases: Sequence[str] = (),
    dry_run: bool = True,
) -> dict[str, Any]:
    """Build a strictly read-only dry-run local artifact GC plan with fail-closed invariants."""
    if dry_run is not True:
        raise ValueError("Destructive GC execution is disabled; artifact_gc is strictly read-only (--dry-run only).")

    raw_root = Path(artifacts_root)
    if not raw_root.exists():
        raise FileNotFoundError(f"Artifacts root does not exist: {raw_root}")
    resolved_root = raw_root.resolve(strict=True)
    if not resolved_root.is_dir():
        raise NotADirectoryError(f"Artifacts root is not a directory: {resolved_root}")

    effective_active_releases = frozenset(DEFAULT_ACTIVE_RELEASES) | frozenset(
        name.strip() for name in active_releases if name and name.strip()
    )
    resolved_selections = [Path(p) for p in selection_jsons]

    live_pointer_targets, pointer_records, warnings = _discover_live_pointers(
        resolved_root,
        active_release_names=effective_active_releases,
        selection_jsons=resolved_selections,
    )

    protected: list[ProtectedEntry] = []
    reclaimable: list[ReclaimableEntry] = []
    protected_seen: set[Path] = set()

    def _add_protected(path: Path, category: str, reason: str, *, byte_size: int | None = None) -> None:
        real = _realpath(path)
        if real in protected_seen:
            return
        protected_seen.add(real)
        protected.append(
            ProtectedEntry(
                path=path,
                resolved_path=real,
                category=category,
                reason=reason,
                byte_size=byte_size,
            )
        )

    # Inspect optional ledger directory and its shard store first so shard store dirs are known.
    manifest_shard_names: set[str] = set()
    protected_ledger_dirs: set[Path] = set()
    if ledger_dir is not None:
        l_prot, l_reclaim, manifest_shard_names, protected_ledger_dirs, l_warn = _inspect_ledger(
            Path(ledger_dir), artifacts_root=resolved_root
        )
        warnings.extend(l_warn)
        for entry in l_prot:
            _add_protected(entry.path, entry.category, entry.reason, byte_size=entry.byte_size)
        reclaimable.extend(l_reclaim)

    # Record live pointer targets inside artifacts_root explicitly in `protected`.
    for target_path, (category, reason) in sorted(live_pointer_targets.items(), key=lambda kv: str(kv[0])):
        real_target = _realpath(target_path)
        if _is_within(real_target, resolved_root) and real_target != resolved_root:
            display_path = target_path if target_path.is_symlink() else real_target
            _add_protected(display_path, category, reason)

    # Classify top-level entries inside `artifacts_root`.
    untouched_non_target_count = 0
    for entry in sorted(resolved_root.iterdir(), key=lambda p: p.name):
        name = entry.name
        real = _realpath(entry)

        # Rule 1: Unconditional `comment-*` protection.
        if _is_comment_protected(entry, resolved_root):
            _add_protected(entry, "comment_protected", "unconditional comment-* protection")
            continue

        # Rule 2: Top-level active release directory.
        if name in effective_active_releases:
            _add_protected(entry, "active_release", f"active release directory ({name})")
            continue

        # Rule 3: Shared runtime & pinned evidence directories.
        if name in _SHARED_PROTECTED_NAMES:
            _add_protected(entry, _SHARED_PROTECTED_NAMES[name], f"shared protected artifact ({name})")
            continue

        # Rule 4: Pinned phase2 bundles (`phase2` or `spicyentities-phase2-*`): protect root + non-scratch,
        # classify `<root>/scratch` as reclaimable unless it is a symlink or referenced by a live pointer.
        if _is_phase2_root_name(name) and entry.is_dir() and not entry.is_symlink():
            _add_protected(entry, "pinned_phase2_bundles", f"pinned phase2 bundles ({name}; scratch excluded)")
            scratch = entry / "scratch"
            if scratch.is_symlink():
                _add_protected(scratch, "symlink_entry", f"symlink {name}/scratch left untouched")
            elif scratch.exists():
                scratch_real = _realpath(scratch)
                if (
                    _is_comment_protected(scratch, resolved_root)
                    or scratch_real in live_pointer_targets
                    or any(
                        _is_within(ptr, scratch_real) or _is_within(scratch_real, ptr)
                        for ptr in (_realpath(p) for p in live_pointer_targets)
                    )
                ):
                    _add_protected(
                        scratch,
                        "live_pointer_target",
                        f"{name}/scratch protected by live pointer or comment-* descendant",
                    )
                else:
                    reclaimable.append(
                        ReclaimableEntry(
                            path=scratch,
                            resolved_path=scratch_real,
                            bucket="phase2_scratch",
                            byte_size=_path_size_bytes(scratch),
                            reason=f"reclaimable phase2 scratch workspace ({name}/scratch)",
                        )
                    )
            continue

        # Rule 5: Top-level `spicyentities-*` directories (not already protected as shared/phase2).
        if name.startswith("spicyentities-"):
            # Protect if this directory is a live pointer target, encloses any live pointer / active release,
            # or is a protected ledger store directory.
            live_reason: tuple[str, str] | None = live_pointer_targets.get(real) or live_pointer_targets.get(entry)
            if live_reason is None:
                for ptr_path, (pcat, preason) in live_pointer_targets.items():
                    ptr_real = _realpath(ptr_path)
                    if ptr_real == real or _is_strict_ancestor(real, ptr_real) or _is_within(real, ptr_real):
                        live_reason = (pcat, preason)
                        break
            if live_reason is None and (
                real in protected_ledger_dirs or any(_is_strict_ancestor(real, ld) for ld in protected_ledger_dirs)
            ):
                live_reason = ("ledger_shard_store", "contains pinned ledger shard store")

            if live_reason is not None:
                _add_protected(entry, live_reason[0], live_reason[1])
            elif entry.is_dir() and not entry.is_symlink():
                reclaimable.append(
                    ReclaimableEntry(
                        path=entry,
                        resolved_path=real,
                        bucket="unpinned_spicyentities_dir",
                        byte_size=_path_size_bytes(entry),
                        reason="unpinned superseded spicyentities-* directory not referenced by any live pointer or active release",
                    )
                )
            else:
                # Non-directory or symlink `spicyentities-*` entry: fail closed (untouched).
                _add_protected(entry, "non_directory_entry", "non-directory spicyentities-* entry left untouched")
            continue

        # Non-target sibling artifact (never touched by GC).
        untouched_non_target_count += 1

    # Deduplicate reclaimable entries by resolved path to prevent double-counting.
    deduped_reclaimable: list[ReclaimableEntry] = []
    seen_reclaimable_real: set[Path] = set()
    for item in reclaimable:
        if item.resolved_path in seen_reclaimable_real:
            continue
        seen_reclaimable_real.add(item.resolved_path)
        deduped_reclaimable.append(item)
    reclaimable = deduped_reclaimable

    # Hard fail-closed assertion BEFORE emitting any reclaimable entry!
    _assert_protection_invariants(
        artifacts_root=resolved_root,
        reclaimable=reclaimable,
        protected=protected,
        active_release_names=effective_active_releases,
        live_pointer_targets=live_pointer_targets,
        manifest_shard_names=frozenset(manifest_shard_names),
        protected_ledger_dirs=frozenset(protected_ledger_dirs),
    )

    reclaimable_sorted = sorted(reclaimable, key=lambda item: (-item.byte_size, str(item.path)))
    protected_sorted = sorted(protected, key=lambda item: str(item.path))

    buckets: dict[str, dict[str, Any]] = {}
    for bucket_name in sorted(ALLOWED_RECLAIMABLE_BUCKETS):
        items = [r for r in reclaimable_sorted if r.bucket == bucket_name]
        b_bytes = sum(r.byte_size for r in items)
        buckets[bucket_name] = {
            "count": len(items),
            "bytes": b_bytes,
            "humanBytes": format_bytes(b_bytes),
        }

    total_reclaimable_bytes = sum(r.byte_size for r in reclaimable_sorted)
    protected_comment_count = sum(1 for p in protected_sorted if p.category == "comment_protected")
    protected_ledger_shards = sum(1 for p in protected_sorted if p.category == "ledger_shard")

    report: dict[str, Any] = {
        "command": "gc",
        "schemaVersion": SCHEMA_VERSION,
        "checkedAt": _utc_now_iso(),
        "ok": True,
        "dryRun": True,
        "deleted": 0,
        "artifactsRoot": str(resolved_root),
        "ledgerDir": str(Path(ledger_dir).resolve()) if ledger_dir is not None else None,
        "selectionJsons": [str(p) for p in resolved_selections],
        "activeReleases": sorted(effective_active_releases),
        "pointers": pointer_records,
        "totals": {
            "reclaimableCount": len(reclaimable_sorted),
            "reclaimableBytes": total_reclaimable_bytes,
            "reclaimableHumanBytes": format_bytes(total_reclaimable_bytes),
            "protectedCount": len(protected_sorted),
            "protectedCommentDirs": protected_comment_count,
            "protectedLedgerShards": protected_ledger_shards,
            "untouchedNonTargetEntries": untouched_non_target_count,
        },
        "buckets": buckets,
        "reclaimable": [r.as_json() for r in reclaimable_sorted],
        "protected": [p.as_json() for p in protected_sorted],
        "warnings": warnings,
    }
    report["humanSummary"] = format_human_summary(report)
    return report


def format_human_summary(report: Mapping[str, Any]) -> str:
    """Render a concise plain-text summary of a read-only dry-run GC plan."""
    totals = report["totals"]
    lines = [
        f"SpicyEntities Artifact GC (DRY-RUN ONLY — 0 files deleted)",
        f"  Artifacts root: {report['artifactsRoot']}",
    ]
    if report.get("ledgerDir"):
        lines.append(f"  Ledger dir:     {report['ledgerDir']}")
    lines.append(f"  Active releases: {', '.join(report.get('activeReleases') or ())}")
    lines.append(
        f"  Protected:      {totals['protectedCount']} entries "
        f"(comment-*={totals['protectedCommentDirs']}, ledger shards={totals['protectedLedgerShards']})"
    )
    lines.append(
        f"  Reclaimable:    {totals['reclaimableCount']} entries, "
        f"{totals['reclaimableHumanBytes']} ({totals['reclaimableBytes']:,} bytes)"
    )
    lines.append("")
    lines.append("Reclaimable buckets:")
    for bucket_name, stats in sorted((report.get("buckets") or {}).items()):
        lines.append(f"  - {bucket_name}: {stats['count']} entries, {stats['humanBytes']} ({stats['bytes']:,} bytes)")
    reclaimable = list(report.get("reclaimable") or ())
    if reclaimable:
        lines.append("")
        lines.append("Reclaimable entries:")
        for entry in reclaimable:
            lines.append(
                f"  - [{entry['bucket']}] {entry['path']} ({entry['humanBytes']}) — {entry['reason']}"
            )
    warnings = list(report.get("warnings") or ())
    if warnings:
        lines.append("")
        lines.append("Warnings:")
        for warning in warnings:
            lines.append(f"  - {warning}")
    return "\n".join(lines) + "\n"


def add_gc_arguments(parser: argparse.ArgumentParser) -> argparse.ArgumentParser:
    """Attach read-only dry-run GC CLI arguments to a parser or subparser."""
    parser.add_argument(
        "--dry-run",
        action="store_true",
        default=False,
        help="Required read-only dry-run mode (no files are ever deleted)",
    )
    parser.add_argument(
        "--artifacts-root",
        type=Path,
        default=REPO_ROOT.parent / "artifacts",
        help="Local artifacts directory to inspect (default: ../artifacts)",
    )
    parser.add_argument(
        "--ledger-dir",
        type=Path,
        default=None,
        help="Optional ledger directory containing shards.json, head.json, and entity-ids.jsonl",
    )
    parser.add_argument(
        "--selection-json",
        type=Path,
        action="append",
        default=[],
        help="Optional SpicyGov or comment-follow selection.json pointer (repeatable)",
    )
    parser.add_argument(
        "--active-release",
        action="append",
        default=[],
        help="Additional active release directory name to protect (repeatable; v67/public67/v68/public68 always included)",
    )
    parser.add_argument(
        "--json",
        action="store_true",
        default=False,
        dest="json_output",
        help="Emit full structured JSON report to stdout instead of the human summary",
    )
    parser.add_argument(
        "--json-report",
        type=Path,
        default=None,
        help="Optional path to write the full structured JSON report atomically",
    )
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        prog="python -m spicyentities.artifact_gc",
        description="Read-only pointer-aware dry-run local artifact GC planner.",
    )
    add_gc_arguments(parser)
    args = parser.parse_args(argv)
    if not args.dry_run:
        parser.error("artifact_gc is strictly read-only and requires --dry-run (no delete mode is supported)")
    report = plan_gc(
        args.artifacts_root,
        ledger_dir=args.ledger_dir,
        selection_jsons=args.selection_json,
        active_releases=args.active_release,
        dry_run=True,
    )
    if args.json_report is not None:
        from spicyentities.refresh import _write_json_atomic

        _write_json_atomic(args.json_report, report)
    if args.json_output:
        print(json.dumps(report, indent=2, sort_keys=True))
    else:
        print(report["humanSummary"], end="")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
