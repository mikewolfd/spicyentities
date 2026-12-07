"""Unified CLI for inspecting and invoking SpicyEntities acquisition & bundle-builder pipelines.

Usage:
    python -m spicyentities.acquisitions list [--family <FAMILY>] [--json]
    python -m spicyentities.acquisitions describe <source_id> [--json]
    python -m spicyentities.acquisitions run <source_id> [args...]
"""

from __future__ import annotations

import argparse
import importlib
import json
import sys
from collections.abc import Sequence

from spicyentities.acquisitions.registry import describe_source, get_source, list_sources


def _format_table(specs: Sequence[object]) -> str:
    lines = [f"{'SOURCE':<14} {'FAMILY':<10} {'BUNDLE':<14} TITLE"]
    lines.append("-" * 80)
    for spec in specs:
        lines.append(f"{spec.source_id:<14} {spec.family:<10} {spec.bundle:<14} {spec.title}")  # type: ignore[attr-defined]
    return "\n".join(lines)


def _format_description(info: dict[str, object]) -> str:
    lines = [
        f"Source:          {info['source_id']} ({info['title']})",
        f"Family / Bundle: {info['family']} / {info['bundle']}",
        f"Module:          {info['module']}",
        f"Pinning policy:  {info['pinning_policy']}",
        f"Audience policy: {info['audience_policy']}",
        f"Statutory notes: {info['statutory_notes']}",
        "Upstream URLs:",
    ]
    urls = info.get("upstream_urls") or ()
    if urls:
        for url in urls:  # type: ignore[union-attr]
            lines.append(f"  - {url}")
    else:
        lines.append("  (none: local/adjudication artifact)")
    lines.append("Expected outputs:")
    for out in info.get("expected_outputs") or ():  # type: ignore[union-attr]
        lines.append(f"  - {out}")
    return "\n".join(lines)


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        prog="python -m spicyentities.acquisitions",
        description="Catalog and invoke SpicyEntities upstream acquisition and bundle-builder pipelines.",
    )
    sub = parser.add_subparsers(dest="command", required=True)

    list_p = sub.add_parser("list", help="List all registered acquisition pipelines")
    list_p.add_argument("--family", help="Filter by family (e.g. P1, P4, GOV, RL, VOTEVIEW, WIT, EST)")
    list_p.add_argument("--json", action="store_true", dest="as_json", help="Emit JSON output")

    desc_p = sub.add_parser("describe", help="Show upstream URLs, pinning policy, and outputs for one source")
    desc_p.add_argument("source_id", help="Registered source ID (see `list`)")
    desc_p.add_argument("--json", action="store_true", dest="as_json", help="Emit JSON output")

    run_p = sub.add_parser(
        "run",
        help="Forward arguments to a registered source module CLI (supports --help)",
        add_help=False,
    )
    run_p.add_argument("source_id", nargs="?", help="Registered source ID")
    run_p.add_argument("extra_args", nargs=argparse.REMAINDER, help="Arguments forwarded to the module CLI")

    args = parser.parse_args(argv)

    if args.command == "list":
        specs = list_sources(family=args.family)
        if args.as_json:
            print(json.dumps([s.as_dict() for s in specs], indent=2))
        else:
            print(_format_table(specs))
        return 0

    if args.command == "describe":
        try:
            info = describe_source(args.source_id)
        except KeyError as exc:
            print(str(exc), file=sys.stderr)
            return 2
        if args.as_json:
            print(json.dumps(info, indent=2))
        else:
            print(_format_description(info))
        return 0

    if not args.source_id or args.source_id in ("-h", "--help"):
        print("Usage: python -m spicyentities.acquisitions run <source_id> [module args...]")
        return 0
    try:
        spec = get_source(args.source_id)
    except KeyError as exc:
        print(str(exc), file=sys.stderr)
        return 2

    mod = importlib.import_module(spec.module)
    entry = getattr(mod, "run_cli", None) or getattr(mod, "main", None)
    if entry is None:
        print(f"Module {spec.module} exposes neither run_cli() nor main()", file=sys.stderr)
        return 2
    forwarded = list(args.extra_args)
    if forwarded and forwarded[0] == "--":
        forwarded = forwarded[1:]
    return int(entry(forwarded))


if __name__ == "__main__":
    raise SystemExit(main())
