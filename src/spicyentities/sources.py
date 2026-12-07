"""Source health v1 (crosscutting plan H0-H3): is each upstream still where, and what, we pinned?

The baseline is the receipts the pinned acquisition bundles already carry (`bundles/phase2.pin.json`);
`receipt_captures()` normalizes their four formats (P1 `files[]`, P2 a list, P3 `captures[]`, P4/P5
JSONL) into one list, so re-acquiring a source re-pins its baseline and no second baseline file can
drift. `sources/registry.json` is the config: one probe per source, its expected cadence and band,
and the retired hosts that acquisition must never name again.

Each probe sorts its source into one status. `live` is recorded only; `changed` (a new upstream
version) is information, a re-acquire line; every other status is an alert: `drifted` (a count or
size outside its band), `stale` (no version change for over twice the cadence), `moved` (a redirect
to another registrable domain, or a permanent redirect of a file), `soft-dead` (a 200 with the wrong
content type or a retirement page), `auth` (401/403), `unreachable` (DNS, 404/410, 5xx), and `dead`
(unreachable on three consecutive runs, read from the earlier `health-*.json` in the output folder).

    uv run python -m spicyentities.sources health --out <dir>   # writes <dir>/health-<UTC date>.json
    uv run python -m spicyentities.sources receipts             # the merged baseline
    uv run python -m spicyentities.sources refuse-retired <paths...>   # exit 1 if any names a retired host

Probes are anonymous (User-Agent `spicyentities-acquire/1.0`), about 20 requests, seconds in all.
Run before every landing; the weekly scheduled run waits for the owner's push approval (plan D8).
"""

from __future__ import annotations

import argparse
import json
import re
import urllib.error
import urllib.parse
import urllib.request
from collections.abc import Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from email.utils import parsedate_to_datetime
from pathlib import Path
from typing import Any

from spicyentities.bundles import load_pins
from spicyentities.paths import REPO_ROOT

REGISTRY_PATH = REPO_ROOT / "sources/registry.json"
USER_AGENT = "spicyentities-acquire/1.0"
ALERTS = ("drifted", "stale", "moved", "soft-dead", "auth", "unreachable", "dead")
STATUSES = ("live", "changed", *ALERTS)
DEAD_AFTER = 3  # consecutive unreachable runs
RETIREMENT_WORDS = re.compile(rb"retired|decommissioned|no longer (available|maintained|supported)|has moved", re.I)


# -- the merged receipts (H0) ---------------------------------------------------------------------
def receipt_captures() -> list[dict[str, Any]]:
    """Every capture the pinned receipts record, in one shape: bundle, url, sha256, bytes, fetched_at, version."""
    out: list[dict[str, Any]] = []

    def add(bundle: str, r: Mapping[str, Any], **extra: Any) -> None:
        out.append({"bundle": bundle, "url": r.get("url"), "sha256": r.get("sha256"), "bytes": r.get("bytes"),
                    "fetched_at": r.get("fetched_at"), "upstream_version": r.get("upstream_version"),
                    **{k: r[k] for k in ("records", "golden_copy_publish_date", "generation_prefix") if k in r},
                    **extra})

    pins = load_pins()  # I1: one manifest read for every file listed and read
    for name, pinned in sorted(pins.items()):
        if not name.endswith("receipts") and "-receipts-" not in name:
            continue
        body = pins.bytes(name)
        if pinned.path.suffix == ".jsonl":  # P4, P5
            for line in body.decode("utf-8").splitlines():
                if line.strip():
                    add(pinned.bundle, json.loads(line))
            continue
        doc = json.loads(body)
        if isinstance(doc, list):  # P2, VOTEVIEW-R2 (skip non-capture metadata objects such as supersedes_pin)
            for r in doc:
                if r.get("url") and r.get("sha256"):
                    add(pinned.bundle, r)
        elif "files" in doc:  # P1: one git commit; GOV-B and ACQ-RL4 date each file
            for r in doc["files"]:
                add(pinned.bundle, r, upstream_version=doc.get("upstream_commit") or r.get("upstream_commit")
                    or r.get("upstream_version"), commit_date=doc.get("upstream_commit_date"))
        else:  # P3
            for r in doc.get("captures", []) + doc.get("property_entitydata", []):
                add(pinned.bundle, r)
    return out


# -- HTTP (a fetcher is injected, so tests replay recorded responses) --------------------------
@dataclass(slots=True)
class Response:
    status: int | None
    headers: dict[str, str] = field(default_factory=dict)  # lower-case names
    body: bytes = b""
    url: str = ""
    redirects: list[tuple[int, str]] = field(default_factory=list)
    error: str | None = None


Fetch = Callable[[str, str, Mapping[str, str], bytes | None], Response]


class _Recorder(urllib.request.HTTPRedirectHandler):
    def __init__(self) -> None:
        self.chain: list[tuple[int, str]] = []

    def redirect_request(self, req, fp, code, msg, headers, newurl):  # noqa: ANN001, ANN201
        self.chain.append((code, newurl))
        return super().redirect_request(req, fp, code, msg, headers, newurl)


def http_fetch(method: str, url: str, headers: Mapping[str, str], data: bytes | None) -> Response:
    recorder = _Recorder()
    opener = urllib.request.build_opener(recorder)
    request = urllib.request.Request(url, data=data, method=method, headers={"User-Agent": USER_AGENT, **headers})
    try:
        with opener.open(request, timeout=60) as reply:
            body = reply.read(2_000_000) if method != "HEAD" else b""
            return Response(reply.status, {k.lower(): v for k, v in reply.headers.items()}, body, reply.url,
                            recorder.chain)
    except urllib.error.HTTPError as exc:
        return Response(exc.code, {k.lower(): v for k, v in exc.headers.items()}, exc.read(200_000), url,
                        recorder.chain)
    except (urllib.error.URLError, TimeoutError, OSError) as exc:
        return Response(None, url=url, redirects=recorder.chain, error=f"{type(exc).__name__}: {exc}")


def registrable(url: str) -> str:
    host = urllib.parse.urlsplit(url).hostname or ""
    return ".".join(host.split(".")[-2:])


# -- classification -----------------------------------------------------------------------------
@dataclass(slots=True)
class Result:
    source: str
    probe: str
    status: str
    detail: str
    observed: dict[str, Any] = field(default_factory=dict)


def _transport(source: Mapping[str, Any], r: Response, *, expect_html: bool = False) -> tuple[str, str] | None:
    """The status a failed or misdirected response earns, or None when the response is usable."""
    if r.status is None:
        return "unreachable", r.error or "no response"
    allowed = {registrable(source["url"]), *source.get("redirect_domains", ())}
    for code, target in r.redirects:
        if registrable(target) not in allowed:
            return "moved", f"{code} redirect to {target}"
        if code in (301, 308) and source.get("probe") == "http-file":
            return "moved", f"permanent {code} redirect to {target}"
    if r.status in (401, 403):
        return "auth", f"HTTP {r.status}"
    if r.status in (404, 410) or r.status >= 500:
        return "unreachable", f"HTTP {r.status}"
    if r.status >= 400:
        return "unreachable", f"HTTP {r.status}"
    ctype = r.headers.get("content-type", "")
    if not expect_html and "text/html" in ctype:
        why = "retirement page" if RETIREMENT_WORDS.search(r.body) else "HTML where data was expected"
        return "soft-dead", f"200 {ctype}: {why}"
    return None


def _band(value: float, baseline: float, band: Mapping[str, Any]) -> str | None:
    if band.get("no_rise") and value > baseline:
        return f"{value:,.0f} rose above {baseline:,.0f} (any rise alerts)"
    if band.get("no_drop") and value < baseline:
        return f"{value:,.0f} fell below {baseline:,.0f} (any drop alerts)"
    pct = band.get("pct")
    if pct is not None and abs(value - baseline) > baseline * pct / 100:
        return f"{value:,.0f} is outside {baseline:,.0f} +/- {pct}%"
    return None


def _age_status(source: Mapping[str, Any], version_time: datetime | None, now: datetime) -> tuple[str, str] | None:
    if version_time is None or "cadence_days" not in source:
        return None
    limit = timedelta(days=2 * source["cadence_days"])
    if now - version_time > limit:
        return "stale", f"no new version since {version_time:%Y-%m-%d} (over twice the {source['cadence_days']}-day cadence)"
    return None


def _http_time(value: str | None) -> datetime | None:
    try:
        return parsedate_to_datetime(value) if value else None
    except (TypeError, ValueError):
        return None


def _iso(value: str | None) -> datetime | None:
    return datetime.fromisoformat(value.replace("Z", "+00:00")) if value else None


def _baseline_time(capture: Mapping[str, Any]) -> datetime:
    ts = _iso(capture.get("fetched_at"))
    if ts is None:
        return datetime.min.replace(tzinfo=UTC)
    return ts if ts.tzinfo is not None else ts.replace(tzinfo=UTC)


def _baseline(source: Mapping[str, Any], captures: Sequence[Mapping[str, Any]]) -> dict[str, Any]:
    url = source.get("baseline_url", source["url"])
    hits = [c for c in captures if c["url"] == url]
    if not hits:
        raise ValueError(f"No pinned receipt records {url} (source {source['id']})")
    return dict(max(hits, key=_baseline_time))


def probe_http_file(source, captures, fetch: Fetch, now: datetime) -> Result:
    base = _baseline(source, captures)
    version = base.get("upstream_version") or ""
    etag = (m.group(1) if (m := re.search(r'etag "?([0-9A-Za-z_-]+)"?', version, re.I)) else None)
    pinned_lm = (m.group(1) if (m := re.search(r"Last-Modified ([A-Z][a-z]{2}, .+? GMT)", version)) else None)
    r = fetch("HEAD", source["url"], {}, None)
    if (bad := _transport(source, r)) is not None:
        return Result(source["id"], "http-file", *bad)
    observed = {"etag": r.headers.get("etag"), "last_modified": r.headers.get("last-modified"),
                "content_length": r.headers.get("content-length")}
    size = int(observed["content_length"]) if (observed["content_length"] or "").isdigit() else None
    baseline_size = source.get("baseline_bytes", base.get("bytes"))
    if size is not None and baseline_size and (why := _band(size, baseline_size, source.get("band", {"pct": 5}))):
        return Result(source["id"], "http-file", "drifted", f"size {why}", observed)
    now_lm = _http_time(observed["last_modified"])
    if (stale := _age_status(source, now_lm, now)) is not None:
        return Result(source["id"], "http-file", *stale, observed)
    seen_etag = (observed["etag"] or "").strip('W/"')
    if (etag and seen_etag and etag not in seen_etag) or (
            pinned_lm and observed["last_modified"] and _http_time(pinned_lm) != now_lm):
        return Result(source["id"], "http-file", "changed",
                      f"new version (pinned {etag or pinned_lm}; now {seen_etag or observed['last_modified']})",
                      observed)
    if next_url := source.get("next_url"):
        nxt = fetch("HEAD", next_url, {}, None)
        if nxt.status == 200 and "text/html" not in nxt.headers.get("content-type", ""):
            return Result(source["id"], "http-file", "changed", f"a newer file is published: {next_url}", observed)
    return Result(source["id"], "http-file", "live", "unchanged since the pinned capture", observed)


def probe_git_commit(source, captures, fetch: Fetch, now: datetime) -> Result:
    base = _baseline(source, captures)
    r = fetch("GET", source["url"], {"Accept": "application/vnd.github+json"}, None)
    if (bad := _transport(source, r)) is not None:
        return Result(source["id"], "git-commit", *bad)
    doc = json.loads(r.body)
    sha, when = doc["sha"], _iso(doc["commit"]["committer"]["date"])
    observed = {"commit": sha, "commit_date": doc["commit"]["committer"]["date"]}
    if (stale := _age_status(source, when, now)) is not None:
        return Result(source["id"], "git-commit", *stale, observed)
    if sha != base["upstream_version"]:
        return Result(source["id"], "git-commit", "changed", f"main is {sha[:8]}; pinned {base['upstream_version'][:8]}",
                      observed)
    return Result(source["id"], "git-commit", "live", "main is the pinned commit", observed)


def probe_zenodo(source, captures, fetch: Fetch, now: datetime) -> Result:
    base = _baseline(source, captures)
    pinned = re.search(r"/records/(\d+)/", base["url"]).group(1)
    r = fetch("GET", source["url"], {"Accept": "application/json"}, None)
    if (bad := _transport(source, r)) is not None:
        return Result(source["id"], "zenodo-latest", *bad)
    doc = json.loads(r.body)
    observed = {"record": str(doc["id"]), "version": doc["metadata"].get("version"),
                "publication_date": doc["metadata"].get("publication_date")}
    published = _iso(observed["publication_date"] + "T00:00:00+00:00") if observed["publication_date"] else None
    if (stale := _age_status(source, published, now)) is not None:
        return Result(source["id"], "zenodo-latest", *stale, observed)
    if observed["record"] != pinned:
        return Result(source["id"], "zenodo-latest", "changed",
                      f"latest is {observed['version']} (record {observed['record']}); pinned record {pinned}", observed)
    return Result(source["id"], "zenodo-latest", "live", f"latest is the pinned {observed['version']}", observed)


def probe_sparql_counts(source, captures, fetch: Fetch, now: datetime) -> Result:
    observed, problems = {}, []
    for q in source["queries"]:
        data = urllib.parse.urlencode({"query": q["sparql"]}).encode()
        r = fetch("POST", source["url"], {"Accept": "application/sparql-results+json",
                                          "Content-Type": "application/x-www-form-urlencoded"}, data)
        if (bad := _transport(source, r)) is not None:
            return Result(source["id"], "sparql-count", bad[0], f"{q['name']}: {bad[1]}", observed)
        value = int(json.loads(r.body)["results"]["bindings"][0]["n"]["value"])
        observed[q["name"]] = value
        if why := _band(value, q["baseline"], q.get("band", {"pct": 5})):
            problems.append(f"{q['name']} {why}")
    if problems:
        return Result(source["id"], "sparql-count", "drifted", "; ".join(problems), observed)
    return Result(source["id"], "sparql-count", "live", "every count within its band", observed)


def probe_gleif(source, captures, fetch: Fetch, now: datetime) -> Result:
    observed, problems = {}, []
    for ra, receipt_url_prefix in source["registration_authorities"].items():
        baseline = sum(c.get("records") or 0 for c in captures if (c["url"] or "").startswith(receipt_url_prefix))
        url = f"{source['url']}?filter%5Bentity.registeredAt%5D={ra}&page%5Bsize%5D=1"
        r = fetch("GET", url, {"Accept": "application/vnd.api+json"}, None)
        if (bad := _transport(source, r)) is not None:
            return Result(source["id"], "gleif-count", bad[0], f"{ra}: {bad[1]}", observed)
        total = int(json.loads(r.body)["meta"]["pagination"]["total"])
        observed[ra] = {"total": total, "baseline": baseline}
        if why := _band(total, baseline, source.get("band", {"pct": 5})):
            problems.append(f"{ra} {why}")
    if problems:
        return Result(source["id"], "gleif-count", "drifted", "; ".join(problems), observed)
    return Result(source["id"], "gleif-count", "live", "registration-authority counts within band", observed)


def probe_in_stack(source, captures, fetch: Fetch, now: datetime) -> Result:
    """Lag only: liveness of the spicy-regs tables belongs to spicy-regs' own freshness checks."""
    r = fetch("GET", source["url"], {"Accept": "application/json"}, None)
    if (bad := _transport(source, r)) is not None:
        return Result(source["id"], "in-stack-lag", *bad)
    families = json.loads(r.body)["families"]
    observed, behind = {}, []
    for c in captures:
        prefix = c.get("generation_prefix")
        if not prefix:
            continue
        family = prefix.split("/")[1]
        current = families.get(family)
        if current is None:
            return Result(source["id"], "in-stack-lag", "unreachable", f"family {family} is not published", observed)
        observed[family] = {"pinned": prefix.rsplit("/", 1)[1][:12], "current": current["prefix"].rsplit("/", 1)[1][:12],
                            "current_published_at": current.get("publishedAt")}
        if current["prefix"] != prefix:
            behind.append(f"{family} (published {current.get('publishedAt')})")
    if behind:
        return Result(source["id"], "in-stack-lag", "changed", "newer generations: " + ", ".join(sorted(set(behind))),
                      observed)
    return Result(source["id"], "in-stack-lag", "live", "every pinned generation is current", observed)


def probe_pinned_copies(source, captures, fetch: Fetch, now: datetime) -> Result:
    """Raw-data safety: every pinned bundle file is still present with its pinned bytes."""
    missing, changed = [], []
    pins = load_pins()
    for name, pinned in sorted(pins.items()):
        try:
            pinned.read_bytes()
        except ValueError as exc:
            (missing if "missing" in str(exc) else changed).append(name)
    observed = {"files": len(pins), "missing": missing, "changed": changed}
    if missing:
        return Result(source["id"], "pinned-copies", "unreachable", f"missing: {', '.join(missing)}", observed)
    if changed:
        return Result(source["id"], "pinned-copies", "drifted", f"bytes differ from the pin: {', '.join(changed)}",
                      observed)
    return Result(source["id"], "pinned-copies", "live", "every pinned file matches its digest", observed)


PROBES = {"http-file": probe_http_file, "git-commit": probe_git_commit, "zenodo-latest": probe_zenodo,
          "sparql-count": probe_sparql_counts, "gleif-count": probe_gleif, "in-stack-lag": probe_in_stack,
          "pinned-copies": probe_pinned_copies}


# -- retired hosts ------------------------------------------------------------------------------
def retired_hits(texts: Iterable[tuple[str, str]], registry: Mapping[str, Any]) -> list[str]:
    """`where: host (retired, replaced by ...)` for every text naming a retired host."""
    hits = []
    for where, text in texts:
        for entry in registry["retired"]:
            for host in entry["hosts"]:
                if re.search(rf"(?<![\w.-]){re.escape(host)}(?![\w-])", text):
                    hits.append(f"{where}: {host} ({entry['id']} retired; replaced by {entry['replaced_by']})")
    return hits


# -- the run ------------------------------------------------------------------------------------
def load_registry(path: Path = REGISTRY_PATH) -> dict[str, Any]:
    registry = json.loads(path.read_text(encoding="utf-8"))
    for source in registry["sources"]:
        if source["probe"] not in PROBES:
            raise ValueError(f"Unknown probe {source['probe']} for {source['id']}")
    return registry


def _streaks(history_dir: Path | None, today: str) -> dict[str, int]:
    """Consecutive earlier runs, newest first, on which each source was unreachable or dead."""
    if history_dir is None or not history_dir.is_dir():
        return {}
    runs = sorted(p for p in history_dir.glob("health-*.json") if p.stem != f"health-{today}")
    streak: dict[str, int] = {}
    open_: set[str] | None = None
    for path in reversed(runs):
        statuses = {r["source"]: r["status"] for r in json.loads(path.read_text())["results"]}
        candidates = set(statuses) if open_ is None else open_
        open_ = {s for s in candidates if statuses.get(s) in ("unreachable", "dead")}
        for s in open_:
            streak[s] = streak.get(s, 0) + 1
    return streak


def health(fetch: Fetch = http_fetch, *, now: datetime | None = None, registry: Mapping[str, Any] | None = None,
           captures: Sequence[Mapping[str, Any]] | None = None, history_dir: Path | None = None) -> dict[str, Any]:
    now = now or datetime.now(UTC)
    registry = registry or load_registry()
    captures = receipt_captures() if captures is None else captures
    streaks = _streaks(history_dir, f"{now:%Y-%m-%d}")
    results = []
    for source in registry["sources"]:
        try:
            result = PROBES[source["probe"]](source, captures, fetch, now)
        except (KeyError, ValueError, IndexError, json.JSONDecodeError) as exc:
            result = Result(source["id"], source["probe"], "soft-dead", f"unexpected response: {exc!r}")
        if result.status == "unreachable" and streaks.get(source["id"], 0) + 1 >= DEAD_AFTER:
            result.status, result.detail = "dead", f"{result.detail} ({DEAD_AFTER} consecutive runs)"
        results.append(result)
    refused = retired_hits(((c["bundle"], c["url"] or "") for c in captures), registry)
    return {
        "checked_at": now.isoformat(), "user_agent": USER_AGENT,
        "results": [{"source": r.source, "probe": r.probe, "status": r.status, "alert": r.status in ALERTS,
                     "detail": r.detail, "observed": r.observed} for r in results],
        "retired_hosts_in_receipts": refused,
        "alerts": sorted(r.source for r in results if r.status in ALERTS) + (["retired-hosts"] if refused else []),
    }


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = parser.add_subparsers(dest="command", required=True)
    run = sub.add_parser("health", help="probe every registered source; exit 1 on any alert")
    run.add_argument("--out", type=Path, help="folder for health-<date>.json (also the streak history)")
    sub.add_parser("receipts", help="print the merged receipt baseline")
    ref = sub.add_parser("refuse-retired", help="exit 1 if any file names a retired host")
    ref.add_argument("paths", nargs="+", type=Path)
    args = parser.parse_args(argv)
    if args.command == "receipts":
        print(json.dumps(receipt_captures(), indent=1))
        return 0
    if args.command == "refuse-retired":
        files = [
            p for path in args.paths for p in ([path] if path.is_file() else sorted(path.rglob("*")))
            if p.is_file() and "__pycache__" not in p.parts and p.suffix != ".pyc"
        ]
        hits = retired_hits(((str(p), p.read_text(encoding="utf-8", errors="replace")) for p in files),
                            load_registry())
        print("\n".join(hits) or "no retired host named")
        return 1 if hits else 0
    report = health(history_dir=args.out)
    text = json.dumps(report, indent=1)
    if args.out:
        args.out.mkdir(parents=True, exist_ok=True)
        (args.out / f"health-{report['checked_at'][:10]}.json").write_text(text + "\n", encoding="utf-8")
    print(text)
    return 1 if report["alerts"] else 0


if __name__ == "__main__":
    raise SystemExit(main())
