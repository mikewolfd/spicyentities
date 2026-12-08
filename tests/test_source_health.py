"""Source health replays one recorded live run (2026-12-05), then plants each fault class into it."""

from __future__ import annotations

import json
from datetime import UTC, datetime
from pathlib import Path

import pytest

from spicyentities import sources
from spicyentities.sources import Response, health, load_registry, receipt_captures, retired_hits

from _artifacts import require_phase2_bundles

RECORDED = json.loads((Path(__file__).parent / "data/source_health_recorded.json").read_text())
NOW = datetime.fromisoformat(RECORDED["checked_at"])
VOTEVIEW = "HEAD https://voteview.com/static/data/out/members/HSall_members.csv"
DIME = next(key for key in RECORDED["responses"] if "dropbox" in key)
IPEDS_NEXT = "HEAD https://nces.ed.gov/ipeds/datacenter/data/HD2025.zip"


def _response(recorded: dict) -> Response:
    return Response(recorded["status"], dict(recorded["headers"]), recorded["body"].encode(), recorded["url"],
                    [tuple(hop) for hop in recorded["redirects"]], recorded["error"])


def _replay(**planted: dict):
    responses = {**RECORDED["responses"], **planted}

    def fetch(method, url, headers, data):
        return _response(responses[f"{method} {url}" + (f" {data.decode()}" if data else "")])
    return fetch


def _statuses(fetch, **kwargs) -> dict[str, str]:
    return {r["source"]: r["status"] for r in health(fetch, now=kwargs.pop("now", NOW), **kwargs)["results"]}


def _with(key: str, **changes) -> dict:
    recorded = json.loads(json.dumps(RECORDED["responses"][key]))
    for name, value in changes.items():
        if name == "headers":
            recorded["headers"].update(value)
        else:
            recorded[name] = value
    return {key: recorded}


@pytest.fixture(scope="module")
def captures():
    require_phase2_bundles()
    return receipt_captures()


def test_the_merged_receipts_cover_every_registered_source(captures) -> None:
    assert {c["bundle"] for c in captures} == {
        "P1", "P2", "P3", "P4", "P5", "RL0", "GOV-B", "ACQ-RL4", "WIT-S1", "VOTEVIEW-R2", "CL-SCDB",
        "NOMINATIONS", "LDA-LOBBYISTS", "CT-OFFICIALS", "FEC-CANDIDATES"}
    assert all(c["url"] and c["sha256"] for c in captures)
    assert not retired_hits(((c["bundle"], c["url"]) for c in captures), load_registry())


def test_voteview_baseline_prefers_latest_pinned_capture(captures) -> None:
    """ss-djo9: VOTEVIEW-R2 is pinned additively beside P2; source-health uses the newer 2026-12-06 capture as
    baseline so live 2026-12-06 reads 'live' and the superseded 2026-11-30 ETag reads 'changed'."""
    vv_source, = (s for s in load_registry()["sources"] if s["id"] == "voteview-members")
    base = sources._baseline(vv_source, captures)
    assert base["bundle"] == "VOTEVIEW-R2"
    assert base["sha256"] == "b474f38de05b881780b0c9e5bea0cbf467dfaae8de287469771d35fdc5d6d847"
    assert base["bytes"] == 6201777
    stale = _with(VOTEVIEW, headers={"etag": '"6b0d14cf-5ea135"', "last-modified": "Mon, 30 Nov 2026 06:16:47 GMT",
                                     "content-length": "6201653"})
    assert _statuses(_replay(**stale), captures=captures)["voteview-members"] == "changed"


def test_the_recorded_run_replays_to_its_recorded_statuses(captures) -> None:
    assert _statuses(_replay(), captures=captures) == RECORDED["statuses"]


@pytest.mark.parametrize(("source", "planted", "status"), [
    ("voteview-members", _with(VOTEVIEW, status=404), "unreachable"),
    ("voteview-members", _with(VOTEVIEW, status=403), "auth"),
    ("voteview-members", _with(VOTEVIEW, redirects=[[302, "https://voteview-archive.example.net/members.csv"]]),
     "moved"),
    ("voteview-members", _with(VOTEVIEW, redirects=[[301, "https://voteview.com/data/members.csv"]]), "moved"),
    ("voteview-members", _with(VOTEVIEW, headers={"content-length": "4000000"}), "drifted"),
    ("voteview-members", _with(VOTEVIEW, headers={"etag": '"7c1e00aa-5ea9f0"'}), "changed"),
    ("dime-v4-recipients", _with(DIME, headers={"content-type": "text/html; charset=utf-8"},
                                 body="<html>This dataset has been retired. See the new DIME site.</html>"),
     "soft-dead"),
    ("ipeds-hd", _with(IPEDS_NEXT, status=200, headers={"content-type": "application/x-zip-compressed"}), "changed"),
])
def test_each_planted_fault_is_classified(captures, source, planted, status) -> None:
    assert _statuses(_replay(**planted), captures=captures)[source] == status


def test_a_frozen_last_modified_reads_stale(captures) -> None:
    # HD2024 is dated 2025-09-21; at a yearly cadence it is stale once two years pass with no new file.
    statuses = _statuses(_replay(), captures=captures, now=datetime(2027, 10, 1, tzinfo=UTC))
    assert statuses["ipeds-hd"] == "stale"


def test_count_drops_and_deprecated_rises_drift(captures) -> None:
    def count(n: int) -> str:
        return json.dumps({"results": {"bindings": [{"n": {"value": str(n)}}]}})
    keys = [k for k in RECORDED["responses"] if k.startswith("POST https://query.wikidata.org/sparql")]
    bioguide, = (k for k in keys if "P1157" in k and "Deprecated" not in k and "P1839" not in k)
    deprecated, = (k for k in keys if "Deprecated" in k)
    for planted in (_with(bioguide, body=count(13000)), _with(deprecated, body=count(4))):
        report = health(_replay(**planted), now=NOW, captures=captures)
        wikidata, = (r for r in report["results"] if r["source"] == "wikidata-counts")
        assert (wikidata["status"], wikidata["alert"]) == ("drifted", True)


def test_three_unreachable_runs_make_a_source_dead(tmp_path, captures) -> None:
    fetch = _replay(**_with(VOTEVIEW, status=None, error="URLError: [Errno 8] nodename nor servname provided"))
    for day in (1, 2, 3):
        report = health(fetch, now=datetime(2026, 12, day, tzinfo=UTC), captures=captures, history_dir=tmp_path)
        (tmp_path / f"health-2026-12-0{day}.json").write_text(json.dumps(report))
        voteview, = (r for r in report["results"] if r["source"] == "voteview-members")
        assert voteview["status"] == ("dead" if day == 3 else "unreachable")


def test_a_file_naming_a_retired_host_is_refused(tmp_path) -> None:
    retired_host = load_registry()["retired"][0]["hosts"][0]
    script = tmp_path / "acquire.py"
    script.write_text(f'URL = "https://{retired_host}/api/v1/registrants/"\nOK = "https://lda.gov/api/v1/"\n')
    assert sources.main(["refuse-retired", str(script)]) == 1
    script.write_text('OK = "https://lda.gov/api/v1/" # and grid-like words: grid.acre\n')
    assert sources.main(["refuse-retired", str(script)]) == 0
