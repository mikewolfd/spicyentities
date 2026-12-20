"""Bind the lobbying review to the source records and to the exact proposed links."""

from __future__ import annotations

import json
from hashlib import sha256
from typing import Any

from spicyentities.precision import LDA_ALIAS_AUDIT


def pair_key(row: dict) -> str:
    return f"{row['left_source_identifier']}~{row['right_source_identifier']}"


def read_review(body: bytes) -> dict[str, Any]:
    if sha256(body).hexdigest() != LDA_ALIAS_AUDIT.expected_sha256:
        raise ValueError("LDA alias review differs from the precision audit")
    LDA_ALIAS_AUDIT.validator(body)
    review = json.loads(body)
    accepted = review["accepted"]
    if len(accepted) != review["N_h"] or accepted.keys() & review["held"].keys():
        raise ValueError("LDA alias census must identify every accepted pair exactly once")
    return review


def reviewed_rows(
    proposals: list[dict], review: dict, records: dict, lobbyist_sha: str, filings_sha: str
) -> tuple[list[dict], list[dict]]:
    """Partition the original proposals and add individually researched employment links."""
    frame = json.dumps(proposals, sort_keys=True).encode()
    if (review["lobbyists_sha256"] != lobbyist_sha or review["filings_sha256"] != filings_sha
            or review["proposal_rows_sha256"] != sha256(frame).hexdigest()):
        raise ValueError("LDA evidence or proposed pairs changed since review")
    accepted = review["accepted"]
    held = review["held"]
    by_pair = {pair_key(row): row for row in proposals}
    supplemental = {key for key, item in accepted.items() if item.get("supplemental")}
    if (len(by_pair) != len(proposals) or by_pair.keys() & supplemental
            or by_pair.keys() != (accepted.keys() - supplemental) | held.keys()):
        raise ValueError("LDA review must cover exactly the proposed pairs")

    for key in sorted(supplemental):
        left, right = key.split("~")
        a, b = records[left], records[right]
        if not left < right or a["full"] != b["full"]:
            raise ValueError(f"Unexpected lobbyist names or pair order for {key}")
        # This link was reviewed directly. No automated match score was calculated.
        by_pair[key] = {
            "entity_kind": "person", "left_source_system": "lda_lobbyist", "left_source_identifier": left,
            "right_source_system": "lda_lobbyist", "right_source_identifier": right,
            "judgement": "positive", "evidence_grade": "E5", "method_version": review["method_version"],
            "audit_stratum": "reviewed_employment", "match_weight": None,
            "left_name": a["full"], "right_name": b["full"],
            "left_years": f"{a['min_y']}..{a['max_y']}", "right_years": f"{b['min_y']}..{b['max_y']}",
            "shared_clients": "", "shared_covered_positions": "", "shared_registrants": "",
            "rationale": f"Reviewed employment evidence for lda_lobbyist:{left} and lda_lobbyist:{right}.",
            "locator": f"spicy-regs:lobbying_activity_lobbyists@sha256:{lobbyist_sha}#{key}",
        }
    rows = []
    for key, item in accepted.items():
        if not item["reason"].strip() or not item["evidence"]:
            raise ValueError(f"Missing evidence for LDA pair {key}")
        row = by_pair[key]
        rows.append({**row, "rationale": f"{row['rationale']} Evidence in lda-audit-alias, ss-kykh {key}."})
    return rows, [by_pair[key] for key in held]


def verify_landing(rows: list[dict], review: dict) -> None:
    """A population count cannot detect one substituted positive decision."""
    if len(rows) != review["N_h"] or {pair_key(row) for row in rows} != review["accepted"].keys():
        raise ValueError("LDA landing disagrees with reviewed pair identities")
