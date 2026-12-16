"""Grant-recipient EIN reconciliation and IRS EO BMF roster recheck (ss-nxg9).

Reconciles two populations against the digest-pinned IRS Exempt Organizations Business Master File
(EO BMF, ss-c56x), retained Form 990 filings and grant partitions, and a pinned SpicyEntities catalog:

- Population A (full grant-recipient population): accounts for every grant entry across all retained
  Form 990 Schedule I partitions (reproducing the December 13 baseline of 428,571 distinct nine-digit
  recipient EINs absent from retained filers and the SpicyEntities tax index), reconciles distinct
  reported values separately from grant rows and organizations, preserves grantmaker/recipient/fiscal-
  sponsor/filing/amendment/period separation, and classifies every value into closed categories.
- Population B (nonprofit queue recheck): runs `nonprofit_review` (`nonprofit-review@2`, ss-yf98) on
  the pinned queue inputs and cross-checks every group's own EIN and every competing grant-reported EIN
  against the IRS EO BMF roster, recording every changed decision and breaking down clean
  `candidate_record_no_id_basis` groups (<= 1,702) into roster-confirmed anchor-eligible, held roster
  discrepancy (name/state/status), and held absent from roster.

What this module NEVER does:
- It never imports, reads, or mutates the entity ID store, never issues an organization ID (`entity_id`
  is always NULL), and never merges organizations on a shared EIN alone.
- It never infers funding of advocacy, regulatory comments, or testimony from overlapping grant, roster,
  and docket records.
- It refuses to write private outputs inside the SpicyEntities repository root.

Run with: `python -m spicyentities.grant_recipient_reconcile run --inputs <manifest> --out <dir>`
Verify without SQL: `python -m spicyentities.grant_recipient_reconcile verify --inputs <manifest> --out <dir>`
"""

from __future__ import annotations

import argparse
import hashlib
import json
import re
import sys
from collections import Counter, defaultdict
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from functools import lru_cache
from pathlib import Path
from typing import Any

import duckdb

from spicyentities import nonprofit_review as review
from spicyentities.guards import CURRENT_STATUSES, FEC_FILER_KINDS
from spicyentities.names import normalize_name
from spicyentities.nonprofit_review import (
    APPROVED_ANCHOR_FRAME_CAP,
    CATALOG_TABLES,
    ROSTER_FINDINGS,
    _BRIDGE_MACROS,
    _SPONSOR_SIGNAL,
    _files,
    _pinned,
    _quote,
    _rows,
    _sql_list,
    bridge_key,
    file_sha256,
    key_hash,
    legal_core,
)
from spicyentities.paths import REPO_ROOT

RULE = "grant-recipient-reconcile@1"
QUEUE_BASELINE_DIRNAME = "queue-baseline"
NON_INFERENCE_NOTICE = (
    "Overlapping Form 990 grant recipient records, IRS EO BMF roster entries, and regulatory comment "
    "dockets reflect identifier or name overlap only. They do NOT establish or imply that any grantmaker "
    "funded advocacy, rulemaking comments, or testimony."
)

ACTIVE_EXEMPT_STATUS_CODES = ("01", "02")
PLACEHOLDER_RUNS = ("123456789", "987654321", "012345678")
_EIN_RE = re.compile(r"[0-9]{9}")
_SPONSOR_RE = re.compile(_SPONSOR_SIGNAL)

ROW_VALUE_CLASSES: tuple[str, ...] = (
    "blank",
    "malformed",
    "placeholder",
    "grantor_own_number",
    "valid_recipient_ein",
)

# Closed, mutually exclusive categories for every distinct non-blank reported recipient value.
RECONCILIATION_CLASSES: Mapping[str, str] = {
    "malformed_number": "non-blank reported value is not nine ASCII digits",
    "placeholder_number": "nine-digit filler value (repeated digit or digit run), never an organization",
    "grantor_own_number": "every grant row carrying this value wrote the grantmaker's own EIN",
    "consistent_roster_match": "present in IRS EO BMF and every third-party reported name agrees with the roster name family",
    "historical_or_renamed": "reported names disagree with or lack a current BMF row, but every third-party reported name agrees with the EIN's own dated Form 990 return history",
    "conflicting_roster_name": "present in IRS EO BMF, but one or more third-party grant rows report an incompatible name (group exemption parent, fiscal sponsor, DBA, or misassigned EIN); disagreements preserved and never merged",
    "cross_filed_catalog_only": "absent from IRS EO BMF and retained Form 990 filers, owned in the SpicyEntities catalog with compatible reported names",
    "conflicting_filer_or_catalog_name": "absent from IRS EO BMF, present in retained Form 990 filers or catalog, with one or more incompatible third-party reported names",
    "unknown_absent_from_roster": "valid nine-digit value absent from IRS EO BMF, retained Form 990 filers, and SpicyEntities catalog",
}

ROSTER_NAME_STATUSES: tuple[str, ...] = (
    "absent_from_roster",
    "exact_or_core_match",
    "own_return_history_match",
    "bmf_truncated_name",
    "bmf_sort_name_match",
    "name_family_contains",
    "name_mismatch",
)
CONFIRMED_ROSTER_NAME_STATUSES: tuple[str, ...] = (
    "exact_or_core_match",
    "own_return_history_match",
    "bmf_truncated_name",
)

ROSTER_STATE_STATUSES: tuple[str, ...] = (
    "absent_from_roster",
    "state_agrees",
    "state_mismatch",
    "no_filer_linked_state",
    "no_roster_state",
)

POST_ROSTER_DECISIONS: Mapping[str, str] = {
    "roster_confirmed_anchor_eligible": (
        "clean ss-yf98 candidate whose own EIN is confirmed on the IRS EO BMF roster with strict name "
        "agreement, active exempt status, and no state mismatch; eligible under the 2026-12-13 owner "
        "decision (capped at <= 1,702), no ID issued here"
    ),
    "hold_roster_discrepancy": (
        "clean ss-yf98 candidate whose own EIN is on the IRS EO BMF roster, held for human review due "
        "to a name discrepancy, state mismatch against filer-linked grantmaker state, or non-active status"
    ),
    "hold_absent_from_roster": (
        "clean ss-yf98 candidate whose own EIN is absent from the IRS EO BMF snapshot (e.g. dissolved, "
        "merged, revoked, or non-BMF); held without anchor eligibility"
    ),
    "hold_conflicting_numbers": (
        "grantmakers reported competing tax numbers under this name; stays held under the 2026-12-13 "
        "owner decision with every competing number kept separate and never merged"
    ),
    "hold_existing_id_unverified": (
        "existing catalog organization shares the name, legal suffix, or EIN without corroborated "
        "roster-consistent evidence; stays held"
    ),
    "propose_existing_id_alias": (
        "one existing catalog organization supported by accepted catalog evidence, filer-linked state, "
        "and consistent IRS EO BMF roster evidence; alias proposal only, no ID issued here"
    ),
}

POST_ROSTER_NEW_ID_BASIS_BY_DECISION: Mapping[str, str] = {
    "roster_confirmed_anchor_eligible": "ein_bmf_990_roster_confirmed",
    "hold_roster_discrepancy": "held_roster_discrepancy",
    "hold_absent_from_roster": "held_absent_from_roster",
    "hold_conflicting_numbers": "held_conflicting_numbers",
    "hold_existing_id_unverified": "held_existing_id_unverified",
    "propose_existing_id_alias": "not_needed",
}

COMPETING_POST_ROSTER_FINDINGS: Mapping[str, str] = {
    "placeholder_number": "filler value (repeated digit or digit run), not an identifier",
    "grantor_own_number": "grantmaker wrote its own EIN in the recipient field",
    "catalog_owned_other_organization": "EIN belongs to an existing catalog organization",
    "distinct_filer_related_name": "EIN files its own Form 990 returns under a related name",
    "distinct_filer_other_name": "EIN files its own Form 990 returns under another organization's name",
    "roster_distinct_org_same_name": "absent from retained filers, resolved in IRS EO BMF as a distinct legal entity sharing the same legal name core (e.g. chapter or affiliate); never merge",
    "roster_distinct_org_related_name": "absent from retained filers, resolved in IRS EO BMF under a related name (affiliate, chapter, foundation, or truncated variant)",
    "roster_distinct_org_other_name": "absent from retained filers, resolved in IRS EO BMF under another organization's name (group exemption parent, fiscal sponsor, parent system, or grantmaker wrong-EIN error)",
    "near_miss_absent_from_roster": "one digit, adjacent swap, or leading-zero shift away from own EIN; absent from IRS EO BMF, retained filers, and catalog (remains unverified)",
    "unknown_absent_from_roster": "absent from IRS EO BMF, retained filers, and catalog (remains unknown)",
}

POST_ROSTER_CONFLICT_STATUSES: tuple[str, ...] = (
    "other_numbers_identified",
    "partially_resolved_still_unknown",
    "still_absent_from_roster",
)

OUTPUT_TABLES: tuple[str, ...] = (
    "grant-row-classes",
    "recipient-numbers",
    "blank-recipient-summary",
    "missing-baseline-summary",
    "queue-recheck",
    "queue-competing-numbers-recheck",
    "queue-decision-changes",
    "newly-supported-comment-leads",
    "reopenable-examples",
)

_RECONCILE_MACROS = r"""
CREATE OR REPLACE TEMP MACRO is_placeholder_ein(v) AS (
    v IS NOT NULL AND regexp_full_match(v, '[0-9]{9}') AND (
        length(replace(v, substr(v, 1, 1), '')) = 0
        OR v IN ('123456789', '987654321', '012345678')
    )
);
CREATE OR REPLACE TEMP MACRO name_compatible(rk, rc, bk, bc) AS (
    bk IS NOT NULL AND rk IS NOT NULL AND bk <> '' AND rk <> '' AND (
        rk = bk
        OR (rc <> '' AND rc = bc)
        OR (length(rc) >= 4 AND length(bc) >= 4
            AND (contains(' ' || rc || ' ', ' ' || bc || ' ')
                 OR contains(' ' || bc || ' ', ' ' || rc || ' ')))
        OR (length(rk) >= 12 AND length(bk) >= 12
            AND (starts_with(bk, rk) OR starts_with(rk, bk)))
    )
);
CREATE OR REPLACE TEMP MACRO sort_name_compatible(rk, rc, sk, sc) AS (
    sk IS NOT NULL AND rk IS NOT NULL AND sc IS NOT NULL AND length(sc) >= 6 AND rk <> '' AND (
        rk = sk
        OR rc = sc
        OR (length(rk) >= 12 AND length(sk) >= 12
            AND (starts_with(sk, rk) OR starts_with(rk, sk)))
    )
);
"""


def is_placeholder_ein(value: str | None) -> bool:
    """Python twin of `is_placeholder_ein`."""
    if not value or not _EIN_RE.fullmatch(value):
        return False
    return len(set(value)) == 1 or value in PLACEHOLDER_RUNS


def row_value_class(raw_value: str | None, grantor_ein: str | None) -> str:
    """Python twin of the grant-row value classification."""
    val = (raw_value or "").strip()
    if not val:
        return "blank"
    if not _EIN_RE.fullmatch(val):
        return "malformed"
    if is_placeholder_ein(val):
        return "placeholder"
    if grantor_ein is not None and val == grantor_ein.strip():
        return "grantor_own_number"
    return "valid_recipient_ein"


def has_fiscal_sponsor_signal(recipient_name: str | None, purpose: str | None) -> bool:
    """Python twin of the SQL fiscal-sponsor signal check."""
    combined = f"{(recipient_name or '').lower()} | {(purpose or '').lower()}"
    return bool(_SPONSOR_RE.search(combined))


@lru_cache(maxsize=262_144)
def _cached_key_core(text: str) -> tuple[str, str]:
    k = bridge_key(text)
    return k, legal_core(k)


def name_compatible_keys(rk: str | None, rc: str | None, bk: str | None, bc: str | None) -> bool:
    """Python twin of `name_compatible(rk, rc, bk, bc)`."""
    if not rk or not bk:
        return False
    if rk == bk:
        return True
    if rc and bc and rc == bc:
        return True
    if rc and bc and len(rc) >= 4 and len(bc) >= 4:
        if f" {bc} " in f" {rc} " or f" {rc} " in f" {bc} ":
            return True
    if len(rk) >= 12 and len(bk) >= 12 and (bk.startswith(rk) or rk.startswith(bk)):
        return True
    return False


def name_compatible(reported: str | None, reference: str | None) -> bool:
    if not reported or not reference:
        return False
    rk, rc = _cached_key_core(reported)
    bk, bc = _cached_key_core(reference)
    return name_compatible_keys(rk, rc, bk, bc)


def sort_name_compatible_keys(rk: str | None, rc: str | None, sk: str | None, sc: str | None) -> bool:
    """Python twin of `sort_name_compatible(rk, rc, sk, sc)`."""
    if not rk or not sk or not sc or len(sc) < 6:
        return False
    if rk == sk or (rc and rc == sc):
        return True
    return len(rk) >= 12 and len(sk) >= 12 and (sk.startswith(rk) or rk.startswith(sk))


def sort_name_compatible(reported: str | None, sort_name: str | None) -> bool:
    if not reported or not sort_name:
        return False
    rk, rc = _cached_key_core(reported)
    sk, sc = _cached_key_core(sort_name)
    return sort_name_compatible_keys(rk, rc, sk, sc)


def classify_reported_value(
    *,
    value: str,
    in_bmf: bool,
    in_filers: bool,
    in_catalog: bool,
    third_party_rows: int,
    bmf_compat_rows: int,
    filer_compat_rows: int,
    bmf_or_filer_compat_rows: int,
    cat_compat_rows: int,
) -> str:
    """Python twin of the Population A closed classification for one distinct non-blank value."""
    if not _EIN_RE.fullmatch(value):
        return "malformed_number"
    if is_placeholder_ein(value):
        return "placeholder_number"
    if third_party_rows == 0:
        return "grantor_own_number"
    if in_bmf and bmf_compat_rows == third_party_rows:
        return "consistent_roster_match"
    if in_bmf and in_filers and bmf_or_filer_compat_rows == third_party_rows and bmf_compat_rows < third_party_rows:
        return "historical_or_renamed"
    if in_bmf:
        return "conflicting_roster_name"
    if in_filers and filer_compat_rows == third_party_rows:
        return "historical_or_renamed"
    if in_catalog and cat_compat_rows == third_party_rows:
        return "cross_filed_catalog_only"
    if in_filers or in_catalog:
        return "conflicting_filer_or_catalog_name"
    return "unknown_absent_from_roster"


def roster_name_conflict_kind(
    *,
    reconciliation_class: str,
    third_party_rows: int,
    bmf_compat_rows: int,
) -> str | None:
    """Sub-status for `conflicting_roster_name`: mixed vs all-incompatible."""
    if reconciliation_class != "conflicting_roster_name":
        return None
    if bmf_compat_rows > 0 and bmf_compat_rows < third_party_rows:
        return "mixed_agree_and_conflict"
    return "all_incompatible"


def own_roster_name_status(
    *,
    group_name_key: str,
    return_cores: Sequence[str],
    bmf_name: str | None,
    bmf_sort_name: str | None,
) -> str:
    """Strict closed name status for Population B own-EIN roster cross-check."""
    if bmf_name is None:
        return "absent_from_roster"
    group_core = legal_core(group_name_key)
    bk, bc = _cached_key_core(bmf_name)
    if bk == group_name_key or (bc and bc == group_core):
        return "exact_or_core_match"
    return_core_set = set(return_cores)
    if bc and bc in return_core_set:
        return "own_return_history_match"
    if len(bk) >= 12 and group_name_key.startswith(bk):
        return "bmf_truncated_name"
    if bmf_sort_name:
        sk, sc = _cached_key_core(bmf_sort_name)
        if len(sc) >= 6 and (sk == group_name_key or sc == group_core or sc in return_core_set):
            return "bmf_sort_name_match"
    if len(bc) >= 4 and len(group_core) >= 4:
        if f" {bc} " in f" {group_core} " or f" {group_core} " in f" {bc} ":
            return "name_family_contains"
    return "name_mismatch"


def own_roster_state_status(
    *,
    own_in_roster: bool,
    own_number_state: str | None,
    bmf_state: str | None,
) -> str:
    """Closed state-agreement status for Population B own-EIN roster cross-check."""
    if not own_in_roster:
        return "absent_from_roster"
    if not own_number_state:
        return "no_filer_linked_state"
    if not bmf_state:
        return "no_roster_state"
    return "state_agrees" if own_number_state == bmf_state else "state_mismatch"


def competing_post_roster_finding(
    *,
    prior_finding: str,
    group_name_key: str,
    bmf_name: str | None,
) -> str:
    """Post-roster finding for one competing `(group, number)` pair."""
    if prior_finding not in ROSTER_FINDINGS:
        return prior_finding
    if bmf_name is None:
        return (
            "near_miss_absent_from_roster"
            if prior_finding == "near_miss_unverified"
            else "unknown_absent_from_roster"
        )
    group_core = legal_core(group_name_key)
    bk, bc = _cached_key_core(bmf_name)
    if bk == group_name_key or (bc and bc == group_core):
        return "roster_distinct_org_same_name"
    if name_compatible_keys(group_name_key, group_core, bk, bc):
        return "roster_distinct_org_related_name"
    return "roster_distinct_org_other_name"


def competing_roster_relationship_hint(
    *,
    bmf_in_roster: bool,
    fiscal_sponsor_signal: bool,
    bmf_group_exemption_number: str | None,
    post_roster_finding: str,
) -> str | None:
    """Non-merging hint describing the competing EIN's roster context."""
    if not bmf_in_roster:
        return None
    if fiscal_sponsor_signal:
        return "fiscal_sponsor_signal"
    if bmf_group_exemption_number and bmf_group_exemption_number != "0000":
        return "group_exemption_number_present"
    if post_roster_finding == "roster_distinct_org_same_name":
        return "same_name_separate_ein"
    if post_roster_finding == "roster_distinct_org_related_name":
        return "related_name_separate_ein"
    return "other_roster_organization"


def post_roster_conflict_status(
    *,
    grant_class: str,
    prior_roster_needed_pairs: int,
    resolved_by_roster_pairs: int,
    still_absent_pairs: int,
) -> str | None:
    if grant_class != "conflict":
        return None
    if prior_roster_needed_pairs == 0 or still_absent_pairs == 0:
        return "other_numbers_identified"
    if resolved_by_roster_pairs > 0:
        return "partially_resolved_still_unknown"
    return "still_absent_from_roster"


def post_roster_decide(
    *,
    prior_decision: str,
    own_in_roster: bool,
    name_status: str,
    state_status: str,
    exempt_status_code: str | None,
    prior_conflict_status: str | None,
    new_conflict_status: str | None,
    has_internal_catalog_match: bool = False,
    sibling_ein_conflict_held: bool = False,
    sibling_ein_existing_id_held: bool = False,
    snapshot_date: str | None = None,
) -> tuple[str, str]:
    """Return `(post_roster_decision, decision_change_reason)` for one ss-yf98 group."""
    exempt_active = exempt_status_code in ACTIVE_EXEMPT_STATUS_CODES
    name_ok = name_status in CONFIRMED_ROSTER_NAME_STATUSES
    state_ok = state_status != "state_mismatch"

    if prior_decision == "hold_conflicting_numbers":
        if prior_conflict_status == "roster_needed" and new_conflict_status == "other_numbers_identified":
            reason = "conflict stays held; all previously roster-needed competing EINs resolved in IRS EO BMF"
        elif prior_conflict_status == "roster_needed" and new_conflict_status == "partially_resolved_still_unknown":
            reason = "conflict stays held; some competing EINs resolved in IRS EO BMF while others remain absent"
        elif prior_conflict_status == "roster_needed":
            reason = "conflict stays held; competing EINs remain absent from IRS EO BMF"
        else:
            reason = "conflict stays held; all competing EINs already identified prior to roster"
        return "hold_conflicting_numbers", reason

    if prior_decision == "hold_existing_id_unverified":
        return (
            "hold_existing_id_unverified",
            "unchanged: unverified existing-ID namesake stays held under owner policy (roster evidence recorded)",
        )

    if prior_decision == "propose_existing_id_alias":
        if not own_in_roster:
            return (
                "hold_existing_id_unverified",
                "demoted from alias proposal: own EIN absent from IRS EO BMF snapshot",
            )
        discrepancies = _discrepancy_parts(name_ok=name_ok, state_ok=state_ok, exempt_active=exempt_active)
        if discrepancies:
            return (
                "hold_existing_id_unverified",
                f"demoted from alias proposal: IRS EO BMF discrepancy ({', '.join(discrepancies)})",
            )
        return (
            "propose_existing_id_alias",
            "unchanged: existing-ID alias proposal confirmed by IRS EO BMF name, state, and active status",
        )

    # prior_decision == "candidate_record_no_id_basis"
    if sibling_ein_conflict_held:
        return (
            "hold_conflicting_numbers",
            "held: sibling name group with the same own_ein is held for conflicting numbers",
        )
    if has_internal_catalog_match:
        return (
            "hold_existing_id_unverified",
            "held: existing non-publishable catalog organization matches this name; cannot certify as new-ID candidate",
        )
    if sibling_ein_existing_id_held:
        return (
            "hold_existing_id_unverified",
            "held: sibling name group with the same own_ein is held as an unverified existing-ID namesake",
        )
    if not own_in_roster:
        snap_label = f"{snapshot_date} " if snapshot_date else ""
        return (
            "hold_absent_from_roster",
            f"held: own EIN absent from {snap_label}IRS EO BMF snapshot (cannot satisfy EIN + BMF + 990 anchor)",
        )
    discrepancies = _discrepancy_parts(name_ok=name_ok, state_ok=state_ok, exempt_active=exempt_active)
    if discrepancies:
        return (
            "hold_roster_discrepancy",
            f"held: IRS EO BMF discrepancy ({', '.join(discrepancies)})",
        )
    return (
        "roster_confirmed_anchor_eligible",
        f"confirmed: own EIN matches IRS EO BMF ({name_status}, {state_status}, status {exempt_status_code})",
    )


def _discrepancy_parts(*, name_ok: bool, state_ok: bool, exempt_active: bool) -> list[str]:
    parts: list[str] = []
    if not name_ok:
        parts.append("name_discrepancy")
    if not state_ok:
        parts.append("state_mismatch")
    if not exempt_active:
        parts.append("non_active_exempt_status")
    return parts


@dataclass(frozen=True, slots=True)
class Inputs:
    """Digest-checked pinned inputs for a full grant-recipient reconciliation run."""

    manifest: dict[str, Any]
    bmf: str
    bmf_regions: str
    groups: str
    filings: list[str]
    grants: list[str]
    lobbying_clients: str
    lobbying_registrants: str
    name_references: str | None
    comment_evidence: str | None
    baseline_findings: str | None
    catalog: dict[str, str]
    prior_catalog: dict[str, str] | None
    as_of: str

    def to_nonprofit_review_inputs(self) -> review.Inputs:
        queue_expected = self.manifest.get("expected", {})
        nr_manifest = {
            key: self.manifest[key]
            for key in (
                "groups",
                "filings",
                "grants",
                "lobbying_clients",
                "lobbying_registrants",
                "catalog",
            )
        }
        if self.manifest.get("prior_catalog"):
            nr_manifest["prior_catalog"] = self.manifest["prior_catalog"]
        if self.manifest.get("name_references"):
            nr_manifest["name_references"] = self.manifest["name_references"]
        nr_expected: dict[str, Any] = {}
        if "queue_groups" in queue_expected:
            nr_expected["groups"] = queue_expected["queue_groups"]
        for key in ("consistent", "conflict", "no_usable_number"):
            if key in queue_expected:
                nr_expected[key] = queue_expected[key]
        if nr_expected:
            nr_manifest["expected"] = nr_expected
        return review.Inputs(
            manifest=nr_manifest,
            groups=self.groups,
            filings=list(self.filings),
            grants=list(self.grants),
            lobbying_clients=self.lobbying_clients,
            lobbying_registrants=self.lobbying_registrants,
            name_references=self.name_references,
            catalog=dict(self.catalog),
            prior_catalog=dict(self.prior_catalog) if self.prior_catalog else None,
            as_of=self.as_of,
        )


def load_inputs(manifest_path: Path) -> Inputs:
    """Load and SHA-256-verify every file named in the reconciliation manifest."""
    manifest = json.loads(Path(manifest_path).read_text(encoding="utf-8"))

    def load_catalog(version: Mapping[str, Any]) -> dict[str, str]:
        if missing := [name for name in CATALOG_TABLES if name not in version["tables"]]:
            raise ValueError(f"Catalog {version.get('release')} lacks pinned tables {missing}")
        return {name: _pinned(version["tables"][name]) for name in CATALOG_TABLES}

    prior = manifest.get("prior_catalog")
    refs = manifest.get("name_references")
    evidence = manifest.get("comment_evidence")
    baseline = manifest.get("baseline_findings")
    return Inputs(
        manifest=manifest,
        bmf=_pinned(manifest["bmf"]),
        bmf_regions=_pinned(manifest["bmf_regions"]),
        groups=_pinned(manifest["groups"]),
        filings=[_pinned(entry) for entry in manifest["filings"]],
        grants=[_pinned(entry) for entry in manifest["grants"]],
        lobbying_clients=_pinned(manifest["lobbying_clients"]),
        lobbying_registrants=_pinned(manifest["lobbying_registrants"]),
        name_references=_pinned(refs) if refs else None,
        comment_evidence=_pinned(evidence) if evidence else None,
        baseline_findings=_pinned(baseline) if baseline else None,
        catalog=load_catalog(manifest["catalog"]),
        prior_catalog=load_catalog(prior) if prior else None,
        as_of=manifest["catalog"]["effective_date"],
    )


def _check_output_outside_repo(out: Path) -> None:
    resolved = out.resolve()
    repo = REPO_ROOT.resolve()
    if resolved == repo or resolved.is_relative_to(repo):
        raise ValueError(
            f"Refusing to write private reconciliation outputs inside repository root {repo}: {resolved}"
        )


# Stage A1: Scan BMF, retained filings, catalog EIN index, and ALL grant rows.
_SCAN_A = """
CREATE OR REPLACE TABLE bmf_regions AS
SELECT snapshot_date, source_region, region_label, source_url, source_sha256,
       records, declared_record_count, snapshot_record_count, record_count_determination
FROM read_parquet('{bmf_regions}');

CREATE OR REPLACE TABLE bmf AS
SELECT snapshot_date, ein, name, bridge_key(name) AS name_key, legal_core(bridge_key(name)) AS name_core,
       sort_name, bridge_key(sort_name) AS sort_key, legal_core(bridge_key(sort_name)) AS sort_core,
       in_care_of_name, city, state, zip_code, group_exemption_number, subsection_code,
       exempt_status_code, ntee_code, ruling_month, tax_period,
       source_region, source_row_number, source_url, source_sha256
FROM read_parquet('{bmf}');

CREATE OR REPLACE TABLE filings_all AS
SELECT filing_id, ein, organization_name, bridge_key(organization_name) AS name_key,
       legal_core(bridge_key(organization_name)) AS name_core,
       return_type, tax_year,
       try_cast(tax_period_begin AS DATE) AS period_begin,
       try_cast(tax_period_end AS DATE) AS period_end,
       amended_status = 'reported' AS amended,
       submission_year,
       json_extract_string(source_locator_json, '$.archive.request_url') AS archive_url,
       json_extract_string(source_locator_json, '$.archive_sha256') AS archive_sha256,
       json_extract_string(source_locator_json, '$.member_name') AS member_name,
       json_extract_string(source_locator_json, '$.member_sha256') AS member_sha256
FROM read_parquet({filings});

CREATE OR REPLACE TABLE filer_summary AS
SELECT ein,
       count(*) AS filer_filings,
       count(*) FILTER (WHERE amended) AS filer_amended_filings,
       min(period_begin) AS filer_first_period_begin,
       max(period_end) AS filer_last_period_end,
       list_sort(list(DISTINCT organization_name)) AS filer_names,
       list(DISTINCT name_key) AS filer_name_keys
FROM filings_all
GROUP BY ein;

CREATE OR REPLACE TABLE catalog_ein_owners AS
SELECT i.source_identifier AS ein,
       list_sort(list(DISTINCT i.org_id)) AS catalog_org_ids,
       list_sort(list(DISTINCT o.canonical_name)) AS catalog_org_names,
       list(DISTINCT bridge_key(o.canonical_name)) AS catalog_name_keys
FROM read_parquet('{identifiers}') i
JOIN read_parquet('{organizations}') o USING (org_id)
WHERE i.entity_kind = 'organization' AND i.source_system = 'ein'
GROUP BY 1;

CREATE OR REPLACE TABLE grant_rows_slim AS
SELECT g.filing_id,
       g.ein AS grantor_ein,
       g.source_xpath,
       g.entry_ordinal,
       g.submission_year,
       nullif(trim(g.recipient_ein), '') AS val,
       g.recipient_name,
       bridge_key(g.recipient_name) AS rk,
       legal_core(bridge_key(g.recipient_name)) AS rc,
       xml_text(g.native_entry_json, 'StateAbbreviationCd|State') AS recipient_state,
       xml_text(g.native_entry_json, 'IRCSectionDesc|IRCSection') AS irc_section,
       regexp_matches(lower(coalesce(g.recipient_name, '') || ' | ' || coalesce(g.purpose, '')), '{sponsor}')
           AS fiscal_sponsor_signal,
       coalesce(f.amended, false) AS grantor_return_amended,
       f.tax_year AS grantor_tax_year,
       f.period_end AS grantor_period_end,
       CASE WHEN nullif(trim(g.recipient_ein), '') IS NULL THEN 'blank'
            WHEN NOT regexp_full_match(nullif(trim(g.recipient_ein), ''), '[0-9]{{9}}') THEN 'malformed'
            WHEN is_placeholder_ein(nullif(trim(g.recipient_ein), '')) THEN 'placeholder'
            WHEN nullif(trim(g.recipient_ein), '') = trim(g.ein) THEN 'grantor_own_number'
            ELSE 'valid_recipient_ein' END AS row_value_class
FROM read_parquet({grants}) g
LEFT JOIN (SELECT filing_id, amended, tax_year, period_end FROM filings_all) f USING (filing_id);
"""

# Stage A2: Reconcile grant rows and distinct reported numbers separately.
_RECONCILE_A = """
CREATE OR REPLACE TABLE grant_row_classes AS
WITH classes(row_value_class) AS (VALUES ('blank'), ('malformed'), ('placeholder'), ('grantor_own_number'), ('valid_recipient_ein')),
agg AS (
    SELECT row_value_class,
           count(*) AS grant_rows,
           count(*) FILTER (WHERE grantor_return_amended) AS amended_grant_rows,
           count(*) FILTER (WHERE fiscal_sponsor_signal) AS fiscal_sponsor_signal_rows,
           count(DISTINCT grantor_ein) AS distinct_grantmakers,
           count(DISTINCT filing_id) AS distinct_filings,
           count(DISTINCT val) AS distinct_values
    FROM grant_rows_slim
    GROUP BY 1
)
SELECT c.row_value_class,
       coalesce(a.grant_rows, 0)::BIGINT AS grant_rows,
       coalesce(a.amended_grant_rows, 0)::BIGINT AS amended_grant_rows,
       coalesce(a.fiscal_sponsor_signal_rows, 0)::BIGINT AS fiscal_sponsor_signal_rows,
       coalesce(a.distinct_grantmakers, 0)::BIGINT AS distinct_grantmakers,
       coalesce(a.distinct_filings, 0)::BIGINT AS distinct_filings,
       coalesce(a.distinct_values, 0)::BIGINT AS distinct_values
FROM classes c LEFT JOIN agg a USING (row_value_class);

CREATE OR REPLACE TABLE blank_recipient_summary AS
SELECT submission_year,
       grantor_return_amended,
       count(*) AS grant_rows,
       count(DISTINCT grantor_ein) AS distinct_grantmakers,
       count(DISTINCT filing_id) AS distinct_filings,
       count(DISTINCT rk) FILTER (WHERE rk <> '') AS distinct_recipient_name_keys,
       count(*) FILTER (WHERE fiscal_sponsor_signal) AS fiscal_sponsor_signal_rows
FROM grant_rows_slim
WHERE row_value_class = 'blank'
GROUP BY 1, 2;

CREATE OR REPLACE TABLE recipient_numbers AS
WITH non_blank AS (
    SELECT g.val AS reported_value,
           regexp_full_match(g.val, '[0-9]{{9}}') AS is_nine_digit,
           g.val = trim(g.grantor_ein) AS is_grantor_own,
           g.grantor_ein,
           g.filing_id,
           g.grantor_return_amended,
           g.grantor_tax_year,
           g.grantor_period_end,
           g.recipient_name,
           g.rk,
           g.rc,
           g.recipient_state,
           g.irc_section,
           g.fiscal_sponsor_signal,
           f.ein IS NOT NULL AS in_retained_filers,
           c.ein IS NOT NULL AS in_catalog_ein_index,
           b.ein IS NOT NULL AS in_bmf_roster,
           b.state AS bmf_state,
           coalesce(
               name_compatible(g.rk, g.rc, b.name_key, b.name_core)
               OR sort_name_compatible(g.rk, g.rc, b.sort_key, b.sort_core),
               false
           ) AS bmf_compat,
           CASE WHEN f.ein IS NOT NULL THEN
               list_contains(list_transform(f.filer_name_keys, x -> name_compatible(g.rk, g.rc, x, legal_core(x))), true)
           ELSE false END AS filer_compat,
           CASE WHEN c.ein IS NOT NULL THEN
               list_contains(list_transform(c.catalog_name_keys, x -> name_compatible(g.rk, g.rc, x, legal_core(x))), true)
           ELSE false END AS cat_compat
    FROM grant_rows_slim g
    LEFT JOIN filer_summary f ON g.val = f.ein
    LEFT JOIN catalog_ein_owners c ON g.val = c.ein
    LEFT JOIN bmf b ON g.val = b.ein
    WHERE g.val IS NOT NULL
),
name_freq AS (
    SELECT reported_value, recipient_name, count(*) AS cnt
    FROM non_blank
    WHERE recipient_name IS NOT NULL AND trim(recipient_name) <> ''
    GROUP BY 1, 2
),
top_name AS (
    SELECT reported_value, arg_min(recipient_name, (-cnt, recipient_name)) AS most_common_reported_name
    FROM name_freq
    GROUP BY 1
),
per_val AS (
    SELECT reported_value,
           any_value(is_nine_digit) AS is_nine_digit,
           any_value(in_retained_filers) AS in_retained_filers,
           any_value(in_catalog_ein_index) AS in_catalog_ein_index,
           any_value(in_bmf_roster) AS in_bmf_roster,
           any_value(is_nine_digit) AND NOT any_value(in_retained_filers) AND NOT any_value(in_catalog_ein_index)
               AS in_missing_baseline,
           count(*)::BIGINT AS grant_rows,
           count(*) FILTER (WHERE grantor_return_amended)::BIGINT AS grant_rows_from_amended_filings,
           count(*) FILTER (WHERE is_grantor_own)::BIGINT AS grant_rows_grantor_own,
           count(*) FILTER (WHERE NOT is_grantor_own)::BIGINT AS third_party_grant_rows,
           count(*) FILTER (WHERE fiscal_sponsor_signal)::BIGINT AS grant_rows_with_fiscal_sponsor_signal,
           count(DISTINCT grantor_ein)::BIGINT AS distinct_grantmakers,
           count(DISTINCT filing_id)::BIGINT AS distinct_grantor_filings,
           count(DISTINCT filing_id) FILTER (WHERE grantor_return_amended)::BIGINT AS amended_grantor_filings,
           min(grantor_tax_year) AS first_grantor_tax_year,
           max(grantor_tax_year) AS last_grantor_tax_year,
           min(grantor_period_end) AS first_grantor_period_end,
           max(grantor_period_end) AS last_grantor_period_end,
           count(DISTINCT rk) FILTER (WHERE rk <> '')::BIGINT AS distinct_reported_name_keys,
           count(DISTINCT rc) FILTER (WHERE rc <> '')::BIGINT AS distinct_reported_name_cores,
           coalesce(list_sort(list(DISTINCT recipient_name) FILTER (WHERE recipient_name IS NOT NULL))[:5], []::VARCHAR[])
               AS sample_reported_names,
           coalesce(list_sort(list(DISTINCT recipient_state) FILTER (WHERE recipient_state IS NOT NULL))[:10], []::VARCHAR[])
               AS reported_states,
           coalesce(list_sort(list(DISTINCT irc_section) FILTER (WHERE irc_section IS NOT NULL))[:5], []::VARCHAR[])
               AS reported_irc_sections,
           count(*) FILTER (WHERE NOT is_grantor_own AND bmf_compat)::BIGINT AS grant_rows_name_compatible_roster,
           count(*) FILTER (WHERE NOT is_grantor_own AND in_bmf_roster AND NOT bmf_compat)::BIGINT
               AS grant_rows_name_incompatible_roster,
           count(*) FILTER (WHERE NOT is_grantor_own AND filer_compat)::BIGINT AS grant_rows_name_compatible_filer,
           count(*) FILTER (WHERE NOT is_grantor_own AND (bmf_compat OR filer_compat))::BIGINT
               AS grant_rows_name_compatible_roster_or_filer,
           count(*) FILTER (WHERE NOT is_grantor_own AND cat_compat)::BIGINT AS grant_rows_name_compatible_catalog,
           count(*) FILTER (WHERE NOT is_grantor_own AND in_bmf_roster AND recipient_state IS NOT NULL
                            AND bmf_state IS NOT NULL AND recipient_state = bmf_state)::BIGINT
               AS roster_state_agrees_rows,
           count(*) FILTER (WHERE NOT is_grantor_own AND in_bmf_roster AND recipient_state IS NOT NULL
                            AND bmf_state IS NOT NULL AND recipient_state <> bmf_state)::BIGINT
               AS roster_state_mismatch_rows
    FROM non_blank
    GROUP BY 1
),
classed AS (
    SELECT p.*,
           tn.most_common_reported_name,
           coalesce(f.filer_filings, 0)::BIGINT AS filer_filings,
           coalesce(f.filer_amended_filings, 0)::BIGINT AS filer_amended_filings,
           f.filer_first_period_begin,
           f.filer_last_period_end,
           coalesce(f.filer_names, []::VARCHAR[]) AS filer_names,
           coalesce(c.catalog_org_ids, []::VARCHAR[]) AS catalog_org_ids,
           coalesce(c.catalog_org_names, []::VARCHAR[]) AS catalog_org_names,
           b.name AS bmf_name,
           b.sort_name AS bmf_sort_name,
           b.in_care_of_name AS bmf_in_care_of_name,
           b.city AS bmf_city,
           b.state AS bmf_state,
           b.zip_code AS bmf_zip_code,
           b.subsection_code AS bmf_subsection_code,
           b.exempt_status_code AS bmf_exempt_status_code,
           b.ntee_code AS bmf_ntee_code,
           b.ruling_month AS bmf_ruling_month,
           b.tax_period AS bmf_tax_period,
           b.group_exemption_number AS bmf_group_exemption_number,
           b.snapshot_date AS bmf_snapshot_date,
           b.source_region AS bmf_source_region,
           b.source_row_number AS bmf_source_row_number,
           b.source_url AS bmf_source_url,
           b.source_sha256 AS bmf_source_sha256,
           CASE
             WHEN NOT p.is_nine_digit THEN 'malformed_number'
             WHEN is_placeholder_ein(p.reported_value) THEN 'placeholder_number'
             WHEN p.third_party_grant_rows = 0 THEN 'grantor_own_number'
             WHEN p.in_bmf_roster AND p.grant_rows_name_compatible_roster = p.third_party_grant_rows
                  THEN 'consistent_roster_match'
             WHEN p.in_bmf_roster AND p.in_retained_filers
                  AND p.grant_rows_name_compatible_roster_or_filer = p.third_party_grant_rows
                  AND p.grant_rows_name_compatible_roster < p.third_party_grant_rows
                  THEN 'historical_or_renamed'
             WHEN p.in_bmf_roster THEN 'conflicting_roster_name'
             WHEN p.in_retained_filers AND p.grant_rows_name_compatible_filer = p.third_party_grant_rows
                  THEN 'historical_or_renamed'
             WHEN p.in_catalog_ein_index AND p.grant_rows_name_compatible_catalog = p.third_party_grant_rows
                  THEN 'cross_filed_catalog_only'
             WHEN p.in_retained_filers OR p.in_catalog_ein_index
                  THEN 'conflicting_filer_or_catalog_name'
             ELSE 'unknown_absent_from_roster'
           END AS reconciliation_class
    FROM per_val p
    LEFT JOIN top_name tn USING (reported_value)
    LEFT JOIN filer_summary f ON p.reported_value = f.ein
    LEFT JOIN catalog_ein_owners c ON p.reported_value = c.ein
    LEFT JOIN bmf b ON p.reported_value = b.ein
)
SELECT *,
       CASE WHEN reconciliation_class <> 'conflicting_roster_name' THEN NULL
            WHEN grant_rows_name_compatible_roster > 0 AND grant_rows_name_compatible_roster < third_party_grant_rows
                 THEN 'mixed_agree_and_conflict'
            ELSE 'all_incompatible' END AS roster_name_conflict_kind,
       NULL::VARCHAR AS entity_id,
       '{rule}' AS rule_version
FROM classed;

CREATE OR REPLACE TABLE missing_baseline_summary AS
SELECT reconciliation_class,
       roster_name_conflict_kind,
       bmf_exempt_status_code,
       count(*)::BIGINT AS distinct_eins,
       sum(grant_rows)::BIGINT AS grant_rows,
       count(*) FILTER (WHERE grant_rows_with_fiscal_sponsor_signal > 0)::BIGINT AS eins_with_fiscal_sponsor_signal,
       count(*) FILTER (WHERE bmf_group_exemption_number IS NOT NULL AND bmf_group_exemption_number <> '0000')::BIGINT
           AS eins_with_group_exemption
FROM recipient_numbers
WHERE in_missing_baseline
GROUP BY 1, 2, 3;
"""

# Stage B: Recheck every ss-yf98 (nonprofit-review@2) group and competing EIN against BMF.
_RECHECK_B = """
CREATE OR REPLACE TABLE queue_decisions_prior AS
SELECT * FROM read_parquet('{baseline_dir}/decisions.parquet');

CREATE OR REPLACE TABLE queue_reported_numbers_prior AS
SELECT * FROM read_parquet('{baseline_dir}/reported-numbers.parquet');

CREATE OR REPLACE TABLE queue_name_history_prior AS
SELECT * FROM read_parquet('{baseline_dir}/name-history.parquet');

CREATE OR REPLACE TABLE queue_own_returns_prior AS
SELECT * FROM read_parquet('{baseline_dir}/own-returns.parquet');

CREATE OR REPLACE TABLE queue_grant_reports_prior AS
SELECT * FROM read_parquet('{baseline_dir}/grant-reports.parquet');

CREATE OR REPLACE TABLE queue_catalog_evidence_prior AS
SELECT * FROM read_parquet('{baseline_dir}/catalog-evidence.parquet');

CREATE OR REPLACE TABLE queue_competing_numbers_recheck AS
WITH comp AS (
    SELECT rn.key_hash,
           d.name_key AS group_name_key,
           rn.own_ein,
           rn.number,
           rn.finding AS prior_finding,
           rn.grant_rows,
           rn.grantmakers,
           rn.grantor_filings,
           rn.amended_grantor_filings,
           rn.first_grantor_tax_year,
           rn.last_grantor_tax_year,
           rn.names_used,
           rn.recipient_states,
           rn.fiscal_sponsor_signal,
           rn.filer_filings,
           rn.filer_names,
           rn.catalog_org_id,
           rn.digits_different,
           rn.adjacent_swap,
           rn.leading_zero_shift,
           b.ein IS NOT NULL AS bmf_in_roster,
           b.name AS bmf_name,
           b.sort_name AS bmf_sort_name,
           b.city AS bmf_city,
           b.state AS bmf_state,
           b.subsection_code AS bmf_subsection_code,
           b.exempt_status_code AS bmf_exempt_status_code,
           b.ntee_code AS bmf_ntee_code,
           b.ruling_month AS bmf_ruling_month,
           b.tax_period AS bmf_tax_period,
           b.group_exemption_number AS bmf_group_exemption_number,
           b.snapshot_date AS bmf_snapshot_date,
           b.source_region AS bmf_source_region,
           b.source_row_number AS bmf_source_row_number,
           b.source_url AS bmf_source_url,
           b.source_sha256 AS bmf_source_sha256,
           CASE
             WHEN rn.finding NOT IN {roster_findings} THEN rn.finding
             WHEN b.ein IS NULL AND rn.finding = 'near_miss_unverified' THEN 'near_miss_absent_from_roster'
             WHEN b.ein IS NULL THEN 'unknown_absent_from_roster'
             WHEN b.name_key = d.name_key OR (b.name_core <> '' AND b.name_core = legal_core(d.name_key))
                  THEN 'roster_distinct_org_same_name'
             WHEN name_compatible(d.name_key, legal_core(d.name_key), b.name_key, b.name_core)
                  THEN 'roster_distinct_org_related_name'
             ELSE 'roster_distinct_org_other_name'
           END AS post_roster_finding
    FROM queue_reported_numbers_prior rn
    JOIN queue_decisions_prior d USING (key_hash)
    LEFT JOIN bmf b ON rn.number = b.ein
    WHERE rn.number_class = 'other'
)
SELECT *,
       CASE
         WHEN NOT bmf_in_roster THEN NULL
         WHEN fiscal_sponsor_signal THEN 'fiscal_sponsor_signal'
         WHEN bmf_group_exemption_number IS NOT NULL AND bmf_group_exemption_number <> '0000'
              THEN 'group_exemption_number_present'
         WHEN post_roster_finding = 'roster_distinct_org_same_name' THEN 'same_name_separate_ein'
         WHEN post_roster_finding = 'roster_distinct_org_related_name' THEN 'related_name_separate_ein'
         ELSE 'other_roster_organization'
       END AS roster_relationship_hint,
       post_roster_finding <> prior_finding AS finding_changed,
       NULL::VARCHAR AS entity_id,
       '{rule}' AS rule_version
FROM comp;

CREATE OR REPLACE TABLE queue_recheck AS
WITH ret_cores AS (
    SELECT key_hash, list(DISTINCT name_core) AS return_cores
    FROM queue_name_history_prior
    GROUP BY 1
),
comp_agg AS (
    SELECT key_hash,
           count(*)::BIGINT AS competing_pairs,
           count(*) FILTER (WHERE prior_finding IN {roster_findings})::BIGINT AS prior_roster_needed_pairs,
           count(*) FILTER (WHERE prior_finding IN {roster_findings} AND bmf_in_roster)::BIGINT
               AS competing_resolved_by_roster_pairs,
           count(*) FILTER (WHERE prior_finding IN {roster_findings} AND NOT bmf_in_roster)::BIGINT
               AS competing_still_absent_pairs,
           list(post_roster_finding ORDER BY number) AS post_roster_competing_findings
    FROM queue_competing_numbers_recheck
    GROUP BY 1
),
possible_states AS (
    SELECT key_hash, list_sort(list(DISTINCT org_state) FILTER (WHERE org_state IS NOT NULL)) AS possible_org_states
    FROM queue_catalog_evidence_prior
    GROUP BY 1
),
internal_catalog_matches AS (
    SELECT key_hash, list_sort(list(DISTINCT org_id)) AS internal_catalog_org_ids
    FROM queue_catalog_evidence_prior
    WHERE status IN {current_statuses}
      AND coalesce(org_kind, '') NOT IN {fec_kinds}
      AND coalesce(audience, '') <> 'publishable'
      AND coalesce(judgement, '') <> 'negative'
    GROUP BY 1
),
evaluated AS (
    SELECT d.key_hash,
           d.name_key,
           d.posts,
           d.dockets,
           d.agencies,
           d.own_ein,
           d.candidate_key,
           d.own_filings,
           d.own_amended_filings,
           d.first_period_begin,
           d.last_period_end,
           d.name_status,
           d.grant_class,
           d.no_number_reason,
           d.grant_rows_own_number,
           d.grantmakers_own_number,
           d.grant_rows_blank_number,
           d.grant_rows_malformed_number,
           d.grant_rows_other_numbers,
           d.competing_numbers,
           d.competing_number_findings AS prior_competing_number_findings,
           d.own_number_state,
           d.existing_id_tier,
           d.supported_org_id AS prior_supported_org_id,
           d.held_supported_org_id AS prior_held_supported_org_id,
           d.possible_org_ids,
           d.decision AS prior_decision,
           d.new_id_basis AS prior_new_id_basis,
           d.conflict_status AS prior_conflict_status,
           d.rule_version AS prior_rule_version,
           b.ein IS NOT NULL AS own_in_roster,
           b.name AS own_bmf_name,
           b.sort_name AS own_bmf_sort_name,
           b.in_care_of_name AS own_bmf_in_care_of_name,
           b.city AS own_bmf_city,
           b.state AS own_bmf_state,
           b.zip_code AS own_bmf_zip_code,
           b.subsection_code AS own_bmf_subsection_code,
           b.exempt_status_code AS own_bmf_exempt_status_code,
           b.ntee_code AS own_bmf_ntee_code,
           b.ruling_month AS own_bmf_ruling_month,
           b.tax_period AS own_bmf_tax_period,
           b.group_exemption_number AS own_bmf_group_exemption_number,
           b.snapshot_date AS own_bmf_snapshot_date,
           b.source_region AS own_bmf_source_region,
           b.source_row_number AS own_bmf_source_row_number,
           b.source_url AS own_bmf_source_url,
           b.source_sha256 AS own_bmf_source_sha256,
           coalesce(b.exempt_status_code IN {active_status_codes}, false) AS own_roster_exempt_status_active,
           CASE
             WHEN b.ein IS NULL THEN 'absent_from_roster'
             WHEN b.name_key = d.name_key OR (b.name_core <> '' AND b.name_core = legal_core(d.name_key))
                  THEN 'exact_or_core_match'
             WHEN b.name_core <> '' AND list_contains(coalesce(rc.return_cores, []::VARCHAR[]), b.name_core)
                  THEN 'own_return_history_match'
             WHEN length(b.name_key) >= 12 AND starts_with(d.name_key, b.name_key)
                  THEN 'bmf_truncated_name'
             WHEN b.sort_core IS NOT NULL AND length(b.sort_core) >= 6
                  AND (b.sort_key = d.name_key
                       OR b.sort_core = legal_core(d.name_key)
                       OR list_contains(coalesce(rc.return_cores, []::VARCHAR[]), b.sort_core))
                  THEN 'bmf_sort_name_match'
             WHEN length(b.name_core) >= 4 AND length(legal_core(d.name_key)) >= 4
                  AND (contains(' ' || b.name_core || ' ', ' ' || legal_core(d.name_key) || ' ')
                       OR contains(' ' || legal_core(d.name_key) || ' ', ' ' || b.name_core || ' '))
                  THEN 'name_family_contains'
             ELSE 'name_mismatch'
           END AS own_roster_name_status,
           CASE
             WHEN b.ein IS NULL THEN 'absent_from_roster'
             WHEN d.own_number_state IS NULL THEN 'no_filer_linked_state'
             WHEN b.state IS NULL THEN 'no_roster_state'
             WHEN d.own_number_state = b.state THEN 'state_agrees'
             ELSE 'state_mismatch'
           END AS own_roster_state_status,
           coalesce(b.state IS NOT NULL AND list_contains(coalesce(ps.possible_org_states, []::VARCHAR[]), b.state), false)
               AS bmf_state_agrees_with_possible_org,
           coalesce(icm.internal_catalog_org_ids, []::VARCHAR[]) AS internal_catalog_org_ids,
           coalesce(len(icm.internal_catalog_org_ids) > 0, false) AS has_internal_catalog_match,
           CASE WHEN d.own_ein IS NOT NULL
                THEN bool_or(d.decision = 'hold_conflicting_numbers') OVER (PARTITION BY d.own_ein)
                ELSE false END AS ein_has_sibling_conflict_hold,
           CASE WHEN d.own_ein IS NOT NULL
                THEN bool_or(d.decision = 'hold_existing_id_unverified' OR coalesce(len(icm.internal_catalog_org_ids) > 0, false))
                     OVER (PARTITION BY d.own_ein)
                ELSE false END AS ein_has_sibling_existing_id_hold,
           coalesce(ca.competing_pairs, 0)::BIGINT AS competing_pairs,
           coalesce(ca.prior_roster_needed_pairs, 0)::BIGINT AS prior_roster_needed_pairs,
           coalesce(ca.competing_resolved_by_roster_pairs, 0)::BIGINT AS competing_resolved_by_roster_pairs,
           coalesce(ca.competing_still_absent_pairs, 0)::BIGINT AS competing_still_absent_pairs,
           coalesce(ca.post_roster_competing_findings, []::VARCHAR[]) AS post_roster_competing_findings,
           CASE
             WHEN d.grant_class <> 'conflict' THEN NULL
             WHEN coalesce(ca.prior_roster_needed_pairs, 0) = 0 OR coalesce(ca.competing_still_absent_pairs, 0) = 0
                  THEN 'other_numbers_identified'
             WHEN coalesce(ca.competing_resolved_by_roster_pairs, 0) > 0
                  THEN 'partially_resolved_still_unknown'
             ELSE 'still_absent_from_roster'
           END AS post_roster_conflict_status
    FROM queue_decisions_prior d
    LEFT JOIN ret_cores rc USING (key_hash)
    LEFT JOIN bmf b ON d.own_ein = b.ein
    LEFT JOIN comp_agg ca USING (key_hash)
    LEFT JOIN possible_states ps USING (key_hash)
    LEFT JOIN internal_catalog_matches icm USING (key_hash)
),
decided AS (
    SELECT *,
           own_roster_name_status IN {confirmed_name_statuses} AS own_roster_name_confirmed,
           own_roster_state_status <> 'state_mismatch' AS own_roster_state_ok,
           CASE
             WHEN prior_decision = 'hold_conflicting_numbers' THEN 'hold_conflicting_numbers'
             WHEN prior_decision = 'hold_existing_id_unverified' THEN 'hold_existing_id_unverified'
             WHEN prior_decision = 'propose_existing_id_alias' THEN
                  CASE WHEN own_in_roster AND own_roster_name_status IN {confirmed_name_statuses}
                            AND own_roster_state_status <> 'state_mismatch' AND own_roster_exempt_status_active
                       THEN 'propose_existing_id_alias'
                       ELSE 'hold_existing_id_unverified' END
             WHEN ein_has_sibling_conflict_hold THEN 'hold_conflicting_numbers'
             WHEN has_internal_catalog_match THEN 'hold_existing_id_unverified'
             WHEN ein_has_sibling_existing_id_hold THEN 'hold_existing_id_unverified'
             WHEN NOT own_in_roster THEN 'hold_absent_from_roster'
             WHEN own_roster_name_status IN {confirmed_name_statuses}
                  AND own_roster_state_status <> 'state_mismatch'
                  AND own_roster_exempt_status_active
                  THEN 'roster_confirmed_anchor_eligible'
             ELSE 'hold_roster_discrepancy'
           END AS post_roster_decision
    FROM evaluated
),
reasoned AS (
    SELECT *,
           CASE post_roster_decision
             WHEN 'roster_confirmed_anchor_eligible' THEN 'ein_bmf_990_roster_confirmed'
             WHEN 'hold_roster_discrepancy' THEN 'held_roster_discrepancy'
             WHEN 'hold_absent_from_roster' THEN 'held_absent_from_roster'
             WHEN 'hold_conflicting_numbers' THEN 'held_conflicting_numbers'
             WHEN 'hold_existing_id_unverified' THEN 'held_existing_id_unverified'
             ELSE 'not_needed'
           END AS post_roster_new_id_basis,
           CASE WHEN post_roster_decision = 'propose_existing_id_alias' THEN prior_supported_org_id END
               AS supported_org_id,
           CASE WHEN post_roster_decision <> 'propose_existing_id_alias'
                THEN coalesce(prior_held_supported_org_id, prior_supported_org_id) END
               AS held_supported_org_id,
           list_filter([
               CASE WHEN NOT own_roster_name_confirmed THEN 'name_discrepancy' END,
               CASE WHEN NOT own_roster_state_ok THEN 'state_mismatch' END,
               CASE WHEN NOT own_roster_exempt_status_active THEN 'non_active_exempt_status' END
           ], x -> x IS NOT NULL) AS discrepancy_reasons
    FROM decided
)
SELECT * EXCLUDE (own_roster_name_confirmed, own_roster_state_ok),
       (post_roster_decision <> prior_decision
        OR coalesce(post_roster_conflict_status, '') <> coalesce(prior_conflict_status, '')) AS decision_changed,
       CASE
         WHEN prior_decision = 'hold_conflicting_numbers' THEN
              CASE
                WHEN prior_conflict_status = 'roster_needed' AND post_roster_conflict_status = 'other_numbers_identified'
                     THEN 'conflict stays held; all previously roster-needed competing EINs resolved in IRS EO BMF'
                WHEN prior_conflict_status = 'roster_needed' AND post_roster_conflict_status = 'partially_resolved_still_unknown'
                     THEN 'conflict stays held; some competing EINs resolved in IRS EO BMF while others remain absent'
                WHEN prior_conflict_status = 'roster_needed'
                     THEN 'conflict stays held; competing EINs remain absent from IRS EO BMF'
                ELSE 'conflict stays held; all competing EINs already identified prior to roster'
              END
         WHEN prior_decision = 'hold_existing_id_unverified'
              THEN 'unchanged: unverified existing-ID namesake stays held under owner policy (roster evidence recorded)'
         WHEN prior_decision = 'propose_existing_id_alias' THEN
              CASE
                WHEN NOT own_in_roster THEN 'demoted from alias proposal: own EIN absent from IRS EO BMF snapshot'
                WHEN len(discrepancy_reasons) > 0
                     THEN 'demoted from alias proposal: IRS EO BMF discrepancy (' || array_to_string(discrepancy_reasons, ', ') || ')'
                ELSE 'unchanged: existing-ID alias proposal confirmed by IRS EO BMF name, state, and active status'
              END
         WHEN ein_has_sibling_conflict_hold
              THEN 'held: sibling name group with the same own_ein is held for conflicting numbers'
         WHEN has_internal_catalog_match
              THEN 'held: existing non-publishable catalog organization matches this name; cannot certify as new-ID candidate'
         WHEN ein_has_sibling_existing_id_hold
              THEN 'held: sibling name group with the same own_ein is held as an unverified existing-ID namesake'
         WHEN NOT own_in_roster
              THEN 'held: own EIN absent from {snapshot_date} IRS EO BMF snapshot (cannot satisfy EIN + BMF + 990 anchor)'
         WHEN len(discrepancy_reasons) > 0
              THEN 'held: IRS EO BMF discrepancy (' || array_to_string(discrepancy_reasons, ', ') || ')'
         ELSE 'confirmed: own EIN matches IRS EO BMF (' || own_roster_name_status || ', ' || own_roster_state_status || ', status ' || coalesce(own_bmf_exempt_status_code, '') || ')'
       END AS decision_change_reason,
       NULL::VARCHAR AS entity_id,
       '{rule}' AS rule_version
FROM reasoned;

CREATE OR REPLACE TABLE queue_decision_changes AS
SELECT key_hash, name_key, own_ein, grant_class,
       prior_decision, post_roster_decision,
       prior_new_id_basis, post_roster_new_id_basis,
       prior_conflict_status, post_roster_conflict_status,
       own_in_roster, own_bmf_name, own_bmf_state, own_number_state,
       own_roster_name_status, own_roster_state_status, own_bmf_exempt_status_code,
       competing_resolved_by_roster_pairs, competing_still_absent_pairs,
       decision_change_reason, posts, dockets,
       NULL::VARCHAR AS entity_id,
       '{rule}' AS rule_version
FROM queue_recheck
WHERE decision_changed;
"""

_COMMENT_LEADS = """
CREATE OR REPLACE TABLE newly_supported_comment_leads AS
WITH refs AS (
    SELECT key_hash, id AS ein, min(rule) AS match_rule
    FROM read_parquet('{name_references}')
    WHERE source_name = 'b_grants' AND id IS NOT NULL
    GROUP BY 1, 2
),
ev AS (
    SELECT key_hash,
           count(DISTINCT row_no)::BIGINT AS posts,
           count(DISTINCT docket_id)::BIGINT AS dockets,
           count(DISTINCT agency_code)::BIGINT AS agencies,
           list_sort(list(DISTINCT docket_id))[:5] AS sample_docket_ids,
           min(comment_id) AS sample_comment_id
    FROM read_parquet('{comment_evidence}')
    GROUP BY 1
),
per_key AS (
    SELECT r.key_hash,
           count(DISTINCT r.ein)::BIGINT AS distinct_grant_eins,
           count(DISTINCT r.ein) FILTER (WHERE rn.in_missing_baseline AND rn.reconciliation_class = 'consistent_roster_match')::BIGINT
               AS consistent_missing_bmf_eins,
           list_sort(list(DISTINCT r.ein) FILTER (WHERE rn.in_missing_baseline AND rn.reconciliation_class = 'consistent_roster_match'))
               AS reconciled_eins,
           min(r.match_rule) AS best_match_rule
    FROM refs r
    LEFT JOIN recipient_numbers rn ON r.ein = rn.reported_value
    ANTI JOIN queue_decisions_prior q USING (key_hash)
    GROUP BY 1
    HAVING consistent_missing_bmf_eins > 0
)
SELECT pk.key_hash,
       CASE WHEN pk.distinct_grant_eins = 1 AND pk.consistent_missing_bmf_eins = 1
            THEN 'single_ein_consistent_roster_lead'
            ELSE 'multi_ein_held_with_roster_lead' END AS lead_status,
       pk.distinct_grant_eins,
       pk.consistent_missing_bmf_eins,
       pk.reconciled_eins,
       pk.reconciled_eins[1] AS primary_ein,
       b.name AS bmf_name,
       b.city AS bmf_city,
       b.state AS bmf_state,
       b.subsection_code AS bmf_subsection_code,
       b.exempt_status_code AS bmf_exempt_status_code,
       b.ntee_code AS bmf_ntee_code,
       b.source_region AS bmf_source_region,
       b.source_row_number AS bmf_source_row_number,
       pk.best_match_rule,
       ev.posts,
       ev.dockets,
       ev.agencies,
       ev.sample_docket_ids,
       ev.sample_comment_id,
       '{non_inference}' AS non_inference_notice,
       NULL::VARCHAR AS entity_id,
       '{rule}' AS rule_version
FROM per_key pk
JOIN ev USING (key_hash)
LEFT JOIN bmf b ON pk.reconciled_eins[1] = b.ein;
"""

_EMPTY_COMMENT_LEADS = """
CREATE OR REPLACE TABLE newly_supported_comment_leads AS
SELECT NULL::VARCHAR AS key_hash,
       NULL::VARCHAR AS lead_status,
       NULL::BIGINT AS distinct_grant_eins,
       NULL::BIGINT AS consistent_missing_bmf_eins,
       NULL::VARCHAR[] AS reconciled_eins,
       NULL::VARCHAR AS primary_ein,
       NULL::VARCHAR AS bmf_name,
       NULL::VARCHAR AS bmf_city,
       NULL::VARCHAR AS bmf_state,
       NULL::VARCHAR AS bmf_subsection_code,
       NULL::VARCHAR AS bmf_exempt_status_code,
       NULL::VARCHAR AS bmf_ntee_code,
       NULL::VARCHAR AS bmf_source_region,
       NULL::BIGINT AS bmf_source_row_number,
       NULL::INTEGER AS best_match_rule,
       NULL::BIGINT AS posts,
       NULL::BIGINT AS dockets,
       NULL::BIGINT AS agencies,
       NULL::VARCHAR[] AS sample_docket_ids,
       NULL::VARCHAR AS sample_comment_id,
       NULL::VARCHAR AS non_inference_notice,
       NULL::VARCHAR AS entity_id,
       NULL::VARCHAR AS rule_version
WHERE false;
"""

_REOPENABLE_EXAMPLES = """
CREATE OR REPLACE TABLE reopenable_examples AS
WITH target_eins AS (
    -- 1. Missing-baseline consistent roster match (deterministic highest-grant-row non-sponsor example)
    (SELECT 'missing_baseline_consistent_roster' AS example_kind,
            reported_value AS target_ein,
            'Missing-baseline recipient EIN newly reconciled to IRS EO BMF with agreeing recipient names (no funding of advocacy inferred).' AS example_note
     FROM recipient_numbers
     WHERE in_missing_baseline AND reconciliation_class = 'consistent_roster_match'
       AND grant_rows_with_fiscal_sponsor_signal = 0
     ORDER BY grant_rows DESC, reported_value ASC
     LIMIT 1)
    UNION ALL
    -- 2. Missing-baseline conflicting roster name with fiscal sponsor signal
    (SELECT 'missing_baseline_conflicting_roster_fiscal_sponsor',
            reported_value,
            'Missing-baseline recipient EIN in IRS EO BMF with fiscal-sponsor wording and incompatible recipient names; preserved unmerged.'
     FROM recipient_numbers
     WHERE in_missing_baseline AND reconciliation_class = 'conflicting_roster_name'
       AND grant_rows_with_fiscal_sponsor_signal > 0
     ORDER BY grant_rows_with_fiscal_sponsor_signal DESC, grant_rows DESC, reported_value ASC
     LIMIT 1)
    UNION ALL
    -- 3. Missing-baseline conflicting roster name with group exemption parent
    (SELECT 'missing_baseline_conflicting_roster_group_exemption',
            reported_value,
            'Missing-baseline recipient EIN in IRS EO BMF carrying a group exemption number with diverse subordinate recipient names; preserved unmerged.'
     FROM recipient_numbers
     WHERE in_missing_baseline AND reconciliation_class = 'conflicting_roster_name'
       AND bmf_group_exemption_number IS NOT NULL AND bmf_group_exemption_number <> '0000'
     ORDER BY grant_rows DESC, reported_value ASC
     LIMIT 1)
    UNION ALL
    -- 4. Historical or renamed filer
    (SELECT 'historical_or_renamed_filer',
            reported_value,
            'Recipient EIN whose grant-reported names match its own dated Form 990 return history despite rename or absence from the current BMF snapshot.'
     FROM recipient_numbers
     WHERE reconciliation_class = 'historical_or_renamed'
     ORDER BY grant_rows DESC, reported_value ASC
     LIMIT 1)
    UNION ALL
    -- 5. Clean ss-yf98 candidate confirmed by BMF (with agreeing grantmaker state)
    (SELECT 'queue_clean_anchor_confirmed',
            own_ein,
            'Clean ss-yf98 candidate confirmed against IRS EO BMF (name, state, and active status agree); eligible under 2026-12-13 owner decision, no ID issued here.'
     FROM queue_recheck
     WHERE post_roster_decision = 'roster_confirmed_anchor_eligible'
       AND own_roster_state_status = 'state_agrees'
     ORDER BY grant_rows_own_number DESC, own_ein ASC
     LIMIT 1)
    UNION ALL
    -- 6. Clean ss-yf98 candidate held for roster discrepancy
    (SELECT 'queue_clean_anchor_held_discrepancy',
            own_ein,
            'Otherwise-clean ss-yf98 candidate held due to IRS EO BMF name or state discrepancy.'
     FROM queue_recheck
     WHERE post_roster_decision = 'hold_roster_discrepancy'
     ORDER BY grant_rows_own_number DESC, posts DESC, own_ein ASC
     LIMIT 1)
    UNION ALL
    -- 7. Clean ss-yf98 candidate held for absence from roster
    (SELECT 'queue_clean_anchor_held_absent',
            own_ein,
            'Otherwise-clean ss-yf98 candidate whose own EIN is absent from the IRS EO BMF snapshot; held without anchor eligibility.'
     FROM queue_recheck
     WHERE post_roster_decision = 'hold_absent_from_roster'
     ORDER BY grant_rows_own_number DESC, posts DESC, own_ein ASC
     LIMIT 1)
),
picked_grants AS (
    SELECT t.example_kind,
           t.example_note,
           t.target_ein,
           g.filing_id AS grantor_filing_id,
           g.source_xpath AS grant_source_xpath,
           row_number() OVER (
               PARTITION BY t.example_kind
               ORDER BY (t.example_kind = 'missing_baseline_conflicting_roster_fiscal_sponsor' AND g.fiscal_sponsor_signal) DESC,
                        g.grantor_return_amended DESC,
                        g.grantor_tax_year DESC NULLS LAST,
                        g.filing_id ASC,
                        g.source_xpath ASC
           ) AS rn
    FROM target_eins t
    LEFT JOIN grant_rows_slim g
      ON g.val = t.target_ein AND g.val <> trim(g.grantor_ein)
),
competing_examples AS (
    -- 8. Previously near_miss_unverified resolved in BMF
    (SELECT 'queue_competing_resolved_near_miss' AS example_kind,
            'Previously near_miss_unverified competing EIN resolved in IRS EO BMF as a distinct legal organization (proving near-misses must never be auto-merged).' AS example_note,
            c.number AS target_ein,
            gr.filing_id AS grantor_filing_id,
            gr.source_xpath AS grant_source_xpath
     FROM queue_competing_numbers_recheck c
     JOIN queue_grant_reports_prior gr ON gr.key_hash = c.key_hash AND gr.recipient_ein = c.number
     WHERE c.prior_finding = 'near_miss_unverified' AND c.bmf_in_roster
     ORDER BY c.grant_rows DESC, gr.filing_id ASC, gr.source_xpath ASC
     LIMIT 1)
    UNION ALL
    -- 9. Previously unknown_number_roster_needed resolved in BMF as other org
    (SELECT 'queue_competing_resolved_other_org',
            'Previously unknown competing EIN resolved in IRS EO BMF to a different legal organization; conflict stays held.',
            c.number,
            gr.filing_id,
            gr.source_xpath
     FROM queue_competing_numbers_recheck c
     JOIN queue_grant_reports_prior gr ON gr.key_hash = c.key_hash AND gr.recipient_ein = c.number
     WHERE c.prior_finding = 'unknown_number_roster_needed' AND c.post_roster_finding = 'roster_distinct_org_other_name'
     ORDER BY c.grant_rows DESC, gr.filing_id ASC, gr.source_xpath ASC
     LIMIT 1)
    UNION ALL
    -- 10-13. Center for Biological Diversity (if present in queue)
    (SELECT 'cbd_own_number_grant',
            'Center for Biological Diversity regression case: grantmaker entry carrying CBD own EIN 273943866 (confirmed in IRS EO BMF).',
            gr.recipient_ein, gr.filing_id, gr.source_xpath
     FROM queue_grant_reports_prior gr
     WHERE gr.key_hash = '{cbd_key}' AND gr.number_class = 'own'
     ORDER BY gr.grantor_return_amended DESC, gr.grantor_tax_year DESC NULLS LAST, gr.filing_id ASC, gr.source_xpath ASC
     LIMIT 1)
    UNION ALL
    (SELECT 'cbd_competing_unknown_grant',
            'Center for Biological Diversity regression case: grantmaker entry carrying competing EIN 850420285 (absent from IRS EO BMF; stays held).',
            gr.recipient_ein, gr.filing_id, gr.source_xpath
     FROM queue_grant_reports_prior gr
     WHERE gr.key_hash = '{cbd_key}' AND gr.recipient_ein = '850420285'
     ORDER BY gr.grantor_tax_year DESC NULLS LAST, gr.filing_id ASC, gr.source_xpath ASC
     LIMIT 1)
    UNION ALL
    (SELECT 'cbd_competing_near_miss_grant',
            'Center for Biological Diversity regression case: grantmaker entry carrying one-digit near-miss EIN 273943066 (absent from IRS EO BMF; stays unverified).',
            gr.recipient_ein, gr.filing_id, gr.source_xpath
     FROM queue_grant_reports_prior gr
     WHERE gr.key_hash = '{cbd_key}' AND gr.recipient_ein = '273943066'
     ORDER BY gr.filing_id ASC, gr.source_xpath ASC
     LIMIT 1)
    UNION ALL
    (SELECT 'cbd_blank_number_grant',
            'Center for Biological Diversity regression case: grantmaker entry naming CBD with blank recipient EIN.',
            gr.own_ein, gr.filing_id, gr.source_xpath
     FROM queue_grant_reports_prior gr
     WHERE gr.key_hash = '{cbd_key}' AND gr.number_class = 'blank'
     ORDER BY gr.filing_id ASC, gr.source_xpath ASC
     LIMIT 1)
),
all_picks AS (
    SELECT example_kind, example_note, target_ein, grantor_filing_id, grant_source_xpath
    FROM picked_grants WHERE rn = 1
    UNION ALL
    SELECT * FROM competing_examples
),
grant_hydrated AS (
    SELECT r.filing_id, r.ein AS grantor_ein, r.source_xpath, r.entry_ordinal,
           r.recipient_name, nullif(trim(r.recipient_ein), '') AS recipient_ein,
           r.purpose, r.cash_usd, r.noncash_usd,
           xml_text(r.native_entry_json, 'CityNm|City') AS recipient_city,
           xml_text(r.native_entry_json, 'StateAbbreviationCd|State') AS recipient_state,
           regexp_matches(lower(coalesce(r.recipient_name, '') || ' | ' || coalesce(r.purpose, '')), '{sponsor}')
               AS grant_fiscal_sponsor_signal,
           json_extract_string(r.source_locator_json, '$.archive.request_url') AS grant_archive_url,
           json_extract_string(r.source_locator_json, '$.archive_sha256') AS grant_archive_sha256,
           json_extract_string(r.source_locator_json, '$.member_name') AS grant_member_name,
           json_extract_string(r.source_locator_json, '$.member_sha256') AS grant_member_sha256
    FROM read_parquet({grants}) r
    SEMI JOIN (SELECT DISTINCT grantor_filing_id AS filing_id, grant_source_xpath AS source_xpath
               FROM all_picks WHERE grantor_filing_id IS NOT NULL) p
      USING (filing_id, source_xpath)
),
own_return_pick AS (
    SELECT ein, filing_id, organization_name, tax_year, period_end, amended,
           archive_url, archive_sha256, member_name, member_sha256,
           row_number() OVER (PARTITION BY ein ORDER BY amended DESC, period_end DESC NULLS LAST, filing_id ASC) AS rn
    FROM filings_all
    WHERE ein IN (SELECT DISTINCT target_ein FROM all_picks WHERE target_ein IS NOT NULL)
),
cbd_own_amended AS (
    SELECT 'cbd_own_amended_return' AS example_kind,
           'Center for Biological Diversity regression case: CBD own amended Form 990 return (EIN 273943866) paired with IRS EO BMF roster row.' AS example_note,
           NULL::VARCHAR AS grantor_ein,
           NULL::VARCHAR AS grantor_name,
           NULL::VARCHAR AS grantor_filing_id,
           NULL::VARCHAR AS grantor_tax_year,
           NULL::DATE AS grantor_period_begin,
           NULL::DATE AS grantor_period_end,
           NULL::BOOLEAN AS grantor_return_amended,
           NULL::VARCHAR AS grant_source_xpath,
           NULL::INTEGER AS grant_entry_ordinal,
           NULL::VARCHAR AS grant_recipient_name,
           NULL::VARCHAR AS grant_recipient_ein,
           NULL::VARCHAR AS grant_recipient_city,
           NULL::VARCHAR AS grant_recipient_state,
           NULL::VARCHAR AS grant_purpose,
           NULL::DECIMAL(38,0) AS grant_cash_usd,
           NULL::BOOLEAN AS grant_fiscal_sponsor_signal,
           NULL::VARCHAR AS grant_archive_url,
           NULL::VARCHAR AS grant_archive_sha256,
           NULL::VARCHAR AS grant_member_name,
           NULL::VARCHAR AS grant_member_sha256,
           r.filing_id AS recipient_own_filing_id,
           r.organization_name AS recipient_own_filing_name,
           r.tax_year AS recipient_own_tax_year,
           r.period_end AS recipient_own_period_end,
           r.amended AS recipient_own_amended,
           r.archive_url AS recipient_own_archive_url,
           r.archive_sha256 AS recipient_own_archive_sha256,
           r.member_name AS recipient_own_member_name,
           r.member_sha256 AS recipient_own_member_sha256,
           b.ein AS roster_ein,
           b.name AS roster_name,
           b.city AS roster_city,
           b.state AS roster_state,
           b.subsection_code AS roster_subsection_code,
           b.exempt_status_code AS roster_exempt_status_code,
           b.ntee_code AS roster_ntee_code,
           b.ruling_month AS roster_ruling_month,
           b.tax_period AS roster_tax_period,
           b.group_exemption_number AS roster_group_exemption_number,
           b.snapshot_date AS roster_snapshot_date,
           b.source_region AS roster_source_region,
           b.source_row_number AS roster_source_row_number,
           b.source_url AS roster_source_url,
           b.source_sha256 AS roster_source_sha256,
           '{non_inference}' AS non_inference_notice,
           NULL::VARCHAR AS entity_id
    FROM queue_own_returns_prior r
    LEFT JOIN bmf b ON r.ein = b.ein
    WHERE r.key_hash = '{cbd_key}'
    ORDER BY r.amended DESC, r.period_end DESC NULLS LAST, r.filing_id ASC
    LIMIT 1
)
SELECT p.example_kind,
       p.example_note,
       gh.grantor_ein,
       gf.organization_name AS grantor_name,
       p.grantor_filing_id,
       gf.tax_year AS grantor_tax_year,
       gf.period_begin AS grantor_period_begin,
       gf.period_end AS grantor_period_end,
       gf.amended AS grantor_return_amended,
       p.grant_source_xpath,
       gh.entry_ordinal AS grant_entry_ordinal,
       gh.recipient_name AS grant_recipient_name,
       gh.recipient_ein AS grant_recipient_ein,
       gh.recipient_city AS grant_recipient_city,
       gh.recipient_state AS grant_recipient_state,
       gh.purpose AS grant_purpose,
       gh.cash_usd AS grant_cash_usd,
       gh.grant_fiscal_sponsor_signal,
       gh.grant_archive_url,
       gh.grant_archive_sha256,
       gh.grant_member_name,
       gh.grant_member_sha256,
       orp.filing_id AS recipient_own_filing_id,
       orp.organization_name AS recipient_own_filing_name,
       orp.tax_year AS recipient_own_tax_year,
       orp.period_end AS recipient_own_period_end,
       orp.amended AS recipient_own_amended,
       orp.archive_url AS recipient_own_archive_url,
       orp.archive_sha256 AS recipient_own_archive_sha256,
       orp.member_name AS recipient_own_member_name,
       orp.member_sha256 AS recipient_own_member_sha256,
       b.ein AS roster_ein,
       b.name AS roster_name,
       b.city AS roster_city,
       b.state AS roster_state,
       b.subsection_code AS roster_subsection_code,
       b.exempt_status_code AS roster_exempt_status_code,
       b.ntee_code AS roster_ntee_code,
       b.ruling_month AS roster_ruling_month,
       b.tax_period AS roster_tax_period,
       b.group_exemption_number AS roster_group_exemption_number,
       b.snapshot_date AS roster_snapshot_date,
       b.source_region AS roster_source_region,
       b.source_row_number AS roster_source_row_number,
       b.source_url AS roster_source_url,
       b.source_sha256 AS roster_source_sha256,
       '{non_inference}' AS non_inference_notice,
       NULL::VARCHAR AS entity_id
FROM all_picks p
LEFT JOIN grant_hydrated gh ON p.grantor_filing_id = gh.filing_id AND p.grant_source_xpath = gh.source_xpath
LEFT JOIN filings_all gf ON p.grantor_filing_id = gf.filing_id
LEFT JOIN (SELECT * FROM own_return_pick WHERE rn = 1) orp ON p.target_ein = orp.ein
LEFT JOIN bmf b ON p.target_ein = b.ein
UNION ALL
SELECT * FROM cbd_own_amended;
"""

_ORDER: Mapping[str, tuple[str, str]] = {
    "grant-row-classes": ("grant_row_classes", "row_value_class"),
    "recipient-numbers": ("recipient_numbers", "reported_value"),
    "blank-recipient-summary": ("blank_recipient_summary", "submission_year, grantor_return_amended"),
    "missing-baseline-summary": (
        "missing_baseline_summary",
        "reconciliation_class, roster_name_conflict_kind NULLS FIRST, bmf_exempt_status_code NULLS FIRST",
    ),
    "queue-recheck": ("queue_recheck", "key_hash"),
    "queue-competing-numbers-recheck": ("queue_competing_numbers_recheck", "key_hash, number"),
    "queue-decision-changes": ("queue_decision_changes", "post_roster_decision, key_hash"),
    "newly-supported-comment-leads": ("newly_supported_comment_leads", "lead_status, dockets DESC, posts DESC, key_hash"),
    "reopenable-examples": (
        "reopenable_examples",
        "example_kind, coalesce(grantor_filing_id, ''), coalesce(grant_source_xpath, ''), coalesce(recipient_own_filing_id, '')",
    ),
}


def _connect(database: str, *, threads: int, memory_limit: str) -> duckdb.DuckDBPyConnection:
    con = duckdb.connect(database, config={"threads": threads, "memory_limit": memory_limit})
    con.execute("SET enable_progress_bar = false")
    con.execute(_BRIDGE_MACROS)
    con.execute(_RECONCILE_MACROS)
    return con


def _inputs_stamp(inputs: Inputs) -> str:
    sql_digest = hashlib.sha256(
        (_BRIDGE_MACROS + _RECONCILE_MACROS + _SCAN_A + _RECONCILE_A + _RECHECK_B + _COMMENT_LEADS + _REOPENABLE_EXAMPLES).encode()
    ).hexdigest()
    return hashlib.sha256(
        json.dumps([RULE, review.RULE, sql_digest, inputs.manifest], sort_keys=True).encode()
    ).hexdigest()


def _check_bmf(con: duckdb.DuckDBPyConnection, inputs: Inputs) -> dict[str, Any]:
    """Refuse an incomplete, duplicate, or inconsistent IRS EO BMF roster snapshot."""
    regions = _rows(
        con,
        "SELECT snapshot_date, source_region, records, declared_record_count, snapshot_record_count "
        "FROM bmf_regions ORDER BY source_region",
    )
    if not regions:
        raise ValueError("IRS EO BMF region inventory is empty")
    region_names = [row["source_region"] for row in regions]
    if len(region_names) != len(set(region_names)):
        raise ValueError(f"Duplicate regions in IRS EO BMF region inventory: {region_names}")
    dates = {row["snapshot_date"] for row in regions}
    if len(dates) != 1:
        raise ValueError(f"Non-uniform snapshot_date in IRS EO BMF region inventory: {sorted(dates)}")
    snapshot_date = next(iter(dates))
    expected = inputs.manifest.get("expected", {})
    if "bmf_regions" in expected and sorted(expected["bmf_regions"]) != sorted(region_names):
        raise ValueError(f"BMF regions {region_names} differ from expected {expected['bmf_regions']}")

    total_rows, distinct_eins, bad_eins, blank_names, bad_dates = con.execute(
        """SELECT count(*),
                  count(DISTINCT ein),
                  count(*) FILTER (WHERE ein IS NULL OR NOT regexp_full_match(ein, '[0-9]{9}')),
                  count(*) FILTER (WHERE name IS NULL OR trim(name) = ''),
                  count(*) FILTER (WHERE snapshot_date <> ?)
           FROM bmf""",
        [snapshot_date],
    ).fetchone()
    if bad_eins or blank_names or bad_dates or total_rows != distinct_eins:
        raise ValueError(
            f"Corrupt IRS EO BMF roster: total={total_rows}, distinct_eins={distinct_eins}, "
            f"bad_eins={bad_eins}, blank_names={blank_names}, bad_dates={bad_dates}"
        )
    if "bmf_rows" in expected and total_rows != expected["bmf_rows"]:
        raise ValueError(f"BMF holds {total_rows} rows, manifest expects {expected['bmf_rows']}")

    observed_by_region = {
        row["source_region"]: row["n"]
        for row in _rows(con, "SELECT source_region, count(*) AS n FROM bmf GROUP BY 1")
    }
    expected_by_region = {row["source_region"]: row["records"] for row in regions}
    if observed_by_region != expected_by_region:
        raise ValueError(
            f"BMF per-region row counts {observed_by_region} differ from inventory {expected_by_region}"
        )
    return {
        "snapshot_date": str(snapshot_date),
        "rows": total_rows,
        "regions": expected_by_region,
        "declared_record_count": regions[0]["declared_record_count"],
        "snapshot_record_count": regions[0]["snapshot_record_count"],
    }


def _check_baseline(con: duckdb.DuckDBPyConnection, inputs: Inputs) -> dict[str, int]:
    """Reproduce and validate the December 13 baseline grant-scope counts and owner anchor cap."""
    reported_grants = con.execute("SELECT count(*) FROM grant_rows_slim").fetchone()[0]
    nine_digit, missing_filers, missing_both, missing_in_bmf, missing_not_in_bmf = con.execute(
        """SELECT count(*) FILTER (WHERE is_nine_digit),
                  count(*) FILTER (WHERE is_nine_digit AND NOT in_retained_filers),
                  count(*) FILTER (WHERE in_missing_baseline),
                  count(*) FILTER (WHERE in_missing_baseline AND in_bmf_roster),
                  count(*) FILTER (WHERE in_missing_baseline AND NOT in_bmf_roster)
           FROM recipient_numbers"""
    ).fetchone()
    scope = {
        "reported_grants": int(reported_grants),
        "nine_digit_recipient_eins": int(nine_digit),
        "missing_from_filers": int(missing_filers),
        "missing_from_filers_and_catalog": int(missing_both),
        "missing_in_bmf_roster": int(missing_in_bmf),
        "missing_absent_from_bmf_roster": int(missing_not_in_bmf),
    }

    expected = dict(inputs.manifest.get("expected", {}))
    if inputs.baseline_findings:
        findings = json.loads(Path(inputs.baseline_findings).read_text(encoding="utf-8"))
        if gs := findings.get("grant_scope"):
            base = gs[0]
            expected.setdefault("reported_grants", base["reported_grants"])
            expected.setdefault("nine_digit_recipient_eins", base["nine_digit"])
            expected.setdefault("missing_from_filers", base["extra_nine_digit_numbers"])
            expected.setdefault("missing_from_filers_and_catalog", base["also_outside_ein_index"])

    for key in ("reported_grants", "nine_digit_recipient_eins", "missing_from_filers", "missing_from_filers_and_catalog"):
        if key in expected and scope[key] != expected[key]:
            raise ValueError(f"Grant scope mismatch for {key}: observed {scope[key]}, expected {expected[key]}")

    confirmed_anchor = con.execute(
        "SELECT count(*) FROM queue_recheck WHERE post_roster_decision = 'roster_confirmed_anchor_eligible'"
    ).fetchone()[0]
    if confirmed_anchor > APPROVED_ANCHOR_FRAME_CAP:
        raise ValueError(
            f"roster_confirmed_anchor_eligible count {confirmed_anchor} exceeds approved frame cap {APPROVED_ANCHOR_FRAME_CAP}"
        )
    return scope


def _scan_stage_a(con: duckdb.DuckDBPyConnection, inputs: Inputs) -> bool:
    stamp = _inputs_stamp(inputs)
    con.execute("CREATE TABLE IF NOT EXISTS reconcile_checkpoints (stage VARCHAR PRIMARY KEY, stamp VARCHAR)")
    if con.execute(
        "SELECT 1 FROM reconcile_checkpoints WHERE stage = 'scan_a' AND stamp = ?", [stamp]
    ).fetchone():
        return False
    con.execute("DELETE FROM reconcile_checkpoints")
    con.execute(
        _SCAN_A.format(
            bmf_regions=_quote(inputs.bmf_regions),
            bmf=_quote(inputs.bmf),
            filings=_files(inputs.filings),
            grants=_files(inputs.grants),
            identifiers=_quote(inputs.catalog["linked/entity-identifiers"]),
            organizations=_quote(inputs.catalog["linked/organizations"]),
            sponsor=_SPONSOR_SIGNAL.replace("'", "''"),
        )
    )
    con.execute("INSERT INTO reconcile_checkpoints VALUES ('scan_a', ?)", [stamp])
    return True


def _write(con: duckdb.DuckDBPyConnection, out: Path) -> dict[str, Any]:
    outputs: dict[str, Any] = {}
    con.execute("SET threads = 1")
    for name in OUTPUT_TABLES:
        table, order = _ORDER[name]
        path = out / f"{name}.parquet"
        con.execute(
            f"COPY (SELECT * FROM {table} ORDER BY {order}) TO '{_quote(str(path))}' "
            "(FORMAT parquet, COMPRESSION zstd)"
        )
        outputs[name] = {
            "file": path.name,
            "rows": int(con.execute(f"SELECT count(*) FROM {table}").fetchone()[0]),
            "sha256": file_sha256(path),
        }
    csv_path = out / "queue-recheck.csv"
    con.execute(
        f"""COPY (
                SELECT key_hash, name_key, own_ein, grant_class,
                       prior_decision, post_roster_decision,
                       prior_new_id_basis, post_roster_new_id_basis,
                       prior_conflict_status, post_roster_conflict_status,
                       own_in_roster, own_bmf_name, own_bmf_state, own_number_state,
                       own_roster_name_status, own_roster_state_status,
                       own_bmf_subsection_code, own_bmf_exempt_status_code, own_bmf_ntee_code,
                       supported_org_id, held_supported_org_id,
                       decision_changed, decision_change_reason, posts, dockets, agencies
                FROM queue_recheck
                ORDER BY post_roster_decision, dockets DESC, posts DESC, key_hash
            ) TO '{_quote(str(csv_path))}' (FORMAT csv, HEADER)"""
    )
    outputs["queue-recheck.csv"] = {"file": csv_path.name, "sha256": file_sha256(csv_path)}
    return outputs


def _summary(
    con: duckdb.DuckDBPyConnection,
    inputs: Inputs,
    *,
    bmf_info: Mapping[str, Any],
    grant_scope: Mapping[str, int],
    baseline_summary: Mapping[str, Any],
    outputs: Mapping[str, Any],
    scanned: bool,
) -> dict[str, Any]:
    cbd_key = key_hash("Center for Biological Diversity")
    cbd_decision = _rows(con, f"SELECT * FROM queue_recheck WHERE key_hash = '{cbd_key}'")
    cbd_competing = _rows(
        con,
        f"SELECT number, prior_finding, post_roster_finding, bmf_in_roster, bmf_name, bmf_state, "
        f"grant_rows, grantmakers, first_grantor_tax_year, last_grantor_tax_year, "
        f"bmf_source_region, bmf_source_row_number "
        f"FROM queue_competing_numbers_recheck WHERE key_hash = '{cbd_key}' ORDER BY number",
    )

    population_b_coverage: dict[str, Any] = _rows(
        con,
        """SELECT count(*)::BIGINT AS confirmed_groups,
                  count(DISTINCT own_ein)::BIGINT AS confirmed_distinct_eins,
                  coalesce(sum(posts), 0)::BIGINT AS sum_group_posts,
                  coalesce(sum(dockets), 0)::BIGINT AS sum_group_dockets
           FROM queue_recheck
           WHERE post_roster_decision = 'roster_confirmed_anchor_eligible'""",
    )[0]
    if inputs.comment_evidence:
        ev_cov = _rows(
            con,
            f"""WITH conf AS (SELECT key_hash FROM queue_recheck
                              WHERE post_roster_decision = 'roster_confirmed_anchor_eligible'),
                     ev AS (SELECT DISTINCT key_hash, row_no, docket_id FROM read_parquet('{_quote(inputs.comment_evidence)}'))
                SELECT count(DISTINCT c.key_hash) FILTER (WHERE ev.key_hash IS NOT NULL)::BIGINT AS confirmed_groups_in_comment_evidence,
                       count(DISTINCT ev.row_no)::BIGINT AS distinct_comment_posts_in_evidence,
                       count(DISTINCT ev.docket_id)::BIGINT AS distinct_comment_dockets_in_evidence
                FROM conf c LEFT JOIN ev USING (key_hash)""",
        )[0]
        population_b_coverage.update(ev_cov)

    comment_leads_summary = _rows(
        con,
        """SELECT lead_status,
                  count(*)::BIGINT AS name_groups,
                  count(DISTINCT primary_ein)::BIGINT AS distinct_primary_eins,
                  coalesce(sum(posts), 0)::BIGINT AS sum_group_posts,
                  coalesce(sum(dockets), 0)::BIGINT AS sum_group_dockets
           FROM newly_supported_comment_leads
           GROUP BY 1 ORDER BY 1""",
    )
    if inputs.comment_evidence:
        dedup_leads = _rows(
            con,
            f"""WITH ev AS (SELECT DISTINCT key_hash, row_no, docket_id FROM read_parquet('{_quote(inputs.comment_evidence)}'))
                SELECT l.lead_status,
                       count(DISTINCT ev.row_no)::BIGINT AS distinct_posts,
                       count(DISTINCT ev.docket_id)::BIGINT AS distinct_dockets
                FROM newly_supported_comment_leads l JOIN ev USING (key_hash)
                GROUP BY 1 ORDER BY 1""",
        )
        dedup_by_status = {row["lead_status"]: row for row in dedup_leads}
        for row in comment_leads_summary:
            extra = dedup_by_status.get(row["lead_status"], {})
            row["distinct_posts"] = extra.get("distinct_posts", 0)
            row["distinct_dockets"] = extra.get("distinct_dockets", 0)

    return {
        "rule": RULE,
        "nonprofit_review_rule": baseline_summary.get("rule"),
        "as_of": inputs.as_of,
        "catalog_release": inputs.manifest["catalog"].get("release"),
        "inputs_stamp": _inputs_stamp(inputs),
        "scan_reused_from_checkpoint": not scanned,
        "non_inference_notice": NON_INFERENCE_NOTICE,
        "bmf_roster": dict(bmf_info),
        "grant_scope": dict(grant_scope),
        "grant_row_classes": _rows(con, "SELECT * FROM grant_row_classes ORDER BY row_value_class"),
        "population_a_all_reported_values": _rows(
            con,
            """SELECT reconciliation_class,
                      count(*)::BIGINT AS distinct_values,
                      sum(grant_rows)::BIGINT AS grant_rows,
                      count(*) FILTER (WHERE in_missing_baseline)::BIGINT AS missing_baseline_values,
                      sum(grant_rows) FILTER (WHERE in_missing_baseline)::BIGINT AS missing_baseline_grant_rows,
                      count(*) FILTER (WHERE grant_rows_with_fiscal_sponsor_signal > 0)::BIGINT AS values_with_sponsor_signal
               FROM recipient_numbers
               GROUP BY 1 ORDER BY 2 DESC, 1""",
        ),
        "population_a_missing_baseline": _rows(
            con,
            """SELECT reconciliation_class,
                      roster_name_conflict_kind,
                      count(*)::BIGINT AS distinct_eins,
                      sum(grant_rows)::BIGINT AS grant_rows,
                      count(*) FILTER (WHERE grant_rows_with_fiscal_sponsor_signal > 0)::BIGINT AS eins_with_sponsor_signal,
                      count(*) FILTER (WHERE bmf_group_exemption_number IS NOT NULL AND bmf_group_exemption_number <> '0000')::BIGINT
                          AS eins_with_group_exemption
               FROM recipient_numbers
               WHERE in_missing_baseline
               GROUP BY 1, 2 ORDER BY 3 DESC, 1, 2 NULLS FIRST""",
        ),
        "population_b_queue_groups": int(con.execute("SELECT count(*) FROM queue_recheck").fetchone()[0]),
        "population_b_decisions": _rows(
            con,
            """SELECT prior_decision, post_roster_decision, post_roster_new_id_basis,
                      count(*)::BIGINT AS name_groups,
                      count(DISTINCT own_ein)::BIGINT AS tax_numbers,
                      coalesce(sum(posts), 0)::BIGINT AS sum_group_posts
               FROM queue_recheck
               GROUP BY ALL ORDER BY 1, 2""",
        ),
        "population_b_clean_1702_breakdown": _rows(
            con,
            """SELECT post_roster_decision,
                      own_roster_name_status,
                      own_roster_state_status,
                      own_bmf_exempt_status_code,
                      count(*)::BIGINT AS name_groups,
                      count(DISTINCT own_ein)::BIGINT AS tax_numbers
               FROM queue_recheck
               WHERE prior_decision = 'candidate_record_no_id_basis'
               GROUP BY ALL ORDER BY 1, 2, 3, 4 NULLS FIRST""",
        ),
        "population_b_clean_discrepancy_reasons": _rows(
            con,
            """SELECT array_to_string(discrepancy_reasons, '+') AS discrepancy_reason,
                      count(*)::BIGINT AS name_groups,
                      count(DISTINCT own_ein)::BIGINT AS tax_numbers
               FROM queue_recheck
               WHERE post_roster_decision = 'hold_roster_discrepancy'
               GROUP BY 1 ORDER BY 2 DESC, 1""",
        ),
        "population_b_conflicts": _rows(
            con,
            """SELECT prior_conflict_status, post_roster_conflict_status,
                      count(*)::BIGINT AS name_groups
               FROM queue_recheck
               WHERE grant_class = 'conflict'
               GROUP BY 1, 2 ORDER BY 1, 2""",
        ),
        "population_b_competing_findings": _rows(
            con,
            """SELECT prior_finding, post_roster_finding, bmf_in_roster,
                      count(*)::BIGINT AS group_number_pairs,
                      count(DISTINCT key_hash)::BIGINT AS name_groups,
                      count(DISTINCT number)::BIGINT AS distinct_numbers,
                      sum(grant_rows)::BIGINT AS grant_rows
               FROM queue_competing_numbers_recheck
               GROUP BY ALL ORDER BY 1, 2, 3""",
        ),
        "population_b_clean_internal_catalog_matches": int(
            con.execute(
                "SELECT count(*) FROM queue_recheck "
                "WHERE prior_decision = 'candidate_record_no_id_basis' AND has_internal_catalog_match"
            ).fetchone()[0]
        ),
        "population_b_decision_changes_count": int(
            con.execute("SELECT count(*) FROM queue_decision_changes").fetchone()[0]
        ),
        "population_b_confirmed_anchor_coverage": population_b_coverage,
        "newly_supported_comment_leads": comment_leads_summary,
        "center_for_biological_diversity": {
            "key_hash": cbd_key,
            "present": bool(cbd_decision),
            "decision": cbd_decision[0] if cbd_decision else None,
            "competing_numbers": cbd_competing,
        },
        "entity_ids_issued": int(
            con.execute(
                "SELECT (SELECT count(*) FROM queue_recheck WHERE entity_id IS NOT NULL) "
                "+ (SELECT count(*) FROM recipient_numbers WHERE entity_id IS NOT NULL) "
                "+ (SELECT count(*) FROM newly_supported_comment_leads WHERE entity_id IS NOT NULL) "
                "+ (SELECT count(*) FROM reopenable_examples WHERE entity_id IS NOT NULL)"
            ).fetchone()[0]
        ),
        "outputs": dict(outputs),
    }


def run(
    inputs: Inputs,
    out: Path,
    *,
    work: Path | None = None,
    threads: int = 4,
    memory_limit: str = "6GB",
) -> dict[str, Any]:
    """Execute full Population A + Population B reconciliation and write private outputs under `out`."""
    _check_output_outside_repo(out)
    out.mkdir(parents=True, exist_ok=True)
    baseline_dir = out / QUEUE_BASELINE_DIRNAME
    baseline_work = work.with_name(work.stem + "_queue_baseline.duckdb") if work else None
    baseline_summary = review.run(
        inputs.to_nonprofit_review_inputs(),
        baseline_dir,
        work=baseline_work,
        threads=threads,
        memory_limit=memory_limit,
    )

    con = _connect(str(work) if work else ":memory:", threads=threads, memory_limit=memory_limit)
    try:
        scanned = _scan_stage_a(con, inputs)
        bmf_info = _check_bmf(con, inputs)
        con.execute(_RECONCILE_A.format(rule=RULE))
        con.execute(
            _RECHECK_B.format(
                baseline_dir=_quote(str(baseline_dir)),
                roster_findings=_sql_list(ROSTER_FINDINGS),
                active_status_codes=_sql_list(ACTIVE_EXEMPT_STATUS_CODES),
                confirmed_name_statuses=_sql_list(CONFIRMED_ROSTER_NAME_STATUSES),
                current_statuses=_sql_list(CURRENT_STATUSES), fec_kinds=_sql_list(FEC_FILER_KINDS),
                snapshot_date=_quote(str(bmf_info["snapshot_date"])).strip("'"),
                rule=RULE,
            )
        )
        if inputs.name_references and inputs.comment_evidence:
            con.execute(
                _COMMENT_LEADS.format(
                    name_references=_quote(inputs.name_references),
                    comment_evidence=_quote(inputs.comment_evidence),
                    non_inference=NON_INFERENCE_NOTICE.replace("'", "''"),
                    rule=RULE,
                )
            )
        else:
            con.execute(_EMPTY_COMMENT_LEADS)

        con.execute(
            _REOPENABLE_EXAMPLES.format(
                grants=_files(inputs.grants),
                sponsor=_SPONSOR_SIGNAL.replace("'", "''"),
                cbd_key=key_hash("Center for Biological Diversity"),
                non_inference=NON_INFERENCE_NOTICE.replace("'", "''"),
            )
        )
        grant_scope = _check_baseline(con, inputs)
        outputs = _write(con, out)
        summary = _summary(
            con,
            inputs,
            bmf_info=bmf_info,
            grant_scope=grant_scope,
            baseline_summary=baseline_summary,
            outputs=outputs,
            scanned=scanned,
        )
    finally:
        con.close()

    (out / "summary.json").write_text(json.dumps(summary, indent=2, default=str) + "\n", encoding="utf-8")
    return summary


def regression_case(out: Path, name: str) -> dict[str, Any]:
    """Return the full before-and-after-roster record for one ss-yf98 name group."""
    con = duckdb.connect(":memory:")
    try:
        key = key_hash(name)
        folder = _quote(str(out))
        decision = _rows(con, f"SELECT * FROM read_parquet('{folder}/queue-recheck.parquet') WHERE key_hash = '{key}'")
        competing = _rows(
            con,
            f"SELECT * FROM read_parquet('{folder}/queue-competing-numbers-recheck.parquet') "
            f"WHERE key_hash = '{key}' ORDER BY number",
        )
        own_returns = _rows(
            con,
            f"SELECT filing_id, organization_name, tax_year, period_end, amended, archive_url, member_name "
            f"FROM read_parquet('{folder}/{QUEUE_BASELINE_DIRNAME}/own-returns.parquet') "
            f"WHERE key_hash = '{key}' ORDER BY period_end, filing_id",
        )
    finally:
        con.close()
    return {
        "name": name,
        "key_hash": key,
        "decision": decision[0] if decision else None,
        "competing_numbers": competing,
        "own_returns": own_returns,
    }


def verify(inputs: Inputs, out: Path) -> dict[str, Any]:
    """Independently recount and verify every Population A and Population B output without SQL."""
    import pyarrow.parquet as pq

    failures: list[str] = []

    # 1. Verify summary.json digests match on-disk output files.
    summary_path = out / "summary.json"
    if not summary_path.is_file():
        return {"failures": [f"Missing summary.json under {out}"]}
    summary = json.loads(summary_path.read_text(encoding="utf-8"))
    if summary.get("entity_ids_issued") != 0:
        failures.append(f"summary entity_ids_issued={summary.get('entity_ids_issued')!r}, expected 0")
    for name, meta in summary.get("outputs", {}).items():
        path = out / meta["file"]
        if not path.is_file():
            failures.append(f"Missing output file listed in summary.json: {path}")
        elif file_sha256(path) != meta["sha256"]:
            failures.append(f"Output file digest mismatch for {name}: {path.name}")

    # 2. Verify queue-baseline via nonprofit_review.verify (independent non-SQL check).
    baseline_dir = out / QUEUE_BASELINE_DIRNAME
    baseline_verify = review.verify(inputs.to_nonprofit_review_inputs(), baseline_dir)
    for item in baseline_verify.get("failures", []):
        failures.append(f"queue-baseline: {item}")

    # 3. Load output tables to verify.
    row_classes_rows = pq.read_table(out / "grant-row-classes.parquet").to_pylist()
    recipient_rows = pq.read_table(out / "recipient-numbers.parquet").to_pylist()
    blank_rows = pq.read_table(out / "blank-recipient-summary.parquet").to_pylist()
    missing_summary_rows = pq.read_table(out / "missing-baseline-summary.parquet").to_pylist()
    queue_rows = pq.read_table(out / "queue-recheck.parquet").to_pylist()
    competing_rows = pq.read_table(out / "queue-competing-numbers-recheck.parquet").to_pylist()
    change_rows = pq.read_table(out / "queue-decision-changes.parquet").to_pylist()
    lead_rows = pq.read_table(out / "newly-supported-comment-leads.parquet").to_pylist()
    example_rows = pq.read_table(out / "reopenable-examples.parquet").to_pylist()

    prior_decisions = {
        row["key_hash"]: row for row in pq.read_table(baseline_dir / "decisions.parquet").to_pylist()
    }
    prior_reported: dict[tuple[str, str], dict[str, Any]] = {}
    for row in pq.read_table(baseline_dir / "reported-numbers.parquet").to_pylist():
        if row["number_class"] == "other":
            prior_reported[(row["key_hash"], row["number"])] = row
    return_cores_by_group: dict[str, set[str]] = defaultdict(set)
    for row in pq.read_table(baseline_dir / "name-history.parquet").to_pylist():
        if row["name_core"]:
            return_cores_by_group[row["key_hash"]].add(row["name_core"])

    recipient_by_val = {row["reported_value"]: row for row in recipient_rows}
    tracked_eins: set[str] = set(recipient_by_val)
    for row in queue_rows:
        tracked_eins.add(row["own_ein"])
    for row in competing_rows:
        tracked_eins.add(row["number"])

    # 4. Independently scan BMF regions and BMF roster with pyarrow.
    bmf_region_rows = pq.read_table(inputs.bmf_regions).to_pylist()
    expected_region_counts = {row["source_region"]: row["records"] for row in bmf_region_rows}
    expected_bmf_dates = {row["snapshot_date"] for row in bmf_region_rows}
    if not bmf_region_rows or len(expected_bmf_dates) != 1:
        failures.append("BMF region inventory empty or has mixed snapshot dates")
    expected_bmf_date = next(iter(expected_bmf_dates)) if expected_bmf_dates else None

    obs_region_counts: Counter[str] = Counter()
    seen_bmf_eins: set[str] = set()
    # ein -> (name, name_key, name_core, sort_name, sort_key, sort_core, state, exempt_status_code, group_exemption_number)
    bmf_by_ein: dict[str, tuple[str, str, str, str | None, str | None, str | None, str | None, str | None, str | None]] = {}
    bmf_pf = pq.ParquetFile(inputs.bmf)
    bmf_total_rows = 0
    for batch in bmf_pf.iter_batches(
        batch_size=200_000,
        columns=[
            "snapshot_date",
            "ein",
            "name",
            "sort_name",
            "state",
            "exempt_status_code",
            "group_exemption_number",
            "source_region",
        ],
    ):
        cols = [batch.column(i).to_pylist() for i in range(8)]
        for sdate, ein, name, sname, state, status, gen, region in zip(*cols, strict=True):
            bmf_total_rows += 1
            obs_region_counts[region] += 1
            if not ein or not _EIN_RE.fullmatch(ein):
                failures.append(f"BMF invalid EIN: {ein!r}")
                continue
            if ein in seen_bmf_eins:
                failures.append(f"BMF duplicate EIN: {ein}")
            seen_bmf_eins.add(ein)
            if expected_bmf_date is not None and sdate != expected_bmf_date:
                failures.append(f"BMF snapshot_date mismatch on {ein}: {sdate} != {expected_bmf_date}")
            if not name or not name.strip():
                failures.append(f"BMF blank name on {ein}")
            if ein in tracked_eins:
                nk, nc = _cached_key_core(name or "")
                sk, sc = _cached_key_core(sname) if sname else (None, None)
                bmf_by_ein[ein] = (name or "", nk, nc, sname, sk, sc, state, status, gen)
    if dict(obs_region_counts) != expected_region_counts:
        failures.append(f"BMF region counts {dict(obs_region_counts)} != inventory {expected_region_counts}")

    # 5. Independently scan catalog organizations + EIN identifiers + labels + mentions/judgements
    # (for Population A catalog EINs and Population B non-publishable catalog-match guard).
    org_names: dict[str, tuple[str, str, str]] = {}
    org_meta: dict[str, tuple[str | None, str | None, str | None]] = {}
    orgs_pf = pq.ParquetFile(inputs.catalog["linked/organizations"])
    for batch in orgs_pf.iter_batches(
        batch_size=200_000, columns=["org_id", "canonical_name", "org_kind", "status", "audience"]
    ):
        for oid, cname, okind, ostatus, oaud in zip(*(batch.column(i).to_pylist() for i in range(5)), strict=True):
            org_meta[oid] = (okind, ostatus, oaud)
            if cname:
                ck, cc = _cached_key_core(cname)
                org_names[oid] = (cname, ck, cc)
            else:
                org_names[oid] = ("", "", "")

    # Precompute lookup maps for non-publishable current non-committee catalog matches on queue groups.
    queue_own_ein_to_groups: dict[str, list[str]] = defaultdict(list)
    for kh, pdec in prior_decisions.items():
        queue_own_ein_to_groups[pdec["own_ein"]].append(kh)

    # 6. Independently scan all retained Form 990 filings first (needed for both Population A and group spellings).
    all_filer_eins: set[str] = set()
    filer_keys_by_ein: dict[str, set[tuple[str, str]]] = defaultdict(set)
    filer_raw_names_by_ein: dict[str, set[str]] = defaultdict(set)
    filing_amended: dict[str, bool] = {}
    filings_read = 0
    for path in inputs.filings:
        pf = pq.ParquetFile(path)
        for batch in pf.iter_batches(
            batch_size=200_000, columns=["filing_id", "ein", "organization_name", "amended_status"]
        ):
            for fid, ein, oname, astatus in zip(*(batch.column(i).to_pylist() for i in range(4)), strict=True):
                filings_read += 1
                is_am = astatus == "reported"
                filing_amended[fid] = is_am
                if ein:
                    all_filer_eins.add(ein)
                    if ein in tracked_eins and oname:
                        filer_keys_by_ein[ein].add(_cached_key_core(oname))
                    if ein in queue_own_ein_to_groups and oname:
                        filer_raw_names_by_ein[ein].add(oname)

    group_lookup_keys: dict[str, set[str]] = {}
    key_to_groups: dict[str, set[str]] = defaultdict(set)
    core_to_groups: dict[str, set[str]] = defaultdict(set)
    norm_to_groups: dict[str, set[str]] = defaultdict(set)
    for kh, pdec in prior_decisions.items():
        nk = pdec["name_key"]
        keys = {nk}
        norms = {normalize_name(nk)}
        for oname in filer_raw_names_by_ein.get(pdec["own_ein"], ()):
            bk = bridge_key(oname)
            keys.add(bk)
            norm = normalize_name(oname)
            norms.add(norm)
            if bk != nk and legal_core(bk) == nk:
                norms.add(legal_core(norm))
        group_lookup_keys[kh] = keys
        for k in keys:
            key_to_groups[k].add(kh)
            core_to_groups[legal_core(k)].add(kh)
        for norm in norms:
            norm_to_groups[norm].add(kh)

    mention_to_groups: dict[str, set[str]] = defaultdict(set)
    mentions_pf = pq.ParquetFile(inputs.catalog["source/relationship-mentions"])
    for batch in mentions_pf.iter_batches(
        batch_size=200_000, columns=["mention_system", "mention_identifier", "normalized_text"]
    ):
        for msys, mid, mnorm in zip(*(batch.column(i).to_pylist() for i in range(3)), strict=True):
            if msys == "org_mention" and mnorm in norm_to_groups:
                mention_to_groups[mid].update(norm_to_groups[mnorm])

    judged_non_neg_targets: dict[tuple[str, str], set[str]] = defaultdict(set)
    judgements_pf = pq.ParquetFile(inputs.catalog["linked/entity-judgements"])
    for batch in judgements_pf.iter_batches(
        batch_size=200_000,
        columns=[
            "entity_kind",
            "left_source_system",
            "left_source_identifier",
            "right_source_system",
            "right_source_identifier",
            "judgement",
            "retracted_at",
        ],
    ):
        for kind, lsys, lid, rsys, rid, jval, retracted in zip(
            *(batch.column(i).to_pylist() for i in range(7)), strict=True
        ):
            if retracted is not None or kind != "organization" or jval == "negative":
                continue
            if lsys == "org_mention" and lid in mention_to_groups:
                judged_non_neg_targets[(rsys, rid)].update(mention_to_groups[lid])
            elif rsys == "org_mention" and rid in mention_to_groups:
                judged_non_neg_targets[(lsys, lid)].update(mention_to_groups[rid])

    current_status_set = set(CURRENT_STATUSES)
    internal_catalog_orgs_by_group: dict[str, set[str]] = defaultdict(set)

    def _maybe_record_internal(kh: str, oid: str) -> None:
        okind, ostatus, oaud = org_meta.get(oid, (None, None, None))
        if ostatus in current_status_set and okind not in FEC_FILER_KINDS and oaud != "publishable":
            internal_catalog_orgs_by_group[kh].add(oid)

    catalog_ein_owners: dict[str, set[str]] = defaultdict(set)
    catalog_ein_keys: dict[str, set[tuple[str, str]]] = defaultdict(set)
    idents_pf = pq.ParquetFile(inputs.catalog["linked/entity-identifiers"])
    for batch in idents_pf.iter_batches(
        batch_size=200_000, columns=["entity_kind", "source_system", "source_identifier", "org_id"]
    ):
        for kind, ssys, sid, oid in zip(*(batch.column(i).to_pylist() for i in range(4)), strict=True):
            if kind != "organization":
                continue
            if ssys == "ein" and oid in org_names:
                catalog_ein_owners[sid].add(oid)
                if sid in tracked_eins:
                    _, ck, cc = org_names[oid]
                    if ck:
                        catalog_ein_keys[sid].add((ck, cc))
                if sid in queue_own_ein_to_groups:
                    for kh in queue_own_ein_to_groups[sid]:
                        _maybe_record_internal(kh, oid)
            if (ssys, sid) in judged_non_neg_targets:
                for kh in judged_non_neg_targets[(ssys, sid)]:
                    _maybe_record_internal(kh, oid)

    labels_pf = pq.ParquetFile(inputs.catalog["linked/entity-labels"])
    for batch in labels_pf.iter_batches(batch_size=200_000, columns=["entity_kind", "entity_id", "label"]):
        for kind, oid, label in zip(*(batch.column(i).to_pylist() for i in range(3)), strict=True):
            if kind != "organization" or not (label and label.strip()):
                continue
            lk = bridge_key(label)
            lc = legal_core(lk)
            exact_groups = key_to_groups.get(lk)
            core_groups = core_to_groups.get(lc)
            if exact_groups:
                for kh in exact_groups:
                    _maybe_record_internal(kh, oid)
            if core_groups:
                for kh in core_groups:
                    if lk not in group_lookup_keys[kh]:
                        _maybe_record_internal(kh, oid)

    # 7. Independently scan ALL retained Form 990 grant rows.
    # Per-class row counts: [grant_rows, amended_rows, sponsor_rows]
    obs_row_classes: dict[str, list[int]] = {cls: [0, 0, 0] for cls in ROW_VALUE_CLASSES}
    obs_blank_by_year: Counter[tuple[int | None, bool]] = Counter()
    # Per distinct non-blank value:
    # [grant_rows, amended_rows, grantor_own_rows, third_party_rows, sponsor_rows,
    #  bmf_compat, filer_compat, bmf_or_filer_compat, cat_compat]
    val_stats: dict[str, list[int]] = {}
    grant_rows_read = 0
    for path in inputs.grants:
        pf = pq.ParquetFile(path)
        for batch in pf.iter_batches(
            batch_size=200_000,
            columns=["filing_id", "ein", "submission_year", "recipient_ein", "recipient_name", "purpose"],
        ):
            cols = [batch.column(i).to_pylist() for i in range(6)]
            grant_rows_read += len(cols[0])
            for fid, gein, sub_year, raw_rein, rname, purpose in zip(*cols, strict=True):
                is_am = filing_amended.get(fid, False)
                rcls = row_value_class(raw_rein, gein)
                sponsor = has_fiscal_sponsor_signal(rname, purpose)
                cls_slot = obs_row_classes[rcls]
                cls_slot[0] += 1
                if is_am:
                    cls_slot[1] += 1
                if sponsor:
                    cls_slot[2] += 1

                if rcls == "blank":
                    obs_blank_by_year[(sub_year, is_am)] += 1
                    continue

                val = (raw_rein or "").strip()
                slot = val_stats.get(val)
                if slot is None:
                    slot = [0, 0, 0, 0, 0, 0, 0, 0, 0]
                    val_stats[val] = slot
                slot[0] += 1
                if is_am:
                    slot[1] += 1
                if sponsor:
                    slot[4] += 1
                is_grantor_own = gein is not None and val == gein.strip()
                if is_grantor_own:
                    slot[2] += 1
                    continue
                slot[3] += 1

                bmf_rec = bmf_by_ein.get(val)
                fkeys = filer_keys_by_ein.get(val)
                ckeys = catalog_ein_keys.get(val)
                if bmf_rec is None and not fkeys and not ckeys:
                    continue
                rk, rc = _cached_key_core(rname or "")
                bmf_ok = False
                if bmf_rec is not None:
                    bmf_ok = name_compatible_keys(rk, rc, bmf_rec[1], bmf_rec[2]) or sort_name_compatible_keys(
                        rk, rc, bmf_rec[4], bmf_rec[5]
                    )
                    if bmf_ok:
                        slot[5] += 1
                filer_ok = False
                if fkeys:
                    for fk, fc in fkeys:
                        if name_compatible_keys(rk, rc, fk, fc):
                            filer_ok = True
                            break
                    if filer_ok:
                        slot[6] += 1
                if bmf_ok or filer_ok:
                    slot[7] += 1
                if ckeys:
                    for ck, cc in ckeys:
                        if name_compatible_keys(rk, rc, ck, cc):
                            slot[8] += 1
                            break

    # 8. Verify Population A tables against independent recount.
    rec_row_classes = {row["row_value_class"]: row for row in row_classes_rows}
    if set(rec_row_classes) != set(ROW_VALUE_CLASSES):
        failures.append(f"grant-row-classes missing/extra classes: {sorted(rec_row_classes)}")
    for cls, (g_rows, am_rows, sp_rows) in obs_row_classes.items():
        rec = rec_row_classes.get(cls)
        if rec is None:
            continue
        if (rec["grant_rows"], rec["amended_grant_rows"], rec["fiscal_sponsor_signal_rows"]) != (
            g_rows,
            am_rows,
            sp_rows,
        ):
            failures.append(
                f"grant-row-classes[{cls}] recorded {(rec['grant_rows'], rec['amended_grant_rows'], rec['fiscal_sponsor_signal_rows'])} "
                f"!= recounted {(g_rows, am_rows, sp_rows)}"
            )

    rec_blank_by_year = {
        (row["submission_year"], bool(row["grantor_return_amended"])): row["grant_rows"] for row in blank_rows
    }
    if rec_blank_by_year != dict(obs_blank_by_year):
        failures.append(f"blank-recipient-summary mismatch: {rec_blank_by_year} != {dict(obs_blank_by_year)}")

    if set(recipient_by_val) != set(val_stats):
        only_rec = sorted(set(recipient_by_val) - set(val_stats))[:5]
        only_obs = sorted(set(val_stats) - set(recipient_by_val))[:5]
        failures.append(f"recipient-numbers key mismatch: extra={only_rec}, missing={only_obs}")

    missing_summary_recount: Counter[tuple[str, str | None, str | None]] = Counter()
    missing_baseline_count = 0
    for val, slot in val_stats.items():
        rec = recipient_by_val.get(val)
        if rec is None:
            continue
        if rec["entity_id"] is not None:
            failures.append(f"recipient-numbers[{val}] has non-null entity_id {rec['entity_id']!r}")
        is_nine = bool(_EIN_RE.fullmatch(val))
        in_filers = val in all_filer_eins
        in_catalog = val in catalog_ein_owners
        in_bmf = val in seen_bmf_eins
        in_missing = is_nine and not in_filers and not in_catalog
        if in_missing:
            missing_baseline_count += 1
        re_cls = classify_reported_value(
            value=val,
            in_bmf=in_bmf,
            in_filers=in_filers,
            in_catalog=in_catalog,
            third_party_rows=slot[3],
            bmf_compat_rows=slot[5],
            filer_compat_rows=slot[6],
            bmf_or_filer_compat_rows=slot[7],
            cat_compat_rows=slot[8],
        )
        re_conflict_kind = roster_name_conflict_kind(
            reconciliation_class=re_cls,
            third_party_rows=slot[3],
            bmf_compat_rows=slot[5],
        )
        if (
            rec["grant_rows"] != slot[0]
            or rec["grant_rows_from_amended_filings"] != slot[1]
            or rec["grant_rows_grantor_own"] != slot[2]
            or rec["third_party_grant_rows"] != slot[3]
            or rec["grant_rows_with_fiscal_sponsor_signal"] != slot[4]
            or bool(rec["in_retained_filers"]) != in_filers
            or bool(rec["in_catalog_ein_index"]) != in_catalog
            or bool(rec["in_bmf_roster"]) != in_bmf
            or bool(rec["in_missing_baseline"]) != in_missing
            or rec["reconciliation_class"] != re_cls
            or rec["roster_name_conflict_kind"] != re_conflict_kind
        ):
            failures.append(
                f"recipient-numbers[{val}] mismatch: recorded class={rec['reconciliation_class']!r} rows={rec['grant_rows']}, "
                f"recounted class={re_cls!r} rows={slot[0]}"
            )
            if len(failures) >= 50:
                break
        if in_missing:
            bmf_status = bmf_by_ein[val][7] if val in bmf_by_ein else None
            missing_summary_recount[(re_cls, re_conflict_kind, bmf_status)] += 1

    rec_missing_summary = {
        (row["reconciliation_class"], row["roster_name_conflict_kind"], row["bmf_exempt_status_code"]): row["distinct_eins"]
        for row in missing_summary_rows
    }
    if rec_missing_summary != dict(missing_summary_recount):
        failures.append("missing-baseline-summary counts differ from independent recount")

    # 9. Verify Population B competing numbers and queue recheck.
    comp_by_pair: dict[tuple[str, str], dict[str, Any]] = {}
    comp_resolved_by_group: Counter[str] = Counter()
    comp_absent_by_group: Counter[str] = Counter()
    comp_prior_roster_by_group: Counter[str] = Counter()
    for crow in competing_rows:
        pair = (crow["key_hash"], crow["number"])
        comp_by_pair[pair] = crow
        if crow["entity_id"] is not None:
            failures.append(f"queue-competing-numbers[{pair}] has non-null entity_id")
        prior_rn = prior_reported.get(pair)
        prior_dec = prior_decisions.get(crow["key_hash"])
        if prior_rn is None or prior_dec is None:
            failures.append(f"queue-competing-numbers[{pair}] missing from queue-baseline")
            continue
        bmf_rec = bmf_by_ein.get(crow["number"])
        in_bmf = bmf_rec is not None
        re_finding = competing_post_roster_finding(
            prior_finding=prior_rn["finding"],
            group_name_key=prior_dec["name_key"],
            bmf_name=bmf_rec[0] if bmf_rec else None,
        )
        re_hint = competing_roster_relationship_hint(
            bmf_in_roster=in_bmf,
            fiscal_sponsor_signal=bool(prior_rn["fiscal_sponsor_signal"]),
            bmf_group_exemption_number=bmf_rec[8] if bmf_rec else None,
            post_roster_finding=re_finding,
        )
        if (
            bool(crow["bmf_in_roster"]) != in_bmf
            or crow["prior_finding"] != prior_rn["finding"]
            or crow["post_roster_finding"] != re_finding
            or crow["roster_relationship_hint"] != re_hint
            or bool(crow["finding_changed"]) != (re_finding != prior_rn["finding"])
        ):
            failures.append(
                f"queue-competing-numbers[{pair}] mismatch: recorded {crow['post_roster_finding']!r}/{crow['roster_relationship_hint']!r} "
                f"!= recounted {re_finding!r}/{re_hint!r}"
            )
        if prior_rn["finding"] in ROSTER_FINDINGS:
            comp_prior_roster_by_group[crow["key_hash"]] += 1
            if in_bmf:
                comp_resolved_by_group[crow["key_hash"]] += 1
            else:
                comp_absent_by_group[crow["key_hash"]] += 1

    if set(comp_by_pair) != set(prior_reported):
        failures.append(
            f"queue-competing-numbers pair count {len(comp_by_pair)} != baseline {len(prior_reported)}"
        )

    if len(queue_rows) != len(prior_decisions):
        failures.append(f"queue-recheck row count {len(queue_rows)} != baseline {len(prior_decisions)}")

    conflict_held_eins = {
        p["own_ein"]
        for p in prior_decisions.values()
        if p["own_ein"] and p["decision"] == "hold_conflicting_numbers"
    }
    existing_id_held_eins = {
        p["own_ein"]
        for p_kh, p in prior_decisions.items()
        if p["own_ein"]
        and (p["decision"] == "hold_existing_id_unverified" or bool(internal_catalog_orgs_by_group.get(p_kh)))
    }
    expected_changed_keys: set[str] = set()
    confirmed_anchor_count = 0
    confirmed_eins: set[str] = set()
    for qrow in queue_rows:
        kh = qrow["key_hash"]
        if qrow["entity_id"] is not None:
            failures.append(f"queue-recheck[{kh}] has non-null entity_id {qrow['entity_id']!r}")
        pdec = prior_decisions.get(kh)
        if pdec is None:
            failures.append(f"queue-recheck[{kh}] missing from queue-baseline")
            continue
        bmf_rec = bmf_by_ein.get(pdec["own_ein"])
        in_bmf = bmf_rec is not None
        re_name_st = own_roster_name_status(
            group_name_key=pdec["name_key"],
            return_cores=sorted(return_cores_by_group.get(kh, ())),
            bmf_name=bmf_rec[0] if bmf_rec else None,
            bmf_sort_name=bmf_rec[3] if bmf_rec else None,
        )
        re_state_st = own_roster_state_status(
            own_in_roster=in_bmf,
            own_number_state=pdec["own_number_state"],
            bmf_state=bmf_rec[6] if bmf_rec else None,
        )
        bmf_status = bmf_rec[7] if bmf_rec else None
        re_conflict_st = post_roster_conflict_status(
            grant_class=pdec["grant_class"],
            prior_roster_needed_pairs=comp_prior_roster_by_group[kh],
            resolved_by_roster_pairs=comp_resolved_by_group[kh],
            still_absent_pairs=comp_absent_by_group[kh],
        )
        re_internal_orgs = sorted(internal_catalog_orgs_by_group.get(kh, ()))
        re_has_internal = bool(re_internal_orgs)
        re_sib_conflict = bool(pdec["own_ein"] and pdec["own_ein"] in conflict_held_eins)
        re_sib_existing = bool(pdec["own_ein"] and pdec["own_ein"] in existing_id_held_eins)
        re_dec, _ = post_roster_decide(
            prior_decision=pdec["decision"],
            own_in_roster=in_bmf,
            name_status=re_name_st,
            state_status=re_state_st,
            exempt_status_code=bmf_status,
            prior_conflict_status=pdec["conflict_status"],
            new_conflict_status=re_conflict_st,
            has_internal_catalog_match=re_has_internal,
            sibling_ein_conflict_held=re_sib_conflict,
            sibling_ein_existing_id_held=re_sib_existing,
            snapshot_date=str(expected_bmf_date) if expected_bmf_date is not None else None,
        )
        re_basis = POST_ROSTER_NEW_ID_BASIS_BY_DECISION[re_dec]
        re_changed = (re_dec != pdec["decision"]) or ((re_conflict_st or "") != (pdec["conflict_status"] or ""))
        re_supported = pdec["supported_org_id"] if re_dec == "propose_existing_id_alias" else None
        re_held = (
            (pdec["held_supported_org_id"] or pdec["supported_org_id"])
            if re_dec != "propose_existing_id_alias"
            else None
        )
        if re_dec == "roster_confirmed_anchor_eligible":
            confirmed_anchor_count += 1
            if pdec["own_ein"]:
                confirmed_eins.add(pdec["own_ein"])
        if re_changed:
            expected_changed_keys.add(kh)
        if (
            bool(qrow["own_in_roster"]) != in_bmf
            or qrow["own_roster_name_status"] != re_name_st
            or qrow["own_roster_state_status"] != re_state_st
            or bool(qrow["has_internal_catalog_match"]) != re_has_internal
            or sorted(qrow["internal_catalog_org_ids"] or ()) != re_internal_orgs
            or bool(qrow["ein_has_sibling_conflict_hold"]) != re_sib_conflict
            or bool(qrow["ein_has_sibling_existing_id_hold"]) != re_sib_existing
            or qrow["post_roster_conflict_status"] != re_conflict_st
            or qrow["post_roster_decision"] != re_dec
            or qrow["post_roster_new_id_basis"] != re_basis
            or bool(qrow["decision_changed"]) != re_changed
            or qrow["supported_org_id"] != re_supported
            or qrow["held_supported_org_id"] != re_held
        ):
            failures.append(
                f"queue-recheck[{kh}] mismatch: recorded {qrow['post_roster_decision']!r}/{qrow['post_roster_new_id_basis']!r} "
                f"(name={qrow['own_roster_name_status']!r}, state={qrow['own_roster_state_status']!r}), "
                f"recounted {re_dec!r}/{re_basis!r} (name={re_name_st!r}, state={re_state_st!r})"
            )

    if confirmed_eins & conflict_held_eins:
        failures.append(f"confirmed anchor EINs overlap conflict-held EINs: {sorted(confirmed_eins & conflict_held_eins)[:10]}")
    if confirmed_eins & existing_id_held_eins:
        failures.append(
            f"confirmed anchor EINs overlap existing-ID-held EINs: {sorted(confirmed_eins & existing_id_held_eins)[:10]}"
        )

    if confirmed_anchor_count > APPROVED_ANCHOR_FRAME_CAP:
        failures.append(
            f"confirmed anchor count {confirmed_anchor_count} exceeds cap {APPROVED_ANCHOR_FRAME_CAP}"
        )

    recorded_changed_keys = {row["key_hash"] for row in change_rows}
    if recorded_changed_keys != expected_changed_keys:
        failures.append(
            f"queue-decision-changes keys ({len(recorded_changed_keys)}) != expected ({len(expected_changed_keys)})"
        )
    if any(row["entity_id"] is not None for row in change_rows):
        failures.append("queue-decision-changes carries non-null entity_id")

    # 10. Verify comment leads & reopenable examples never carry entity IDs and keep valid links.
    for lrow in lead_rows:
        if lrow["entity_id"] is not None:
            failures.append(f"newly-supported-comment-leads[{lrow['key_hash']}] carries entity_id")
        if lrow["key_hash"] in prior_decisions:
            failures.append(f"newly-supported-comment-leads[{lrow['key_hash']}] overlaps queue-baseline")
        pein = lrow["primary_ein"]
        rrec = recipient_by_val.get(pein)
        if rrec is None or not rrec["in_missing_baseline"] or rrec["reconciliation_class"] != "consistent_roster_match":
            failures.append(f"newly-supported-comment-leads[{lrow['key_hash']}] primary_ein {pein!r} is not missing-baseline consistent_roster_match")

    for ex in example_rows:
        if ex["entity_id"] is not None:
            failures.append(f"reopenable-examples[{ex['example_kind']}] carries entity_id")
        has_grant_loc = bool(ex["grantor_filing_id"] and ex["grant_source_xpath"] and ex["grant_archive_sha256"])
        has_own_loc = bool(ex["recipient_own_filing_id"] and ex["recipient_own_archive_sha256"])
        if not (has_grant_loc or has_own_loc):
            failures.append(f"reopenable-examples[{ex['example_kind']}] lacks reopenable Form 990 locator")

    return {
        "bmf_rows_checked": bmf_total_rows,
        "filings_checked": filings_read,
        "grant_rows_checked": grant_rows_read,
        "distinct_reported_values_checked": len(val_stats),
        "missing_baseline_eins_checked": missing_baseline_count,
        "queue_groups_checked": len(queue_rows),
        "competing_pairs_checked": len(competing_rows),
        "roster_confirmed_anchor_eligible": confirmed_anchor_count,
        "comment_leads_checked": len(lead_rows),
        "reopenable_examples_checked": len(example_rows),
        "failures": failures,
    }


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        prog="python -m spicyentities.grant_recipient_reconcile",
        description=__doc__.split("\n")[0],
    )
    commands = parser.add_subparsers(dest="command", required=True)

    run_p = commands.add_parser("run", help="run Population A and Population B reconciliation against IRS EO BMF")
    run_p.add_argument("--inputs", type=Path, required=True, help="manifest of SHA-256-pinned input files")
    run_p.add_argument("--out", type=Path, required=True, help="private output directory (must be outside repo)")
    run_p.add_argument("--work", type=Path, help="optional DuckDB checkpoint path")
    run_p.add_argument("--threads", type=int, default=4)
    run_p.add_argument("--memory-limit", default="6GB")

    verify_p = commands.add_parser("verify", help="independently recount and verify outputs without SQL")
    verify_p.add_argument("--inputs", type=Path, required=True)
    verify_p.add_argument("--out", type=Path, required=True)

    case_p = commands.add_parser("case", help="print the before/after roster record for one ss-yf98 group name")
    case_p.add_argument("--out", type=Path, required=True)
    case_p.add_argument("--name", required=True)

    args = parser.parse_args(argv)
    if args.command == "run":
        summary = run(
            load_inputs(args.inputs),
            args.out,
            work=args.work,
            threads=args.threads,
            memory_limit=args.memory_limit,
        )
        print(
            json.dumps(
                {
                    "grant_scope": summary["grant_scope"],
                    "population_a_missing_baseline": summary["population_a_missing_baseline"],
                    "population_b_decisions": summary["population_b_decisions"],
                    "population_b_conflicts": summary["population_b_conflicts"],
                },
                indent=2,
                default=str,
            )
        )
        return 0
    if args.command == "verify":
        result = verify(load_inputs(args.inputs), args.out)
        (args.out / "verification.json").write_text(json.dumps(result, indent=2) + "\n", encoding="utf-8")
        print(json.dumps({**result, "failures": result["failures"][:20]}, indent=2))
        return 1 if result["failures"] else 0
    print(json.dumps(regression_case(args.out, args.name), indent=2, default=str))
    return 0


if __name__ == "__main__":
    sys.exit(main())
