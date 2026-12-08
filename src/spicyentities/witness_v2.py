"""Witness bridge S2 (`person-identity-review/2`; ss-szz0, seed-v32): quarantined witness<->LDA recovery.

Recovers verified high-precision pairs from the pinned 553-row `wit-quarantine` partition
(`ss-39zl-quarantined-v2.json`, sha256 `d70dbf4ad57179aa...`) using deterministic, fail-closed
corroboration against the pinned CT release `679a3112` (`people.parquet`, `witnesses.parquet`,
`witness_key_map.parquet`) and `spicy_docs_persons` name/middle/suffix guards:

1. Global self-contained guards on EVERY quarantined row:
   - Valid `witness_key` + `lda_lobbyist:<id>` grammar and non-empty `quarantine_reasons`.
   - `middle_guard != 'conflict'` and `suffix_guard != 'conflict'`.
   - Non-empty CT `org_key` AND non-empty `lda_matched_org`.
   - Non-person parse rejected; true initial-only given names (`is_initial_only_given`) rejected;
     `given_names_compatible(wn.effective_given, ln.effective_given)` and surname compatibility
     required across ALL buckets; zero pairwise middle-name or suffix conflict.
2. Per-reason clearance (ALL reasons on a row must clear; unknown reasons fail closed):
   - `temporal_gap_exceeds_5y`: cleared iff `temporal_gap_years` is present and bounded by
     `0 <= temporal_gap_years <= MAX_TEMPORAL_GAP_YEARS` (`20`), with exact CT<->LDA org
     corroboration (prevents cross-generation father-son false positives such as James A.
     Williams Sr./Jr., 26y gap).
   - `undated_uncorroborated`: cleared iff `witness_key` resolves via CT `witnesses.parquet` ->
     `people.parquet` (`679a3112`) to `first_seen_date IS NOT NULL`, AND `lda_filing_years` is
     non-empty with `min(abs(first_seen_date.year - y)) <= MAX_TEMPORAL_GAP_YEARS`.
   - `initial_only_first_name`: cleared iff both names satisfy `F. Middle Last` via
     `spicy_docs_persons.normalize_person_name` (`not is_initial_only_given`, matching 1-letter
     `first`, matching spelled-out `effective_given` + non-conflicting `middle` of len >= 2, and
     matching `last`). True initial-only rows (`C. Patti`, `C. Webb`, `J. Grossman`) stay `held`.
3. Iterative component-level consistency gate (`filter_component_conflicts`):
   - Evaluates the combined `v1_accepted + v2_recovered` graph (including `v1` `event_json.candidate`
     LDA names/middles/suffixes) and rejects any `v2` candidate that introduces an intra-component
     suffix or middle-name conflict (catching father-son merges where one appearance omits a suffix,
     such as David Lloyd Mallino Sr. `lda_lobbyist:54117` vs David Mallino Jr. `lda_lobbyist:51864`).

Multi-anchor merge detection (CRITICAL for `ledger.resolve()`):
When recovered v2 pairs bridge two already-issued v1 witness entities (e.g. Robert A. Armitage:
`lda_lobbyist:62862` `person:f7e7638c076b4ab1` merged into lowest-ID surviving anchor
`lda_lobbyist:23181` `person:0ebf7c7d46ae849b`), this module emits explicit 1-hop `RedirectPlan`
descriptors (defaulting `since = date(2026, 11, 21) <= as_of = 2026-11-22`) and retired
`status="merged"` person specs (`identifiers=[]`, `redirect`, `events`), plus `withheld`,
`component_audience`, and `refresh_v1_judgements()` so `ledger.resolve()`, `entity_resolution.sql`,
and `guard:judgement-audience-within-participants` remain in lockstep.
"""

from __future__ import annotations

import io
import json
import random
import re
from collections import Counter, defaultdict
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from datetime import UTC, date, datetime
from hashlib import sha256
from pathlib import Path
from typing import Any

import pyarrow.parquet as pq
import spicy_docs_persons as sdp
from refspec.spicyentities.keys import WITNESS_KEY_PATTERN

from spicyentities.bundles import Pins, load_pins
from spicyentities.landing import _normalized_name, _sha16
from spicyentities.ledger import Ledger
from spicyentities.precision import PostEstimateAuditEntry, make_json_audit_validator
from spicyentities.rulings import S8_REKIND_SINCE, WITNESS_PUBLICATION
from spicyentities.witnesses import (
    CT_RELEASE,
    INTERNAL,
    LOBBYIST,
    MAX_COMPONENT_NODES,
    METHOD as METHOD_V1,
    OVERSIZE_CATEGORY,
    OVERSIZE_FLAG_NODES,
    OVERSIZE_RULING,
    PUBLISHABLE,
    QUARANTINE_CATEGORY,
    SYSTEM,
    CtRelease,
    classify,
    components,
    ct_release,
    lobbyist_id,
    quarantine_problems,
)

# --- Rule, method, ruling, and stratum constants (person-identity-review/2) -----------------------

RULE_V2 = "person-identity-review/2"
METHOD_V2 = "spicy-regs-person-identity-review@2"
STRATUM_V2 = f"person:{SYSTEM}~{LOBBYIST}@{METHOD_V2}"
RATIFIED_ACTOR_V2 = "owner:rule-ratification@2026-12-08"
RATIFIED_AT_V2 = datetime(2026, 12, 8, 12, 0, tzinfo=UTC)
# Align default merge date with `rulings.S8_REKIND_SINCE` ("2026-11-21", day before `as_of="2026-11-22"`)
# so `entity_resolution.sql` (`effective_on <= as_of`) always resolves `current_successor_entity_ids`.
DEFAULT_MERGE_SINCE = date.fromisoformat(S8_REKIND_SINCE)
MERGE_SINCE_V2 = DEFAULT_MERGE_SINCE
GRADE_V2 = "E5"
MINTED_RULING_V2 = "owner-witness-v2-ratified-minted"
HELD_RULING_V2 = "owner-witness-quarantine-held"

# Principled upper bound on CT<->LDA temporal gap to block cross-generation father-son false positives
# (e.g. James A. Williams Sr. 1999 LDA vs James A. Williams Jr. 2025 testimony, 26y gap).
MAX_TEMPORAL_GAP_YEARS = 20

# Pinned CT release `679a3112` people.parquet facts (verified against wit-ct-manifest).
CT_PEOPLE_PIN = "wit-ct-people"
CT_PEOPLE_REL_PATH = "WIT-S1/raw/ct-people-679a3112.parquet"
CT_PEOPLE_SHA256 = "1a110311252fe16b35869e4246909b3c62f7bf610e105f3e9699eac2af81cba4"
CT_PEOPLE_BYTES = 7_706_521
CT_PEOPLE_ROWS = 102_353

# Pinned quarantine partition and v2 blind-audit artifact metadata (updated after P0-1/P0-2 audit regen).
QUARANTINE_SHA256 = "d70dbf4ad57179aa711fe32b1b04f70dd1e78af2f358c287c2341621c4d965e6"
AUDIT_PIN_V2 = "wit-audit-v2"
AUDIT_REL_PATH = "WIT-S1/audit/person-identity-review-v2-audit.json"
AUDIT_SCHEMA_VERSION = "person-identity-review-audit@1"
AUDIT_SHA256_V2 = "72f0136155d5565af9ead0f38eac132e8cf0f37d00535d01c846a4da6a4496a7"
AUDIT_BYTES_V2 = 75_982
AUDIT_N_H = 522
AUDIT_SAMPLE_SIZE = 50
AUDIT_SUCCESSES = 50

BUCKET_TEMPORAL_GAP = "temporal_gap_exceeds_5y"
BUCKET_UNDATED = "undated_uncorroborated"
BUCKET_INITIAL_MIDDLE = "initial_only_first_name"
RECOVERY_BUCKETS: tuple[str, ...] = (BUCKET_TEMPORAL_GAP, BUCKET_UNDATED, BUCKET_INITIAL_MIDDLE)

# Stratified blind-audit allocation for n_h = 50 across the 3 recovery buckets.
AUDIT_BUCKET_QUOTAS: Mapping[str, int] = {
    BUCKET_TEMPORAL_GAP: 35,
    BUCKET_UNDATED: 12,
    BUCKET_INITIAL_MIDDLE: 3,
}
AUDIT_SAMPLE_SEED = "ss-szz0-witness-v2-audit-2026-12-08-r2"

EXPECTED_V2: Mapping[str, int] = {
    "quarantined_total": 553,
    "recovered": 522,
    "held": 31,
    "held_undated": 23,
    "held_initial_only": 3,
    "held_temporal_gap_gt_20y": 3,
    "held_component_conflict": 2,
}


# --- Data structures ------------------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class RecoveryDecision:
    """Deterministic recovery evaluation for one `wit-quarantine` row."""

    candidate_id: str
    witness_key: str
    external_native_id: str
    lda_lobbyist_id: str | None
    recovered: bool
    bucket: str | None  # RECOVERY_BUCKETS when recovered, else None
    cleared_reasons: tuple[str, ...]
    uncleared_reasons: tuple[str, ...]
    hold_reason: str | None
    ct_person_key: str | None = None
    ct_first_seen_date: date | None = None


@dataclass(frozen=True, slots=True)
class RedirectPlan:
    """Explicit 1-hop merge redirect plan emitted when v2 recovery bridges two issued v1 witness entities."""

    superseded_id: str
    current_id: str
    surviving_anchor: tuple[str, str]
    merged_anchors: tuple[tuple[str, str], ...]
    reason: str = "merged"
    superseded_anchor: tuple[str, str] | None = None
    since: date = DEFAULT_MERGE_SINCE
    evidence: str = ""


@dataclass(frozen=True, slots=True)
class _NameSignal:
    """Normalized name signal extracted from one v1 or v2 witness/LDA side for component conflict checks."""

    source_tag: str  # "v1" | "v2"
    candidate_id: str
    v1_comp_id: int | None
    raw_name: str
    middle: str | None
    suffix: str | None


@dataclass(slots=True)
class WitnessV2Landing:
    """Complete `person-identity-review/2` evaluation, combined v1+v2 minting, and merge redirect plans."""

    decisions: list[RecoveryDecision] = field(default_factory=list)
    recovered: list[dict[str, Any]] = field(default_factory=list)
    held: list[dict[str, Any]] = field(default_factory=list)
    specs: list[dict[str, Any]] = field(default_factory=list)
    judgements: list[dict[str, Any]] = field(default_factory=list)
    claims: list[dict[str, Any]] = field(default_factory=list)
    queue: list[dict[str, Any]] = field(default_factory=list)
    decided: dict[str, str] = field(default_factory=dict)
    redirect_plans: list[RedirectPlan] = field(default_factory=list)
    reanchored_components: list[dict[str, Any]] = field(default_factory=list)
    withheld: frozenset[tuple[str, str]] = field(default_factory=frozenset)
    component_audience: dict[tuple[str, str], str] = field(default_factory=dict)
    reconcile: dict[str, Any] = field(default_factory=dict)


# --- CT people.parquet loading & verification -----------------------------------------------------


def load_ct_people_first_seen(
    pins: Pins | None = None,
    *,
    ct_people_path: Path | None = None,
    expected_sha256: str = CT_PEOPLE_SHA256,
    expected_bytes: int = CT_PEOPLE_BYTES,
    expected_rows: int = CT_PEOPLE_ROWS,
) -> dict[str, date | None]:
    """Read and digest-verify CT `people.parquet` (`679a3112`), returning `person_key -> first_seen_date`."""
    if ct_people_path is not None:
        raw = ct_people_path.read_bytes()
        source_label = str(ct_people_path)
    elif pins is not None and CT_PEOPLE_PIN in pins:
        raw = pins.bytes(CT_PEOPLE_PIN)
        source_label = f"pin:{CT_PEOPLE_PIN}"
    else:
        snap = load_pins() if pins is None else pins
        root = Path(snap.key[0])
        resolved = root / CT_PEOPLE_REL_PATH
        if not resolved.exists():
            raise ValueError(f"CT people parquet missing: {resolved}")
        raw = resolved.read_bytes()
        source_label = str(resolved)

    actual_sha = sha256(raw).hexdigest()
    if len(raw) != expected_bytes or actual_sha != expected_sha256:
        raise ValueError(
            f"CT people parquet {source_label} digest/size mismatch: "
            f"got ({actual_sha}, {len(raw)} B), expected ({expected_sha256}, {expected_bytes} B)"
        )

    if pins is not None and "wit-ct-manifest" in pins:
        manifest = json.loads(pins.bytes("wit-ct-manifest"))
        if manifest.get("release_id") != CT_RELEASE:
            raise ValueError(f"wit-ct-manifest is release {manifest.get('release_id')}, not {CT_RELEASE}")
        entries = {row["name"]: row for row in manifest["files"]}
        pe = entries.get("people.parquet")
        if pe is None or (pe["sha256"], pe["size"]) != (actual_sha, len(raw)):
            raise ValueError("CT people parquet does not match wit-ct-manifest people.parquet entry")

    table = pq.read_table(io.BytesIO(raw), columns=["person_key", "first_seen_date"])
    if table.num_rows != expected_rows:
        raise ValueError(f"CT people parquet row count {table.num_rows} != expected {expected_rows}")

    out: dict[str, date | None] = {}
    for row in table.to_pylist():
        pk = row["person_key"]
        if pk:
            fsd = row["first_seen_date"]
            if isinstance(fsd, datetime):
                fsd = fsd.date()
            elif isinstance(fsd, str) and fsd.strip():
                fsd = date.fromisoformat(fsd.strip()[:10])
            out[pk] = fsd
    return out


def resolve_witness_person_date(
    witness_key: str,
    ct: CtRelease,
    people_first_seen: Mapping[str, date | None],
) -> tuple[str | None, date | None]:
    """Resolve `witness_key -> (person_key, first_seen_date)` via CT `witnesses.parquet` -> `people.parquet`."""
    _, current = classify(witness_key, ct)
    if current is None:
        return None, None
    appearance = ct.live.get(current)
    if appearance is None:
        return None, None
    person_key = appearance.get("person_key")
    if not person_key:
        return None, None
    return person_key, people_first_seen.get(person_key)


# --- Deterministic recovery predicate -------------------------------------------------------------


def _surnames_compatible(wn: sdp.NormalizedPersonName, ln: sdp.NormalizedPersonName) -> bool:
    """Return True iff two normalized civic person names share a compatible surname.

    Accepts exact normalized `last` equality plus hyphen-stripped compound surname forms
    (e.g. `Marcia Johnson-Blanco` vs `MARCIA JOHNSON BLANCO`) where the terminal surname token
    agrees and every surname token of each side appears in the other side's token sequence.
    """
    if not wn.last or not ln.last:
        return False
    if wn.last == ln.last:
        return True
    if not wn.family_tokens or not ln.family_tokens:
        return False
    return (
        wn.family_tokens[-1] == ln.family_tokens[-1]
        and set(wn.family_tokens).issubset(set(ln.tokens))
        and set(ln.family_tokens).issubset(set(wn.tokens))
    )


def _f_middle_last_cleared(wn: sdp.NormalizedPersonName, ln: sdp.NormalizedPersonName) -> bool:
    """Return True iff both names satisfy the `F. Middle Last` pattern via `spicy_docs_persons`."""
    if wn.is_initial_only_given or ln.is_initial_only_given:
        return False
    if len(wn.first) != 1 or wn.first != ln.first:
        return False
    if len(wn.effective_given) < 2 or wn.effective_given != ln.effective_given:
        return False
    if len(wn.middle) < 2 or len(ln.middle) < 2 or sdp.middle_names_conflict(wn.middle, ln.middle):
        return False
    return bool(wn.last) and wn.last == ln.last


def _nearest_lda_year_gap(target_year: int, lda_filing_years: Sequence[Any] | None) -> int | None:
    """Return minimum `abs(target_year - int(y))` over `lda_filing_years`, or None if unavailable."""
    years: list[int] = []
    for raw_year in lda_filing_years or ():
        try:
            years.append(int(raw_year))
        except (TypeError, ValueError):
            continue
    if not years:
        return None
    return min(abs(target_year - y) for y in years)


def _assign_bucket(reasons: Sequence[str]) -> str:
    """Assign a recovered row to its primary stratified-audit bucket (most specific reason wins)."""
    reason_set = set(reasons)
    if BUCKET_INITIAL_MIDDLE in reason_set:
        return BUCKET_INITIAL_MIDDLE
    if BUCKET_UNDATED in reason_set:
        return BUCKET_UNDATED
    if BUCKET_TEMPORAL_GAP in reason_set:
        return BUCKET_TEMPORAL_GAP
    return reasons[0]


def evaluate_quarantined_candidate(
    cand: Mapping[str, Any],
    *,
    ct: CtRelease | None = None,
    people_first_seen: Mapping[str, date | None] | None = None,
    witness_first_seen: Mapping[str, tuple[str | None, date | None]] | None = None,
    max_temporal_gap_years: int = MAX_TEMPORAL_GAP_YEARS,
) -> RecoveryDecision:
    """Evaluate one quarantined candidate under `person-identity-review/2` (fail-closed).

    Enforces self-contained name, initial-only, given/surname, middle-name, suffix, org
    corroboration, and bounded temporal-gap (`<= max_temporal_gap_years`) guards across ALL buckets.
    """
    cid = str(cand.get("candidate_id") or "")
    wkey = str(cand.get("witness_key") or "")
    ext = str(cand.get("external_native_id") or "")
    lid = lobbyist_id(ext)
    reasons = tuple(cand.get("quarantine_reasons") or ())

    def _hold(
        why: str,
        uncleared: Sequence[str] = (),
        *,
        pk: str | None = None,
        fsd: date | None = None,
    ) -> RecoveryDecision:
        return RecoveryDecision(
            candidate_id=cid,
            witness_key=wkey,
            external_native_id=ext,
            lda_lobbyist_id=lid,
            recovered=False,
            bucket=None,
            cleared_reasons=(),
            uncleared_reasons=tuple(uncleared) if uncleared else reasons,
            hold_reason=why,
            ct_person_key=pk,
            ct_first_seen_date=fsd,
        )

    if not re.fullmatch(WITNESS_KEY_PATTERN, wkey) or lid is None:
        return _hold("invalid_identifier_grammar")
    if not reasons:
        return _hold("missing_quarantine_reasons")

    # Guard 1: explicit upstream middle/suffix conflict flags
    if cand.get("middle_guard") == "conflict":
        return _hold("middle_guard_conflict")
    if cand.get("suffix_guard") == "conflict":
        return _hold("suffix_guard_conflict")

    # Guard 2: exact CT<->LDA organization corroboration must be present on both sides
    org_key = (cand.get("org_key") or "").strip()
    lda_org = (cand.get("lda_matched_org") or "").strip()
    if not org_key or not lda_org:
        return _hold("missing_org_corroboration")

    # Guard 3: spicy_docs_persons self-contained name, initial-only, given/surname, middle, suffix guards
    stated_name = (cand.get("stated_name") or "").strip()
    lda_name = (cand.get("lda_stated_name") or "").strip()
    if not stated_name or not lda_name:
        return _hold("blank_name")
    wn = sdp.normalize_person_name(stated_name)
    ln = sdp.normalize_person_name(lda_name)
    if wn.is_non_person or ln.is_non_person:
        return _hold("non_person_name")

    if wn.is_initial_only_given or ln.is_initial_only_given:
        return _hold("true_initial_only_given")
    if not _surnames_compatible(wn, ln):
        return _hold("surname_mismatch")
    if not sdp.given_names_compatible(wn.effective_given, ln.effective_given):
        return _hold("given_name_mismatch")

    w_mid_raw = (cand.get("witness_middle_initial") or "").strip() or None
    l_mid_raw = (cand.get("lda_middle_initial") or "").strip() or None
    if (
        sdp.middle_names_conflict(wn.middle or None, ln.middle or None)
        or sdp.middle_names_conflict(w_mid_raw, l_mid_raw)
        or sdp.middle_names_conflict(wn.middle or w_mid_raw, ln.middle or l_mid_raw)
    ):
        return _hold("middle_name_conflict")

    w_suf_raw = (cand.get("witness_suffix") or "").strip() or None
    l_suf_raw = (cand.get("lda_suffix") or "").strip() or None
    if (
        sdp.suffixes_conflict(wn.suffix or None, ln.suffix or None)
        or sdp.suffixes_conflict(w_suf_raw, l_suf_raw)
        or sdp.suffixes_conflict(wn.suffix or w_suf_raw, ln.suffix or l_suf_raw)
    ):
        return _hold("suffix_conflict")

    # Resolve CT person_key and first_seen_date if available (for provenance & undated clearance)
    ct_pk: str | None = None
    ct_fsd: date | None = None
    if witness_first_seen is not None:
        ct_pk, ct_fsd = witness_first_seen.get(wkey, (None, None))
    elif ct is not None and people_first_seen is not None:
        ct_pk, ct_fsd = resolve_witness_person_date(wkey, ct, people_first_seen)

    # Guard 4: Every quarantine reason on this row must be individually cleared
    cleared: list[str] = []
    uncleared: list[str] = []
    hold_tags: list[str] = []

    for reason in reasons:
        if reason == BUCKET_TEMPORAL_GAP:
            gap = cand.get("temporal_gap_years")
            if isinstance(gap, bool) or not isinstance(gap, int | float) or gap < 0:
                uncleared.append(reason)
                hold_tags.append("missing_or_invalid_temporal_gap")
            elif gap > max_temporal_gap_years:
                uncleared.append(reason)
                hold_tags.append(f"temporal_gap_exceeds_{max_temporal_gap_years}y")
            else:
                cleared.append(reason)
        elif reason == BUCKET_UNDATED:
            if ct_fsd is None:
                uncleared.append(reason)
                hold_tags.append("ct_first_seen_date_null")
            else:
                gap = _nearest_lda_year_gap(ct_fsd.year, cand.get("lda_filing_years"))
                if gap is None:
                    uncleared.append(reason)
                    hold_tags.append("missing_lda_filing_years")
                elif gap > max_temporal_gap_years:
                    uncleared.append(reason)
                    hold_tags.append(f"undated_temporal_gap_exceeds_{max_temporal_gap_years}y")
                else:
                    cleared.append(reason)
        elif reason == BUCKET_INITIAL_MIDDLE:
            if _f_middle_last_cleared(wn, ln):
                cleared.append(reason)
            else:
                uncleared.append(reason)
                hold_tags.append("true_initial_only_given")
        else:
            uncleared.append(reason)
            hold_tags.append(f"unsupported_quarantine_reason:{reason}")

    if uncleared:
        return RecoveryDecision(
            candidate_id=cid,
            witness_key=wkey,
            external_native_id=ext,
            lda_lobbyist_id=lid,
            recovered=False,
            bucket=None,
            cleared_reasons=tuple(cleared),
            uncleared_reasons=tuple(uncleared),
            hold_reason="; ".join(hold_tags),
            ct_person_key=ct_pk,
            ct_first_seen_date=ct_fsd,
        )

    return RecoveryDecision(
        candidate_id=cid,
        witness_key=wkey,
        external_native_id=ext,
        lda_lobbyist_id=lid,
        recovered=True,
        bucket=_assign_bucket(reasons),
        cleared_reasons=tuple(cleared),
        uncleared_reasons=(),
        hold_reason=None,
        ct_person_key=ct_pk,
        ct_first_seen_date=ct_fsd,
    )


# --- Component-level suffix & middle-name conflict gate (P0-1) ------------------------------------


def _extract_row_name_signals(
    row: Mapping[str, Any],
    *,
    source_tag: str,
    v1_comp_id: int | None,
) -> list[_NameSignal]:
    """Extract normalized CT and LDA middle/suffix signals from a v1 event or v2 candidate."""
    cand_payload: Mapping[str, Any] = row
    if source_tag == "v1" and isinstance(row.get("event_json"), str):
        try:
            parsed = json.loads(row["event_json"])
            if isinstance(parsed, Mapping) and isinstance(parsed.get("candidate"), Mapping):
                cand_payload = parsed["candidate"]
        except ValueError:
            cand_payload = row

    cid = str(row.get("candidate_id") or cand_payload.get("candidate_id") or row.get("event_id") or "")
    out: list[_NameSignal] = []

    stated = (cand_payload.get("stated_name") or row.get("stated_name") or "").strip()
    if stated:
        wn = sdp.normalize_person_name(stated)
        w_mid = wn.middle or (cand_payload.get("witness_middle_initial") or "").strip() or None
        w_suf = wn.suffix or (cand_payload.get("witness_suffix") or "").strip() or None
        out.append(_NameSignal(source_tag, cid, v1_comp_id, stated, w_mid, w_suf))

    lda_stated = (cand_payload.get("lda_stated_name") or "").strip()
    if lda_stated:
        ln = sdp.normalize_person_name(lda_stated)
        l_mid = ln.middle or (cand_payload.get("lda_middle_initial") or "").strip() or None
        l_suf = ln.suffix or (cand_payload.get("lda_suffix") or "").strip() or None
        out.append(_NameSignal(source_tag, cid, v1_comp_id, lda_stated, l_mid, l_suf))

    return out


def _signals_conflict_kind(a: _NameSignal, b: _NameSignal) -> str | None:
    """Return `'component_suffix_conflict'` or `'component_middle_conflict'` if signals disagree."""
    if sdp.suffixes_conflict(a.suffix, b.suffix):
        return "component_suffix_conflict"
    if sdp.middle_names_conflict(a.middle, b.middle):
        return "component_middle_conflict"
    return None


def _component_v2_conflicts(
    v1_accepted: Sequence[Mapping[str, Any]],
    admitted_v2: Sequence[Mapping[str, Any]],
    status: Mapping[str, tuple[str, str | None]],
) -> dict[str, str]:
    """Identify v2 `candidate_id -> conflict_reason` introducing any intra-component suffix or middle
    conflict across `v1_accepted + admitted_v2` (including redirected `current` witness_keys).

    Ignores pre-existing intra-component pairs wholly inside a single v1-only component (e.g. a
    single v1 row whose double surname parses differently across CT and LDA) while strictly catching:
    1. Any `v2` signal conflicting with any `v1` signal in the same combined component (e.g. David
       Lloyd Mallino Sr. `v2` vs David Mallino Jr. `v1`).
    2. Any `v2` signal conflicting with another `v2` signal in the same combined component.
    3. Two `v1` signals from DIFFERENT v1-only components newly bridged by `v2` (even if the
       bridging `v2` candidate itself omits suffixes/middles!).
    """
    if not admitted_v2:
        return {}

    v1_comps = components((r["witness_key"], lobbyist_id(r["external_native_id"])) for r in v1_accepted)
    v1_comp_of: dict[tuple[str, str], int] = {
        (SYSTEM, k): i for i, (keys, _) in enumerate(v1_comps) for k in keys
    }
    v1_comp_of.update({(LOBBYIST, v): i for i, (_, ids) in enumerate(v1_comps) for v in ids})

    all_pairs = [
        (r["witness_key"], lobbyist_id(r["external_native_id"]))
        for r in (*v1_accepted, *admitted_v2)
    ]
    comps = components(all_pairs)
    owner: dict[tuple[str, str], int] = {
        (SYSTEM, k): i for i, (keys, _) in enumerate(comps) for k in keys
    }
    owner.update({(LOBBYIST, v): i for i, (_, ids) in enumerate(comps) for v in ids})

    # Include redirected witness_keys in component grouping if a redirected key points into an owned component
    for row in (*v1_accepted, *admitted_v2):
        key = row["witness_key"]
        st, current = status.get(key, ("live", key))
        if st == "redirected" and current is not None:
            owner.setdefault((SYSTEM, current), owner[(SYSTEM, key)])

    signals_by_comp: dict[int, list[_NameSignal]] = defaultdict(list)
    v2_cids_by_comp: dict[int, list[str]] = defaultdict(list)

    for row in v1_accepted:
        comp_idx = owner[(SYSTEM, row["witness_key"])]
        v1_cid = v1_comp_of[(SYSTEM, row["witness_key"])]
        signals_by_comp[comp_idx].extend(
            _extract_row_name_signals(row, source_tag="v1", v1_comp_id=v1_cid)
        )

    for cand in admitted_v2:
        comp_idx = owner[(SYSTEM, cand["witness_key"])]
        v2_cids_by_comp[comp_idx].append(cand["candidate_id"])
        signals_by_comp[comp_idx].extend(
            _extract_row_name_signals(cand, source_tag="v2", v1_comp_id=None)
        )

    rejected: dict[str, str] = {}
    for comp_idx, v2_cids in v2_cids_by_comp.items():
        if not v2_cids:
            continue
        sigs = signals_by_comp[comp_idx]
        direct_v2_conflicts: dict[str, str] = {}
        bridged_v1_conflict: str | None = None

        for i in range(len(sigs)):
            a = sigs[i]
            for j in range(i + 1, len(sigs)):
                b = sigs[j]
                if a.source_tag == "v1" and b.source_tag == "v1" and a.v1_comp_id == b.v1_comp_id:
                    continue  # Pre-existing v1-only pair inside one v1 component
                kind = _signals_conflict_kind(a, b)
                if kind is None:
                    continue
                if a.source_tag == "v2":
                    prev = direct_v2_conflicts.get(a.candidate_id)
                    if prev != "component_suffix_conflict":
                        direct_v2_conflicts[a.candidate_id] = kind
                if b.source_tag == "v2":
                    prev = direct_v2_conflicts.get(b.candidate_id)
                    if prev != "component_suffix_conflict":
                        direct_v2_conflicts[b.candidate_id] = kind
                if a.source_tag == "v1" and b.source_tag == "v1" and a.v1_comp_id != b.v1_comp_id:
                    if bridged_v1_conflict != "component_suffix_conflict":
                        bridged_v1_conflict = kind

        if direct_v2_conflicts:
            rejected.update(direct_v2_conflicts)
        elif bridged_v1_conflict is not None:
            for cid in v2_cids:
                rejected[cid] = bridged_v1_conflict

    return rejected


def filter_component_conflicts(
    v1_accepted: Sequence[Mapping[str, Any]],
    v2_candidates: Sequence[Mapping[str, Any]],
    status: Mapping[str, tuple[str, str | None]],
) -> tuple[list[dict[str, Any]], dict[str, str]]:
    """Iteratively reject any v2 candidate introducing an intra-component suffix or middle conflict.

    Returns `(admitted_v2, rejected_by_candidate_id)` at fixed point, guaranteeing zero v2-induced
    suffix or middle-name conflicts across every combined component.
    """
    admitted = [dict(c) for c in sorted(v2_candidates, key=lambda c: c["candidate_id"])]
    rejected: dict[str, str] = {}

    while True:
        batch = _component_v2_conflicts(v1_accepted, admitted, status)
        if not batch:
            break
        rejected.update(batch)
        admitted = [c for c in admitted if c["candidate_id"] not in batch]

    return admitted, rejected


# --- Multi-anchor merge detection & combined v1+v2 minting ----------------------------------------


def _anchor_sort_key(anchor: tuple[str, str]) -> tuple[int, int, str]:
    """Deterministic survival ordering: lowest numeric `lda_lobbyist` ID first, then lexical."""
    system, ident = anchor
    if system == LOBBYIST and ident.isdigit():
        return (0, int(ident), ident)
    return (1, 0, f"{system}:{ident}")


def detect_multi_anchor_merges(
    combined_components: Sequence[tuple[list[str], list[str]]],
    held_witness_keys: Mapping[int, set[str]],
    ledger: Ledger,
    *,
    bridging_candidates_by_component: Mapping[int, Sequence[str]] | None = None,
    since: date = DEFAULT_MERGE_SINCE,
) -> tuple[list[RedirectPlan], list[dict[str, Any]]]:
    """Detect every v1+v2 witness component touching >1 issued ledger anchor (or re-anchored lower)."""
    issued_person_anchors: dict[tuple[str, str], str] = {
        (sys_name, ident): entity_id
        for (kind, sys_name, ident), entity_id in ledger.by_anchor.items()
        if kind == "person" and sys_name in (LOBBYIST, SYSTEM)
    }

    redirect_plans: list[RedirectPlan] = []
    reanchored: list[dict[str, Any]] = []

    for comp_idx, (_, lda_ids) in enumerate(combined_components):
        comp_anchor = (LOBBYIST, lda_ids[0])
        comp_nodes = [(LOBBYIST, v) for v in lda_ids] + [
            (SYSTEM, k) for k in sorted(held_witness_keys[comp_idx])
        ]
        found_issued = sorted(
            [(node, issued_person_anchors[node]) for node in comp_nodes if node in issued_person_anchors],
            key=lambda item: _anchor_sort_key(item[0]),
        )
        if len(found_issued) > 1:
            surviving_issued_anchor, current_id = found_issued[0]
            superseded_items = found_issued[1:]
            merged_anchors = tuple(anchor for anchor, _ in superseded_items)
            bridges = tuple(sorted((bridging_candidates_by_component or {}).get(comp_idx, ())))
            bridge_note = f" via {len(bridges)} recovered v2 pairs ({', '.join(bridges[:5])})" if bridges else ""
            for sup_anchor, sup_id in superseded_items:
                evidence = (
                    f"{RULE_V2} ({METHOD_V2}, {RATIFIED_ACTOR_V2}): recovered witness<->LDA pairs "
                    f"bridged previously issued v1 witness {sup_anchor[0]}:{sup_anchor[1]} ({sup_id}) "
                    f"into surviving lowest-ID anchor {surviving_issued_anchor[0]}:{surviving_issued_anchor[1]} "
                    f"({current_id}){bridge_note}"
                )
                redirect_plans.append(
                    RedirectPlan(
                        superseded_id=sup_id,
                        current_id=current_id,
                        surviving_anchor=comp_anchor,
                        merged_anchors=merged_anchors,
                        reason="merged",
                        superseded_anchor=sup_anchor,
                        since=since,
                        evidence=evidence,
                    )
                )
        elif len(found_issued) == 1 and found_issued[0][0] != comp_anchor:
            old_anchor, entity_id = found_issued[0]
            reanchored.append({
                "entity_id": entity_id,
                "previous_issued_anchor": f"{old_anchor[0]}:{old_anchor[1]}",
                "new_lowest_anchor": f"{comp_anchor[0]}:{comp_anchor[1]}",
                "lobbyist_ids": list(lda_ids),
            })

    return redirect_plans, reanchored


def _quarantine_queue_id(key: str, external: str, locator: str) -> str:
    """Preserve the exact `queue_id` recipe of `witnesses._queue_row` (uses `METHOD_V1`) so closing
    recovered quarantine rows updates the existing `seed-v31` held rows in-place."""
    left, right = sorted(((SYSTEM, key), (LOBBYIST, lobbyist_id(external) or external)))
    return f"rq-{_sha16(QUARANTINE_CATEGORY, 'person', *left, *right, METHOD_V1, locator)}"


def _quarantine_queue_row(
    cand: Mapping[str, Any],
    decision: RecoveryDecision,
    witness_key_status: str,
    quarantine_sha256: str,
) -> tuple[dict[str, Any], str]:
    key, external = cand["witness_key"], cand["external_native_id"]
    locator = f"spicy-regs:ss-39zl-quarantined-v2#{cand['candidate_id']}"
    left, right = sorted(((SYSTEM, key), (LOBBYIST, lobbyist_id(external) or external)))
    reasons = ", ".join(cand["quarantine_reasons"])
    detail_payload: dict[str, Any] = {
        "quarantine_reasons": cand["quarantine_reasons"],
        "content_digest": cand["content_digest"],
        "hearing_date": cand.get("hearing_date"),
        "temporal_gap_years": cand.get("temporal_gap_years"),
        "lda_filing_years": cand.get("lda_filing_years"),
        "witness_key_status": witness_key_status,
    }
    if decision.recovered:
        detail_payload["recovered_v2"] = {
            "rule": RULE_V2,
            "method_version": METHOD_V2,
            "bucket": decision.bucket,
            "cleared_reasons": list(decision.cleared_reasons),
            **({"ct_first_seen_date": decision.ct_first_seen_date.isoformat()} if decision.ct_first_seen_date else {}),
        }
        reason_text = (
            f"quarantined under v1 ({reasons}); recovered under {RULE_V2} ({decision.bucket}) and landed "
            f"as an E5 positive by {RATIFIED_ACTOR_V2}"
        )
        ruling = MINTED_RULING_V2
    else:
        detail_payload["v2_hold_reason"] = decision.hold_reason
        reason_text = (
            f"the rule quarantined this pair for manual review ({reasons}); remains held under {RULE_V2} "
            f"({decision.hold_reason})"
        )
        ruling = HELD_RULING_V2

    row = {
        "queue_id": _quarantine_queue_id(key, external, locator),
        "category": QUARANTINE_CATEGORY,
        "reason": reason_text,
        "entity_kind": "person",
        "left_source_system": left[0],
        "left_source_identifier": left[1],
        "right_source_system": right[0],
        "right_source_identifier": right[1],
        "proposed": "positive",
        "evidence_grade": None,
        "method_version": METHOD_V1,
        "locator": locator,
        "detail": json.dumps(detail_payload, sort_keys=True),
        "source_sha256": quarantine_sha256,
    }
    return row, ruling


def refresh_v1_judgements(
    v1_judgements: Sequence[Mapping[str, Any]],
    component_audience: Mapping[tuple[str, str], str],
) -> list[dict[str, Any]]:
    """Refresh active (unretracted) v1 witness judgements to match combined v1+v2 component audience.

    Retracted v1 rows (e.g. historical E4 rows) remain untouched (`internal_evidence_only`). Active
    unretracted E5 rows take the combined component audience (failing closed to `internal_evidence_only`
    if either side is missing or differs) so `guard:judgement-audience-within-participants` always holds.
    """
    refreshed: list[dict[str, Any]] = []
    for row in v1_judgements:
        copy = dict(row)
        if copy.get("retracted_at") is not None:
            refreshed.append(copy)
            continue
        left = copy["left"]
        right = copy["right"]
        left_aud = component_audience.get(left, INTERNAL)
        right_aud = component_audience.get(right, INTERNAL)
        tier = PUBLISHABLE if (left_aud == PUBLISHABLE and right_aud == PUBLISHABLE) else INTERNAL
        copy["audience"] = tier
        refreshed.append(copy)
    return refreshed


def mint_combined_v2(
    v1_accepted: Sequence[Mapping[str, Any]],
    v2_recovered: Sequence[Mapping[str, Any]],
    v2_decisions_by_id: Mapping[str, RecoveryDecision],
    status: Mapping[str, tuple[str, str | None]],
    quarantine_sha256: str,
    *,
    withheld: frozenset[tuple[str, str]] = frozenset(),
    ledger: Ledger | None = None,
    merge_since: date = DEFAULT_MERGE_SINCE,
) -> tuple[
    list[dict[str, Any]],
    list[dict[str, Any]],
    list[dict[str, Any]],
    list[dict[str, Any]],
    list[RedirectPlan],
    list[dict[str, Any]],
    dict[tuple[str, str], str],
]:
    """Mint combined v1+v2 active witness person specs, retired merged specs for multi-anchor merges,
    v2 E5 positive judgements, v2 L1 claims, oversize flags, `RedirectPlan` descriptors, and
    `component_audience` node map.

    Refuses to mint if any v2 candidate introduces an intra-component suffix or middle-name conflict
    (call `filter_component_conflicts` first).
    """
    if unresolved_conflicts := _component_v2_conflicts(v1_accepted, v2_recovered, status):
        sample = sorted(unresolved_conflicts.items())[:5]
        raise ValueError(
            f"Refusing to mint v2 witness components with {len(unresolved_conflicts)} intra-component "
            f"suffix/middle conflict(s): {sample}"
        )

    all_pairs = [
        (row["witness_key"], lobbyist_id(row["external_native_id"]))
        for row in (*v1_accepted, *v2_recovered)
    ]
    comps = components(all_pairs)
    owner: dict[tuple[str, str], int] = {
        (SYSTEM, k): i for i, (keys, _) in enumerate(comps) for k in keys
    }
    owner.update({(LOBBYIST, v): i for i, (_, ids) in enumerate(comps) for v in ids})
    held_keys: dict[int, set[str]] = {i: set(keys) for i, (keys, _) in enumerate(comps)}

    for key in sorted({row["witness_key"] for row in (*v1_accepted, *v2_recovered)}):
        state, current = status[key]
        if state == "redirected" and current is not None:
            here, there = owner[(SYSTEM, key)], owner.get((SYSTEM, current))
            if there is not None and there != here:
                raise ValueError(f"Redirected witness_key {key} -> {current} would join two ratified components")
            held_keys[here].add(current)
            owner[(SYSTEM, current)] = here

    if big := [(len(held_keys[i]) + len(ids), ids[0]) for i, (_, ids) in enumerate(comps)
               if len(held_keys[i]) + len(ids) > MAX_COMPONENT_NODES]:
        raise ValueError(
            f"Ratified v1+v2 witness components over {MAX_COMPONENT_NODES} nodes: "
            f"{sorted(big, reverse=True)[:5]}; refusing to mint"
        )

    # Align oversize queue flag method_version with v1 (`METHOD_V1`) so queue_id stays stable across versions.
    flags = [{
        "queue_id": f"rq-{_sha16(OVERSIZE_CATEGORY, 'person', LOBBYIST, ids[0], None, None, METHOD_V1, None)}",
        "category": OVERSIZE_CATEGORY,
        "reason": f"ratified witness component over {OVERSIZE_FLAG_NODES} nodes (owner ruling 6): minted, "
                  "held for an owner read of its size",
        "entity_kind": "person",
        "left_source_system": LOBBYIST,
        "left_source_identifier": ids[0],
        "right_source_system": None,
        "right_source_identifier": None,
        "proposed": "positive",
        "evidence_grade": None,
        "method_version": METHOD_V1,
        "locator": None,
        "detail": json.dumps({
            "anchor": f"{LOBBYIST}:{ids[0]}",
            "nodes": len(held_keys[i]) + len(ids),
            "witness_keys": len(held_keys[i]),
            "lobbyist_ids": len(ids),
        }, sort_keys=True),
        "source_sha256": quarantine_sha256,
    } for i, (_, ids) in enumerate(comps) if len(held_keys[i]) + len(ids) > OVERSIZE_FLAG_NODES]

    names: dict[int, Counter[str]] = {i: Counter() for i in range(len(comps))}
    names_by_lda: dict[str, Counter[str]] = defaultdict(Counter)
    for row in (*v1_accepted, *v2_recovered):
        sn = (row.get("stated_name") or "").strip()
        names[owner[(SYSTEM, row["witness_key"])]][sn] += 1
        lid = lobbyist_id(row["external_native_id"])
        if lid and sn:
            names_by_lda[lid][sn] += 1

    bridging_by_comp: dict[int, list[str]] = defaultdict(list)
    for cand in v2_recovered:
        bridging_by_comp[owner[(SYSTEM, cand["witness_key"])]].append(cand["candidate_id"])

    redirect_plans: list[RedirectPlan] = []
    reanchored: list[dict[str, Any]] = []
    if ledger is not None:
        redirect_plans, reanchored = detect_multi_anchor_merges(
            comps,
            held_keys,
            ledger,
            bridging_candidates_by_component=bridging_by_comp,
            since=merge_since,
        )

    audience = {
        i: INTERNAL if ({(SYSTEM, k) for k in held_keys[i]} | {(LOBBYIST, v) for v in ids}) & withheld
        else PUBLISHABLE
        for i, (_, ids) in enumerate(comps)
    }

    component_audience: dict[tuple[str, str], str] = {}
    for i, (_, ids) in enumerate(comps):
        tier = audience[i]
        for v in ids:
            component_audience[(LOBBYIST, v)] = tier
        for k in held_keys[i]:
            component_audience[(SYSTEM, k)] = tier

    specs: list[dict[str, Any]] = []
    comp_name_by_anchor: dict[tuple[str, str], str] = {}
    for i, (_, ids) in enumerate(comps):
        name = min(names[i].items(), key=lambda item: (-item[1], item[0]))[0]
        if not name:
            raise ValueError(f"Ratified v1+v2 witness component of lda_lobbyist {ids[0]} has a blank stated name")
        anchor = (LOBBYIST, ids[0])
        comp_name_by_anchor[anchor] = name
        specs.append({
            "kind": "person",
            "anchor": anchor,
            "row": {
                "canonical_name": name,
                "normalized_name": _normalized_name(name),
                "birth_year": None,
                "primary_role": "hearing_witness",
                "status": "active",
                "audience": audience[i],
            },
            "identifiers": [(LOBBYIST, v, (LOBBYIST, v) == anchor, None, None) for v in ids]
            + [(SYSTEM, k, False, None, None) for k in sorted(held_keys[i])],
            "labels": [("canonical", name, None, None)],
        })

    for plan in redirect_plans:
        sup_anchor = plan.superseded_anchor
        if sup_anchor is None:
            raise ValueError(f"RedirectPlan for {plan.superseded_id} is missing superseded_anchor")
        lda_counts = names_by_lda.get(sup_anchor[1])
        if lda_counts:
            sup_name = min(lda_counts.items(), key=lambda item: (-item[1], item[0]))[0]
        else:
            sup_name = comp_name_by_anchor[plan.surviving_anchor]
        specs.append({
            "kind": "person",
            "anchor": sup_anchor,
            "row": {
                "canonical_name": sup_name,
                "normalized_name": _normalized_name(sup_name),
                "birth_year": None,
                "primary_role": "hearing_witness",
                "status": "merged",
                "audience": INTERNAL,
            },
            "identifiers": [],
            "labels": [("canonical", sup_name, None, None)],
            "redirect": (plan.surviving_anchor, plan.reason, plan.since),
            "events": [("merged", plan.since, plan.surviving_anchor, plan.evidence)],
        })

    judgements: list[dict[str, Any]] = []
    claims: list[dict[str, Any]] = []
    for cand in sorted(v2_recovered, key=lambda c: c["candidate_id"]):
        key, external = cand["witness_key"], cand["external_native_id"]
        lid = lobbyist_id(external)
        if lid is None:
            raise ValueError(f"Recovered candidate {cand['candidate_id']} has invalid external_native_id {external!r}")
        if owner[(SYSTEM, key)] != owner[(LOBBYIST, lid)]:
            raise ValueError(f"Recovered pair {key} ~ {external} does not land on one minted person")
        dec = v2_decisions_by_id[cand["candidate_id"]]
        locator = f"spicy-regs:ss-39zl-quarantined-v2#{cand['candidate_id']}"
        tier = audience[owner[(SYSTEM, key)]]
        evidence_summary = json.dumps({
            "bucket": dec.bucket,
            "cleared_reasons": list(dec.cleared_reasons),
            "org_key": cand.get("org_key"),
            "lda_matched_org": cand.get("lda_matched_org"),
            "hearing_date": cand.get("hearing_date"),
            "ct_first_seen_date": dec.ct_first_seen_date.isoformat() if dec.ct_first_seen_date else None,
            "lda_filing_years": cand.get("lda_filing_years"),
            "content_digest": cand.get("content_digest"),
        }, sort_keys=True)
        tier_note = (
            f"publishable under {WITNESS_PUBLICATION}."
            if tier == PUBLISHABLE
            else f"held internal under {WITNESS_PUBLICATION}: a remaining quarantined pair names this person."
        )
        judgements.append({
            "kind": "person",
            "left": (SYSTEM, key),
            "right": (LOBBYIST, lid),
            "judgement": "positive",
            "grade": GRADE_V2,
            "method": METHOD_V2,
            "created_at": RATIFIED_AT_V2,
            "actor": RATIFIED_ACTOR_V2,
            "audience": tier,
            "rationale": (
                f"Recovered from wit-quarantine under {RULE_V2} (bucket={dec.bucket}; "
                f"cleared={','.join(dec.cleared_reasons)}). Evidence: {evidence_summary} "
                f"({locator}); {tier_note}"
            ),
        })
        for system, raw, value in ((SYSTEM, key, key), (LOBBYIST, external, lid)):
            claims.append({
                "claim_id": f"clm-{_sha16('wit-quarantine', locator, system, raw, None, None, None)}",
                "source_system": system,
                "source_identifier": value,
                "raw_value": raw,
                "entity_kind": "person",
                "holder_system": None,
                "holder_identifier": None,
                "claim_source": METHOD_V2,
                "upstream_status": None,
                "valid_from": None,
                "valid_through": None,
                "locator": locator,
                "source_sha256": quarantine_sha256,
            })

    return specs, judgements, claims, flags, redirect_plans, reanchored, component_audience


# --- Full pinned-bundle entrypoint ----------------------------------------------------------------


def recover_quarantined_witnesses(
    pins: Pins | None = None,
    *,
    ledger: Ledger | None = None,
    ct_people_path: Path | None = None,
    merge_since: date = DEFAULT_MERGE_SINCE,
    max_temporal_gap_years: int = MAX_TEMPORAL_GAP_YEARS,
    check_expected_counts: bool = True,
) -> WitnessV2Landing:
    """Evaluate all 553 pinned `wit-quarantine` pairs under `person-identity-review/2`, apply the
    iterative component-level suffix/middle conflict gate, combine with v1 accepted pairs, detect
    multi-anchor merges against `ledger`, and return `WitnessV2Landing`.
    """
    pins = load_pins() if pins is None else pins
    v1_rows = pq.read_table(io.BytesIO(pins.bytes("wit-decisions"))).to_pylist()
    v1_accepted = [r for r in v1_rows if r["decision"] == "accepted"]
    quarantined = json.loads(pins.bytes("wit-quarantine"))
    quarantine_sha = pins["wit-quarantine"].sha256
    if quarantine_sha != QUARANTINE_SHA256:
        raise ValueError(f"wit-quarantine sha256 {quarantine_sha} != expected {QUARANTINE_SHA256}")

    problems = quarantine_problems(quarantined, ((r["witness_key"], r["external_native_id"]) for r in v1_rows))
    if problems:
        raise ValueError(f"Witness v2 quarantine input refused ({len(problems)} problems): " + "; ".join(problems[:10]))

    ct = ct_release(pins)
    people_first_seen = load_ct_people_first_seen(pins, ct_people_path=ct_people_path)

    all_keys = {r["witness_key"] for r in v1_rows} | {c["witness_key"] for c in quarantined}
    status = {k: classify(k, ct) for k in all_keys}

    # Pass 1: per-candidate fail-closed predicate
    sorted_quarantined = sorted(quarantined, key=lambda c: c["candidate_id"])
    initial_decisions: dict[str, RecoveryDecision] = {}
    pass1_recovered: list[dict[str, Any]] = []
    for cand in sorted_quarantined:
        dec = evaluate_quarantined_candidate(
            cand,
            ct=ct,
            people_first_seen=people_first_seen,
            max_temporal_gap_years=max_temporal_gap_years,
        )
        initial_decisions[cand["candidate_id"]] = dec
        if dec.recovered:
            pass1_recovered.append(cand)

    # Pass 2 (P0-1): iterative component-level suffix & middle-name conflict gate across v1 + v2
    _, component_rejected = filter_component_conflicts(v1_accepted, pass1_recovered, status)

    out = WitnessV2Landing()
    decisions_by_id: dict[str, RecoveryDecision] = {}
    for cand in sorted_quarantined:
        cid = cand["candidate_id"]
        dec = initial_decisions[cid]
        if cid in component_rejected:
            dec = RecoveryDecision(
                candidate_id=dec.candidate_id,
                witness_key=dec.witness_key,
                external_native_id=dec.external_native_id,
                lda_lobbyist_id=dec.lda_lobbyist_id,
                recovered=False,
                bucket=None,
                cleared_reasons=(),
                uncleared_reasons=tuple(cand.get("quarantine_reasons") or ()),
                hold_reason=component_rejected[cid],
                ct_person_key=dec.ct_person_key,
                ct_first_seen_date=dec.ct_first_seen_date,
            )
        out.decisions.append(dec)
        decisions_by_id[cid] = dec
        if dec.recovered:
            out.recovered.append(cand)
        else:
            out.held.append(cand)
        qrow, ruling = _quarantine_queue_row(cand, dec, status[cand["witness_key"]][0], quarantine_sha)
        out.queue.append(qrow)
        out.decided[qrow["queue_id"]] = ruling

    if len(out.decided) != len(out.queue):
        raise ValueError("Two witness v2 quarantine queue rows share a queue_id")

    # Only remaining HELD quarantine pairs withhold publication of their component!
    withheld = frozenset(
        node
        for cand in out.held
        for node in (
            (SYSTEM, cand["witness_key"]),
            (SYSTEM, status[cand["witness_key"]][1]),
            (LOBBYIST, lobbyist_id(cand["external_native_id"])),
        )
        if node[1] is not None
    )
    out.withheld = withheld

    (
        out.specs,
        out.judgements,
        out.claims,
        flags,
        out.redirect_plans,
        out.reanchored_components,
        out.component_audience,
    ) = mint_combined_v2(
        v1_accepted,
        out.recovered,
        decisions_by_id,
        status,
        quarantine_sha,
        withheld=withheld,
        ledger=ledger,
        merge_since=merge_since,
    )
    out.queue += flags
    out.decided.update(dict.fromkeys((f["queue_id"] for f in flags), OVERSIZE_RULING))

    bucket_counts = Counter(d.bucket for d in out.decisions if d.recovered)
    held_reason_counts = Counter(d.hold_reason for d in out.decisions if not d.recovered)
    active_specs = [s for s in out.specs if s["row"]["status"] == "active"]
    merged_specs = [s for s in out.specs if s["row"]["status"] == "merged"]

    counts = {
        "quarantined_total": len(quarantined),
        "recovered": len(out.recovered),
        "held": len(out.held),
        "held_undated": held_reason_counts.get("ct_first_seen_date_null", 0),
        "held_initial_only": held_reason_counts.get("true_initial_only_given", 0),
        "held_temporal_gap_gt_20y": held_reason_counts.get(f"temporal_gap_exceeds_{max_temporal_gap_years}y", 0)
        + held_reason_counts.get(f"undated_temporal_gap_exceeds_{max_temporal_gap_years}y", 0),
        "held_component_conflict": held_reason_counts.get("component_suffix_conflict", 0)
        + held_reason_counts.get("component_middle_conflict", 0),
    }
    if check_expected_counts and counts != dict(EXPECTED_V2):
        raise ValueError(f"Witness v2 counts {counts} differ from expected {dict(EXPECTED_V2)}")

    out.reconcile = {
        "rule": RULE_V2,
        "method_version": METHOD_V2,
        "stratum": STRATUM_V2,
        "ct_release": CT_RELEASE,
        "ct_people_sha256": CT_PEOPLE_SHA256,
        "quarantine_sha256": quarantine_sha,
        "max_temporal_gap_years": max_temporal_gap_years,
        "merge_since": merge_since.isoformat(),
        "counts": counts,
        "recovered_by_bucket": {b: bucket_counts.get(b, 0) for b in RECOVERY_BUCKETS},
        "held_by_reason": dict(sorted(held_reason_counts.items())),
        "combined_people_active": len(active_specs),
        "combined_people_merged": len(merged_specs),
        "combined_people_audience": dict(Counter(s["row"]["audience"] for s in active_specs)),
        "v2_judgements": len(out.judgements),
        "v2_judgements_audience": dict(Counter(j["audience"] for j in out.judgements)),
        "v2_claims": len(out.claims),
        "redirect_plans": [
            {
                "superseded_id": p.superseded_id,
                "current_id": p.current_id,
                "surviving_anchor": f"{p.surviving_anchor[0]}:{p.surviving_anchor[1]}",
                "superseded_anchor": f"{p.superseded_anchor[0]}:{p.superseded_anchor[1]}" if p.superseded_anchor else None,
                "merged_anchors": [f"{a[0]}:{a[1]}" for a in p.merged_anchors],
                "reason": p.reason,
                "since": p.since.isoformat(),
            }
            for p in out.redirect_plans
        ],
        "reanchored_components": out.reanchored_components,
    }
    return out


# --- Stratified blind-audit sampler & precision registry helper -----------------------------------


def draw_stratified_audit_sample(
    recovered: Sequence[Mapping[str, Any]],
    decisions_by_id: Mapping[str, RecoveryDecision],
    *,
    quotas: Mapping[str, int] = AUDIT_BUCKET_QUOTAS,
    seed: str = AUDIT_SAMPLE_SEED,
) -> list[dict[str, Any]]:
    """Draw a deterministic seeded stratified random sample across the 3 recovery buckets."""
    by_bucket: dict[str, list[Mapping[str, Any]]] = {b: [] for b in RECOVERY_BUCKETS}
    for cand in sorted(recovered, key=lambda c: c["candidate_id"]):
        dec = decisions_by_id[cand["candidate_id"]]
        if not dec.recovered or dec.bucket is None:
            raise ValueError(f"Non-recovered candidate {cand['candidate_id']} passed to audit sampler")
        by_bucket[dec.bucket].append(cand)

    rng = random.Random(seed)
    sampled: list[dict[str, Any]] = []
    for bucket in RECOVERY_BUCKETS:
        quota = quotas.get(bucket, 0)
        pool = by_bucket[bucket]
        if quota > len(pool):
            raise ValueError(f"Audit bucket {bucket!r} quota {quota} exceeds pool size {len(pool)}")
        picked = sorted(rng.sample(pool, quota), key=lambda c: c["candidate_id"])
        for cand in picked:
            dec = decisions_by_id[cand["candidate_id"]]
            sampled.append({
                "bucket": bucket,
                "candidate_id": cand["candidate_id"],
                "witness_key": cand["witness_key"],
                "external_native_id": cand["external_native_id"],
                "quarantine_reasons": list(cand["quarantine_reasons"]),
                "stated_name": cand.get("stated_name"),
                "lda_stated_name": cand.get("lda_stated_name"),
                "witness_middle_initial": cand.get("witness_middle_initial"),
                "lda_middle_initial": cand.get("lda_middle_initial"),
                "witness_suffix": cand.get("witness_suffix"),
                "lda_suffix": cand.get("lda_suffix"),
                "middle_guard": cand.get("middle_guard"),
                "suffix_guard": cand.get("suffix_guard"),
                "stated_org": cand.get("stated_org"),
                "org_key": cand.get("org_key"),
                "lda_matched_org": cand.get("lda_matched_org"),
                "lda_matched_role": cand.get("lda_matched_role"),
                "witness_position": cand.get("witness_position"),
                "hearing_date": cand.get("hearing_date"),
                "ct_first_seen_date": dec.ct_first_seen_date.isoformat() if dec.ct_first_seen_date else None,
                "temporal_gap_years": cand.get("temporal_gap_years"),
                "lda_filing_years": list(cand.get("lda_filing_years") or ()),
                "lda_filing_count": cand.get("lda_filing_count"),
                "quoted_span": cand.get("quoted_span"),
                "content_digest": cand.get("content_digest"),
            })
    return sampled


def audit_registry_entry(
    *,
    expected_sha256: str | None = AUDIT_SHA256_V2,
    optional: bool = False,
) -> PostEstimateAuditEntry:
    """Return the digest-pinned `PostEstimateAuditEntry` for `person-identity-review/2`."""
    return PostEstimateAuditEntry(
        stratum=STRATUM_V2,
        evidence_pin=AUDIT_PIN_V2,
        N_h=AUDIT_N_H,
        n=AUDIT_SAMPLE_SIZE,
        successes=AUDIT_SUCCESSES,
        census=False,
        optional=optional,
        expected_sha256=expected_sha256 or None,
        validator=make_json_audit_validator(
            stratum=STRATUM_V2,
            N_h=AUDIT_N_H,
            n=AUDIT_SAMPLE_SIZE,
            successes=AUDIT_SUCCESSES,
            census=False,
        ),
    )
