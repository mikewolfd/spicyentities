"""The people-precision release gate (precision.py, ss-scgs, ss-i77f)."""

from __future__ import annotations

import json
from datetime import UTC, datetime

import pytest

from spicyentities._seed_data import _apply_wave3_overlay, _judgement, _seed_judgements
from spicyentities.bundles import load_pins
from spicyentities.landing import landed
from spicyentities.ledger import load_ledger
from spicyentities.precision import (
    CL_FJC_BRIDGE_PIN,
    CL_FJC_STRATUM,
    CT_OFFICIALS_BIO_AUDIT_PIN,
    CT_OFFICIALS_BIO_STRATUM,
    CT_OFFICIALS_FJC_AUDIT_PIN,
    CT_OFFICIALS_FJC_STRATUM,
    CT_OFFICIALS_NOM_AUDIT_PIN,
    CT_OFFICIALS_NOM_STRATUM,
    ESTIMATE_PIN,
    FEC_DEDUPE_AUDIT_PIN,
    FEC_DEDUPE_STRATUM,
    FEC_SPINE_LINK_AUDIT_PIN,
    FEC_SPINE_LINK_STRATUM,
    LDA_ALIAS_STRATUM,
    LDA_BIO_MOC_AUDIT_PIN,
    LDA_BIO_MOC_STRATUM,
    LDA_CORROB_AUDIT_PIN,
    LDA_CORROB_STRATUM,
    LDA_MIDNAME_AUDIT_PIN,
    LDA_MIDNAME_STRATUM,
    NOM_BIO_AUDIT_PIN,
    NOM_BIO_STRATUM,
    NOM_FJC_AUDIT_PIN,
    NOM_FJC_STRATUM,
    NOM_INTRA_AUDIT_PIN,
    NOM_INTRA_STRATUM,
    NOM_NON_A3_AUDIT_PIN,
    NOM_NON_A3_STRATUM,
    SCDB_SCOTUS_BRIDGE_PIN,
    SCDB_SCOTUS_STRATUM,
    THRESHOLD,
    VOTEVIEW_R2_DIFF_PIN,
    VOTEVIEW_R2_STRATUM,
    WITNESS_AUDIT_PIN,
    WITNESS_V2_AUDIT_PIN,
    WITNESS_STRATUM,
    WITNESS_V2_STRATUM,
    WL2_BIOGUIDE_RECOVERY_AUDIT_PIN,
    WL2_BIOGUIDE_RECOVERY_STRATUM,
    WL2_COURTLISTENER_AUDIT_PIN,
    WL2_COURTLISTENER_STRATUM,
    WL2_FEC_CANDIDATE_AUDIT_PIN,
    WL2_FEC_CANDIDATE_STRATUM,
    WL2_FORMER_MOC_AUDIT_PIN,
    WL2_FORMER_MOC_STRATUM,
    WL2_LDA_AUDIT_PIN,
    WL2_LDA_STRATUM,
    WL2_NOMINEE_POSITION_AUDIT_PIN,
    WL2_NOMINEE_POSITION_STRATUM,
    WPM_OFFICIAL_DEDUPE_AUDIT_PIN,
    WPM_OFFICIAL_DEDUPE_STRATUM,
    WPM_REPEAT_DEDUPE_AUDIT_PIN,
    WPM_REPEAT_DEDUPE_STRATUM,
    WBE_CONTACT_HMAC_CT_AUDIT_PIN,
    WBE_DOMAIN_BAR_ORCID_CT_AUDIT_PIN,
    WBE_DOMAIN_BAR_ORCID_LDA_AUDIT_PIN,
    WBE_3BA_CAREER_ORG_CT_AUDIT_PIN,
    WBE_3BA_CAREER_ORG_LDA_AUDIT_PIN,
    WBE_HMAC_REPEAT_DEDUPE_AUDIT_PIN,
    WBE_CONTACT_HMAC_CT_STRATUM,
    WBE_DOMAIN_BAR_ORCID_CT_STRATUM,
    WBE_DOMAIN_BAR_ORCID_LDA_STRATUM,
    WBE_3BA_CAREER_ORG_CT_STRATUM,
    WBE_3BA_CAREER_ORG_LDA_STRATUM,
    WBE_HMAC_REPEAT_DEDUPE_STRATUM,
    WAPM_LINK_EXISTING_BIO_AUDIT_PIN,
    WAPM_LINK_EXISTING_LDA_AUDIT_PIN,
    WAPM_LINK_EXISTING_NOM_AUDIT_PIN,
    WAPM_LINK_EXISTING_CT_AUDIT_PIN,
    WAPM_DEDUPE_CT_AUDIT_PIN,
    WAPM_LINK_EXISTING_BIO_STRATUM,
    WAPM_LINK_EXISTING_LDA_STRATUM,
    WAPM_LINK_EXISTING_NOM_STRATUM,
    WAPM_LINK_EXISTING_CT_STRATUM,
    WAPM_DEDUPE_CT_STRATUM,
    WCR_LINK_BIO_AUDIT_PIN,
    WCR_LINK_CL_AUDIT_PIN,
    WCR_LINK_FEC_AUDIT_PIN,
    WCR_LINK_LDA_AUDIT_PIN,
    WCR_LINK_NOM_AUDIT_PIN,
    WCR_LINK_CT_AUDIT_PIN,
    WCR_MERGE_CT_AUDIT_PIN,
    WCR_MERGE_FEC_AUDIT_PIN,
    WCR_MERGE_LDA_AUDIT_PIN,
    WCR_MERGE_NOM_AUDIT_PIN,
    WCR_MERGE_LDA_NOM_AUDIT_PIN,
    WCR_DEDUPE_CT_AUDIT_PIN,
    WCR_LINK_BIO_STRATUM,
    WCR_LINK_CL_STRATUM,
    WCR_LINK_FEC_STRATUM,
    WCR_LINK_LDA_STRATUM,
    WCR_LINK_NOM_STRATUM,
    WCR_LINK_CT_STRATUM,
    WCR_MERGE_CT_STRATUM,
    WCR_MERGE_FEC_STRATUM,
    WCR_MERGE_LDA_STRATUM,
    WCR_MERGE_NOM_STRATUM,
    WCR_MERGE_LDA_NOM_STRATUM,
    WCR_DEDUPE_CT_STRATUM,
    WFC_MERGE_BIO_BIO_CT_AUDIT_PIN,
    WFC_LINK_BIO_CT_AUDIT_PIN,
    WFC_MERGE_EXT_CL_CT_AUDIT_PIN,
    WFC_MERGE_CTX_CT_CT_AUDIT_PIN,
    WFC_DEDUPE_CT_CT_AUDIT_PIN,
    WFC_LINK_CT_CT_AUDIT_PIN,
    WFC_MERGE_RARE_CT_CT_AUDIT_PIN,
    WFC_MERGE_EXT_CT_FEC_AUDIT_PIN,
    WFC_MERGE_EXT_CT_FJC_AUDIT_PIN,
    WFC_LINK_CT_FJC_AUDIT_PIN,
    WFC_MERGE_CTX_CT_LDA_AUDIT_PIN,
    WFC_MERGE_EXT_CT_LDA_AUDIT_PIN,
    WFC_LINK_CT_LDA_AUDIT_PIN,
    WFC_MERGE_RARE_CT_LDA_AUDIT_PIN,
    WFC_MERGE_EXT_CT_NOM_AUDIT_PIN,
    WFC_LINK_CT_NOM_AUDIT_PIN,
    WFC_MERGE_EXT_FJC_LDA_AUDIT_PIN,
    WFC_MERGE_CTX_LDA_LDA_AUDIT_PIN,
    WFC_MERGE_RARE_LDA_LDA_AUDIT_PIN,
    WFC_MERGE_EXT_LDA_NOM_AUDIT_PIN,
    WFC_MERGE_BIO_BIO_CT_STRATUM,
    WFC_LINK_BIO_CT_STRATUM,
    WFC_MERGE_EXT_CL_CT_STRATUM,
    WFC_MERGE_CTX_CT_CT_STRATUM,
    WFC_DEDUPE_CT_CT_STRATUM,
    WFC_LINK_CT_CT_STRATUM,
    WFC_MERGE_RARE_CT_CT_STRATUM,
    WFC_MERGE_EXT_CT_FEC_STRATUM,
    WFC_MERGE_EXT_CT_FJC_STRATUM,
    WFC_LINK_CT_FJC_STRATUM,
    WFC_MERGE_CTX_CT_LDA_STRATUM,
    WFC_MERGE_EXT_CT_LDA_STRATUM,
    WFC_LINK_CT_LDA_STRATUM,
    WFC_MERGE_RARE_CT_LDA_STRATUM,
    WFC_MERGE_EXT_CT_NOM_STRATUM,
    WFC_LINK_CT_NOM_STRATUM,
    WFC_MERGE_EXT_FJC_LDA_STRATUM,
    WFC_MERGE_CTX_LDA_LDA_STRATUM,
    WFC_MERGE_RARE_LDA_LDA_STRATUM,
    WFC_MERGE_EXT_LDA_NOM_STRATUM,
    WOC_MERGE_BIO_CT_AUDIT_PIN,
    WOC_MERGE_CTX_CT_CT_AUDIT_PIN,
    WOC_MERGE_CAB_CT_FJC_AUDIT_PIN,
    WOC_MERGE_CAB_CT_LDA_AUDIT_PIN,
    WOC_MERGE_CTX_CT_LDA_AUDIT_PIN,
    WOC_MERGE_CAB_CT_NOM_AUDIT_PIN,
    WOC_MERGE_BIO_CT_STRATUM,
    WOC_MERGE_CTX_CT_CT_STRATUM,
    WOC_MERGE_CAB_CT_FJC_STRATUM,
    WOC_MERGE_CAB_CT_LDA_STRATUM,
    WOC_MERGE_CTX_CT_LDA_STRATUM,
    WOC_MERGE_CAB_CT_NOM_STRATUM,
    person_merge_bearing_counts,
    pooled_lower,
    precision_gate,
)
from spicyentities.witnesses import landed_witnesses

from _artifacts import require_ledger_shards, require_phase2_bundles


def _release_judgements() -> list[dict]:
    """Build the release's linked/entity-judgements rows for people (seed fixtures + landing + witnesses + Wave 3)."""
    pins = load_pins()
    ledger = load_ledger()
    landing = landed(ledger, pins)
    witnesses = landed_witnesses(pins, ledger=ledger)
    wave3 = _apply_wave3_overlay([*landing.specs, *witnesses.specs], landing, witnesses, ledger, pins)
    return _seed_judgements() + [
        _judgement(j["kind"], j["left"], j["right"], j["judgement"], j["grade"], created_at=j["created_at"],
                   retracted_at=j.get("retracted_at"), actor=j["actor"], method=j["method"],
                   rationale=j["rationale"], audience=j["audience"])
        for j in (*landing.judgements, *witnesses.judgements, *wave3.extra_judgements)
    ]


def test_the_precision_gate_recomputes_the_pinned_bound_and_refuses_below_99() -> None:
    require_phase2_bundles(
        ESTIMATE_PIN, WITNESS_AUDIT_PIN, VOTEVIEW_R2_DIFF_PIN,
        CL_FJC_BRIDGE_PIN, SCDB_SCOTUS_BRIDGE_PIN, WITNESS_V2_AUDIT_PIN,
        NOM_INTRA_AUDIT_PIN, NOM_FJC_AUDIT_PIN, NOM_BIO_AUDIT_PIN, NOM_NON_A3_AUDIT_PIN,
        LDA_CORROB_AUDIT_PIN, LDA_MIDNAME_AUDIT_PIN, LDA_BIO_MOC_AUDIT_PIN,
        CT_OFFICIALS_BIO_AUDIT_PIN, CT_OFFICIALS_FJC_AUDIT_PIN, CT_OFFICIALS_NOM_AUDIT_PIN,
        FEC_DEDUPE_AUDIT_PIN, FEC_SPINE_LINK_AUDIT_PIN,
        WL2_BIOGUIDE_RECOVERY_AUDIT_PIN, WL2_FORMER_MOC_AUDIT_PIN, WL2_NOMINEE_POSITION_AUDIT_PIN,
        WL2_COURTLISTENER_AUDIT_PIN, WL2_LDA_AUDIT_PIN, WL2_FEC_CANDIDATE_AUDIT_PIN,
        WPM_OFFICIAL_DEDUPE_AUDIT_PIN, WPM_REPEAT_DEDUPE_AUDIT_PIN,
        WBE_CONTACT_HMAC_CT_AUDIT_PIN, WBE_DOMAIN_BAR_ORCID_CT_AUDIT_PIN,
        WBE_DOMAIN_BAR_ORCID_LDA_AUDIT_PIN, WBE_3BA_CAREER_ORG_CT_AUDIT_PIN,
        WBE_3BA_CAREER_ORG_LDA_AUDIT_PIN, WBE_HMAC_REPEAT_DEDUPE_AUDIT_PIN,
        WAPM_LINK_EXISTING_BIO_AUDIT_PIN, WAPM_LINK_EXISTING_LDA_AUDIT_PIN,
        WAPM_LINK_EXISTING_NOM_AUDIT_PIN, WAPM_LINK_EXISTING_CT_AUDIT_PIN,
        WAPM_DEDUPE_CT_AUDIT_PIN,
        WCR_LINK_BIO_AUDIT_PIN, WCR_LINK_CL_AUDIT_PIN, WCR_LINK_FEC_AUDIT_PIN,
        WCR_LINK_LDA_AUDIT_PIN, WCR_LINK_NOM_AUDIT_PIN, WCR_LINK_CT_AUDIT_PIN,
        WCR_MERGE_CT_AUDIT_PIN, WCR_MERGE_FEC_AUDIT_PIN, WCR_MERGE_LDA_AUDIT_PIN,
        WCR_MERGE_NOM_AUDIT_PIN, WCR_MERGE_LDA_NOM_AUDIT_PIN, WCR_DEDUPE_CT_AUDIT_PIN,
        WFC_MERGE_BIO_BIO_CT_AUDIT_PIN, WFC_LINK_BIO_CT_AUDIT_PIN, WFC_MERGE_EXT_CL_CT_AUDIT_PIN,
        WFC_MERGE_CTX_CT_CT_AUDIT_PIN, WFC_DEDUPE_CT_CT_AUDIT_PIN, WFC_LINK_CT_CT_AUDIT_PIN,
        WFC_MERGE_RARE_CT_CT_AUDIT_PIN, WFC_MERGE_EXT_CT_FEC_AUDIT_PIN, WFC_MERGE_EXT_CT_FJC_AUDIT_PIN,
        WFC_LINK_CT_FJC_AUDIT_PIN, WFC_MERGE_CTX_CT_LDA_AUDIT_PIN, WFC_MERGE_EXT_CT_LDA_AUDIT_PIN,
        WFC_LINK_CT_LDA_AUDIT_PIN, WFC_MERGE_RARE_CT_LDA_AUDIT_PIN, WFC_MERGE_EXT_CT_NOM_AUDIT_PIN,
        WFC_LINK_CT_NOM_AUDIT_PIN, WFC_MERGE_EXT_FJC_LDA_AUDIT_PIN, WFC_MERGE_CTX_LDA_LDA_AUDIT_PIN,
        WFC_MERGE_RARE_LDA_LDA_AUDIT_PIN, WFC_MERGE_EXT_LDA_NOM_AUDIT_PIN,
        WOC_MERGE_BIO_CT_AUDIT_PIN, WOC_MERGE_CTX_CT_CT_AUDIT_PIN, WOC_MERGE_CAB_CT_FJC_AUDIT_PIN,
        WOC_MERGE_CAB_CT_LDA_AUDIT_PIN, WOC_MERGE_CTX_CT_LDA_AUDIT_PIN, WOC_MERGE_CAB_CT_NOM_AUDIT_PIN,
        "est-labels-a", "est-labels-b",
    )
    result = precision_gate()
    assert result["base_one_sided_lower"] == pytest.approx(0.9919561245342268, abs=1e-12)
    assert result["n"] == 7844
    assert result["n_eff"] == pytest.approx(1194.271015636397, abs=1e-12)
    assert result["one_sided_lower"] == pytest.approx(0.9974947243147214, abs=1e-12)
    assert result["one_sided_lower"] >= THRESHOLD and "report-only" in result["description"]
    assert result["covered_strata"][WITNESS_STRATUM] == {"N_h": 3370, "n": 20, "successes": 20, "census": False}
    assert result["covered_strata"][VOTEVIEW_R2_STRATUM] == {"N_h": 1, "n": 1, "successes": 1, "census": True}
    assert result["covered_strata"][CL_FJC_STRATUM] == {"N_h": 3710, "n": 3710, "successes": 3710, "census": True}
    assert result["covered_strata"][SCDB_SCOTUS_STRATUM] == {"N_h": 117, "n": 117, "successes": 117, "census": True}
    assert result["covered_strata"][WITNESS_V2_STRATUM] == {"N_h": 522, "n": 50, "successes": 50, "census": False}
    assert result["covered_strata"][NOM_INTRA_STRATUM] == {"N_h": 3126, "n": 30, "successes": 30, "census": False}
    assert result["covered_strata"][NOM_FJC_STRATUM] == {"N_h": 1453, "n": 15, "successes": 15, "census": False}
    assert result["covered_strata"][NOM_BIO_STRATUM] == {"N_h": 219, "n": 15, "successes": 15, "census": False}
    assert result["covered_strata"][NOM_NON_A3_STRATUM] == {"N_h": 78, "n": 78, "successes": 78, "census": True}
    assert result["covered_strata"][LDA_CORROB_STRATUM] == {"N_h": 7909, "n": 62, "successes": 62, "census": False}
    assert result["covered_strata"][LDA_MIDNAME_STRATUM] == {"N_h": 1622, "n": 18, "successes": 18, "census": False}
    assert result["covered_strata"][LDA_BIO_MOC_STRATUM] == {"N_h": 474, "n": 15, "successes": 15, "census": False}
    assert result["covered_strata"][CT_OFFICIALS_BIO_STRATUM] == {"N_h": 7907, "n": 63, "successes": 63, "census": False}
    assert result["covered_strata"][CT_OFFICIALS_FJC_STRATUM] == {"N_h": 369, "n": 15, "successes": 15, "census": False}
    assert result["covered_strata"][CT_OFFICIALS_NOM_STRATUM] == {"N_h": 9242, "n": 68, "successes": 68, "census": False}
    assert result["covered_strata"][FEC_DEDUPE_STRATUM] == {"N_h": 2730, "n": 100, "successes": 100, "census": False}
    assert result["covered_strata"][FEC_SPINE_LINK_STRATUM] == {"N_h": 37, "n": 37, "successes": 37, "census": True}
    assert result["covered_strata"][WL2_BIOGUIDE_RECOVERY_STRATUM] == {"N_h": 91, "n": 91, "successes": 91, "census": True}
    assert result["covered_strata"][WL2_FORMER_MOC_STRATUM] == {"N_h": 257, "n": 50, "successes": 50, "census": False}
    assert result["covered_strata"][WL2_NOMINEE_POSITION_STRATUM] == {"N_h": 1744, "n": 30, "successes": 30, "census": False}
    assert result["covered_strata"][WL2_COURTLISTENER_STRATUM] == {"N_h": 52, "n": 52, "successes": 52, "census": True}
    assert result["covered_strata"][WL2_LDA_STRATUM] == {"N_h": 4494, "n": 60, "successes": 60, "census": False}
    assert result["covered_strata"][WL2_FEC_CANDIDATE_STRATUM] == {"N_h": 493, "n": 30, "successes": 30, "census": False}
    assert result["covered_strata"][WPM_OFFICIAL_DEDUPE_STRATUM] == {"N_h": 15064, "n": 75, "successes": 75, "census": False}
    assert result["covered_strata"][WPM_REPEAT_DEDUPE_STRATUM] == {"N_h": 17462, "n": 100, "successes": 100, "census": False}
    assert result["covered_strata"][WBE_CONTACT_HMAC_CT_STRATUM] == {"N_h": 36, "n": 36, "successes": 36, "census": True}
    assert result["covered_strata"][WBE_DOMAIN_BAR_ORCID_CT_STRATUM] == {"N_h": 26, "n": 26, "successes": 26, "census": True}
    assert result["covered_strata"][WBE_DOMAIN_BAR_ORCID_LDA_STRATUM] == {"N_h": 2, "n": 2, "successes": 2, "census": True}
    assert result["covered_strata"][WBE_3BA_CAREER_ORG_CT_STRATUM] == {"N_h": 26, "n": 26, "successes": 26, "census": True}
    assert result["covered_strata"][WBE_3BA_CAREER_ORG_LDA_STRATUM] == {"N_h": 2, "n": 2, "successes": 2, "census": True}
    assert result["covered_strata"][WBE_HMAC_REPEAT_DEDUPE_STRATUM] == {"N_h": 18, "n": 18, "successes": 18, "census": True}
    assert result["covered_strata"][WAPM_LINK_EXISTING_BIO_STRATUM] == {"N_h": 1, "n": 1, "successes": 1, "census": True}
    assert result["covered_strata"][WAPM_LINK_EXISTING_LDA_STRATUM] == {"N_h": 1, "n": 1, "successes": 1, "census": True}
    assert result["covered_strata"][WAPM_LINK_EXISTING_NOM_STRATUM] == {"N_h": 60, "n": 60, "successes": 60, "census": True}
    assert result["covered_strata"][WAPM_LINK_EXISTING_CT_STRATUM] == {"N_h": 715, "n": 100, "successes": 100, "census": False}
    assert result["covered_strata"][WAPM_DEDUPE_CT_STRATUM] == {"N_h": 597, "n": 100, "successes": 100, "census": False}
    assert result["covered_strata"][WCR_LINK_BIO_STRATUM] == {"N_h": 15, "n": 15, "successes": 15, "census": True}
    assert result["covered_strata"][WCR_LINK_CL_STRATUM] == {"N_h": 3, "n": 3, "successes": 3, "census": True}
    assert result["covered_strata"][WCR_LINK_FEC_STRATUM] == {"N_h": 2, "n": 2, "successes": 2, "census": True}
    assert result["covered_strata"][WCR_LINK_LDA_STRATUM] == {"N_h": 47, "n": 47, "successes": 47, "census": True}
    assert result["covered_strata"][WCR_LINK_NOM_STRATUM] == {"N_h": 35, "n": 35, "successes": 35, "census": True}
    assert result["covered_strata"][WCR_LINK_CT_STRATUM] == {"N_h": 238, "n": 100, "successes": 100, "census": False}
    assert result["covered_strata"][WCR_MERGE_CT_STRATUM] == {"N_h": 84, "n": 84, "successes": 84, "census": True}
    assert result["covered_strata"][WCR_MERGE_FEC_STRATUM] == {"N_h": 2, "n": 2, "successes": 2, "census": True}
    assert result["covered_strata"][WCR_MERGE_LDA_STRATUM] == {"N_h": 3, "n": 3, "successes": 3, "census": True}
    assert result["covered_strata"][WCR_MERGE_NOM_STRATUM] == {"N_h": 29, "n": 29, "successes": 29, "census": True}
    assert result["covered_strata"][WCR_MERGE_LDA_NOM_STRATUM] == {"N_h": 4, "n": 4, "successes": 4, "census": True}
    assert result["covered_strata"][WCR_DEDUPE_CT_STRATUM] == {"N_h": 135, "n": 100, "successes": 100, "census": False}
    assert result["covered_strata"][WFC_MERGE_BIO_BIO_CT_STRATUM] == {"N_h": 417, "n": 150, "successes": 150, "census": False}
    assert result["covered_strata"][WFC_LINK_BIO_CT_STRATUM] == {"N_h": 9, "n": 9, "successes": 9, "census": True}
    assert result["covered_strata"][WFC_MERGE_EXT_CL_CT_STRATUM] == {"N_h": 3, "n": 3, "successes": 3, "census": True}
    assert result["covered_strata"][WFC_MERGE_CTX_CT_CT_STRATUM] == {"N_h": 4141, "n": 150, "successes": 150, "census": False}
    assert result["covered_strata"][WFC_DEDUPE_CT_CT_STRATUM] == {"N_h": 1, "n": 1, "successes": 1, "census": True}
    assert result["covered_strata"][WFC_LINK_CT_CT_STRATUM] == {"N_h": 50, "n": 50, "successes": 50, "census": True}
    assert result["covered_strata"][WFC_MERGE_RARE_CT_CT_STRATUM] == {"N_h": 3043, "n": 150, "successes": 150, "census": False}
    assert result["covered_strata"][WFC_MERGE_EXT_CT_FEC_STRATUM] == {"N_h": 8, "n": 8, "successes": 8, "census": True}
    assert result["covered_strata"][WFC_MERGE_EXT_CT_FJC_STRATUM] == {"N_h": 62, "n": 62, "successes": 62, "census": True}
    assert result["covered_strata"][WFC_LINK_CT_FJC_STRATUM] == {"N_h": 5, "n": 5, "successes": 5, "census": True}
    assert result["covered_strata"][WFC_MERGE_CTX_CT_LDA_STRATUM] == {"N_h": 153, "n": 150, "successes": 150, "census": False}
    assert result["covered_strata"][WFC_MERGE_EXT_CT_LDA_STRATUM] == {"N_h": 107, "n": 107, "successes": 107, "census": True}
    assert result["covered_strata"][WFC_LINK_CT_LDA_STRATUM] == {"N_h": 6, "n": 6, "successes": 6, "census": True}
    assert result["covered_strata"][WFC_MERGE_RARE_CT_LDA_STRATUM] == {"N_h": 165, "n": 150, "successes": 150, "census": False}
    assert result["covered_strata"][WFC_MERGE_EXT_CT_NOM_STRATUM] == {"N_h": 2538, "n": 150, "successes": 150, "census": False}
    assert result["covered_strata"][WFC_LINK_CT_NOM_STRATUM] == {"N_h": 256, "n": 150, "successes": 150, "census": False}
    assert result["covered_strata"][WFC_MERGE_EXT_FJC_LDA_STRATUM] == {"N_h": 1, "n": 1, "successes": 1, "census": True}
    assert result["covered_strata"][WFC_MERGE_CTX_LDA_LDA_STRATUM] == {"N_h": 3, "n": 3, "successes": 3, "census": True}
    assert result["covered_strata"][WFC_MERGE_RARE_LDA_LDA_STRATUM] == {"N_h": 6, "n": 6, "successes": 6, "census": True}
    assert result["covered_strata"][WFC_MERGE_EXT_LDA_NOM_STRATUM] == {"N_h": 17, "n": 17, "successes": 17, "census": True}
    assert result["covered_strata"][WOC_MERGE_BIO_CT_STRATUM] == {"N_h": 12, "n": 12, "successes": 12, "census": True}
    assert result["covered_strata"][WOC_MERGE_CTX_CT_CT_STRATUM] == {"N_h": 543, "n": 150, "successes": 150, "census": False}
    assert result["covered_strata"][WOC_MERGE_CAB_CT_FJC_STRATUM] == {"N_h": 1, "n": 1, "successes": 1, "census": True}
    assert result["covered_strata"][WOC_MERGE_CAB_CT_LDA_STRATUM] == {"N_h": 35, "n": 35, "successes": 35, "census": True}
    assert result["covered_strata"][WOC_MERGE_CTX_CT_LDA_STRATUM] == {"N_h": 25, "n": 25, "successes": 25, "census": True}
    assert result["covered_strata"][WOC_MERGE_CAB_CT_NOM_STRATUM] == {"N_h": 124, "n": 124, "successes": 124, "census": True}
    # The witness stratum alone added to est-v3 (N=40,366, n=453) clears 0.99 honestly.
    estimate = json.loads(load_pins().bytes(ESTIMATE_PIN))
    strata = [{"N_h": s["N_h"], "census": s["census"], **s["primary"]}
              for s in estimate["binomial_inputs"]["per_stratum"] if s["class"] == "people_merge_bearing"]
    with_witness = pooled_lower([*strata, {"N_h": 3370, "census": False, "n": 20, "successes": 20}])
    assert with_witness["n"] == 453 and with_witness["n_eff"] == pytest.approx(382.9886869128548, abs=1e-12)
    assert with_witness["one_sided_lower"] == pytest.approx(0.9922085257981546, abs=1e-12)
    # The same method with one error in the biggest stratum falls below 0.99: the gate's arithmetic refuses it.
    biggest = max(strata, key=lambda s: s["N_h"])
    biggest["successes"] -= 1
    assert pooled_lower(strata)["one_sided_lower"] < THRESHOLD


def test_the_precision_gate_checks_actual_release_strata_including_witnesses_and_voteview_r2() -> None:
    """The gate reads the actual release's active positive merge-bearing person
    judgements, covers the automated and record-reviewed strata,
    exempts individual owner:adjudication E4 verdicts, and recomputes the lower bound over actual release counts."""
    require_phase2_bundles()
    require_ledger_shards()
    pins = load_pins()
    judgements = _release_judgements()
    result = precision_gate(pins, judgements=judgements)
    assert result["release_checked"] is True
    assert result["strata"] == 87
    assert result["release_strata"][WITNESS_STRATUM] == 3370
    assert result["release_strata"][VOTEVIEW_R2_STRATUM] == 1
    assert result["release_strata"][CL_FJC_STRATUM] == 3710
    assert result["release_strata"][SCDB_SCOTUS_STRATUM] == 117
    assert result["release_strata"][WITNESS_V2_STRATUM] == 522
    assert result["release_strata"][NOM_INTRA_STRATUM] == 3126
    assert result["release_strata"][NOM_FJC_STRATUM] == 1453
    assert result["release_strata"][NOM_BIO_STRATUM] == 219
    assert result["release_strata"][NOM_NON_A3_STRATUM] == 78
    assert result["release_strata"][LDA_ALIAS_STRATUM] == 34
    assert result["release_strata"][LDA_CORROB_STRATUM] == 7909
    assert result["release_strata"][LDA_MIDNAME_STRATUM] == 1622
    assert result["release_strata"][LDA_BIO_MOC_STRATUM] == 474
    assert result["release_strata"][CT_OFFICIALS_BIO_STRATUM] == 7907
    assert result["release_strata"][CT_OFFICIALS_FJC_STRATUM] == 369
    assert result["release_strata"][CT_OFFICIALS_NOM_STRATUM] == 9242
    assert result["release_strata"][FEC_DEDUPE_STRATUM] == 2730
    assert result["release_strata"][FEC_SPINE_LINK_STRATUM] == 37
    assert result["release_strata"][WL2_BIOGUIDE_RECOVERY_STRATUM] == 91
    assert result["release_strata"][WL2_FORMER_MOC_STRATUM] == 257
    assert result["release_strata"][WL2_NOMINEE_POSITION_STRATUM] == 1744
    assert result["release_strata"][WL2_COURTLISTENER_STRATUM] == 52
    assert result["release_strata"][WL2_LDA_STRATUM] == 4494
    assert result["release_strata"][WL2_FEC_CANDIDATE_STRATUM] == 493
    assert result["release_strata"][WPM_OFFICIAL_DEDUPE_STRATUM] == 15064
    assert result["release_strata"][WPM_REPEAT_DEDUPE_STRATUM] == 17462
    assert result["release_strata"][WBE_CONTACT_HMAC_CT_STRATUM] == 36
    assert result["release_strata"][WBE_DOMAIN_BAR_ORCID_CT_STRATUM] == 26
    assert result["release_strata"][WBE_DOMAIN_BAR_ORCID_LDA_STRATUM] == 2
    assert result["release_strata"][WBE_3BA_CAREER_ORG_CT_STRATUM] == 26
    assert result["release_strata"][WBE_3BA_CAREER_ORG_LDA_STRATUM] == 2
    assert result["release_strata"][WBE_HMAC_REPEAT_DEDUPE_STRATUM] == 18
    assert result["release_strata"][WAPM_LINK_EXISTING_BIO_STRATUM] == 1
    assert result["release_strata"][WAPM_LINK_EXISTING_LDA_STRATUM] == 1
    assert result["release_strata"][WAPM_LINK_EXISTING_NOM_STRATUM] == 60
    assert result["release_strata"][WAPM_LINK_EXISTING_CT_STRATUM] == 715
    assert result["release_strata"][WAPM_DEDUPE_CT_STRATUM] == 597
    assert result["release_strata"][WCR_LINK_BIO_STRATUM] == 15
    assert result["release_strata"][WCR_LINK_CL_STRATUM] == 3
    assert result["release_strata"][WCR_LINK_FEC_STRATUM] == 2
    assert result["release_strata"][WCR_LINK_LDA_STRATUM] == 47
    assert result["release_strata"][WCR_LINK_NOM_STRATUM] == 35
    assert result["release_strata"][WCR_LINK_CT_STRATUM] == 238
    assert result["release_strata"][WCR_MERGE_CT_STRATUM] == 84
    assert result["release_strata"][WCR_MERGE_FEC_STRATUM] == 2
    assert result["release_strata"][WCR_MERGE_LDA_STRATUM] == 3
    assert result["release_strata"][WCR_MERGE_NOM_STRATUM] == 29
    assert result["release_strata"][WCR_MERGE_LDA_NOM_STRATUM] == 4
    assert result["release_strata"][WCR_DEDUPE_CT_STRATUM] == 135
    assert result["release_strata"][WFC_MERGE_BIO_BIO_CT_STRATUM] == 417
    assert result["release_strata"][WFC_LINK_BIO_CT_STRATUM] == 9
    assert result["release_strata"][WFC_MERGE_EXT_CL_CT_STRATUM] == 3
    assert result["release_strata"][WFC_MERGE_CTX_CT_CT_STRATUM] == 4141
    assert result["release_strata"][WFC_DEDUPE_CT_CT_STRATUM] == 1
    assert result["release_strata"][WFC_LINK_CT_CT_STRATUM] == 50
    assert result["release_strata"][WFC_MERGE_RARE_CT_CT_STRATUM] == 3043
    assert result["release_strata"][WFC_MERGE_EXT_CT_FEC_STRATUM] == 8
    assert result["release_strata"][WFC_MERGE_EXT_CT_FJC_STRATUM] == 62
    assert result["release_strata"][WFC_LINK_CT_FJC_STRATUM] == 5
    assert result["release_strata"][WFC_MERGE_CTX_CT_LDA_STRATUM] == 153
    assert result["release_strata"][WFC_MERGE_EXT_CT_LDA_STRATUM] == 107
    assert result["release_strata"][WFC_LINK_CT_LDA_STRATUM] == 6
    assert result["release_strata"][WFC_MERGE_RARE_CT_LDA_STRATUM] == 165
    assert result["release_strata"][WFC_MERGE_EXT_CT_NOM_STRATUM] == 2538
    assert result["release_strata"][WFC_LINK_CT_NOM_STRATUM] == 256
    assert result["release_strata"][WFC_MERGE_EXT_FJC_LDA_STRATUM] == 1
    assert result["release_strata"][WFC_MERGE_CTX_LDA_LDA_STRATUM] == 3
    assert result["release_strata"][WFC_MERGE_RARE_LDA_LDA_STRATUM] == 6
    assert result["release_strata"][WFC_MERGE_EXT_LDA_NOM_STRATUM] == 17
    assert result["release_strata"][WOC_MERGE_BIO_CT_STRATUM] == 12
    assert result["release_strata"][WOC_MERGE_CTX_CT_CT_STRATUM] == 543
    assert result["release_strata"][WOC_MERGE_CAB_CT_FJC_STRATUM] == 1
    assert result["release_strata"][WOC_MERGE_CAB_CT_LDA_STRATUM] == 35
    assert result["release_strata"][WOC_MERGE_CTX_CT_LDA_STRATUM] == 25
    assert result["release_strata"][WOC_MERGE_CAB_CT_NOM_STRATUM] == 124
    assert result["release_strata"]["person:bioguide~ct_witness_appearance@witness-record-review@v1"] == 1
    assert result["release_strata"]["person:ct_witness_appearance~ct_witness_appearance@witness-record-review@v1"] == 3
    assert result["release_rows"] == 133_387  # v42 plus independently reviewed LDA links
    assert result["n"] == 7844 and result["one_sided_lower"] >= THRESHOLD
    # Individual owner:adjudication verdicts (Heffernan, Bartlett) are not gated strata; rule ratifications ARE.
    counts = person_merge_bearing_counts(judgements)
    assert not any("owner-adjudication@" in s for s in counts)
    assert counts[WITNESS_STRATUM] == 3370
    assert counts[WITNESS_V2_STRATUM] == 522


def test_the_precision_gate_refuses_uncovered_merge_bearing_strata() -> None:
    """ss-i77f: planting any uncovered merge-bearing person stratum — an unestimated system pair, a rogue method on
    an attribute pair, or an unaudited owner:rule-ratification rule — causes precision_gate to refuse."""
    require_phase2_bundles()
    require_ledger_shards()
    pins = load_pins()
    base = _release_judgements()
    at = datetime(2026, 12, 6, 12, 0, tzinfo=UTC)

    # 1. Unestimated merge-bearing system pair / method (100 synthetic rows).
    unestimated = [*base, *(
        _judgement("person", ("bioguide", f"Z{i:06d}"), ("sec_person", f"{i:010d}"), "positive", "E5",
                   created_at=at, actor="reconciler:synthetic", method="unestimated-matcher@1")
        for i in range(100)
    )]
    with pytest.raises(ValueError, match=r"person:bioguide~sec_person@unestimated-matcher@1 \(100 rows\)"):
        precision_gate(pins, judgements=unestimated)

    # 2. Rogue method on an attribute pair (fail-closed: attribute exclusion only covers estimated attribute methods).
    rogue_attr = [*base, _judgement("person", ("ballotpedia", "Test Person"), ("bioguide", "Z000001"), "positive",
                                    "E5", created_at=at, actor="reconciler:rogue", method="rogue-matcher@1")]
    with pytest.raises(ValueError, match=r"person:ballotpedia~bioguide@rogue-matcher@1 \(1 rows\)"):
        precision_gate(pins, judgements=rogue_attr)

    # 3. Unaudited rule ratification (owner:rule-ratification@... is NOT exempted like individual owner:adjudication).
    unaudited_rule = [*base, _judgement("person", ("ct_witness_appearance", "0" * 16), ("lda_lobbyist", "9999999"),
                                        "positive", "E5", created_at=at, actor="owner:rule-ratification@2026-12-09",
                                        method="spicy-regs-person-identity-review@3")]
    with pytest.raises(ValueError, match=r"person:ct_witness_appearance~lda_lobbyist@spicy-regs-person-identity-review@3 \(1 rows\)"):
        precision_gate(pins, judgements=unaudited_rule)


def test_the_precision_gate_refuses_stratum_count_drift_beyond_audited_frame() -> None:
    """ss-i77f: if a covered stratum grows past its audited frame N_h (e.g. witness links 3,370 -> 3,371 or Voteview R2
    1 -> 2) without re-estimation, precision_gate refuses."""
    require_phase2_bundles()
    require_ledger_shards()
    pins = load_pins()
    base = _release_judgements()
    at = datetime(2026, 12, 6, 12, 0, tzinfo=UTC)

    extra_witness = [*base, _judgement("person", ("ct_witness_appearance", "f" * 16), ("lda_lobbyist", "9999999"),
                                       "positive", "E5", created_at=at, actor="owner:rule-ratification@2026-12-05",
                                       method="spicy-regs-person-identity-review@1")]
    with pytest.raises(ValueError, match=r"grew beyond the audited frame:.*release 3371 > audited N_h 3370"):
        precision_gate(pins, judgements=extra_witness)

    extra_voteview = [*base, _judgement("person", ("bioguide", "Z000001"), ("icpsr", "99999"), "positive", "E4",
                                        created_at=at, actor="reconciler:ss-kssi", method="voteview@2026-12-06")]
    with pytest.raises(ValueError, match=r"grew beyond the audited frame:.*release 2 > audited N_h 1"):
        precision_gate(pins, judgements=extra_voteview)


def test_the_precision_gate_refuses_labels_or_audit_pins_that_disagree() -> None:
    require_phase2_bundles(
        ESTIMATE_PIN, WITNESS_AUDIT_PIN, VOTEVIEW_R2_DIFF_PIN,
        CL_FJC_BRIDGE_PIN, SCDB_SCOTUS_BRIDGE_PIN, WITNESS_V2_AUDIT_PIN,
        "est-labels-a", "est-labels-b",
    )
    pins = load_pins()

    class Swapped:
        def __init__(self, overrides: dict[str, bytes]) -> None:
            self.overrides = overrides

        def __contains__(self, name: str) -> bool:
            return name in pins

        def __getitem__(self, name: str):  # noqa: ANN204
            return pins[name]

        def bytes(self, name: str) -> bytes:
            return self.overrides.get(name, pins.bytes(name))

    estimate = json.loads(pins.bytes(ESTIMATE_PIN))
    estimate["inputs"]["labels_A"]["sha256"] = "0" * 64
    with pytest.raises(ValueError, match="is not the pinned est-labels-a"):
        precision_gate(Swapped({ESTIMATE_PIN: json.dumps(estimate).encode()}))  # type: ignore[arg-type]

    with pytest.raises(ValueError, match=f"pinned {WITNESS_AUDIT_PIN} does not record"):
        precision_gate(Swapped({WITNESS_AUDIT_PIN: b"tampered audit"}))  # type: ignore[arg-type]

    diff = json.loads(pins.bytes(VOTEVIEW_R2_DIFF_PIN))
    diff["identity_field_changes_count"] = 1
    with pytest.raises(ValueError, match=f"pinned {VOTEVIEW_R2_DIFF_PIN} does not match"):
        precision_gate(Swapped({VOTEVIEW_R2_DIFF_PIN: json.dumps(diff).encode()}))  # type: ignore[arg-type]


def test_post_estimate_audit_registry_folds_new_strata_and_rejects_digest_mismatch() -> None:
    """ss-oiux Pillar 2: generalized digest-pinned post-estimate audit registry folds new strata into pooled_lower()
    and refuses any mismatched SHA-256 or tampered JSON audit payload."""
    from hashlib import sha256
    from types import SimpleNamespace

    from spicyentities.precision import (
        POST_ESTIMATE_AUDIT_REGISTRY,
        PostEstimateAuditEntry,
        make_json_audit_validator,
    )

    require_phase2_bundles(
        ESTIMATE_PIN, WITNESS_AUDIT_PIN, VOTEVIEW_R2_DIFF_PIN,
        CL_FJC_BRIDGE_PIN, SCDB_SCOTUS_BRIDGE_PIN, WITNESS_V2_AUDIT_PIN,
        "est-labels-a", "est-labels-b",
    )
    pins = load_pins()

    new_stratum = "person:fec_candidate~lda_lobbyist@splink-person@v1"
    audit_payload = json.dumps({
        "stratum": new_stratum,
        "N_h": 4_000,
        "n": 40,
        "successes": 40,
        "errors": 0,
        "census": False,
    }).encode("utf-8")
    audit_sha = sha256(audit_payload).hexdigest()

    class AugmentedPins:
        def __init__(self, extra_bytes: dict[str, bytes], extra_sha: dict[str, str]) -> None:
            self._extra_bytes = extra_bytes
            self._extra_sha = extra_sha

        def __contains__(self, name: str) -> bool:
            return name in self._extra_bytes or name in pins

        def __getitem__(self, name: str):  # noqa: ANN204
            if name in self._extra_sha:
                return SimpleNamespace(sha256=self._extra_sha[name])
            return pins[name]

        def bytes(self, name: str) -> bytes:
            if name in self._extra_bytes:
                return self._extra_bytes[name]
            return pins.bytes(name)

    entry = PostEstimateAuditEntry(
        stratum=new_stratum,
        evidence_pin="wave2-lobbyist-audit",
        N_h=4_000,
        n=40,
        successes=40,
        census=False,
        expected_sha256=audit_sha,
        validator=make_json_audit_validator(stratum=new_stratum, N_h=4_000, n=40, successes=40),
    )
    extended_registry = (*POST_ESTIMATE_AUDIT_REGISTRY, entry)
    aug_pins = AugmentedPins({"wave2-lobbyist-audit": audit_payload}, {"wave2-lobbyist-audit": audit_sha})

    res = precision_gate(aug_pins, post_estimate_registry=extended_registry)  # type: ignore[arg-type]
    assert res["n"] == 7844 + 40
    assert res["one_sided_lower"] >= THRESHOLD
    assert res["covered_strata"][new_stratum] == {"N_h": 4_000, "n": 40, "successes": 40, "census": False}
    assert res["audit_pins"]["wave2-lobbyist-audit"] == audit_sha

    # Mismatched raw bytes (tampered artifact) refuses with digest mismatch.
    tampered = AugmentedPins({"wave2-lobbyist-audit": b'{"tampered": true}'}, {"wave2-lobbyist-audit": audit_sha})
    with pytest.raises(ValueError, match="digest mismatch"):
        precision_gate(tampered, post_estimate_registry=extended_registry)  # type: ignore[arg-type]

    # Mismatched pin manifest SHA-256 also refuses with digest mismatch.
    wrong_pin_sha = AugmentedPins({"wave2-lobbyist-audit": audit_payload}, {"wave2-lobbyist-audit": "f" * 64})
    with pytest.raises(ValueError, match="digest mismatch"):
        precision_gate(wrong_pin_sha, post_estimate_registry=extended_registry)  # type: ignore[arg-type]


def test_plan_stratum_sample_size_reproduces_kish_neff_cliff_and_plans_budgets() -> None:
    """ss-oiux Pillar 2: Kish n_eff cliff demonstration and exact minimum blind-audit sample size planning."""
    from spicyentities.precision import ProposedStratum, plan_stratum_sample_size, simulate_pooled_lower

    require_phase2_bundles(
        ESTIMATE_PIN, WITNESS_AUDIT_PIN, VOTEVIEW_R2_DIFF_PIN,
        CL_FJC_BRIDGE_PIN, SCDB_SCOTUS_BRIDGE_PIN, WITNESS_V2_AUDIT_PIN,
        "est-labels-a", "est-labels-b",
    )
    baseline_gate = precision_gate()
    baseline = list(baseline_gate["covered_strata"].values())

    # Reproduce exact baseline pooled_lower() via simulate_pooled_lower().
    base_sim = simulate_pooled_lower(baseline)
    assert base_sim["n_eff"] == pytest.approx(1194.271015636397, abs=1e-12)
    assert base_sim["one_sided_lower"] == pytest.approx(0.9974947243147214, abs=1e-12)
    assert base_sim["clears_threshold"] is True

    # Kish n_eff cliff: adding a large new stratum N_h = 51,755 with 0 errors fails at n_h=20 and n_h=26!
    sim_20 = simulate_pooled_lower(baseline, [("wave3-large", 51_755, 0, 20)])
    sim_26 = simulate_pooled_lower(baseline, [("wave3-large", 51_755, 0, 26)])
    assert sim_20["clears_threshold"] is False and sim_20["one_sided_lower"] < THRESHOLD
    assert sim_26["clears_threshold"] is False and sim_26["one_sided_lower"] < THRESHOLD

    # Planner finds the exact minimum n_h clearing 0.99 (and confirms n_h - 1 fails!).
    plan_99 = plan_stratum_sample_size(baseline, ("wave3-large", 51_755, 0), target_lower=THRESHOLD)
    assert plan_99["feasible"] is True
    n_req = plan_99["n_h"]
    assert n_req == 27
    assert plan_99["n_eff"] == pytest.approx(300.5438638196075, abs=1e-6)
    assert plan_99["one_sided_lower"] >= THRESHOLD
    sim_below = simulate_pooled_lower(baseline, [("wave3-large", 51_755, 0, n_req - 1)])
    assert sim_below["one_sided_lower"] < THRESHOLD

    # Tolerating 1 error in the new stratum pushes the required sample well above 75 (and >=100 at 0.992 margin).
    plan_err1 = plan_stratum_sample_size(baseline, ("wave3-large", 51_755, 1), target_lower=THRESHOLD)
    assert plan_err1["feasible"] is True and plan_err1["n_h"] == 79
    assert plan_err1["one_sided_lower"] >= THRESHOLD
    plan_err1_992 = plan_stratum_sample_size(baseline, ("wave3-large", 51_755, 1), target_lower=0.992)
    assert plan_err1_992["feasible"] is True and plan_err1_992["n_h"] == 103
    assert plan_err1_992["one_sided_lower"] >= 0.992

    # Standalone (unpooled) stratum N_h = 51,755 at 0 errors requires n_h = 299 (classic 3/n rule of thumb).
    plan_solo = plan_stratum_sample_size([], ("wave3-large", 51_755, 0), target_lower=THRESHOLD)
    assert plan_solo["feasible"] is True and plan_solo["n_h"] == 299
    assert plan_solo["one_sided_lower"] >= THRESHOLD

    # Higher safety margin (0.992) requires strictly more blind-audit labels.
    plan_992 = plan_stratum_sample_size(
        baseline, ProposedStratum("wave3-large", 51_755, expected_errors=0), target_lower=0.992
    )
    assert plan_992["feasible"] is True and plan_992["n_h"] == 35 > n_req
    assert plan_992["one_sided_lower"] >= 0.992

    # Multi-stratum Kish-optimal planning across two new strata (unambiguous vs ambiguous).
    multi = plan_stratum_sample_size(
        baseline,
        [
            ProposedStratum("high_unambiguous", 35_000, expected_errors=0),
            ProposedStratum("high_ambiguous", 16_755, expected_errors=0),
        ],
        target_lower=THRESHOLD,
    )
    assert multi["feasible"] is True
    assert multi["one_sided_lower"] >= THRESHOLD
    by_id = {row["stratum_id"]: row for row in multi["per_stratum"]}
    assert by_id["high_unambiguous"]["n_h"] > by_id["high_ambiguous"]["n_h"]

    # Budget cap too small returns feasible=False cleanly.
    capped = plan_stratum_sample_size(baseline, ("wave3-large", 51_755, 0), target_lower=THRESHOLD, max_n=25)
    assert capped["feasible"] is False and capped["required_n"] is None and capped["one_sided_lower"] < THRESHOLD


def test_precision_planner_validation_monotonicity_and_unconditional_digest_checks() -> None:
    """Blind review regressions (P0 #6, P1 #1, P1 #8, P2): strict int/bool validation, infeasible bounds,
    monotone multi-stratum divisor allocator + total max_n cap, and unconditional SHA-256 check."""
    from types import SimpleNamespace

    from spicyentities.precision import (
        PostEstimateAuditEntry,
        ProposedStratum,
        _allocate_budget,
        _post_estimate_strata,
        make_json_audit_validator,
        plan_stratum_sample_size,
    )

    base = [{"N_h": 10_000, "census": False, "n": 400, "successes": 400}]

    # P0 #6: Reject bool/float silently truncating expected_errors / N_h / n_h / max_n, and invalid max_n <= 0.
    with pytest.raises(TypeError, match="expected_errors"):
        plan_stratum_sample_size(base, ("s", 5000, 0.005))  # type: ignore[arg-type]
    with pytest.raises(TypeError, match="expected_errors"):
        ProposedStratum("s", 5000, expected_errors=True)  # type: ignore[arg-type]
    with pytest.raises(TypeError, match="max_n"):
        plan_stratum_sample_size(base, ("s", 5000, 0), max_n=True)  # type: ignore[arg-type]
    with pytest.raises(TypeError, match="max_n"):
        plan_stratum_sample_size(base, ("s", 5000, 0), max_n=10.5)  # type: ignore[arg-type]
    with pytest.raises(ValueError, match="max_n must be >= 1"):
        plan_stratum_sample_size(base, ("s", 5000, 0), max_n=0)
    with pytest.raises(ValueError, match="max_n must be >= 1"):
        plan_stratum_sample_size(base, ("s", 5000, 0), max_n=-3)
    with pytest.raises(ValueError, match="expected_errors=11 must be in"):
        ProposedStratum("s", 10, expected_errors=11)

    # P0 #6: max_n < expected_errors or infeasible fixed stratum returns feasible=False, required_n=None.
    infeas_cap = plan_stratum_sample_size(base, ("s", 5000, 5), max_n=3)
    assert infeas_cap["feasible"] is False and infeas_cap["required_n"] is None and infeas_cap["n_h"] is None
    infeas_fixed = plan_stratum_sample_size(
        base, ProposedStratum("fixed", 50_000, expected_errors=2, n_h=20), target_lower=0.99
    )
    assert infeas_fixed["feasible"] is False and infeas_fixed["required_n"] is None and infeas_fixed["n_h"] is None

    # P1 #1: Multi-stratum allocator is strictly componentwise monotone (no Alabama paradox) across budgets.
    specs = [ProposedStratum("a", 100), ProposedStratum("b", 100), ProposedStratum("c", 14)]
    lows = [1, 1, 1]
    highs = [100, 100, 14]
    prev = _allocate_budget(specs, lows, highs, 3)
    for b in range(4, 120):
        cur = _allocate_budget(specs, lows, highs, b)
        assert sum(cur) == b
        assert all(cur[i] >= prev[i] for i in range(len(specs))), f"non-monotone at B={b}: {prev} -> {cur}"
        prev = cur

    # P1 #1: Multi-stratum max_n caps TOTAL incremental budget across all unsized strata.
    capped_multi = plan_stratum_sample_size(
        base,
        [ProposedStratum("s1", 30_000, 0), ProposedStratum("s2", 30_000, 0)],
        target_lower=0.99,
        max_n=80,
    )
    assert capped_multi["feasible"] is False
    assert sum(row["n_h"] for row in capped_multi["per_stratum"]) <= 80

    # P1 #8: Invalid 64-hex expected_sha256 rejected; missing required pin raises ValueError (not KeyError);
    # unconditional SHA-256 verification refuses mismatched pin digest even when expected_sha256 is None!
    with pytest.raises(ValueError, match="expected_sha256"):
        PostEstimateAuditEntry("s", "p", 10, 10, 10, expected_sha256="not-a-sha")

    class FakePins:
        def __init__(self, mapping: dict[str, tuple[bytes, str]]) -> None:
            self._m = mapping

        def __contains__(self, name: str) -> bool:
            return name in self._m

        def __getitem__(self, name: str):  # noqa: ANN204
            return SimpleNamespace(sha256=self._m[name][1])

        def bytes(self, name: str) -> bytes:
            return self._m[name][0]

    req_entry = PostEstimateAuditEntry("s:req", "missing-pin", 10, 10, 10, optional=False)
    with pytest.raises(ValueError, match="is missing from pins"):
        _post_estimate_strata(FakePins({}), registry=(req_entry,))  # type: ignore[arg-type]

    # Even with expected_sha256=None and a passing validator, mismatched bytes vs pin sha256 MUST refuse!
    good_json = json.dumps({"stratum": "s:x", "N_h": 10, "n": 10, "successes": 10, "census": True}).encode()
    entry_no_exp = PostEstimateAuditEntry(
        "s:x", "pin-x", 10, 10, 10, census=True,
        validator=make_json_audit_validator(stratum="s:x", N_h=10, n=10, successes=10, census=True),
    )
    with pytest.raises(ValueError, match="digest mismatch"):
        _post_estimate_strata(
            FakePins({"pin-x": (good_json, "0" * 64)}), registry=(entry_no_exp,)  # type: ignore[arg-type]
        )

    # P2: make_json_audit_validator rejects bool/string/float types for integer/boolean fields.
    v = make_json_audit_validator(stratum="s:x", N_h=1, n=1, successes=1, census=True)
    with pytest.raises(ValueError, match="must be int"):
        v(json.dumps({"stratum": "s:x", "N_h": True, "n": 1, "successes": 1, "census": True}).encode())
    with pytest.raises(ValueError, match="must be bool"):
        v(json.dumps({"stratum": "s:x", "N_h": 1, "n": 1, "successes": 1, "census": 1}).encode())


def test_wave2a_and_wave2b_audit_registry_entries_are_digest_pinned_in_precision_gate() -> None:
    """Every Wave 2A (6 strata), Wave 2B (2 strata), and Wave 3 WITNESS-BIO-EXPANSION (6 strata)
    blind audit entry is registered in POST_ESTIMATE_AUDIT_REGISTRY with its exact SHA-256 digest and frame counts."""
    from spicyentities.acquisitions import witness_bio_expansion, witness_links_v2, witness_public_mint
    from spicyentities.precision import POST_ESTIMATE_AUDIT_REGISTRY

    by_stratum = {e.stratum: e for e in POST_ESTIMATE_AUDIT_REGISTRY}
    expected_entries = (
        *witness_links_v2.audit_registry_entries(optional=True),
        *witness_public_mint.audit_registry_entries(optional=True),
        *witness_bio_expansion.audit_registry_entries(optional=True),
    )
    assert len(expected_entries) == 14
    for want in expected_entries:
        got = by_stratum.get(want.stratum)
        assert got is not None, f"Missing stratum {want.stratum!r} in POST_ESTIMATE_AUDIT_REGISTRY"
        assert got.evidence_pin == want.evidence_pin
        assert got.N_h == want.N_h
        assert got.n == want.n
        assert got.successes == want.successes
        assert got.census == want.census
        assert got.expected_sha256 == want.expected_sha256 and want.expected_sha256 is not None


def test_cluster_diagnostic_clustered_errors_inflate_deff_and_tighten_lower_bound() -> None:
    """ss-bx9u Wave 1D: within-entity / within-hearing error clustering (rho > 0) inflates design_effect > 1.0,
    reduces cluster_n_eff < kish n_eff, and produces a strictly more conservative cluster_lower_bound."""
    from spicyentities.precision import (
        cluster_precision_diagnostic,
        cluster_precision_from_records,
    )

    # 1. Pure clustering (rho = 1.0): 40 hearings x 5 audit rows = 200 rows; 2 hearings fail completely (10 errors).
    pure_records = [
        {"hearing_id": f"H{h:03d}", "verdict": "different" if h < 2 else "same"}
        for h in range(40)
        for _ in range(5)
    ]
    kish = pooled_lower([{"N_h": 20_000, "census": False, "n": 200, "successes": 190}])
    diag = cluster_precision_diagnostic([
        {"stratum": "person:ct_witness_appearance~bioguide@clustered@v1", "N_h": 20_000, "records": pure_records},
    ])
    assert diag["report_only"] is True
    assert diag["observations"] == 200
    assert diag["clusters"] == 40
    assert diag["mean_cluster_size"] == pytest.approx(5.0)
    assert diag["kish_cluster_size"] == pytest.approx(5.0)
    assert diag["icc_identifiable"] is True
    assert diag["icc_rho"] == pytest.approx(1.0, abs=1e-12)
    assert diag["design_effect"] == pytest.approx(5.0, abs=1e-12)
    assert diag["design_effect"] > 1.0
    assert diag["unclustered_n_eff"] == pytest.approx(kish["n_eff"], abs=1e-12)
    assert diag["cluster_n_eff"] == pytest.approx(40.0, abs=1e-12)
    assert diag["cluster_n_eff"] < kish["n_eff"]
    assert diag["unclustered_lower_bound"] == pytest.approx(kish["one_sided_lower"], abs=1e-12)
    assert diag["cluster_lower_bound"] < kish["one_sided_lower"]
    assert diag["kish_frankel_deff"] > 1.0 and diag["kish_frankel_se"] > 0.0

    # 2. Partial clustering (0 < rho < 1) on person_id: 40 people x 5 rows; 2 people have 4/5 errors, 2 have 1/5.
    partial_records = []
    for p in range(40):
        errs = 4 if p < 2 else (1 if p < 4 else 0)
        for j in range(5):
            partial_records.append({"person_id": f"P{p:03d}", "success": j >= errs})
    partial = cluster_precision_from_records(partial_records, N_h=20_000)
    assert partial["report_only"] is True
    assert partial["clusters"] == 40 and partial["mean_cluster_size"] == pytest.approx(5.0)
    assert 0.0 < partial["icc_rho"] < 1.0
    expected_deff = 1.0 + (partial["kish_cluster_size"] - 1.0) * partial["icc_rho"]
    assert partial["design_effect"] == pytest.approx(expected_deff, abs=1e-12)
    assert 1.0 < partial["design_effect"] < 5.0
    assert 40.0 < partial["cluster_n_eff"] < kish["n_eff"]
    assert partial["worst_case_rho1_lower_bound"] < partial["cluster_lower_bound"] < kish["one_sided_lower"]

    # 3. Stratified multi-stratum: clustered non-census (left_entity_id) + unclustered non-census + clustered census.
    strat_kish = pooled_lower([
        {"N_h": 10_000, "census": False, "n": 100, "successes": 95},
        {"N_h": 10_000, "census": False, "n": 100, "successes": 100},
        {"N_h": 50, "census": True, "n": 50, "successes": 50},
    ])
    clustered_s1 = [
        {"left_entity_id": f"E{c:02d}", "verdict": "different" if c == 0 else "same"}
        for c in range(20)
        for _ in range(5)
    ]
    census_clustered = [{"person_id": "P_ONLY", "verdict": "same"} for _ in range(50)]
    strat_diag = cluster_precision_diagnostic([
        {"stratum": "s1_clustered", "N_h": 10_000, "records": clustered_s1},
        {"stratum": "s2_unclustered", "N_h": 10_000, "n": 100, "successes": 100},
        {"stratum": "s3_census", "N_h": 50, "census": True, "records": census_clustered},
    ])
    assert strat_diag["unclustered_n_eff"] == pytest.approx(strat_kish["n_eff"], abs=1e-12)
    assert strat_diag["design_effect"] > 1.0
    assert strat_diag["cluster_n_eff"] < strat_kish["n_eff"]
    assert strat_diag["cluster_lower_bound"] < strat_kish["one_sided_lower"]
    assert strat_diag["clustered_strata"] == ["s1_clustered", "s3_census"]

    # Census clustering alone must NOT inflate design_effect when non-census strata are unclustered.
    census_only_cluster = cluster_precision_diagnostic([
        {"stratum": "s_uncl", "N_h": 100, "census": False, "n": 50, "successes": 50},
        {"stratum": "s_census", "N_h": 100, "census": True, "records": [{"person_id": "P1", "success": True}] * 100},
    ])
    assert census_only_cluster["design_effect"] == pytest.approx(1.0, abs=1e-12)
    assert census_only_cluster["cluster_n_eff"] == pytest.approx(census_only_cluster["unclustered_n_eff"], abs=1e-12)

    # 4. Zero-error clustered audit exposes worst-case rho=1 sensitivity cleanly even when empirical ICC is unidentifiable.
    zero_err_clustered = [{"entity_id": f"E{c:02d}", "verdict": "same"} for c in range(20) for _ in range(5)]
    zero_diag = cluster_precision_from_records(zero_err_clustered, N_h=5_000)
    assert zero_diag["icc_identifiable"] is False
    assert zero_diag["icc_rho"] == 0.0
    assert zero_diag["design_effect"] == 1.0
    assert zero_diag["worst_case_rho1_design_effect"] == pytest.approx(5.0, abs=1e-12)
    assert zero_diag["worst_case_rho1_n_eff"] == pytest.approx(20.0, abs=1e-12)
    assert zero_diag["worst_case_rho1_lower_bound"] < zero_diag["unclustered_lower_bound"]


def test_cluster_diagnostic_unclustered_cluster_size_one_matches_kish_parity() -> None:
    """ss-bx9u Wave 1D: unclustered (cluster_size == 1) observations — both with distinct entity IDs and with
    row-ID fallback when no cluster key exists — yield design_effect == 1.0 and exact Kish n_eff parity."""
    from spicyentities.precision import (
        cluster_precision_diagnostic,
        cluster_precision_from_records,
        extract_cluster_key,
    )

    # 1. Distinct entity_id per row (cluster_size = 1).
    entity_rows = [
        {"entity_id": f"E{i:04d}", "verdict": "different" if i < 2 else "same"}
        for i in range(150)
    ]
    # 2. No cluster key at all (falls back cleanly to individual row IDs).
    no_key_rows = [{"verdict": "different" if i < 2 else "same"} for i in range(150)]
    kish = pooled_lower([{"N_h": 15_000, "census": False, "n": 150, "successes": 148}])

    for recs in (entity_rows, no_key_rows):
        diag = cluster_precision_diagnostic([{"stratum": "unclustered", "N_h": 15_000, "records": recs}])
        assert diag["report_only"] is True
        assert diag["clusters"] == 150
        assert diag["mean_cluster_size"] == 1.0
        assert diag["kish_cluster_size"] == 1.0
        assert diag["icc_rho"] == 0.0
        assert diag["design_effect"] == 1.0
        assert diag["kish_frankel_deff"] == pytest.approx(1.0, abs=1e-12)
        assert diag["cluster_n_eff"] == pytest.approx(kish["n_eff"], abs=1e-12)
        assert diag["cluster_lower_bound"] == pytest.approx(kish["one_sided_lower"], abs=1e-12)
        assert diag["clustered_strata"] == []

    # 3. Multi-stratum unclustered exact parity with pooled_lower().
    multi_kish = pooled_lower([
        {"N_h": 12_000, "census": False, "n": 120, "successes": 119},
        {"N_h": 4_000, "census": False, "n": 80, "successes": 80},
    ])
    multi_diag = cluster_precision_diagnostic([
        {
            "stratum": "a",
            "N_h": 12_000,
            "records": [{"person_id": f"A{i}", "success": i > 0} for i in range(120)],
        },
        {
            "stratum": "b",
            "N_h": 4_000,
            "records": [{"judgement_id": f"J{i}", "verdict": "SAME"} for i in range(80)],
        },
    ])
    assert multi_diag["design_effect"] == 1.0
    assert multi_diag["cluster_n_eff"] == pytest.approx(multi_kish["n_eff"], abs=1e-12)
    assert multi_diag["cluster_lower_bound"] == pytest.approx(multi_kish["one_sided_lower"], abs=1e-12)

    # 4. Cluster-key extraction precedence, custom cluster_keys isolation, all-census & validation edge cases.
    assert extract_cluster_key({"person_id": "P1", "hearing_id": "H1"}, fallback_id="row:0") == "person_id:P1"
    assert extract_cluster_key({"hearing_id": "H1", "left": "x"}, fallback_id="row:0") == "hearing_id:H1"
    assert extract_cluster_key({"left": "x"}, fallback_id="row:0", cluster_keys=("hearing_id",)) == "row:0"
    assert extract_cluster_key({"person_id": True}, fallback_id="row:0") == "row:0"

    all_census = cluster_precision_from_records(
        [{"person_id": "P1", "success": True}, {"person_id": "P1", "success": True}],
        N_h=2,
        census=True,
    )
    assert all_census["cluster_n_eff"] is None
    assert all_census["design_effect"] == 1.0
    assert all_census["cluster_lower_bound"] == 1.0
    json.dumps(all_census, allow_nan=False)

    with pytest.raises(ValueError, match="disagrees with n="):
        cluster_precision_diagnostic([
            {"stratum": "mismatch", "N_h": 100, "n": 5, "successes": 5, "records": [{"success": True}] * 3},
        ])


def test_recall_hold_diagnostic_reports_held_and_hard_strata_without_changing_gate_verdict() -> None:
    """ss-bx9u Wave 1D: recall_hold_diagnostic reports population, admitted, held/excluded rates, and conservative
    recall ceilings accurately while keeping the authoritative 0.99 Kish precision_gate verdict unchanged."""
    from spicyentities.precision import (
        person_merge_bearing_hold_counts,
        recall_hold_diagnostic,
    )

    # 1. Standalone recall_hold_diagnostic across clean, partially held, and fully excluded hard strata.
    diag = recall_hold_diagnostic(
        [
            {"stratum": "s_clean", "admitted": 800, "held": 0, "excluded": 0},
            {"stratum": "s_partial", "admitted": 100, "held": 50, "excluded": 0},
            {"stratum": "s_hard_dropped", "admitted": 0, "held": 20, "excluded": 30},
        ],
        precision_point=0.995,
        precision_lower=0.991,
    )
    assert diag["report_only"] is True
    assert diag["total_population"] == 1000
    assert diag["admitted"] == 900
    assert diag["held"] == 70
    assert diag["excluded"] == 30
    assert diag["held_or_excluded"] == 100
    assert diag["admitted_rate"] == pytest.approx(0.90)
    assert diag["hold_rate"] == pytest.approx(0.10)
    assert diag["conservative_recall_ceiling"] == pytest.approx(0.90)
    assert diag["precision_adjusted_recall_ceiling"] == pytest.approx((0.995 * 900) / (0.995 * 900 + 100))
    assert diag["lower_bound_recall_floor"] == pytest.approx((0.991 * 900) / (0.991 * 900 + 100))
    assert diag["lower_bound_recall_floor"] < diag["precision_adjusted_recall_ceiling"] < diag["conservative_recall_ceiling"]
    assert diag["strata_total"] == 3
    assert diag["strata_with_holds"] == 2
    assert diag["excluded_hard_strata"] == ["s_hard_dropped"]
    assert diag["per_stratum"]["s_partial"]["hold_rate"] == pytest.approx(50 / 150)
    assert diag["per_stratum"]["s_hard_dropped"]["hold_rate"] == pytest.approx(1.0)
    assert diag["per_stratum"]["s_hard_dropped"]["excluded_stratum"] is True

    # 2. person_merge_bearing_hold_counts counts active unsure/hold rows and excludes negatives, retractions, fixtures.
    at = datetime(2026, 12, 22, 12, 0, tzinfo=UTC)
    sample_j = [
        _judgement("person", ("ct_witness_appearance", "a1"), ("lda_lobbyist", "1"), "unsure", "E5",
                   created_at=at, actor="reconciler:test", method="hard-stratum@v1"),
        _judgement("person", ("ct_witness_appearance", "a2"), ("lda_lobbyist", "2"), "hold", "E5",
                   created_at=at, actor="reconciler:test", method="hard-stratum@v1"),
        _judgement("person", ("ct_witness_appearance", "a3"), ("lda_lobbyist", "3"), "negative", "E5",
                   created_at=at, actor="reconciler:test", method="hard-stratum@v1"),
        _judgement("person", ("ct_witness_appearance", "a4"), ("lda_lobbyist", "4"), "unsure", "E5",
                   created_at=at, retracted_at=at, actor="reconciler:test", method="hard-stratum@v1"),
        _judgement("person", ("ct_witness_appearance", "a5"), ("lda_lobbyist", "5"), "unsure", "E5",
                   created_at=at, actor="owner:adjudication", method="hard-stratum@v1"),
    ]
    assert person_merge_bearing_hold_counts(sample_j) == {
        "person:ct_witness_appearance~lda_lobbyist@hard-stratum@v1": 2,
    }

    # 3. End-to-end precision_gate(): diagnostics are emitted as report-only and NEVER alter the 0.99 Kish gate.
    require_phase2_bundles(
        ESTIMATE_PIN, WITNESS_AUDIT_PIN, VOTEVIEW_R2_DIFF_PIN,
        CL_FJC_BRIDGE_PIN, SCDB_SCOTUS_BRIDGE_PIN, WITNESS_V2_AUDIT_PIN,
        "lda-audit-alias", "est-labels-a", "est-labels-b",
    )
    base = precision_gate()
    assert base["cluster_diagnostic"]["report_only"] is True
    assert base["cluster_diagnostic"]["unclustered_n_eff"] == pytest.approx(base["n_eff"], abs=1e-12)
    assert base["cluster_diagnostic"]["unclustered_lower_bound"] == pytest.approx(base["one_sided_lower"], abs=1e-12)
    assert base["recall_hold_diagnostic"]["report_only"] is True
    assert base["recall_hold_diagnostic"]["per_stratum"][LDA_ALIAS_STRATUM]["admitted"] == 34
    assert base["recall_hold_diagnostic"]["per_stratum"][LDA_ALIAS_STRATUM]["held"] == 37
    assert base["recall_hold_diagnostic"]["per_stratum"][LDA_ALIAS_STRATUM]["hold_rate"] == pytest.approx(37 / 71)

    # Adding large held/excluded hard strata and clustered error records keeps the authoritative 0.99 gate identical.
    clustered_wit_v2 = [
        {"person_id": f"P{c:02d}", "verdict": "different" if c == 0 else "same"}
        for c in range(10)
        for _ in range(5)
    ]
    with_diags = precision_gate(
        held_strata=[
            {"stratum": "person:hard~dropped@v1", "held": 30_000, "excluded": 20_000},
            {"stratum": WITNESS_V2_STRATUM, "held": 200},
        ],
        cluster_records={WITNESS_V2_STRATUM: clustered_wit_v2},
    )
    assert with_diags["one_sided_lower"] == pytest.approx(base["one_sided_lower"], abs=1e-12)
    assert with_diags["n_eff"] == pytest.approx(base["n_eff"], abs=1e-12)
    assert with_diags["n"] == base["n"]
    assert with_diags["one_sided_lower"] >= THRESHOLD

    rh = with_diags["recall_hold_diagnostic"]
    assert rh["report_only"] is True
    assert "person:hard~dropped@v1" in rh["excluded_hard_strata"]
    assert rh["per_stratum"][WITNESS_V2_STRATUM]["held"] == 200
    assert rh["per_stratum"][WITNESS_V2_STRATUM]["hold_rate"] == pytest.approx(200 / (522 + 200))
    assert rh["held_or_excluded"] == base["recall_hold_diagnostic"]["held_or_excluded"] + 50_200
    assert rh["conservative_recall_ceiling"] == pytest.approx(rh["admitted"] / rh["total_population"])
    assert rh["conservative_recall_ceiling"] < 0.75

    cd = with_diags["cluster_diagnostic"]
    assert cd["report_only"] is True
    assert cd["design_effect"] > 1.0
    assert cd["cluster_n_eff"] < cd["unclustered_n_eff"]
    assert cd["cluster_lower_bound"] < cd["unclustered_lower_bound"]
    json.dumps({"cluster_diagnostic": cd, "recall_hold_diagnostic": rh}, allow_nan=False)

    # Mapping shorthand for held_strata also leaves the 0.99 gate unchanged while flagging excluded hard strata.
    with_map_holds = precision_gate(held_strata={"person:hard~map-dropped@v1": 10_000})
    assert with_map_holds["one_sided_lower"] == pytest.approx(base["one_sided_lower"], abs=1e-12)
    assert with_map_holds["recall_hold_diagnostic"]["excluded_hard_strata"] == ["person:hard~map-dropped@v1"]
    assert with_map_holds["recall_hold_diagnostic"]["per_stratum"]["person:hard~map-dropped@v1"]["hold_rate"] == 1.0


def test_cluster_diagnostic_pairwise_right_side_and_transitive_union_find() -> None:
    """Blind-review P1 #1: pairwise endpoints (left+right) cluster via union-find connected components,
    catching right-side entity sharing and transitive (A,B)/(B,C) chains across synthetic and live pinned audits."""
    from spicyentities.precision import (
        cluster_precision_diagnostic,
        cluster_precision_from_records,
        extract_cluster_endpoints,
    )

    # 1. Right-side sharing: unique left witness appearances, shared right lda_lobbyist entities (20 clusters x 5).
    right_shared = [
        {
            "left": f"ct_witness_appearance:w{c:02d}_{j}",
            "right": f"lda_lobbyist:{10_000 + c}",
            "verdict": "different" if c == 0 else "same",
        }
        for c in range(20)
        for j in range(5)
    ]
    kish = pooled_lower([{"N_h": 10_000, "census": False, "n": 100, "successes": 95}])
    right_diag = cluster_precision_diagnostic([
        {"stratum": "person:ct_witness_appearance~lda_lobbyist@right-shared@v1", "N_h": 10_000, "records": right_shared},
    ])
    assert right_diag["clusters"] == 20
    assert right_diag["mean_cluster_size"] == pytest.approx(5.0)
    assert right_diag["icc_rho"] == pytest.approx(1.0, abs=1e-12)
    assert right_diag["design_effect"] == pytest.approx(5.0, abs=1e-12)
    assert right_diag["cluster_n_eff"] == pytest.approx(20.0, abs=1e-12)
    assert right_diag["cluster_n_eff"] < kish["n_eff"]
    assert right_diag["cluster_lower_bound"] < kish["one_sided_lower"]

    # 2. Transitive chain clustering: (A,B), (B,C), (C,D), (D,E) form 1 connected component of 4 errors;
    #    19 other chains of length 4 (all successes) give 20 clusters x 4 observations = 80 observations.
    chain_records = []
    for c in range(20):
        for step in range(4):
            chain_records.append({
                "left_entity_id": f"E{c}_{step}",
                "right_entity_id": f"E{c}_{step + 1}",
                "verdict": "different" if c == 0 else "same",
            })
    chain_diag = cluster_precision_from_records(chain_records, N_h=8_000)
    assert chain_diag["clusters"] == 20
    assert chain_diag["mean_cluster_size"] == pytest.approx(4.0)
    assert chain_diag["icc_rho"] == pytest.approx(1.0, abs=1e-12)
    assert chain_diag["design_effect"] == pytest.approx(4.0, abs=1e-12)
    assert chain_diag["cluster_n_eff"] == pytest.approx(20.0, abs=1e-12)
    assert chain_diag["cluster_lower_bound"] < chain_diag["unclustered_lower_bound"]

    # Pairwise source_system:source_identifier extraction preserves shared namespace across left/right sides.
    assert extract_cluster_endpoints(
        {
            "left_source_system": "lda_lobbyist",
            "left_source_identifier": "10",
            "right_source_system": "lda_lobbyist",
            "right_source_identifier": "20",
        },
        fallback_id="row:0",
    ) == ("lda_lobbyist:10", "lda_lobbyist:20")

    # 3. Live pinned audit verification: right-side & transitive union-find surfaces all 48 clustered strata,
    #    including WFC_MERGE_CTX_CT_LDA_STRATUM (81 clusters, m_kish = 6.08, max_cluster_size = 24).
    require_phase2_bundles(
        ESTIMATE_PIN, WITNESS_AUDIT_PIN, WFC_MERGE_CTX_CT_LDA_AUDIT_PIN,
        "est-labels-a", "est-labels-b",
    )
    live = precision_gate()
    cd = live["cluster_diagnostic"]
    assert isinstance(cd["clustered_strata"], list)
    assert len(cd["clustered_strata"]) == 48
    assert WFC_MERGE_CTX_CT_LDA_STRATUM in cd["clustered_strata"]
    ctx = cd["per_stratum"][WFC_MERGE_CTX_CT_LDA_STRATUM]
    assert ctx["clusters"] == 81
    assert ctx["max_cluster_size"] == 24
    assert ctx["kish_cluster_size"] == pytest.approx(6.08, abs=1e-12)


def test_cluster_diagnostic_single_cluster_noncensus_handles_undefined_psu_variance() -> None:
    """Blind-review P1 #2: single-cluster non-census strata (C_h == 1, n_h > 1) have 0 between-cluster df;
    Kish-Frankel SE/DEFF propagate None (never 0.0) and unidentifiable single-cluster ICC does not taint
    pooled icc_rho while keeping conservative design_effect = float(n_h)."""
    from spicyentities.precision import cluster_precision_diagnostic

    # 1. Solo C_h == 1, n_h == 10 non-census stratum (8 successes, 2 errors).
    solo_recs = [{"person_id": "ONLY_ENTITY", "success": i < 8} for i in range(10)]
    solo = cluster_precision_diagnostic([{"stratum": "solo_1psu", "N_h": 1_000, "records": solo_recs}])
    assert solo["clusters"] == 1
    assert solo["icc_identifiable"] is False
    assert solo["icc_rho"] is None
    assert solo["per_stratum"]["solo_1psu"]["icc_rho"] is None
    assert solo["kish_frankel_se"] is None
    assert solo["kish_frankel_deff"] is None
    assert solo["per_stratum"]["solo_1psu"]["kish_frankel_deff"] is None
    assert solo["design_effect"] == pytest.approx(10.0, abs=1e-12)
    assert solo["cluster_n_eff"] == pytest.approx(1.0, abs=1e-12)
    assert solo["cluster_lower_bound"] < solo["unclustered_lower_bound"]
    json.dumps(solo, allow_nan=False)

    # 2. Mixed: identifiable multi-cluster stratum + single-cluster non-census stratum.
    partial_a = []
    for p in range(20):
        errs = 4 if p == 0 else (1 if p == 1 else 0)
        for j in range(5):
            partial_a.append({"person_id": f"PA{p:02d}", "success": j >= errs})
    solo_a = cluster_precision_diagnostic([{"stratum": "s_multi", "N_h": 10_000, "records": partial_a}])
    mixed = cluster_precision_diagnostic([
        {"stratum": "s_multi", "N_h": 10_000, "records": partial_a},
        {"stratum": "s_single_psu", "N_h": 5_000, "records": solo_recs},
    ])
    assert mixed["kish_frankel_se"] is None
    assert mixed["kish_frankel_deff"] is None
    assert mixed["icc_identifiable"] is True
    assert mixed["icc_rho"] == pytest.approx(solo_a["icc_rho"], abs=1e-12)
    assert mixed["design_effect"] > 1.0
    assert mixed["cluster_n_eff"] < mixed["unclustered_n_eff"]
    assert mixed["cluster_lower_bound"] < mixed["unclustered_lower_bound"]

    # 3. Single-cluster CENSUS stratum does NOT taint Kish-Frankel SE/DEFF of non-census strata.
    mixed_with_census = cluster_precision_diagnostic([
        {"stratum": "s_multi", "N_h": 10_000, "records": partial_a},
        {"stratum": "s_census_1psu", "N_h": 10, "census": True, "records": solo_recs},
    ])
    assert mixed_with_census["kish_frankel_se"] is not None and mixed_with_census["kish_frankel_se"] > 0.0
    assert mixed_with_census["kish_frankel_deff"] is not None and mixed_with_census["kish_frankel_deff"] > 1.0


def test_recall_hold_precedence_no_double_counting_and_metadata_count_parsing() -> None:
    """Blind-review P1 #3 & P2 #4: truthful held_strata overrides pin holds without crashing or double-counting,
    duplicate held_strata and conflicting admitted counts refuse, pin+judgement holds reconcile via max() without
    double-counting, and dict hold metadata prefers explicit count/n/total keys."""
    from spicyentities.precision import (
        _build_gate_recall_hold_diagnostic,
        _extract_nonneg_collection_count,
    )

    require_phase2_bundles(
        ESTIMATE_PIN, WITNESS_AUDIT_PIN, "lda-audit-alias", "est-labels-a", "est-labels-b",
    )
    pins = load_pins()

    # 1. Truthful held_strata matching LDA_ALIAS_STRATUM (34 admitted + 37 held = 71 total) succeeds via override.
    truthful = precision_gate(
        pins,
        held_strata=[{"stratum": LDA_ALIAS_STRATUM, "held": 37, "total_population": 71}],
    )
    alias_row = truthful["recall_hold_diagnostic"]["per_stratum"][LDA_ALIAS_STRATUM]
    assert alias_row["admitted"] == 34
    assert alias_row["held"] == 37
    assert alias_row["excluded"] == 0
    assert alias_row["total_population"] == 71
    assert alias_row["hold_rate"] == pytest.approx(37 / 71)
    assert alias_row["hold_sources"]["resolved_by"] == "caller_override"

    # 2. Duplicate stratum names in held_strata refuse cleanly.
    with pytest.raises(ValueError, match="Duplicate stratum in held_strata"):
        precision_gate(
            pins,
            held_strata=[
                {"stratum": "person:hard~dup@v1", "held": 10},
                {"stratum": "person:hard~dup@v1", "held": 20},
            ],
        )

    # 3. Conflicting explicit admitted counts in held_strata refuse cleanly (both evaluated and unevaluated strata).
    with pytest.raises(ValueError, match="disagrees with evaluated admitted=34"):
        precision_gate(
            pins,
            held_strata=[{"stratum": LDA_ALIAS_STRATUM, "admitted": 99, "held": 37}],
        )
    with pytest.raises(ValueError, match="disagrees with evaluated admitted=0"):
        precision_gate(
            pins,
            held_strata=[{"stratum": "person:hard~uneval@v1", "admitted": 10, "held": 5}],
        )

    # 4. Overlapping pin_held and active unsure judgements reconcile via max() without double-counting.
    at = datetime(2026, 12, 22, 12, 0, tzinfo=UTC)
    overlapping_judgements = [
        _judgement("person", ("lda_lobbyist", f"L{i}"), ("lda_lobbyist", f"R{i}"), "unsure", "E5",
                   created_at=at, actor="reconciler:test", method="lda-lobbyist-dedupe-alias@v1")
        for i in range(37)
    ]
    reconciled = _build_gate_recall_hold_diagnostic(
        [(LDA_ALIAS_STRATUM, {"N_h": 34})],
        pin_held={LDA_ALIAS_STRATUM: 37},
        pin_excluded={},
        judgements=overlapping_judgements,
        held_strata=None,
        precision_point=1.0,
        precision_lower=0.997,
    )
    row = reconciled["per_stratum"][LDA_ALIAS_STRATUM]
    assert row["held"] == 37  # NOT 74!
    assert row["total_population"] == 71
    assert row["hold_sources"] == {
        "pin_held": 37,
        "pin_excluded": 0,
        "judgement_held": 37,
        "resolved_by": "max_pin_judgement",
    }

    # 5. Dict metadata parsing prefers explicit count/n/total before len(dict) fallback.
    assert _extract_nonneg_collection_count({"count": 42, "reason": "ambiguous", "sample": []}) == 42
    assert _extract_nonneg_collection_count({"n": 15, "note": "meta"}) == 15
    assert _extract_nonneg_collection_count({"total": 9, "note": "meta"}) == 9
    assert _extract_nonneg_collection_count({"115117~152372": "reason", "121085~148250": "reason"}) == 2
    assert _extract_nonneg_collection_count({"count": True, "a": 1}) == 2
