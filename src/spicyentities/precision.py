"""The people-precision release gate (ss-scgs; ss-i77f; owner ruling 2026-12-05, OWNER-BATCH "Bound gate: WIRE").

The build refuses a release whose people merge-bearing precision has a one-sided 95% lower bound below 0.99, the
only constant here. The bound is recomputed on every build from the pinned estimate artifact (`est-v3`,
EST/estimate-v3.json) plus pinned post-estimate audit evidence (`wit-audit-20` for the 3,370 ratified witness links;
`voteview-r2-diff` for the 1-row Voteview R2 addition), checked against the actual release's active positive
merge-bearing person judgements (ss-i77f / blind review F4):
- Each label input `est-v3` names must be the pinned bytes (`est-labels-*`), and `est-v3`'s own reported bound must
  recompute identically, or the gate refuses.
- Every active positive merge-bearing person judgement stratum in the release (excluding constructed `seed-fixture@*`
  and individual `owner:adjudication` E4 human verdicts; `owner:rule-ratification@...` is NOT exempted) MUST be
  covered by the estimate + pinned audit supplements and MUST NOT exceed its audited frame `N_h`, or the gate refuses.
- The pooled stratified lower bound is computed over the release's actual stratum counts using the established method
  (EST/estimate_v3.py `weighted`): pooled stratified point over strata with labels (W_h = N_h/N), design (Kish)
  effective size n_eff = 1/sum W_h^2 (1 - n_h/N_h)/n_h over non-census strata, capped at sum n_h, and the
  Clopper-Pearson bound beta.ppf(0.05, x, n_eff - x + 1) at x = point * n_eff. The Monte Carlo per-stratum Jeffreys
  cross-check is report-only (owner ruling 2026-12-05): never the gate.
"""

from __future__ import annotations

import heapq
import io
import json
import math
import re
from statistics import NormalDist
from collections import Counter
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from hashlib import sha256
from typing import Any

from spicyentities.bundles import Pins, load_pins

THRESHOLD = 0.99  # owner ruling 2026-12-05: people merge-bearing one-sided 95% lower bound >= 99%
ALPHA = 0.05  # one-sided 95% (owner B5)
GATE_CLASS = "people_merge_bearing"
ORG_GATE_CLASS = "org_merge_bearing"
ORG_MIN_AUDIT_FLOOR = 200  # non-census AI/ER org audit minimum; 200/200 still fails closed (< 0.99 LB)
ORG_BOUND_METHODS: tuple[str, ...] = ("clopper_pearson_one_sided_95", "wilson_one_sided_95")
GATE_SCENARIO = "primary"  # the estimate's primary scenario: owner adjudications counted by their verdicts
ESTIMATE_PIN = "est-v3"
WITNESS_AUDIT_PIN = "wit-audit-20"
WITNESS_V2_AUDIT_PIN = "wit-audit-v2"
VOTEVIEW_R2_DIFF_PIN = "voteview-r2-diff"
CL_FJC_BRIDGE_PIN = "cl-scdb-fjc-bridge"
SCDB_SCOTUS_BRIDGE_PIN = "cl-scdb-scotus-bridge"
WITNESS_STRATUM = "person:ct_witness_appearance~lda_lobbyist@spicy-regs-person-identity-review@1"
WITNESS_V2_STRATUM = "person:ct_witness_appearance~lda_lobbyist@spicy-regs-person-identity-review@2"
VOTEVIEW_R2_STRATUM = "person:bioguide~icpsr@voteview@2026-12-06"
CL_FJC_STRATUM = "person:courtlistener_person~fjc@courtlistener-fjc-bridge@2026-12-03"
SCDB_SCOTUS_STRATUM = "person:fjc~scdb_justice@scdb-scotus-bridge@2026-12-03"
CL_FJC_BRIDGE_SHA256 = "8a5c3b4272c4dd75ced747bdbaf300a22a7e4627cc0dd5d14ba29575e7701ab0"
SCDB_SCOTUS_BRIDGE_SHA256 = "a6789ec465856ca70079b8a934a8c2f7aefc8b77f0fa54d4c9215d5e244fddf7"
WITNESS_V2_AUDIT_SHA256 = "72f0136155d5565af9ead0f38eac132e8cf0f37d00535d01c846a4da6a4496a7"
# Wave 3 (ss-uwj0) digest-pinned blind-audit strata (4 nominations + 3 LDA lobbyists + 3 CT official witnesses).
NOM_INTRA_AUDIT_PIN = "nom-audit-intra"
NOM_FJC_AUDIT_PIN = "nom-audit-fjc"
NOM_BIO_AUDIT_PIN = "nom-audit-bio"
NOM_NON_A3_AUDIT_PIN = "nom-audit-nona3"
LDA_CORROB_AUDIT_PIN = "lda-audit-corrob-high"
LDA_MIDNAME_AUDIT_PIN = "lda-audit-full-mid"
LDA_BIO_MOC_AUDIT_PIN = "lda-audit-bio-moc"
CT_OFFICIALS_BIO_AUDIT_PIN = "ct-officials-bio-audit"
CT_OFFICIALS_FJC_AUDIT_PIN = "ct-officials-fjc-audit"
CT_OFFICIALS_NOM_AUDIT_PIN = "ct-officials-nom-audit"
NOM_INTRA_STRATUM = "person:senate_nomination~senate_nomination@nominations-intra-cluster@2026-12-08"
NOM_FJC_STRATUM = "person:fjc~senate_nomination@nominations-fjc-link@2026-12-08"
NOM_BIO_STRATUM = "person:bioguide~senate_nomination@nominations-bioguide-link@2026-12-08"
NOM_NON_A3_STRATUM = "person:courtlistener_person~senate_nomination@nominations-non-a3-link@2026-12-08"
LDA_CORROB_STRATUM = "person:lda_lobbyist~lda_lobbyist@lda-lobbyist-dedupe-corrob@v1"
LDA_MIDNAME_STRATUM = "person:lda_lobbyist~lda_lobbyist@lda-lobbyist-dedupe-midname@v1"
LDA_BIO_MOC_STRATUM = "person:bioguide~lda_lobbyist@lda-lobbyist-bioguide-moc@v1"
CT_OFFICIALS_BIO_STRATUM = "person:bioguide~ct_witness_appearance@ct-official-witness-bioguide@v1"
CT_OFFICIALS_FJC_STRATUM = "person:ct_witness_appearance~fjc@ct-official-witness-judicial@v1"
CT_OFFICIALS_NOM_STRATUM = "person:ct_witness_appearance~senate_nomination@ct-official-witness-nominee@v1"
NOM_INTRA_AUDIT_SHA256 = "a786b0d026a51ed9a586f190472e3399a7f0c002a07f2aa6bf7a458c340f17d2"
NOM_FJC_AUDIT_SHA256 = "291a50a6abd82b7ba544ea55f5b3365c65a00b6373056847bf64a79f84e043a9"
NOM_BIO_AUDIT_SHA256 = "d3fa9a677b906d0b31c853a6679b599847d3b5177c87d1b81ff6eadd715a9476"
NOM_NON_A3_AUDIT_SHA256 = "ee1e29c29e90e07bd689053299a0c7b03e8454c5f14ee930fd5a1bf321022560"
LDA_CORROB_AUDIT_SHA256 = "bbfb132bd9ee06c7e3a6adc7936407d7e92cb529cd4a585117f4e335455b2c6a"
LDA_MIDNAME_AUDIT_SHA256 = "4b045b1cbe0947c37697dd730edbde5566a8ff50717795b7c27f0494899ac36b"
LDA_BIO_MOC_AUDIT_SHA256 = "f15e03613234ca29b719a8541b3bf04cdf472a159d4ce199694dfb0a3aa0d9bf"
CT_OFFICIALS_BIO_AUDIT_SHA256 = "293f57e05cdb3d106a0a75263c5b9492188c4b9ae776a028427ba32801790522"
CT_OFFICIALS_FJC_AUDIT_SHA256 = "78b829e228fb4d5eea0fe744c5405e6a8c07f805d3d645535ee440b0a426320e"
CT_OFFICIALS_NOM_AUDIT_SHA256 = "f9d0b1513a9116935a6ddc7464970fadc3323ca3b5c3a628496f4e2e310cb4c6"
# Wave 4A-1 (ss-si6u) digest-pinned blind-audit strata (FEC federal candidate dedupe + spine-link census).
FEC_DEDUPE_AUDIT_PIN = "fec-candidates-dedupe-audit"
FEC_SPINE_LINK_AUDIT_PIN = "fec-candidates-spine-link-audit"
FEC_DEDUPE_STRATUM = "person:fec_candidate~fec_candidate@fec-candidate-dedupe@v1"
FEC_SPINE_LINK_STRATUM = "person:fec_candidate~fec_candidate@fec-candidate-spine-link@v1"
FEC_DEDUPE_AUDIT_SHA256 = "e848a27148138df3ba8a9a95e5046d369ecea7c703bb1c309a232e48b1070b73"
FEC_SPINE_LINK_AUDIT_SHA256 = "90a122ff095e721ec024466e7f06cedc274d96d8622808931a9a7a173d7e2936"
# Wave 2A (seed-v35) digest-pinned blind-audit strata (WITNESS-LINKS-V2, 6 strata, 313/313 SAME, 0 errors).
WL2_BIOGUIDE_RECOVERY_AUDIT_PIN = "wl2-bioguide-recovery-audit"
WL2_FORMER_MOC_AUDIT_PIN = "wl2-former-moc-audit"
WL2_NOMINEE_POSITION_AUDIT_PIN = "wl2-nominee-position-audit"
WL2_COURTLISTENER_AUDIT_PIN = "wl2-courtlistener-audit"
WL2_LDA_AUDIT_PIN = "wl2-lda-audit"
WL2_FEC_CANDIDATE_AUDIT_PIN = "wl2-fec-candidate-audit"
WL2_BIOGUIDE_RECOVERY_STRATUM = "person:bioguide~ct_witness_appearance@witness-links-bioguide-recovery@v2"
WL2_FORMER_MOC_STRATUM = "person:bioguide~ct_witness_appearance@witness-links-former-moc@v2"
WL2_NOMINEE_POSITION_STRATUM = "person:ct_witness_appearance~senate_nomination@witness-links-nominee-position@v2"
WL2_COURTLISTENER_STRATUM = "person:courtlistener_person~ct_witness_appearance@witness-links-courtlistener@v2"
WL2_LDA_STRATUM = "person:ct_witness_appearance~lda_lobbyist@witness-links-lda@v2"
WL2_FEC_CANDIDATE_STRATUM = "person:ct_witness_appearance~fec_candidate@witness-links-fec-candidate@v2"
WL2_BIOGUIDE_RECOVERY_AUDIT_SHA256 = "4c5a56c759c60a13e69a313723dbf9a80e8baa0b3d6034fe70d65347d29c1e24"
WL2_FORMER_MOC_AUDIT_SHA256 = "054498e7fdbf2a3ebedf59e4d7d28d3ec71e2b1bb2b761c34f64dc810f5417d3"
WL2_NOMINEE_POSITION_AUDIT_SHA256 = "b160b4b0b42f4306d1f487da2adc5218c85cde900be04c684f37dc50c591b7a1"
WL2_COURTLISTENER_AUDIT_SHA256 = "8a715a979b671a76df82bfbaf952459c60e47a148b4f69c7a45525feb150d9d2"
WL2_LDA_AUDIT_SHA256 = "05907473609dfe0515dad815b60932c6d8ae6cb7b02d4a4591714761ca06cfbd"
WL2_FEC_CANDIDATE_AUDIT_SHA256 = "b100fce6a27e297616eff0db84262a0fa0257afd6ebda36a7adc8e9db5850976"
# Wave 2B (seed-v35) digest-pinned blind-audit strata (WITNESS-PUBLIC-MINT, 2 intra-witness dedupe strata, 175/175 SAME).
WPM_OFFICIAL_DEDUPE_AUDIT_PIN = "wit-public-mint-official-dedupe-audit"
WPM_REPEAT_DEDUPE_AUDIT_PIN = "wit-public-mint-repeat-dedupe-audit"
WPM_OFFICIAL_DEDUPE_STRATUM = "person:ct_witness_appearance~ct_witness_appearance@witness-public-mint-official-dedupe@v1"
WPM_REPEAT_DEDUPE_STRATUM = "person:ct_witness_appearance~ct_witness_appearance@witness-public-mint-repeat-dedupe@v1"
WPM_OFFICIAL_DEDUPE_AUDIT_SHA256 = "a1ed6af6ea53bbdc7af8a3fa5dac145387585c0c0b4124285019bbf86293646d"
WPM_REPEAT_DEDUPE_AUDIT_SHA256 = "0438d8101220203ca8cba034abd0f019eb8b7a4b0f688bfb2d7f488db778de69"
# Wave 3 (seed-v36) digest-pinned 100%-census blind-audit strata (WITNESS-BIO-EXPANSION, 6 strata, 110/110 SAME, 0 PII).
WBE_CONTACT_HMAC_CT_AUDIT_PIN = "wit-bio-exp-contact-hmac-audit"
WBE_DOMAIN_BAR_ORCID_CT_AUDIT_PIN = "wit-bio-exp-domain-bar-orcid-ct-audit"
WBE_DOMAIN_BAR_ORCID_LDA_AUDIT_PIN = "wit-bio-exp-domain-bar-orcid-lda-audit"
WBE_3BA_CAREER_ORG_CT_AUDIT_PIN = "wit-bio-exp-3ba-career-org-ct-audit"
WBE_3BA_CAREER_ORG_LDA_AUDIT_PIN = "wit-bio-exp-3ba-career-org-lda-audit"
WBE_HMAC_REPEAT_DEDUPE_AUDIT_PIN = "wit-bio-exp-hmac-repeat-dedupe-audit"
WBE_CONTACT_HMAC_CT_STRATUM = "person:ct_witness_appearance~ct_witness_appearance@witness-bio-contact-hmac@v1"
WBE_DOMAIN_BAR_ORCID_CT_STRATUM = "person:ct_witness_appearance~ct_witness_appearance@witness-bio-domain-bar-orcid@v1"
WBE_DOMAIN_BAR_ORCID_LDA_STRATUM = "person:ct_witness_appearance~lda_lobbyist@witness-bio-domain-bar-orcid@v1"
WBE_3BA_CAREER_ORG_CT_STRATUM = "person:ct_witness_appearance~ct_witness_appearance@witness-bio-3ba-career-org@v1"
WBE_3BA_CAREER_ORG_LDA_STRATUM = "person:ct_witness_appearance~lda_lobbyist@witness-bio-3ba-career-org@v1"
WBE_HMAC_REPEAT_DEDUPE_STRATUM = "person:ct_witness_appearance~ct_witness_appearance@witness-bio-hmac-repeat-dedupe@v1"
WBE_CONTACT_HMAC_CT_AUDIT_SHA256 = "772455173e9e76019d6990074d9230a4881a69ea4bcca30c0bad2587ddf1b8e1"
WBE_DOMAIN_BAR_ORCID_CT_AUDIT_SHA256 = "b9e193291cc1df3ebfa6263b2599b6d342a33c9951043fce7e203cbad136947c"
WBE_DOMAIN_BAR_ORCID_LDA_AUDIT_SHA256 = "595d3142a440d5e6f0d9a3b68a083e082c6c6564d06c1b5cc5bb0113b615a6e9"
WBE_3BA_CAREER_ORG_CT_AUDIT_SHA256 = "d8ba00127286ad573487778b2a929bb3c447806b1a7bc736c56c66b5be4275a1"
WBE_3BA_CAREER_ORG_LDA_AUDIT_SHA256 = "7f80f0bdd68d8dd6f4584ec156f2ee6144980efe064e3e8c3048085d30274fd3"
WBE_HMAC_REPEAT_DEDUPE_AUDIT_SHA256 = "3a902b66085d8317c009f17c9f9033c6050c61ffafa3056004ff17eaaacfcae1"
# Wave 4 (seed-v37) digest-pinned blind-audit strata (WITNESS-ALL-PUBLIC-MINT, 5 merge-bearing strata, 262/262 SAME, 0 PII).
WAPM_LINK_EXISTING_BIO_AUDIT_PIN = "wit-all-mint-link-existing-bio-audit"
WAPM_LINK_EXISTING_LDA_AUDIT_PIN = "wit-all-mint-link-existing-lda-audit"
WAPM_LINK_EXISTING_NOM_AUDIT_PIN = "wit-all-mint-link-existing-nom-audit"
WAPM_LINK_EXISTING_CT_AUDIT_PIN = "wit-all-mint-link-existing-ct-audit"
WAPM_DEDUPE_CT_AUDIT_PIN = "wit-all-mint-dedupe-ct-audit"
WAPM_LINK_EXISTING_BIO_STRATUM = "person:bioguide~ct_witness_appearance@witness-all-link-existing@v1"
WAPM_LINK_EXISTING_LDA_STRATUM = "person:ct_witness_appearance~lda_lobbyist@witness-all-link-existing@v1"
WAPM_LINK_EXISTING_NOM_STRATUM = "person:ct_witness_appearance~senate_nomination@witness-all-link-existing@v1"
WAPM_LINK_EXISTING_CT_STRATUM = "person:ct_witness_appearance~ct_witness_appearance@witness-all-link-existing@v1"
WAPM_DEDUPE_CT_STRATUM = "person:ct_witness_appearance~ct_witness_appearance@witness-all-dedupe@v1"
WAPM_LINK_EXISTING_BIO_AUDIT_SHA256 = "91684348fd99ab5ad165b3b8727c5bc73d3250db498df0398a3c0f3ab81825d2"
WAPM_LINK_EXISTING_LDA_AUDIT_SHA256 = "94da8176c648fc44445f8ecb8c31942850de80c117249cb9aefb0b4af176e4ae"
WAPM_LINK_EXISTING_NOM_AUDIT_SHA256 = "16c56e21b8b0fbfc011685b540ac89bb33cdb46f6bfbefbdb0029fd0ed9664cf"
WAPM_LINK_EXISTING_CT_AUDIT_SHA256 = "b9fbfbde1752dca93ca892cb989ecf80c2e59204b57172edc9fcf2f41ca16583"
WAPM_DEDUPE_CT_AUDIT_SHA256 = "1301f2336dc3ef1e056faeacac58227eedcdc27a9d3ac211a41e8a0a6193cadf"
# Wave 5 (seed-v38) digest-pinned blind-audit strata (WITNESS-CLEANUP-RECOVERY, 12 merge-bearing strata, 426/426 SAME, 0 PII).
WCR_LINK_BIO_AUDIT_PIN = "wit-cleanup-link-bio-audit"
WCR_LINK_CL_AUDIT_PIN = "wit-cleanup-link-cl-audit"
WCR_LINK_FEC_AUDIT_PIN = "wit-cleanup-link-fec-audit"
WCR_LINK_LDA_AUDIT_PIN = "wit-cleanup-link-lda-audit"
WCR_LINK_NOM_AUDIT_PIN = "wit-cleanup-link-nom-audit"
WCR_LINK_CT_AUDIT_PIN = "wit-cleanup-link-ct-audit"
WCR_MERGE_CT_AUDIT_PIN = "wit-cleanup-merge-ct-audit"
WCR_MERGE_FEC_AUDIT_PIN = "wit-cleanup-merge-fec-audit"
WCR_MERGE_LDA_AUDIT_PIN = "wit-cleanup-merge-lda-audit"
WCR_MERGE_NOM_AUDIT_PIN = "wit-cleanup-merge-nom-audit"
WCR_MERGE_LDA_NOM_AUDIT_PIN = "wit-cleanup-merge-lda-nom-audit"
WCR_DEDUPE_CT_AUDIT_PIN = "wit-cleanup-dedupe-ct-audit"
WCR_LINK_BIO_STRATUM = "person:bioguide~ct_witness_appearance@witness-cleanup-link-existing@v1"
WCR_LINK_CL_STRATUM = "person:courtlistener_person~ct_witness_appearance@witness-cleanup-link-existing@v1"
WCR_LINK_FEC_STRATUM = "person:ct_witness_appearance~fec_candidate@witness-cleanup-link-existing@v1"
WCR_LINK_LDA_STRATUM = "person:ct_witness_appearance~lda_lobbyist@witness-cleanup-link-existing@v1"
WCR_LINK_NOM_STRATUM = "person:ct_witness_appearance~senate_nomination@witness-cleanup-link-existing@v1"
WCR_LINK_CT_STRATUM = "person:ct_witness_appearance~ct_witness_appearance@witness-cleanup-link-existing@v1"
WCR_MERGE_CT_STRATUM = "person:ct_witness_appearance~ct_witness_appearance@witness-cleanup-merge@v1"
WCR_MERGE_FEC_STRATUM = "person:ct_witness_appearance~fec_candidate@witness-cleanup-merge@v1"
WCR_MERGE_LDA_STRATUM = "person:ct_witness_appearance~lda_lobbyist@witness-cleanup-merge@v1"
WCR_MERGE_NOM_STRATUM = "person:ct_witness_appearance~senate_nomination@witness-cleanup-merge@v1"
WCR_MERGE_LDA_NOM_STRATUM = "person:lda_lobbyist~senate_nomination@witness-cleanup-merge@v1"
WCR_DEDUPE_CT_STRATUM = "person:ct_witness_appearance~ct_witness_appearance@witness-cleanup-dedupe@v1"
WCR_LINK_BIO_AUDIT_SHA256 = "1e6a90198b8c2e32f829be460e7df37e9e9542761c58d0f4d3e57fd6cc15cbad"
WCR_LINK_CL_AUDIT_SHA256 = "8e8616d0ddead03b1001456b84752b871fc776ff3696ae3e40c6b1b9380f644b"
WCR_LINK_FEC_AUDIT_SHA256 = "d67d1308cb516429fec9b515b214e023889b7986512010a6ee2af9323b358617"
WCR_LINK_LDA_AUDIT_SHA256 = "539c48c4cf21b5707448929b3ef3dd6dd6e034b6f2c73b7bd394b638d034b08b"
WCR_LINK_NOM_AUDIT_SHA256 = "8ac066ee821c2419b4adbbeea2057382809276aa32ef365eef37ab185f12463f"
WCR_LINK_CT_AUDIT_SHA256 = "2626b68b71e1c876ec26fed568808b511f6bb16bce07c745fa200e95a65e0961"
WCR_MERGE_CT_AUDIT_SHA256 = "7ad40108540a88e2e2713ac209c0e39cc4d9c8a2716934603cdc7b69c9325138"
WCR_MERGE_FEC_AUDIT_SHA256 = "5a2fd15f9f324870d1d8dc12b7c37079199ad2f1fad5ecf6d449e3a12245010b"
WCR_MERGE_LDA_AUDIT_SHA256 = "d1966a62a02d54ac380052f4ad51fd3c90feacf272bca55b3e839747eafa4d4f"
WCR_MERGE_NOM_AUDIT_SHA256 = "0c70cdf5be2d3dc34e8a3baf9d9629c512d35cfde837af5fd5861094377484d4"
WCR_MERGE_LDA_NOM_AUDIT_SHA256 = "6c0827c8259d68b170e72b18cdbe7e7975655127251d3017c2ef97a53e512b5c"
WCR_DEDUPE_CT_AUDIT_SHA256 = "c41cf622504277b847eaed5bce25bee84536bc14d831eee7514b8b24339c711d"
# Wave 6 (seed-v39) digest-pinned blind-audit strata (WITNESS-FULL-CONSOLIDATION, 20 merge-bearing strata, 1,326/1,326 SAME, 0 PII).
WFC_MERGE_BIO_BIO_CT_AUDIT_PIN = "wit-full-consol-merge-bio-bio-ct-audit"
WFC_LINK_BIO_CT_AUDIT_PIN = "wit-full-consol-link-bio-ct-audit"
WFC_MERGE_EXT_CL_CT_AUDIT_PIN = "wit-full-consol-merge-ext-cl-ct-audit"
WFC_MERGE_CTX_CT_CT_AUDIT_PIN = "wit-full-consol-merge-ctx-ct-ct-audit"
WFC_DEDUPE_CT_CT_AUDIT_PIN = "wit-full-consol-dedupe-ct-ct-audit"
WFC_LINK_CT_CT_AUDIT_PIN = "wit-full-consol-link-ct-ct-audit"
WFC_MERGE_RARE_CT_CT_AUDIT_PIN = "wit-full-consol-merge-rare-ct-ct-audit"
WFC_MERGE_EXT_CT_FEC_AUDIT_PIN = "wit-full-consol-merge-ext-ct-fec-audit"
WFC_MERGE_EXT_CT_FJC_AUDIT_PIN = "wit-full-consol-merge-ext-ct-fjc-audit"
WFC_LINK_CT_FJC_AUDIT_PIN = "wit-full-consol-link-ct-fjc-audit"
WFC_MERGE_CTX_CT_LDA_AUDIT_PIN = "wit-full-consol-merge-ctx-ct-lda-audit"
WFC_MERGE_EXT_CT_LDA_AUDIT_PIN = "wit-full-consol-merge-ext-ct-lda-audit"
WFC_LINK_CT_LDA_AUDIT_PIN = "wit-full-consol-link-ct-lda-audit"
WFC_MERGE_RARE_CT_LDA_AUDIT_PIN = "wit-full-consol-merge-rare-ct-lda-audit"
WFC_MERGE_EXT_CT_NOM_AUDIT_PIN = "wit-full-consol-merge-ext-ct-nom-audit"
WFC_LINK_CT_NOM_AUDIT_PIN = "wit-full-consol-link-ct-nom-audit"
WFC_MERGE_EXT_FJC_LDA_AUDIT_PIN = "wit-full-consol-merge-ext-fjc-lda-audit"
WFC_MERGE_CTX_LDA_LDA_AUDIT_PIN = "wit-full-consol-merge-ctx-lda-lda-audit"
WFC_MERGE_RARE_LDA_LDA_AUDIT_PIN = "wit-full-consol-merge-rare-lda-lda-audit"
WFC_MERGE_EXT_LDA_NOM_AUDIT_PIN = "wit-full-consol-merge-ext-lda-nom-audit"
WFC_MERGE_BIO_BIO_CT_STRATUM = "person:bioguide~ct_witness_appearance@witness-consolidation-bioguide@v1"
WFC_LINK_BIO_CT_STRATUM = "person:bioguide~ct_witness_appearance@witness-consolidation-link-existing@v1"
WFC_MERGE_EXT_CL_CT_STRATUM = "person:courtlistener_person~ct_witness_appearance@witness-consolidation-external@v1"
WFC_MERGE_CTX_CT_CT_STRATUM = "person:ct_witness_appearance~ct_witness_appearance@witness-consolidation-ctx@v1"
WFC_DEDUPE_CT_CT_STRATUM = "person:ct_witness_appearance~ct_witness_appearance@witness-consolidation-dedupe@v1"
WFC_LINK_CT_CT_STRATUM = "person:ct_witness_appearance~ct_witness_appearance@witness-consolidation-link-existing@v1"
WFC_MERGE_RARE_CT_CT_STRATUM = "person:ct_witness_appearance~ct_witness_appearance@witness-consolidation-rare@v1"
WFC_MERGE_EXT_CT_FEC_STRATUM = "person:ct_witness_appearance~fec_candidate@witness-consolidation-external@v1"
WFC_MERGE_EXT_CT_FJC_STRATUM = "person:ct_witness_appearance~fjc@witness-consolidation-external@v1"
WFC_LINK_CT_FJC_STRATUM = "person:ct_witness_appearance~fjc@witness-consolidation-link-existing@v1"
WFC_MERGE_CTX_CT_LDA_STRATUM = "person:ct_witness_appearance~lda_lobbyist@witness-consolidation-ctx@v1"
WFC_MERGE_EXT_CT_LDA_STRATUM = "person:ct_witness_appearance~lda_lobbyist@witness-consolidation-external@v1"
WFC_LINK_CT_LDA_STRATUM = "person:ct_witness_appearance~lda_lobbyist@witness-consolidation-link-existing@v1"
WFC_MERGE_RARE_CT_LDA_STRATUM = "person:ct_witness_appearance~lda_lobbyist@witness-consolidation-rare@v1"
WFC_MERGE_EXT_CT_NOM_STRATUM = "person:ct_witness_appearance~senate_nomination@witness-consolidation-external@v1"
WFC_LINK_CT_NOM_STRATUM = "person:ct_witness_appearance~senate_nomination@witness-consolidation-link-existing@v1"
WFC_MERGE_EXT_FJC_LDA_STRATUM = "person:fjc~lda_lobbyist@witness-consolidation-external@v1"
WFC_MERGE_CTX_LDA_LDA_STRATUM = "person:lda_lobbyist~lda_lobbyist@witness-consolidation-ctx@v1"
WFC_MERGE_RARE_LDA_LDA_STRATUM = "person:lda_lobbyist~lda_lobbyist@witness-consolidation-rare@v1"
WFC_MERGE_EXT_LDA_NOM_STRATUM = "person:lda_lobbyist~senate_nomination@witness-consolidation-external@v1"
WFC_MERGE_BIO_BIO_CT_AUDIT_SHA256 = "a2f0858f1652ec075b7bb84e9bd30783de2a3ef2e69c8f8d28ab976755b56934"
WFC_LINK_BIO_CT_AUDIT_SHA256 = "01089df146bee92dbc4077344c2462a515a43d9e81a98494506987aaaef660a5"
WFC_MERGE_EXT_CL_CT_AUDIT_SHA256 = "3ed7d9cbb891ab9af23da148dd2798ffcbd32dcaaf2a6a32e634162610b5ad69"
WFC_MERGE_CTX_CT_CT_AUDIT_SHA256 = "c4f7e558b9a74254182102d4cc737d891fdb1a63a28d97d2eddff1756f73b0c8"
WFC_DEDUPE_CT_CT_AUDIT_SHA256 = "d5a3e8621d4101fca83ed00ffdcf0e6ed2bb42633e63c78e4b83057c4c0d16e7"
WFC_LINK_CT_CT_AUDIT_SHA256 = "8781fa497150d001cad31d9367826983d27f8ea3aad2e97f56b3533b8a34d350"
WFC_MERGE_RARE_CT_CT_AUDIT_SHA256 = "34d762927202b0487027ef6fc467d74bfe9e8b7c72f49d3c949eda5bac336e43"
WFC_MERGE_EXT_CT_FEC_AUDIT_SHA256 = "93ef525cb8a26fb78d9081bd3e30e3c33b80e3ea4a21be5bb4704ca7c59d68bc"
WFC_MERGE_EXT_CT_FJC_AUDIT_SHA256 = "9bd57cf0dbbb201fa5259ed8177b9c753b97f4b1a0a4cde39a8c311963cd053f"
WFC_LINK_CT_FJC_AUDIT_SHA256 = "0697026e0582cc5cab88c688002658018b05d52076d328155288e05968e50254"
WFC_MERGE_CTX_CT_LDA_AUDIT_SHA256 = "4aee3ca9668c33d3241639e73ffc6337e181fe14b53058df2a732400f2e613ce"
WFC_MERGE_EXT_CT_LDA_AUDIT_SHA256 = "14f6746ac1c242a6736e309330f8f306617224791133dcbfd43adf714209ec8e"
WFC_LINK_CT_LDA_AUDIT_SHA256 = "0993482c0c3089020c9e56d22a679850c381a7c543993e0433fcb48a58db1496"
WFC_MERGE_RARE_CT_LDA_AUDIT_SHA256 = "0e334747e607d782a58c9c28bdf9c0fb0e6684e3a9b85507b7703825bcd3f6c3"
WFC_MERGE_EXT_CT_NOM_AUDIT_SHA256 = "3615e483bea0b502d89079c22b032e1d099aec2a9eb975a4dd0931fa7703378b"
WFC_LINK_CT_NOM_AUDIT_SHA256 = "c803e1bddf6fdfd340e5bed2f11852e91ab02c3036ee06f629a450bb096515c3"
WFC_MERGE_EXT_FJC_LDA_AUDIT_SHA256 = "0a39e01f5b5e48dafb82e57835dc6e24760fb6ce99576757b198fb5dbc6c64ba"
WFC_MERGE_CTX_LDA_LDA_AUDIT_SHA256 = "c3cd0e59e46479166ae18235dabf10bdc898ae8c100bf8f763397aace4f8aaec"
WFC_MERGE_RARE_LDA_LDA_AUDIT_SHA256 = "6b8eebb86b0ce29057d8996c11b3dae1bac38e347a177a15e41cda539929399f"
WFC_MERGE_EXT_LDA_NOM_AUDIT_SHA256 = "f7736d39286d2379e891b03a58ef13df1531a0e961998f662029a0d026dca7c0"
# Wave 7 (seed-v40) digest-pinned blind-audit strata (WITNESS-ORG-CONSOLIDATION, 6 merge-bearing strata, 347/347 SAME, 0 PII).
WOC_MERGE_BIO_CT_AUDIT_PIN = "wit-org-consol-merge-bio-ct-audit"
WOC_MERGE_CTX_CT_CT_AUDIT_PIN = "wit-org-consol-merge-ctx-ct-ct-audit"
WOC_MERGE_CAB_CT_FJC_AUDIT_PIN = "wit-org-consol-merge-cab-ct-fjc-audit"
WOC_MERGE_CAB_CT_LDA_AUDIT_PIN = "wit-org-consol-merge-cab-ct-lda-audit"
WOC_MERGE_CTX_CT_LDA_AUDIT_PIN = "wit-org-consol-merge-ctx-ct-lda-audit"
WOC_MERGE_CAB_CT_NOM_AUDIT_PIN = "wit-org-consol-merge-cab-ct-nom-audit"
WOC_MERGE_BIO_CT_STRATUM = "person:bioguide~ct_witness_appearance@witness-v40-bioguide@v1"
WOC_MERGE_CTX_CT_CT_STRATUM = "person:ct_witness_appearance~ct_witness_appearance@witness-v40-ctx-org@v1"
WOC_MERGE_CAB_CT_FJC_STRATUM = "person:ct_witness_appearance~fjc@witness-v40-cabinet-ext@v1"
WOC_MERGE_CAB_CT_LDA_STRATUM = "person:ct_witness_appearance~lda_lobbyist@witness-v40-cabinet-ext@v1"
WOC_MERGE_CTX_CT_LDA_STRATUM = "person:ct_witness_appearance~lda_lobbyist@witness-v40-ctx-org@v1"
WOC_MERGE_CAB_CT_NOM_STRATUM = "person:ct_witness_appearance~senate_nomination@witness-v40-cabinet-ext@v1"
WOC_MERGE_BIO_CT_AUDIT_SHA256 = "7f5162be594e3255b894a9dac50785900dadc9cfb8baa5b3519c8c8acd6987fa"
WOC_MERGE_CTX_CT_CT_AUDIT_SHA256 = "73c4f23abdd45191caa6ab03186352dfa6170ec3aa160c10d3d448a5dbee078a"
WOC_MERGE_CAB_CT_FJC_AUDIT_SHA256 = "5e8db7636223ef821f7e1aaea6956cfb814bbca4040b2ce66868e519bae2c08e"
WOC_MERGE_CAB_CT_LDA_AUDIT_SHA256 = "55fb28e4317170336cfc8b284da572df8ebdb24bc030311a2b28027eda70ce88"
WOC_MERGE_CTX_CT_LDA_AUDIT_SHA256 = "4a40e29cb7d342340539c4ca69153bd59570806b7a7bab5812304443284c8f98"
WOC_MERGE_CAB_CT_NOM_AUDIT_SHA256 = "de9091ed7a4284802426fb92e49a6c101ab7b5a48a6be16b1786733acccd5a70"
# Wave 2C (ss-0f84, owner A1 ratification 2026-12-25) digest-pinned 100%-census blind-audit strata
# (PERSON-CORROBORATION, 10 strata, 309/309 SAME = 129 LittleSis precheck + 180/180 blind census, 0 conflicts).
W2C_CENSUS_AUDIT_PIN = "person-corrob-wave2c-census-180"
W2C_CENSUS_AUDIT_SHA256 = "3cf27c1c6646fd25aae8a19f939c4ce4b832af0a0c676b61c258f9f5258d162e"
W2C_LDA_GAP_STRATUM = "person:ct_witness_appearance~lda_lobbyist@person-corrob-lda_lobbyist-gap_6_to_20y@v1"
W2C_LDA_TIGHT_STRATUM = "person:ct_witness_appearance~lda_lobbyist@person-corrob-lda_lobbyist-overlap_or_gap_le_5y@v1"
W2C_PLUM_GAP_STRATUM = "person:ct_witness_appearance~opm_plum_appointee@person-corrob-opm_plum-gap_6_to_20y@v1"
W2C_PLUM_TIGHT_STRATUM = "person:ct_witness_appearance~opm_plum_appointee@person-corrob-opm_plum-overlap_or_gap_le_5y@v1"
W2C_SEC_GAP_STRATUM = "person:ct_witness_appearance~sec_person@person-corrob-sec_s16-gap_6_to_20y@v1"
W2C_SEC_TIGHT_STRATUM = "person:ct_witness_appearance~sec_person@person-corrob-sec_s16-overlap_or_gap_le_5y@v1"
W2C_NOM_GAP_STRATUM = "person:ct_witness_appearance~senate_nomination@person-corrob-senate_nom-gap_6_to_20y@v1"
W2C_NOM_TIGHT_STRATUM = "person:ct_witness_appearance~senate_nomination@person-corrob-senate_nom-overlap_or_gap_le_5y@v1"
W2C_STATE_GAP_STRATUM = "person:ct_witness_appearance~state_lobbyist@person-corrob-state_lobbyist-gap_6_to_20y@v1"
W2C_STATE_TIGHT_STRATUM = "person:ct_witness_appearance~state_lobbyist@person-corrob-state_lobbyist-overlap_or_gap_le_5y@v1"
WAVE2C_WITNESS_STRATA_FRAMES: tuple[tuple[str, int], ...] = (
    (W2C_LDA_GAP_STRATUM, 8),
    (W2C_LDA_TIGHT_STRATUM, 10),
    (W2C_PLUM_GAP_STRATUM, 8),
    (W2C_PLUM_TIGHT_STRATUM, 183),
    (W2C_SEC_GAP_STRATUM, 18),
    (W2C_SEC_TIGHT_STRATUM, 71),
    (W2C_NOM_GAP_STRATUM, 1),
    (W2C_NOM_TIGHT_STRATUM, 7),
    (W2C_STATE_GAP_STRATUM, 1),
    (W2C_STATE_TIGHT_STRATUM, 2),
)
# Individual E4 human adjudications (Heffernan, Bartlett) are per-pair owner verdicts, not automated/rule strata.
# Rule ratifications (`owner:rule-ratification@...`) are NOT exempted: they cover bulk rule output and must be audited.
OWNER_ADJUDICATION_ACTOR = "owner:adjudication"
# Systems that attach only as biographical/reference attributes on a bioguide legislator under the estimated
# attribute methods (`people_attribute`, pooled N_h = 57,762 in est-v1/est-v3). Fail-closed: any other person
# system pair or method is treated as merge-bearing and refused unless covered by the precision estimate.
ATTRIBUTE_ONLY_PERSON_SYSTEMS: frozenset[str] = frozenset({
    "ballotpedia", "cspan", "google_entity_id", "govtrack", "house_history",
    "lis", "maplight", "opensecrets", "pictorial", "thomas", "votesmart", "wikipedia",
})
ESTIMATED_ATTRIBUTE_METHODS: frozenset[str] = frozenset({
    "upstream-crosswalk@feb08e19f01fbdb257645874b700e6f5ed24ccec",
    "wikidata@2026-12-04",
})
# The estimate's label inputs (its `inputs` block) -> the pins that must carry those exact bytes.
LABEL_PINS: Mapping[tuple[str, ...], str] = {
    ("labels_A",): "est-labels-a", ("labels_B",): "est-labels-b",
    ("b2_topup", "labels_A"): "est-b2-labels-a", ("b2_topup", "labels_B"): "est-b2-labels-b",
}
DESCRIPTION = (f"People merge-bearing precision: the pooled stratified one-sided {1 - ALPHA:.0%} Clopper-Pearson "
               f"lower bound (design effective size), recomputed from the pinned estimate, labels and post-estimate "
               f"audit evidence over every active merge-bearing person stratum in the release, must be at least "
               f"{THRESHOLD}. The Monte Carlo cross-check is report-only (owner ruling 2026-12-05).")
ORG_DESCRIPTION = (f"Organization merge-bearing precision (Wave 4B): the pooled stratified one-sided {1 - ALPHA:.0%} "
                   f"lower bound over every active merge-bearing organization stratum in the release (excluding only "
                   f"seed-fixture@* and individual owner:adjudication verdicts; never exempting er-cascade* or "
                   f"owner:rule-ratification@*), recomputed from digest-pinned audit evidence, must be at least "
                   f"{THRESHOLD} (200/200 fails closed; >= 299/299 CP 1s or >= 268/268 Wilson 1s at 0 errors).")
ORG_POST_ESTIMATE_AUDIT_REGISTRY: tuple[PostEstimateAuditEntry, ...] = ()


def _betacf(a: float, b: float, x: float) -> float:
    """Continued fraction of the regularized incomplete beta (modified Lentz)."""
    tiny, eps = 1e-300, 3e-16
    qab, qap, qam = a + b, a + 1.0, a - 1.0
    c, d = 1.0, 1.0 - qab * x / qap
    d = 1.0 / (d if abs(d) > tiny else tiny)
    h = d
    for m in range(1, 10_000):
        m2 = 2 * m
        aa = m * (b - m) * x / ((qam + m2) * (a + m2))
        d, c = 1.0 + aa * d, 1.0 + aa / c
        d, c = 1.0 / (d if abs(d) > tiny else tiny), (c if abs(c) > tiny else tiny)
        h *= d * c
        aa = -(a + m) * (qab + m) * x / ((a + m2) * (qap + m2))
        d, c = 1.0 + aa * d, 1.0 + aa / c
        d, c = 1.0 / (d if abs(d) > tiny else tiny), (c if abs(c) > tiny else tiny)
        delta = d * c
        h *= delta
        if abs(delta - 1.0) < eps:
            return h
    raise ArithmeticError(f"incomplete beta did not converge for a={a}, b={b}, x={x}")


def beta_cdf(x: float, a: float, b: float) -> float:
    """The regularized incomplete beta I_x(a, b): the Beta(a, b) distribution function."""
    if x <= 0.0:
        return 0.0
    if x >= 1.0:
        return 1.0
    front = math.exp(math.lgamma(a + b) - math.lgamma(a) - math.lgamma(b) + a * math.log(x) + b * math.log1p(-x))
    if x < (a + 1.0) / (a + b + 2.0):
        return front * _betacf(a, b, x) / a
    return 1.0 - front * _betacf(b, a, 1.0 - x) / b


def beta_ppf(q: float, a: float, b: float) -> float:
    """The Beta(a, b) quantile at q, by bisection on the distribution function (monotone; 200 halvings)."""
    lo, hi = 0.0, 1.0
    for _ in range(200):
        mid = (lo + hi) / 2
        if beta_cdf(mid, a, b) < q:
            lo = mid
        else:
            hi = mid
    return (lo + hi) / 2


def pooled_lower(strata: Sequence[Mapping[str, Any]]) -> dict[str, float]:
    """The estimate's pooled stratified point, design effective size and one-sided lower bound over strata rows
    (N_h, census, n, successes); strata with no labels are dropped (EST/estimate_v3.py `weighted`)."""
    used = [s for s in strata if s["n"] > 0 and s["N_h"] > 0]
    if not used:
        raise ValueError("Precision gate: no labeled non-empty strata to bound")
    total = sum(s["N_h"] for s in used)
    weights = [s["N_h"] / total for s in used]
    point = sum(w * s["successes"] / s["n"] for w, s in zip(weights, used, strict=True))
    kish = sum(w * w * (1 - s["n"] / s["N_h"]) / s["n"] for w, s in zip(weights, used, strict=True)
               if not (s["census"] or s["n"] >= s["N_h"]))
    n = sum(s["n"] for s in used)
    if kish == 0:
        return {"point": point, "n": n, "n_eff": float("nan"), "one_sided_lower": point}
    n_eff = min(1 / kish, n)
    x = point * n_eff
    return {"point": point, "n": n, "n_eff": n_eff,
            "one_sided_lower": 0.0 if x <= 0 else beta_ppf(ALPHA, x, n_eff - x + 1)}


def _is_estimated_person_attribute(left: str, right: str, method: str) -> bool:
    if method not in ESTIMATED_ATTRIBUTE_METHODS:
        return False
    if left == "bioguide" and right in ATTRIBUTE_ONLY_PERSON_SYSTEMS:
        return True
    return right == "bioguide" and left in ATTRIBUTE_ONLY_PERSON_SYSTEMS


def person_merge_bearing_counts(judgements: Sequence[Mapping[str, Any]]) -> dict[str, int]:
    """Count active (unretracted) positive merge-bearing person judgements by stratum key
    `person:<left>~<right>@<method_version>`.

    Excludes constructed `seed-fixture@*` rows, individual E4 human adjudications (`actor == 'owner:adjudication'`),
    and the estimated `people_attribute` systems. Everything else — including `owner:rule-ratification@...` witness
    links and any new person system pair or method — is counted and must be covered by the precision gate."""
    counts: Counter[str] = Counter()
    for row in judgements:
        if row.get("entity_kind") != "person" or row.get("judgement") != "positive" or row.get("retracted_at") is not None:
            continue
        method = row["method_version"]
        if method.startswith("seed-fixture@") or row.get("actor") == OWNER_ADJUDICATION_ACTOR:
            continue
        left, right = sorted((row["left_source_system"], row["right_source_system"]))
        if _is_estimated_person_attribute(left, right, method):
            continue
        counts[f"person:{left}~{right}@{method}"] += 1
    return dict(sorted(counts.items()))


_SHA256_RE = re.compile(r"^[0-9a-f]{64}$")


def _is_exact_int(value: Any) -> bool:
    return isinstance(value, int) and not isinstance(value, bool)


def _require_int(value: Any, name: str) -> int:
    if not _is_exact_int(value):
        raise TypeError(f"{name} must be an int (not {type(value).__name__}): {value!r}")
    return value


@dataclass(frozen=True, slots=True)
class PostEstimateAuditEntry:
    """One digest-pinned post-estimate audit stratum folded into the people precision gate."""

    stratum: str
    evidence_pin: str
    N_h: int
    n: int
    successes: int
    census: bool = False
    optional: bool = False
    expected_sha256: str | None = None
    validator: Callable[[bytes], None] | None = None

    def __post_init__(self) -> None:
        _require_int(self.N_h, f"PostEstimateAuditEntry({self.stratum!r}).N_h")
        _require_int(self.n, f"PostEstimateAuditEntry({self.stratum!r}).n")
        _require_int(self.successes, f"PostEstimateAuditEntry({self.stratum!r}).successes")
        if not isinstance(self.census, bool):
            raise TypeError(f"PostEstimateAuditEntry({self.stratum!r}).census must be bool")
        if not isinstance(self.optional, bool):
            raise TypeError(f"PostEstimateAuditEntry({self.stratum!r}).optional must be bool")
        if self.N_h < 1:
            raise ValueError(f"PostEstimateAuditEntry({self.stratum!r}): N_h must be >= 1, got {self.N_h}")
        if self.n < 1 or self.n > self.N_h:
            raise ValueError(f"PostEstimateAuditEntry({self.stratum!r}): n={self.n} must be in [1, {self.N_h}]")
        if self.successes < 0 or self.successes > self.n:
            raise ValueError(
                f"PostEstimateAuditEntry({self.stratum!r}): successes={self.successes} must be in [0, {self.n}]"
            )
        if self.expected_sha256 is not None:
            if not isinstance(self.expected_sha256, str) or not _SHA256_RE.fullmatch(self.expected_sha256):
                raise ValueError(
                    f"PostEstimateAuditEntry({self.stratum!r}): expected_sha256 must be 64 lowercase hex chars, "
                    f"got {self.expected_sha256!r}"
                )


@dataclass(frozen=True, slots=True)
class ProposedStratum:
    """A candidate new stratum to simulate or size against the pooled Clopper-Pearson lower bound."""

    stratum_id: str
    N_h: int
    expected_errors: int = 0
    n_h: int | None = None
    census: bool = False

    def __post_init__(self) -> None:
        _require_int(self.N_h, f"ProposedStratum({self.stratum_id!r}).N_h")
        _require_int(self.expected_errors, f"ProposedStratum({self.stratum_id!r}).expected_errors")
        if self.n_h is not None:
            _require_int(self.n_h, f"ProposedStratum({self.stratum_id!r}).n_h")
        if not isinstance(self.census, bool):
            raise TypeError(f"ProposedStratum({self.stratum_id!r}).census must be bool")
        if self.N_h < 1:
            raise ValueError(f"ProposedStratum({self.stratum_id!r}): N_h must be >= 1, got {self.N_h}")
        if self.expected_errors < 0 or self.expected_errors > self.N_h:
            raise ValueError(
                f"ProposedStratum({self.stratum_id!r}): expected_errors={self.expected_errors} "
                f"must be in [0, {self.N_h}]"
            )
        if self.n_h is not None and (self.n_h < 1 or self.n_h > self.N_h):
            raise ValueError(
                f"ProposedStratum({self.stratum_id!r}): n_h={self.n_h} must be in [1, {self.N_h}]"
            )


def _validate_witness_audit_20(raw: bytes) -> None:
    audit_text = raw.decode("utf-8")
    if ("person-identity-review/1" not in audit_text
            or "**3,370**" not in audit_text
            or "**20 / 20 SAME. Zero different, zero unsure.**" not in audit_text):
        raise ValueError(f"Precision gate: pinned {WITNESS_AUDIT_PIN} does not record the 20/20 SAME audit of 3,370 "
                         "person-identity-review/1 pairs")


def _validate_voteview_r2_diff(raw: bytes) -> None:
    diff = json.loads(raw)
    new_icpsrs = diff.get("new_distinct_icpsr", 0) - diff.get("old_distinct_icpsr", 0)
    tedford = any(r.get("bioguide_id") == "T000493" and r.get("icpsr") == "22573" for r in diff.get("added", ()))
    if (diff.get("identity_field_changes_count") != 0 or diff.get("bioguide_icpsr_remaps") != {}
            or diff.get("removed_count") != 0 or new_icpsrs != 1 or not tedford):
        raise ValueError(f"Precision gate: pinned {VOTEVIEW_R2_DIFF_PIN} does not match the 1-row Voteview R2 "
                         "identity delta (T000493 <-> 22573, zero remaps or identity changes)")


def make_json_audit_validator(
    *,
    stratum: str,
    N_h: int,
    n: int,
    successes: int,
    census: bool = False,
) -> Callable[[bytes], None]:
    """Return a byte validator for structured JSON blind-audit artifacts (Waves 2/3/4)."""

    def _validate(raw: bytes) -> None:
        try:
            payload = json.loads(raw)
        except Exception as exc:  # noqa: BLE001
            raise ValueError(f"Precision gate: audit artifact for {stratum!r} is not valid JSON") from exc
        if not isinstance(payload, Mapping):
            raise ValueError(f"Precision gate: audit artifact for {stratum!r} must be a JSON object")
        for key in ("N_h", "n", "successes"):
            if not _is_exact_int(payload.get(key)):
                raise ValueError(
                    f"Precision gate: pinned JSON audit for {stratum!r} field {key!r} must be int, "
                    f"got {type(payload.get(key)).__name__}"
                )
        raw_census = payload.get("census", False)
        if not isinstance(raw_census, bool):
            raise ValueError(
                f"Precision gate: pinned JSON audit for {stratum!r} field 'census' must be bool, "
                f"got {type(raw_census).__name__}"
            )
        expected = {"stratum": stratum, "N_h": N_h, "n": n, "successes": successes, "census": census}
        actual = {
            "stratum": payload.get("stratum"),
            "N_h": payload.get("N_h"),
            "n": payload.get("n"),
            "successes": payload.get("successes"),
            "census": raw_census,
        }
        if actual != expected:
            raise ValueError(
                f"Precision gate: pinned JSON audit for {stratum!r} disagrees with registry "
                f"(expected {expected}, got {actual})"
            )
        if "errors" in payload:
            if not _is_exact_int(payload["errors"]) or payload["errors"] != n - successes:
                raise ValueError(
                    f"Precision gate: pinned JSON audit for {stratum!r} has inconsistent errors={payload['errors']!r} "
                    f"vs n - successes={n - successes}"
                )

    return _validate


def make_multi_stratum_json_audit_validator(
    *,
    stratum: str,
    N_h: int,
    n: int,
    successes: int,
    census: bool = False,
) -> Callable[[bytes], None]:
    """Return a byte validator for a multi-stratum structured JSON blind-audit census artifact (Wave 2C)."""

    def _validate(raw: bytes) -> None:
        try:
            payload = json.loads(raw)
        except Exception as exc:  # noqa: BLE001
            raise ValueError(f"Precision gate: audit artifact for {stratum!r} is not valid JSON") from exc
        if not isinstance(payload, Mapping):
            raise ValueError(f"Precision gate: audit artifact for {stratum!r} must be a JSON object")
        strata_map = payload.get("strata")
        if not isinstance(strata_map, Mapping) or stratum not in strata_map:
            raise ValueError(
                f"Precision gate: multi-stratum JSON audit artifact is missing stratum {stratum!r}"
            )
        entry = strata_map[stratum]
        if not isinstance(entry, Mapping):
            raise ValueError(
                f"Precision gate: multi-stratum JSON audit entry for {stratum!r} must be an object"
            )
        for key in ("N_h", "n", "successes"):
            if not _is_exact_int(entry.get(key)):
                raise ValueError(
                    f"Precision gate: pinned JSON audit for {stratum!r} field {key!r} must be int, "
                    f"got {type(entry.get(key)).__name__}"
                )
        raw_census = entry.get("census", False)
        if not isinstance(raw_census, bool):
            raise ValueError(
                f"Precision gate: pinned JSON audit for {stratum!r} field 'census' must be bool, "
                f"got {type(raw_census).__name__}"
            )
        expected = {"stratum": stratum, "N_h": N_h, "n": n, "successes": successes, "census": census}
        actual = {
            "stratum": entry.get("stratum"),
            "N_h": entry.get("N_h"),
            "n": entry.get("n"),
            "successes": entry.get("successes"),
            "census": raw_census,
        }
        if actual != expected:
            raise ValueError(
                f"Precision gate: pinned JSON audit for {stratum!r} disagrees with registry "
                f"(expected {expected}, got {actual})"
            )
        if "errors" in entry:
            if not _is_exact_int(entry["errors"]) or entry["errors"] != n - successes:
                raise ValueError(
                    f"Precision gate: pinned JSON audit for {stratum!r} has inconsistent errors={entry['errors']!r} "
                    f"vs n - successes={n - successes}"
                )
        if "littlesis_conflicts" in entry:
            if not _is_exact_int(entry["littlesis_conflicts"]) or entry["littlesis_conflicts"] != 0:
                raise ValueError(
                    f"Precision gate: pinned JSON audit for {stratum!r} records non-zero "
                    f"littlesis_conflicts={entry['littlesis_conflicts']!r}"
                )
        if "uncertain" in entry:
            if not _is_exact_int(entry["uncertain"]) or entry["uncertain"] != 0:
                raise ValueError(
                    f"Precision gate: pinned JSON audit for {stratum!r} records non-zero "
                    f"uncertain={entry['uncertain']!r}"
                )
        if "pooled_summary" in payload:
            pooled = payload["pooled_summary"]
            if not isinstance(pooled, Mapping):
                raise ValueError(
                    f"Precision gate: multi-stratum JSON audit pooled_summary must be a JSON object, "
                    f"got {type(pooled).__name__}"
                )
            if successes == n:
                for zero_key in ("errors", "confirmed_false", "uncertain", "littlesis_conflicts"):
                    if zero_key in pooled and (not _is_exact_int(pooled[zero_key]) or pooled[zero_key] != 0):
                        raise ValueError(
                            f"Precision gate: multi-stratum JSON audit pooled_summary.{zero_key}="
                            f"{pooled[zero_key]!r} must be 0"
                        )

    return _validate


def _make_parquet_census_validator(
    *,
    stratum: str,
    expected_rows: int,
    expected_method: str,
    expected_grade: str = "E1",
) -> Callable[[bytes], None]:
    """Return a byte validator for a digest-pinned E1 deterministic bridge Parquet census table."""

    def _validate(raw: bytes) -> None:
        import pyarrow.parquet as pq

        try:
            tbl = pq.read_table(
                io.BytesIO(raw),
                columns=["entity_kind", "judgement", "evidence_grade", "method_version"],
            )
        except Exception as exc:  # noqa: BLE001
            raise ValueError(f"Precision gate: pinned Parquet census for {stratum!r} is unreadable") from exc
        if tbl.num_rows != expected_rows:
            raise ValueError(
                f"Precision gate: pinned Parquet census for {stratum!r} has {tbl.num_rows} rows "
                f"(expected {expected_rows})"
            )
        for col, expected_val in (
            ("entity_kind", "person"),
            ("judgement", "positive"),
            ("evidence_grade", expected_grade),
            ("method_version", expected_method),
        ):
            vals = set(tbl[col].to_pylist())
            if vals != {expected_val}:
                raise ValueError(
                    f"Precision gate: pinned Parquet census for {stratum!r} column {col!r} has {sorted(vals)!r}, "
                    f"expected [{expected_val!r}]"
                )

    return _validate


# Explicit, digest-pinned registry of post-estimate audit strata folded on top of `est-v3`.
# Wave 2/3/4 blind audits register new PostEstimateAuditEntry rows here (with expected_sha256 + validator).
# ss-kykh. This census covers the admitted subset. Held candidates are in the
# same record for reproducibility, but they are not positive judgements.
LDA_ALIAS_COUNT = 34
LDA_ALIAS_STRATUM = "person:lda_lobbyist~lda_lobbyist@lda-lobbyist-dedupe-alias@v1"
LDA_ALIAS_AUDIT = PostEstimateAuditEntry(
    stratum=LDA_ALIAS_STRATUM, evidence_pin="lda-audit-alias", optional=True,
    N_h=LDA_ALIAS_COUNT, n=LDA_ALIAS_COUNT, successes=LDA_ALIAS_COUNT, census=True,
    expected_sha256="98166de2602c09455cf5da8cf85532b36b465558ca7968935d791a4b8c07278e",
    validator=make_json_audit_validator(
        stratum=LDA_ALIAS_STRATUM, N_h=LDA_ALIAS_COUNT, n=LDA_ALIAS_COUNT, successes=LDA_ALIAS_COUNT, census=True,
    ),
)


POST_ESTIMATE_AUDIT_REGISTRY: tuple[PostEstimateAuditEntry, ...] = (
    PostEstimateAuditEntry(
        stratum=WITNESS_STRATUM,
        evidence_pin=WITNESS_AUDIT_PIN,
        N_h=3370,
        n=20,
        successes=20,
        census=False,
        optional=False,
        validator=_validate_witness_audit_20,
    ),
    PostEstimateAuditEntry(
        stratum=VOTEVIEW_R2_STRATUM,
        evidence_pin=VOTEVIEW_R2_DIFF_PIN,
        N_h=1,
        n=1,
        successes=1,
        census=True,
        optional=True,
        validator=_validate_voteview_r2_diff,
    ),
    PostEstimateAuditEntry(
        stratum=CL_FJC_STRATUM,
        evidence_pin=CL_FJC_BRIDGE_PIN,
        N_h=3710,
        n=3710,
        successes=3710,
        census=True,
        optional=True,
        expected_sha256=CL_FJC_BRIDGE_SHA256,
        validator=_make_parquet_census_validator(
            stratum=CL_FJC_STRATUM,
            expected_rows=3710,
            expected_method="courtlistener-fjc-bridge@2026-12-03",
        ),
    ),
    PostEstimateAuditEntry(
        stratum=SCDB_SCOTUS_STRATUM,
        evidence_pin=SCDB_SCOTUS_BRIDGE_PIN,
        N_h=117,
        n=117,
        successes=117,
        census=True,
        optional=True,
        expected_sha256=SCDB_SCOTUS_BRIDGE_SHA256,
        validator=_make_parquet_census_validator(
            stratum=SCDB_SCOTUS_STRATUM,
            expected_rows=117,
            expected_method="scdb-scotus-bridge@2026-12-03",
        ),
    ),
    PostEstimateAuditEntry(
        stratum=WITNESS_V2_STRATUM,
        evidence_pin=WITNESS_V2_AUDIT_PIN,
        N_h=522,
        n=50,
        successes=50,
        census=False,
        optional=True,
        expected_sha256=WITNESS_V2_AUDIT_SHA256,
        validator=make_json_audit_validator(
            stratum=WITNESS_V2_STRATUM,
            N_h=522,
            n=50,
            successes=50,
            census=False,
        ),
    ),
    # Wave 3A (ss-uwj0): Civilian U.S. Senate Presidential Nominations (4 audited strata).
    PostEstimateAuditEntry(
        stratum=NOM_INTRA_STRATUM,
        evidence_pin=NOM_INTRA_AUDIT_PIN,
        N_h=3126,
        n=30,
        successes=30,
        census=False,
        optional=True,
        expected_sha256=NOM_INTRA_AUDIT_SHA256,
        validator=make_json_audit_validator(
            stratum=NOM_INTRA_STRATUM,
            N_h=3126,
            n=30,
            successes=30,
            census=False,
        ),
    ),
    PostEstimateAuditEntry(
        stratum=NOM_FJC_STRATUM,
        evidence_pin=NOM_FJC_AUDIT_PIN,
        N_h=1453,
        n=15,
        successes=15,
        census=False,
        optional=True,
        expected_sha256=NOM_FJC_AUDIT_SHA256,
        validator=make_json_audit_validator(
            stratum=NOM_FJC_STRATUM,
            N_h=1453,
            n=15,
            successes=15,
            census=False,
        ),
    ),
    PostEstimateAuditEntry(
        stratum=NOM_BIO_STRATUM,
        evidence_pin=NOM_BIO_AUDIT_PIN,
        N_h=219,
        n=15,
        successes=15,
        census=False,
        optional=True,
        expected_sha256=NOM_BIO_AUDIT_SHA256,
        validator=make_json_audit_validator(
            stratum=NOM_BIO_STRATUM,
            N_h=219,
            n=15,
            successes=15,
            census=False,
        ),
    ),
    PostEstimateAuditEntry(
        stratum=NOM_NON_A3_STRATUM,
        evidence_pin=NOM_NON_A3_AUDIT_PIN,
        N_h=78,
        n=78,
        successes=78,
        census=True,
        optional=True,
        expected_sha256=NOM_NON_A3_AUDIT_SHA256,
        validator=make_json_audit_validator(
            stratum=NOM_NON_A3_STRATUM,
            N_h=78,
            n=78,
            successes=78,
            census=True,
        ),
    ),
    # Wave 3B and ss-kykh.
    LDA_ALIAS_AUDIT,
    PostEstimateAuditEntry(
        stratum=LDA_CORROB_STRATUM,
        evidence_pin=LDA_CORROB_AUDIT_PIN,
        N_h=7909,
        n=62,
        successes=62,
        census=False,
        optional=True,
        expected_sha256=LDA_CORROB_AUDIT_SHA256,
        validator=make_json_audit_validator(
            stratum=LDA_CORROB_STRATUM,
            N_h=7909,
            n=62,
            successes=62,
            census=False,
        ),
    ),
    PostEstimateAuditEntry(
        stratum=LDA_MIDNAME_STRATUM,
        evidence_pin=LDA_MIDNAME_AUDIT_PIN,
        N_h=1622,
        n=18,
        successes=18,
        census=False,
        optional=True,
        expected_sha256=LDA_MIDNAME_AUDIT_SHA256,
        validator=make_json_audit_validator(
            stratum=LDA_MIDNAME_STRATUM,
            N_h=1622,
            n=18,
            successes=18,
            census=False,
        ),
    ),
    PostEstimateAuditEntry(
        stratum=LDA_BIO_MOC_STRATUM,
        evidence_pin=LDA_BIO_MOC_AUDIT_PIN,
        N_h=474,
        n=15,
        successes=15,
        census=False,
        optional=True,
        expected_sha256=LDA_BIO_MOC_AUDIT_SHA256,
        validator=make_json_audit_validator(
            stratum=LDA_BIO_MOC_STRATUM,
            N_h=474,
            n=15,
            successes=15,
            census=False,
        ),
    ),
    # Wave 3C (ss-uwj0): Link-only CT Federal Civilian Official Witnesses (3 audited strata).
    PostEstimateAuditEntry(
        stratum=CT_OFFICIALS_BIO_STRATUM,
        evidence_pin=CT_OFFICIALS_BIO_AUDIT_PIN,
        N_h=7907,
        n=63,
        successes=63,
        census=False,
        optional=True,
        expected_sha256=CT_OFFICIALS_BIO_AUDIT_SHA256,
        validator=make_json_audit_validator(
            stratum=CT_OFFICIALS_BIO_STRATUM,
            N_h=7907,
            n=63,
            successes=63,
            census=False,
        ),
    ),
    PostEstimateAuditEntry(
        stratum=CT_OFFICIALS_FJC_STRATUM,
        evidence_pin=CT_OFFICIALS_FJC_AUDIT_PIN,
        N_h=369,
        n=15,
        successes=15,
        census=False,
        optional=True,
        expected_sha256=CT_OFFICIALS_FJC_AUDIT_SHA256,
        validator=make_json_audit_validator(
            stratum=CT_OFFICIALS_FJC_STRATUM,
            N_h=369,
            n=15,
            successes=15,
            census=False,
        ),
    ),
    PostEstimateAuditEntry(
        stratum=CT_OFFICIALS_NOM_STRATUM,
        evidence_pin=CT_OFFICIALS_NOM_AUDIT_PIN,
        N_h=9242,
        n=68,
        successes=68,
        census=False,
        optional=True,
        expected_sha256=CT_OFFICIALS_NOM_AUDIT_SHA256,
        validator=make_json_audit_validator(
            stratum=CT_OFFICIALS_NOM_STRATUM,
            N_h=9242,
            n=68,
            successes=68,
            census=False,
        ),
    ),
    # Wave 4A-1 (ss-si6u): Public FEC Federal Candidates (2 audited strata: 100-pair stratified dedupe + 37-pair spine-link census).
    PostEstimateAuditEntry(
        stratum=FEC_DEDUPE_STRATUM,
        evidence_pin=FEC_DEDUPE_AUDIT_PIN,
        N_h=2730,
        n=100,
        successes=100,
        census=False,
        optional=True,
        expected_sha256=FEC_DEDUPE_AUDIT_SHA256,
        validator=make_json_audit_validator(
            stratum=FEC_DEDUPE_STRATUM,
            N_h=2730,
            n=100,
            successes=100,
            census=False,
        ),
    ),
    PostEstimateAuditEntry(
        stratum=FEC_SPINE_LINK_STRATUM,
        evidence_pin=FEC_SPINE_LINK_AUDIT_PIN,
        N_h=37,
        n=37,
        successes=37,
        census=True,
        optional=True,
        expected_sha256=FEC_SPINE_LINK_AUDIT_SHA256,
        validator=make_json_audit_validator(
            stratum=FEC_SPINE_LINK_STRATUM,
            N_h=37,
            n=37,
            successes=37,
            census=True,
        ),
    ),
    # Wave 2A (seed-v35): Link-only CT Witness Expansion (WITNESS-LINKS-V2, 6 strata, 313/313 blind audit, 0 errors).
    PostEstimateAuditEntry(
        stratum=WL2_BIOGUIDE_RECOVERY_STRATUM,
        evidence_pin=WL2_BIOGUIDE_RECOVERY_AUDIT_PIN,
        N_h=91,
        n=91,
        successes=91,
        census=True,
        optional=True,
        expected_sha256=WL2_BIOGUIDE_RECOVERY_AUDIT_SHA256,
        validator=make_json_audit_validator(
            stratum=WL2_BIOGUIDE_RECOVERY_STRATUM,
            N_h=91,
            n=91,
            successes=91,
            census=True,
        ),
    ),
    PostEstimateAuditEntry(
        stratum=WL2_FORMER_MOC_STRATUM,
        evidence_pin=WL2_FORMER_MOC_AUDIT_PIN,
        N_h=257,
        n=50,
        successes=50,
        census=False,
        optional=True,
        expected_sha256=WL2_FORMER_MOC_AUDIT_SHA256,
        validator=make_json_audit_validator(
            stratum=WL2_FORMER_MOC_STRATUM,
            N_h=257,
            n=50,
            successes=50,
            census=False,
        ),
    ),
    PostEstimateAuditEntry(
        stratum=WL2_NOMINEE_POSITION_STRATUM,
        evidence_pin=WL2_NOMINEE_POSITION_AUDIT_PIN,
        N_h=1744,
        n=30,
        successes=30,
        census=False,
        optional=True,
        expected_sha256=WL2_NOMINEE_POSITION_AUDIT_SHA256,
        validator=make_json_audit_validator(
            stratum=WL2_NOMINEE_POSITION_STRATUM,
            N_h=1744,
            n=30,
            successes=30,
            census=False,
        ),
    ),
    PostEstimateAuditEntry(
        stratum=WL2_COURTLISTENER_STRATUM,
        evidence_pin=WL2_COURTLISTENER_AUDIT_PIN,
        N_h=52,
        n=52,
        successes=52,
        census=True,
        optional=True,
        expected_sha256=WL2_COURTLISTENER_AUDIT_SHA256,
        validator=make_json_audit_validator(
            stratum=WL2_COURTLISTENER_STRATUM,
            N_h=52,
            n=52,
            successes=52,
            census=True,
        ),
    ),
    PostEstimateAuditEntry(
        stratum=WL2_LDA_STRATUM,
        evidence_pin=WL2_LDA_AUDIT_PIN,
        N_h=4494,
        n=60,
        successes=60,
        census=False,
        optional=True,
        expected_sha256=WL2_LDA_AUDIT_SHA256,
        validator=make_json_audit_validator(
            stratum=WL2_LDA_STRATUM,
            N_h=4494,
            n=60,
            successes=60,
            census=False,
        ),
    ),
    PostEstimateAuditEntry(
        stratum=WL2_FEC_CANDIDATE_STRATUM,
        evidence_pin=WL2_FEC_CANDIDATE_AUDIT_PIN,
        N_h=493,
        n=30,
        successes=30,
        census=False,
        optional=True,
        expected_sha256=WL2_FEC_CANDIDATE_AUDIT_SHA256,
        validator=make_json_audit_validator(
            stratum=WL2_FEC_CANDIDATE_STRATUM,
            N_h=493,
            n=30,
            successes=30,
            census=False,
        ),
    ),
    # Wave 2B (seed-v35): Corroborated Public Witness Mint (WITNESS-PUBLIC-MINT, 2 strata, 175/175 blind audit, 0 errors).
    PostEstimateAuditEntry(
        stratum=WPM_OFFICIAL_DEDUPE_STRATUM,
        evidence_pin=WPM_OFFICIAL_DEDUPE_AUDIT_PIN,
        N_h=15064,
        n=75,
        successes=75,
        census=False,
        optional=True,
        expected_sha256=WPM_OFFICIAL_DEDUPE_AUDIT_SHA256,
        validator=make_json_audit_validator(
            stratum=WPM_OFFICIAL_DEDUPE_STRATUM,
            N_h=15064,
            n=75,
            successes=75,
            census=False,
        ),
    ),
    PostEstimateAuditEntry(
        stratum=WPM_REPEAT_DEDUPE_STRATUM,
        evidence_pin=WPM_REPEAT_DEDUPE_AUDIT_PIN,
        N_h=17462,
        n=100,
        successes=100,
        census=False,
        optional=True,
        expected_sha256=WPM_REPEAT_DEDUPE_AUDIT_SHA256,
        validator=make_json_audit_validator(
            stratum=WPM_REPEAT_DEDUPE_STRATUM,
            N_h=17462,
            n=100,
            successes=100,
            census=False,
        ),
    ),
    # Wave 3 (seed-v36): Bio-Signal & Verified 3B-A Witness Expansion (WITNESS-BIO-EXPANSION, 6 census strata, 110/110 SAME, 0 errors).
    PostEstimateAuditEntry(
        stratum=WBE_CONTACT_HMAC_CT_STRATUM,
        evidence_pin=WBE_CONTACT_HMAC_CT_AUDIT_PIN,
        N_h=36,
        n=36,
        successes=36,
        census=True,
        optional=True,
        expected_sha256=WBE_CONTACT_HMAC_CT_AUDIT_SHA256,
        validator=make_json_audit_validator(
            stratum=WBE_CONTACT_HMAC_CT_STRATUM,
            N_h=36,
            n=36,
            successes=36,
            census=True,
        ),
    ),
    PostEstimateAuditEntry(
        stratum=WBE_DOMAIN_BAR_ORCID_CT_STRATUM,
        evidence_pin=WBE_DOMAIN_BAR_ORCID_CT_AUDIT_PIN,
        N_h=26,
        n=26,
        successes=26,
        census=True,
        optional=True,
        expected_sha256=WBE_DOMAIN_BAR_ORCID_CT_AUDIT_SHA256,
        validator=make_json_audit_validator(
            stratum=WBE_DOMAIN_BAR_ORCID_CT_STRATUM,
            N_h=26,
            n=26,
            successes=26,
            census=True,
        ),
    ),
    PostEstimateAuditEntry(
        stratum=WBE_DOMAIN_BAR_ORCID_LDA_STRATUM,
        evidence_pin=WBE_DOMAIN_BAR_ORCID_LDA_AUDIT_PIN,
        N_h=2,
        n=2,
        successes=2,
        census=True,
        optional=True,
        expected_sha256=WBE_DOMAIN_BAR_ORCID_LDA_AUDIT_SHA256,
        validator=make_json_audit_validator(
            stratum=WBE_DOMAIN_BAR_ORCID_LDA_STRATUM,
            N_h=2,
            n=2,
            successes=2,
            census=True,
        ),
    ),
    PostEstimateAuditEntry(
        stratum=WBE_3BA_CAREER_ORG_CT_STRATUM,
        evidence_pin=WBE_3BA_CAREER_ORG_CT_AUDIT_PIN,
        N_h=26,
        n=26,
        successes=26,
        census=True,
        optional=True,
        expected_sha256=WBE_3BA_CAREER_ORG_CT_AUDIT_SHA256,
        validator=make_json_audit_validator(
            stratum=WBE_3BA_CAREER_ORG_CT_STRATUM,
            N_h=26,
            n=26,
            successes=26,
            census=True,
        ),
    ),
    PostEstimateAuditEntry(
        stratum=WBE_3BA_CAREER_ORG_LDA_STRATUM,
        evidence_pin=WBE_3BA_CAREER_ORG_LDA_AUDIT_PIN,
        N_h=2,
        n=2,
        successes=2,
        census=True,
        optional=True,
        expected_sha256=WBE_3BA_CAREER_ORG_LDA_AUDIT_SHA256,
        validator=make_json_audit_validator(
            stratum=WBE_3BA_CAREER_ORG_LDA_STRATUM,
            N_h=2,
            n=2,
            successes=2,
            census=True,
        ),
    ),
    PostEstimateAuditEntry(
        stratum=WBE_HMAC_REPEAT_DEDUPE_STRATUM,
        evidence_pin=WBE_HMAC_REPEAT_DEDUPE_AUDIT_PIN,
        N_h=18,
        n=18,
        successes=18,
        census=True,
        optional=True,
        expected_sha256=WBE_HMAC_REPEAT_DEDUPE_AUDIT_SHA256,
        validator=make_json_audit_validator(
            stratum=WBE_HMAC_REPEAT_DEDUPE_STRATUM,
            N_h=18,
            n=18,
            successes=18,
            census=True,
        ),
    ),
    # Wave 4 (seed-v37): All Clean Human Congressional Witness Public Mint (5 audited merge-bearing strata, 262/262 SAME).
    PostEstimateAuditEntry(
        stratum=WAPM_LINK_EXISTING_BIO_STRATUM,
        evidence_pin=WAPM_LINK_EXISTING_BIO_AUDIT_PIN,
        N_h=1,
        n=1,
        successes=1,
        census=True,
        optional=True,
        expected_sha256=WAPM_LINK_EXISTING_BIO_AUDIT_SHA256,
        validator=make_json_audit_validator(
            stratum=WAPM_LINK_EXISTING_BIO_STRATUM,
            N_h=1,
            n=1,
            successes=1,
            census=True,
        ),
    ),
    PostEstimateAuditEntry(
        stratum=WAPM_LINK_EXISTING_LDA_STRATUM,
        evidence_pin=WAPM_LINK_EXISTING_LDA_AUDIT_PIN,
        N_h=1,
        n=1,
        successes=1,
        census=True,
        optional=True,
        expected_sha256=WAPM_LINK_EXISTING_LDA_AUDIT_SHA256,
        validator=make_json_audit_validator(
            stratum=WAPM_LINK_EXISTING_LDA_STRATUM,
            N_h=1,
            n=1,
            successes=1,
            census=True,
        ),
    ),
    PostEstimateAuditEntry(
        stratum=WAPM_LINK_EXISTING_NOM_STRATUM,
        evidence_pin=WAPM_LINK_EXISTING_NOM_AUDIT_PIN,
        N_h=60,
        n=60,
        successes=60,
        census=True,
        optional=True,
        expected_sha256=WAPM_LINK_EXISTING_NOM_AUDIT_SHA256,
        validator=make_json_audit_validator(
            stratum=WAPM_LINK_EXISTING_NOM_STRATUM,
            N_h=60,
            n=60,
            successes=60,
            census=True,
        ),
    ),
    PostEstimateAuditEntry(
        stratum=WAPM_LINK_EXISTING_CT_STRATUM,
        evidence_pin=WAPM_LINK_EXISTING_CT_AUDIT_PIN,
        N_h=715,
        n=100,
        successes=100,
        census=False,
        optional=True,
        expected_sha256=WAPM_LINK_EXISTING_CT_AUDIT_SHA256,
        validator=make_json_audit_validator(
            stratum=WAPM_LINK_EXISTING_CT_STRATUM,
            N_h=715,
            n=100,
            successes=100,
            census=False,
        ),
    ),
    PostEstimateAuditEntry(
        stratum=WAPM_DEDUPE_CT_STRATUM,
        evidence_pin=WAPM_DEDUPE_CT_AUDIT_PIN,
        N_h=597,
        n=100,
        successes=100,
        census=False,
        optional=True,
        expected_sha256=WAPM_DEDUPE_CT_AUDIT_SHA256,
        validator=make_json_audit_validator(
            stratum=WAPM_DEDUPE_CT_STRATUM,
            N_h=597,
            n=100,
            successes=100,
            census=False,
        ),
    ),
    # Wave 5 (seed-v38): Witness Cleanup, Duplicate Consolidation & Dirty-Row Recovery (12 audited merge-bearing strata, 426/426 SAME).
    *[
        PostEstimateAuditEntry(
            stratum=_s,
            evidence_pin=_p,
            N_h=_N,
            n=_n,
            successes=_n,
            census=_c,
            optional=True,
            expected_sha256=_sha,
            validator=make_json_audit_validator(stratum=_s, N_h=_N, n=_n, successes=_n, census=_c),
        )
        for _s, _p, _N, _n, _c, _sha in (
            (WCR_LINK_BIO_STRATUM, WCR_LINK_BIO_AUDIT_PIN, 15, 15, True, WCR_LINK_BIO_AUDIT_SHA256),
            (WCR_LINK_CL_STRATUM, WCR_LINK_CL_AUDIT_PIN, 3, 3, True, WCR_LINK_CL_AUDIT_SHA256),
            (WCR_LINK_FEC_STRATUM, WCR_LINK_FEC_AUDIT_PIN, 2, 2, True, WCR_LINK_FEC_AUDIT_SHA256),
            (WCR_LINK_LDA_STRATUM, WCR_LINK_LDA_AUDIT_PIN, 47, 47, True, WCR_LINK_LDA_AUDIT_SHA256),
            (WCR_LINK_NOM_STRATUM, WCR_LINK_NOM_AUDIT_PIN, 35, 35, True, WCR_LINK_NOM_AUDIT_SHA256),
            (WCR_LINK_CT_STRATUM, WCR_LINK_CT_AUDIT_PIN, 238, 100, False, WCR_LINK_CT_AUDIT_SHA256),
            (WCR_MERGE_CT_STRATUM, WCR_MERGE_CT_AUDIT_PIN, 84, 84, True, WCR_MERGE_CT_AUDIT_SHA256),
            (WCR_MERGE_FEC_STRATUM, WCR_MERGE_FEC_AUDIT_PIN, 2, 2, True, WCR_MERGE_FEC_AUDIT_SHA256),
            (WCR_MERGE_LDA_STRATUM, WCR_MERGE_LDA_AUDIT_PIN, 3, 3, True, WCR_MERGE_LDA_AUDIT_SHA256),
            (WCR_MERGE_NOM_STRATUM, WCR_MERGE_NOM_AUDIT_PIN, 29, 29, True, WCR_MERGE_NOM_AUDIT_SHA256),
            (WCR_MERGE_LDA_NOM_STRATUM, WCR_MERGE_LDA_NOM_AUDIT_PIN, 4, 4, True, WCR_MERGE_LDA_NOM_AUDIT_SHA256),
            (WCR_DEDUPE_CT_STRATUM, WCR_DEDUPE_CT_AUDIT_PIN, 135, 100, False, WCR_DEDUPE_CT_AUDIT_SHA256),
        )
    ],
    # Wave 6 (seed-v39): Catalog-Wide Witness Profile Consolidation & Final Recovery (20 audited merge-bearing strata, 1,326/1,326 SAME).
    *[
        PostEstimateAuditEntry(
            stratum=_s,
            evidence_pin=_p,
            N_h=_N,
            n=_n,
            successes=_n,
            census=_c,
            optional=True,
            expected_sha256=_sha,
            validator=make_json_audit_validator(stratum=_s, N_h=_N, n=_n, successes=_n, census=_c),
        )
        for _s, _p, _N, _n, _c, _sha in (
            (WFC_MERGE_BIO_BIO_CT_STRATUM, WFC_MERGE_BIO_BIO_CT_AUDIT_PIN, 417, 150, False, WFC_MERGE_BIO_BIO_CT_AUDIT_SHA256),
            (WFC_LINK_BIO_CT_STRATUM, WFC_LINK_BIO_CT_AUDIT_PIN, 9, 9, True, WFC_LINK_BIO_CT_AUDIT_SHA256),
            (WFC_MERGE_EXT_CL_CT_STRATUM, WFC_MERGE_EXT_CL_CT_AUDIT_PIN, 3, 3, True, WFC_MERGE_EXT_CL_CT_AUDIT_SHA256),
            (WFC_MERGE_CTX_CT_CT_STRATUM, WFC_MERGE_CTX_CT_CT_AUDIT_PIN, 4141, 150, False, WFC_MERGE_CTX_CT_CT_AUDIT_SHA256),
            (WFC_DEDUPE_CT_CT_STRATUM, WFC_DEDUPE_CT_CT_AUDIT_PIN, 1, 1, True, WFC_DEDUPE_CT_CT_AUDIT_SHA256),
            (WFC_LINK_CT_CT_STRATUM, WFC_LINK_CT_CT_AUDIT_PIN, 50, 50, True, WFC_LINK_CT_CT_AUDIT_SHA256),
            (WFC_MERGE_RARE_CT_CT_STRATUM, WFC_MERGE_RARE_CT_CT_AUDIT_PIN, 3043, 150, False, WFC_MERGE_RARE_CT_CT_AUDIT_SHA256),
            (WFC_MERGE_EXT_CT_FEC_STRATUM, WFC_MERGE_EXT_CT_FEC_AUDIT_PIN, 8, 8, True, WFC_MERGE_EXT_CT_FEC_AUDIT_SHA256),
            (WFC_MERGE_EXT_CT_FJC_STRATUM, WFC_MERGE_EXT_CT_FJC_AUDIT_PIN, 62, 62, True, WFC_MERGE_EXT_CT_FJC_AUDIT_SHA256),
            (WFC_LINK_CT_FJC_STRATUM, WFC_LINK_CT_FJC_AUDIT_PIN, 5, 5, True, WFC_LINK_CT_FJC_AUDIT_SHA256),
            (WFC_MERGE_CTX_CT_LDA_STRATUM, WFC_MERGE_CTX_CT_LDA_AUDIT_PIN, 153, 150, False, WFC_MERGE_CTX_CT_LDA_AUDIT_SHA256),
            (WFC_MERGE_EXT_CT_LDA_STRATUM, WFC_MERGE_EXT_CT_LDA_AUDIT_PIN, 107, 107, True, WFC_MERGE_EXT_CT_LDA_AUDIT_SHA256),
            (WFC_LINK_CT_LDA_STRATUM, WFC_LINK_CT_LDA_AUDIT_PIN, 6, 6, True, WFC_LINK_CT_LDA_AUDIT_SHA256),
            (WFC_MERGE_RARE_CT_LDA_STRATUM, WFC_MERGE_RARE_CT_LDA_AUDIT_PIN, 165, 150, False, WFC_MERGE_RARE_CT_LDA_AUDIT_SHA256),
            (WFC_MERGE_EXT_CT_NOM_STRATUM, WFC_MERGE_EXT_CT_NOM_AUDIT_PIN, 2538, 150, False, WFC_MERGE_EXT_CT_NOM_AUDIT_SHA256),
            (WFC_LINK_CT_NOM_STRATUM, WFC_LINK_CT_NOM_AUDIT_PIN, 256, 150, False, WFC_LINK_CT_NOM_AUDIT_SHA256),
            (WFC_MERGE_EXT_FJC_LDA_STRATUM, WFC_MERGE_EXT_FJC_LDA_AUDIT_PIN, 1, 1, True, WFC_MERGE_EXT_FJC_LDA_AUDIT_SHA256),
            (WFC_MERGE_CTX_LDA_LDA_STRATUM, WFC_MERGE_CTX_LDA_LDA_AUDIT_PIN, 3, 3, True, WFC_MERGE_CTX_LDA_LDA_AUDIT_SHA256),
            (WFC_MERGE_RARE_LDA_LDA_STRATUM, WFC_MERGE_RARE_LDA_LDA_AUDIT_PIN, 6, 6, True, WFC_MERGE_RARE_LDA_LDA_AUDIT_SHA256),
            (WFC_MERGE_EXT_LDA_NOM_STRATUM, WFC_MERGE_EXT_LDA_NOM_AUDIT_PIN, 17, 17, True, WFC_MERGE_EXT_LDA_NOM_AUDIT_SHA256),
        )
    ],
    # Wave 7 (seed-v40): Witness-to-Organization & Final Cabinet/Exact-Context Consolidation (6 audited merge-bearing strata, 347/347 SAME).
    *[
        PostEstimateAuditEntry(
            stratum=_s,
            evidence_pin=_p,
            N_h=_N,
            n=_n,
            successes=_n,
            census=_c,
            optional=True,
            expected_sha256=_sha,
            validator=make_json_audit_validator(stratum=_s, N_h=_N, n=_n, successes=_n, census=_c),
        )
        for _s, _p, _N, _n, _c, _sha in (
            ("person:bioguide~ct_witness_appearance@witness-record-review@v1",
             "witness-review-member", 1, 1, True, "98ecedabec08284515a0da53187b9032ed62d1578888155354df69dee5647313"),
            ("person:ct_witness_appearance~ct_witness_appearance@witness-record-review@v1",
             "witness-review-witness", 3, 3, True, "e8202de6166f00ae10ce26db0ee58643fa0b6be91e70fa8d9b5dfab98368417f"),
            (WOC_MERGE_BIO_CT_STRATUM, WOC_MERGE_BIO_CT_AUDIT_PIN, 12, 12, True, WOC_MERGE_BIO_CT_AUDIT_SHA256),
            (WOC_MERGE_CTX_CT_CT_STRATUM, WOC_MERGE_CTX_CT_CT_AUDIT_PIN, 543, 150, False, WOC_MERGE_CTX_CT_CT_AUDIT_SHA256),
            (WOC_MERGE_CAB_CT_FJC_STRATUM, WOC_MERGE_CAB_CT_FJC_AUDIT_PIN, 1, 1, True, WOC_MERGE_CAB_CT_FJC_AUDIT_SHA256),
            (WOC_MERGE_CAB_CT_LDA_STRATUM, WOC_MERGE_CAB_CT_LDA_AUDIT_PIN, 35, 35, True, WOC_MERGE_CAB_CT_LDA_AUDIT_SHA256),
            (WOC_MERGE_CTX_CT_LDA_STRATUM, WOC_MERGE_CTX_CT_LDA_AUDIT_PIN, 25, 25, True, WOC_MERGE_CTX_CT_LDA_AUDIT_SHA256),
            (WOC_MERGE_CAB_CT_NOM_STRATUM, WOC_MERGE_CAB_CT_NOM_AUDIT_PIN, 124, 124, True, WOC_MERGE_CAB_CT_NOM_AUDIT_SHA256),
        )
    ],
    # Wave 2C (ss-0f84, owner A1 ratification 2026-12-25): Org+Time witness-to-career unification
    # (10 census-audited merge-bearing strata, 309/309 SAME = 129 LittleSis precheck + 180/180 blind census, 0 conflicts).
    *[
        PostEstimateAuditEntry(
            stratum=_s,
            evidence_pin=W2C_CENSUS_AUDIT_PIN,
            N_h=_N,
            n=_N,
            successes=_N,
            census=True,
            optional=True,
            expected_sha256=W2C_CENSUS_AUDIT_SHA256,
            validator=make_multi_stratum_json_audit_validator(
                stratum=_s,
                N_h=_N,
                n=_N,
                successes=_N,
                census=True,
            ),
        )
        for _s, _N in WAVE2C_WITNESS_STRATA_FRAMES
    ],
)


def _post_estimate_strata(
    pins: Pins,
    *,
    registry: Sequence[PostEstimateAuditEntry] = POST_ESTIMATE_AUDIT_REGISTRY,
    collect_diagnostics: dict[str, dict[str, Any]] | None = None,
) -> dict[str, dict[str, Any]]:
    """Audited people merge-bearing strata landed after `est-v3`, each backed by its digest-pinned evidence file."""
    out: dict[str, dict[str, Any]] = {}
    for entry in registry:
        if entry.stratum in out:
            raise ValueError(f"Precision gate: duplicate post-estimate audit registry stratum {entry.stratum!r}")
        if entry.evidence_pin not in pins:
            if entry.optional:
                continue
            raise ValueError(
                f"Precision gate: required post-estimate audit pin {entry.evidence_pin!r} "
                f"for stratum {entry.stratum!r} is missing from pins"
            )
        raw = pins.bytes(entry.evidence_pin)
        pin_sha = pins[entry.evidence_pin].sha256
        raw_sha = sha256(raw).hexdigest()
        if entry.expected_sha256 is not None:
            if pin_sha != entry.expected_sha256 or raw_sha != entry.expected_sha256:
                raise ValueError(
                    f"Precision gate: digest mismatch for post-estimate audit pin {entry.evidence_pin!r} "
                    f"(expected {entry.expected_sha256[:12]}, pin {pin_sha[:12]}, bytes {raw_sha[:12]})"
                )
        if entry.validator is not None:
            entry.validator(raw)
        # Unconditional byte-to-pin digest verification even when expected_sha256 is None (fail-closed against
        # any Pins implementation or substituted bytes that bypass pins.bytes() verification).
        if raw_sha != pin_sha:
            raise ValueError(
                f"Precision gate: digest mismatch for post-estimate audit pin {entry.evidence_pin!r} "
                f"(pin {pin_sha[:12]}, bytes {raw_sha[:12]})"
            )
        if collect_diagnostics is not None and raw[:64].lstrip()[:1] == b"{":
            _collect_json_pin_diagnostic(entry.stratum, raw, collect_diagnostics)
        out[entry.stratum] = {
            "N_h": entry.N_h,
            "census": entry.census,
            "n": entry.n,
            "successes": entry.successes,
            "evidence_pin": entry.evidence_pin,
        }
    return out


def _coerce_proposed(item: ProposedStratum | Mapping[str, Any] | tuple[Any, ...]) -> ProposedStratum:
    if isinstance(item, ProposedStratum):
        return item
    if isinstance(item, tuple):
        if len(item) == 3:
            stratum_id, n_frame, expected_errors = item
            return ProposedStratum(
                str(stratum_id),
                _require_int(n_frame, "N_h"),
                _require_int(expected_errors, "expected_errors"),
            )
        if len(item) == 4:
            stratum_id, n_frame, expected_errors, n_sample = item
            return ProposedStratum(
                str(stratum_id),
                _require_int(n_frame, "N_h"),
                _require_int(expected_errors, "expected_errors"),
                None if n_sample is None else _require_int(n_sample, "n_h"),
            )
        raise ValueError(f"Expected 3- or 4-tuple for proposed stratum, got length {len(item)}")
    if isinstance(item, Mapping):
        stratum_id = str(item.get("stratum_id", item.get("stratum", "proposed")))
        n_frame = _require_int(item["N_h"], "N_h")
        raw_n = item.get("n_h", item.get("n"))
        n_sample = None if raw_n is None else _require_int(raw_n, "n_h")
        raw_census = item.get("census", False)
        if not isinstance(raw_census, bool):
            raise TypeError(f"census must be bool, got {type(raw_census).__name__}")
        if "expected_errors" in item:
            expected_errors = _require_int(item["expected_errors"], "expected_errors")
        elif "successes" in item and n_sample is not None:
            expected_errors = n_sample - _require_int(item["successes"], "successes")
        else:
            expected_errors = 0
        return ProposedStratum(stratum_id, n_frame, expected_errors, n_sample, raw_census)
    raise TypeError(f"Unsupported proposed stratum spec: {type(item).__name__}")


def _normalize_baseline_stratum(row: Mapping[str, Any]) -> dict[str, Any]:
    n_frame = _require_int(row["N_h"], "N_h")
    n_sample = _require_int(row["n"], "n")
    if "successes" in row:
        successes = _require_int(row["successes"], "successes")
    elif "expected_errors" in row:
        successes = n_sample - _require_int(row["expected_errors"], "expected_errors")
    else:
        raise KeyError("Baseline stratum must carry 'successes' or 'expected_errors'")
    raw_census = row.get("census", False)
    if not isinstance(raw_census, bool):
        raise TypeError(f"census must be bool, got {type(raw_census).__name__}")
    return {"N_h": n_frame, "census": raw_census, "n": n_sample, "successes": successes}


def simulate_pooled_lower(
    baseline_strata: Sequence[Mapping[str, Any]],
    proposed_strata: Sequence[ProposedStratum | Mapping[str, Any] | tuple[Any, ...]] = (),
    *,
    threshold: float = THRESHOLD,
) -> dict[str, Any]:
    """Evaluate `pooled_lower()` over baseline strata plus concrete proposed strata.

    Each proposed stratum may be a `ProposedStratum`, a dict (`N_h`, `n_h`/`n`, `expected_errors`/`successes`),
    or a 4-tuple `(stratum_id, N_h, expected_errors, n_h)`.
    """
    combined = [_normalize_baseline_stratum(s) for s in baseline_strata]
    for raw in proposed_strata:
        spec = _coerce_proposed(raw)
        n_sample = spec.N_h if spec.census and spec.n_h is None else spec.n_h
        if n_sample is None:
            raise ValueError(f"Proposed stratum {spec.stratum_id!r} must specify n_h (or census=True) to simulate")
        if spec.expected_errors > n_sample:
            raise ValueError(
                f"Proposed stratum {spec.stratum_id!r} has expected_errors={spec.expected_errors} > n_h={n_sample}"
            )
        combined.append({
            "N_h": spec.N_h,
            "census": spec.census or n_sample >= spec.N_h,
            "n": n_sample,
            "successes": n_sample - spec.expected_errors,
        })
    got = pooled_lower(combined)
    return {
        **got,
        "threshold": threshold,
        "clears_threshold": got["one_sided_lower"] >= threshold,
        "strata": len(combined),
        "total_N": sum(s["N_h"] for s in combined),
    }


def _allocate_budget(
    specs: Sequence[ProposedStratum],
    lows: Sequence[int],
    highs: Sequence[int],
    total_budget: int,
) -> list[int]:
    """Strictly monotone, integer-exact Kish-optimal allocator (`alloc(B+1) >= alloc(B)` componentwise).

    Incrementing stratum `i` from `k` to `k + 1` reduces Kish variance `sum N_i^2 (1/n_i - 1/N_i)` by
    `delta_i(k) = N_i^2 / (k * (k + 1))`, which is strictly decreasing in `k` (Huntington-Hill divisor
    sequence). Because the global increment priority order does not depend on `total_budget`, the resulting
    allocation is guaranteed componentwise monotone in `total_budget` (zero Alabama paradox) and globally
    minimizes integer Kish variance within `[lows, highs]`.
    """
    alloc = list(lows)
    remaining = total_budget - sum(alloc)
    if remaining <= 0:
        return alloc

    # Fast divisor jump when `remaining` is large: find largest threshold `tau` such that taking all
    # increments with `N_i^2 / (k*(k+1)) > tau` stays <= `total_budget`, leaving <= O(len(specs)) heap steps.
    k_strata = len(specs)
    if remaining > 4 * k_strata:
        max_n_sq = max(s.N_h * s.N_h for s in specs)
        lo_tau = 0.0
        hi_tau = float(max_n_sq) + 1.0

        def _count_strictly_above(tau: float) -> list[int]:
            out = list(lows)
            if tau <= 0.0:
                return list(highs)
            for idx, spec in enumerate(specs):
                # Solve N^2 / (k*(k+1)) > tau  <=>  k*(k+1) < N^2 / tau.
                rhs = (spec.N_h * spec.N_h) / tau
                k_max = int(math.floor((math.sqrt(1.0 + 4.0 * rhs) - 1.0) / 2.0))
                # Step back if floating-point rounding hit equality.
                while k_max > 0 and spec.N_h * spec.N_h <= tau * k_max * (k_max + 1):
                    k_max -= 1
                # k_max increments above k=0 means alloc reaches k_max + 1, clamped to [lows[idx], highs[idx]].
                target = max(lows[idx], min(highs[idx], k_max + 1))
                out[idx] = target
            return out

        for _ in range(90):
            mid_tau = (lo_tau + hi_tau) / 2.0
            cand = _count_strictly_above(mid_tau)
            if sum(cand) > total_budget:
                lo_tau = mid_tau
            else:
                hi_tau = mid_tau
        alloc = _count_strictly_above(hi_tau)
        remaining = total_budget - sum(alloc)

    if remaining <= 0:
        return alloc

    # Finish exact remaining increments in strict descending `(N_i^2 / (k*(k+1)), N_i, -i)` priority order.
    heap: list[tuple[float, int, int]] = []
    for idx, spec in enumerate(specs):
        k = alloc[idx]
        if k < highs[idx]:
            gain = (spec.N_h * spec.N_h) / (k * (k + 1))
            heapq.heappush(heap, (-gain, -spec.N_h, idx))

    while remaining > 0 and heap:
        _, _, idx = heapq.heappop(heap)
        alloc[idx] += 1
        remaining -= 1
        k = alloc[idx]
        if k < highs[idx]:
            spec = specs[idx]
            gain = (spec.N_h * spec.N_h) / (k * (k + 1))
            heapq.heappush(heap, (-gain, -spec.N_h, idx))

    return alloc


def plan_stratum_sample_size(
    baseline_strata: Sequence[Mapping[str, Any]],
    proposed: (
        ProposedStratum
        | Mapping[str, Any]
        | tuple[Any, ...]
        | Sequence[ProposedStratum | Mapping[str, Any] | tuple[Any, ...]]
    ),
    *,
    target_lower: float = THRESHOLD,
    min_n: int = 1,
    max_n: int | None = None,
) -> dict[str, Any]:
    """Compute the minimum blind-audit sample size `n_h` for proposed new strata to clear `target_lower`.

    Accepts a single proposed stratum (`ProposedStratum`, dict, or `(stratum_id, N_h, expected_errors)` tuple)
    or a sequence of proposed strata. Single-stratum planning finds the exact minimum integer `n_h` via binary
    search; multi-stratum planning uses a strictly monotone Kish-optimal divisor allocator and caps the total
    incremental budget at `max_n` when specified.
    """
    if isinstance(target_lower, bool) or not isinstance(target_lower, (int, float)) or not (0.0 < float(target_lower) < 1.0):
        raise ValueError(f"target_lower must be a number in (0, 1), got {target_lower!r}")
    _require_int(min_n, "min_n")
    if min_n < 1:
        raise ValueError(f"min_n must be >= 1, got {min_n}")
    if max_n is not None:
        _require_int(max_n, "max_n")
        if max_n < 1:
            raise ValueError(f"max_n must be >= 1 when specified, got {max_n}")

    single_input = (
        isinstance(proposed, (ProposedStratum, Mapping))
        or (isinstance(proposed, tuple) and len(proposed) in (3, 4) and isinstance(proposed[0], str))
    )
    items = [_coerce_proposed(proposed)] if single_input else [_coerce_proposed(x) for x in proposed]
    if not items:
        raise ValueError("plan_stratum_sample_size requires at least one proposed stratum")

    base = [_normalize_baseline_stratum(s) for s in baseline_strata]
    fixed: list[ProposedStratum] = []
    unsized: list[ProposedStratum] = []
    for spec in items:
        if spec.n_h is not None or spec.census:
            fixed.append(spec)
        else:
            unsized.append(spec)

    fixed_rows = []
    for spec in fixed:
        n_val = spec.N_h if spec.n_h is None else spec.n_h
        if spec.expected_errors > n_val:
            raise ValueError(f"Fixed stratum {spec.stratum_id!r} has expected_errors={spec.expected_errors} > n_h={n_val}")
        fixed_rows.append({
            "N_h": spec.N_h,
            "census": spec.census or n_val >= spec.N_h,
            "n": n_val,
            "successes": n_val - spec.expected_errors,
        })

    if not unsized:
        sim = pooled_lower([*base, *fixed_rows])
        per = [
            {
                "stratum_id": spec.stratum_id,
                "N_h": spec.N_h,
                "n_h": spec.N_h if spec.n_h is None else spec.n_h,
                "expected_errors": spec.expected_errors,
                "successes": (spec.N_h if spec.n_h is None else spec.n_h) - spec.expected_errors,
                "census": spec.census or (spec.n_h is not None and spec.n_h >= spec.N_h),
            }
            for spec in fixed
        ]
        feasible = sim["one_sided_lower"] >= target_lower
        return {
            "feasible": feasible,
            "target_lower": target_lower,
            "required_n": 0 if feasible else None,
            "n_h": (per[0]["n_h"] if len(per) == 1 else 0) if feasible else None,
            "per_stratum": per,
            **sim,
            "total_N": sum(s["N_h"] for s in (*base, *fixed_rows)),
            "strata": len(base) + len(fixed_rows),
        }

    lows: list[int] = []
    highs: list[int] = []
    structural_infeasible = False
    for spec in unsized:
        lo_i = max(min_n, spec.expected_errors + 1 if spec.expected_errors > 0 else 1)
        hi_i = spec.N_h if max_n is None else min(spec.N_h, max_n)
        if hi_i < spec.expected_errors or lo_i > hi_i:
            structural_infeasible = True
        lows.append(min(lo_i, hi_i))
        highs.append(hi_i)

    total_n_frame = sum(s["N_h"] for s in base) + sum(spec.N_h for spec in items)
    lo_budget = sum(lows)
    hi_budget = sum(highs) if max_n is None else min(sum(highs), max_n)
    if hi_budget < lo_budget:
        structural_infeasible = True

    def _build_per_stratum(alloc: Sequence[int]) -> list[dict[str, Any]]:
        out: list[dict[str, Any]] = []
        for spec in fixed:
            n_val = spec.N_h if spec.n_h is None else spec.n_h
            out.append({
                "stratum_id": spec.stratum_id,
                "N_h": spec.N_h,
                "n_h": n_val,
                "expected_errors": spec.expected_errors,
                "successes": n_val - spec.expected_errors,
                "census": spec.census or n_val >= spec.N_h,
            })
        for spec, n_val in zip(unsized, alloc, strict=True):
            out.append({
                "stratum_id": spec.stratum_id,
                "N_h": spec.N_h,
                "n_h": n_val,
                "expected_errors": spec.expected_errors,
                "successes": max(0, n_val - spec.expected_errors),
                "census": n_val >= spec.N_h,
            })
        return out

    def _eval_budget(budget: int) -> tuple[list[int], dict[str, float]]:
        alloc = _allocate_budget(unsized, lows, highs, budget)
        rows = [*base, *fixed_rows]
        for spec, n_val in zip(unsized, alloc, strict=True):
            successes = max(0, n_val - spec.expected_errors)
            rows.append({
                "N_h": spec.N_h,
                "census": n_val >= spec.N_h,
                "n": n_val,
                "successes": successes,
            })
        return alloc, pooled_lower(rows)

    if structural_infeasible:
        cap_alloc = _allocate_budget(unsized, [min(1, h) for h in highs], highs, max(len(unsized), hi_budget))
        cap_rows = [*base, *fixed_rows]
        for spec, n_val in zip(unsized, cap_alloc, strict=True):
            cap_rows.append({
                "N_h": spec.N_h,
                "census": n_val >= spec.N_h,
                "n": n_val,
                "successes": max(0, n_val - spec.expected_errors),
            })
        cap_res = pooled_lower(cap_rows)
        return {
            "feasible": False,
            "target_lower": target_lower,
            "required_n": None,
            "n_h": None,
            "per_stratum": _build_per_stratum(cap_alloc),
            **cap_res,
            "total_N": total_n_frame,
            "strata": len(base) + len(items),
        }

    hi_alloc, hi_res = _eval_budget(hi_budget)
    if hi_res["one_sided_lower"] < target_lower:
        return {
            "feasible": False,
            "target_lower": target_lower,
            "required_n": None,
            "n_h": None,
            "per_stratum": _build_per_stratum(hi_alloc),
            **hi_res,
            "total_N": total_n_frame,
            "strata": len(base) + len(items),
        }

    left, right = lo_budget, hi_budget
    best_alloc, best_res = hi_alloc, hi_res
    while left <= right:
        mid = (left + right) // 2
        alloc, res = _eval_budget(mid)
        if res["one_sided_lower"] >= target_lower:
            best_alloc, best_res = alloc, res
            right = mid - 1
        else:
            left = mid + 1

    required_n = sum(best_alloc)
    return {
        "feasible": True,
        "target_lower": target_lower,
        "required_n": required_n,
        "n_h": best_alloc[0] if len(unsized) == 1 and not fixed else required_n,
        "per_stratum": _build_per_stratum(best_alloc),
        **best_res,
        "total_N": total_n_frame,
        "strata": len(base) + len(items),
    }


# --- Report-only cluster-adjusted variance & recall/hold-rate diagnostics (ss-bx9u Wave 1D) ---

DEFAULT_CLUSTER_KEYS: tuple[str, ...] = (
    "cluster_id",
    "person_id",
    "entity_id",
    "hearing_id",
)
HELD_JUDGEMENT_VERDICTS: frozenset[str] = frozenset({"unsure", "hold", "held", "abstain", "abstained"})
_POSITIVE_AUDIT_VERDICTS: frozenset[str] = frozenset({
    "same", "true_positive", "tp", "match", "correct", "accept", "accepted", "positive",
})
_NEGATIVE_AUDIT_VERDICTS: frozenset[str] = frozenset({
    "different", "false_positive", "fp", "non_match", "nonmatch", "wrong", "incorrect", "reject", "rejected",
    "error", "negative",
})
_UNRESOLVED_AUDIT_VERDICTS: frozenset[str] = frozenset({
    "cannot_determine", "unsure", "uncertain", "hold", "held", "abstain", "abstained", "unknown",
})
_ROW_FALLBACK_KEYS: tuple[str, ...] = ("judgement_id", "item_id", "candidate_id", "row_id", "id")


def _require_nonneg_int(value: Any, name: str) -> int:
    ival = _require_int(value, name)
    if ival < 0:
        raise ValueError(f"{name} must be >= 0, got {ival}")
    return ival


def _require_unit_float(value: Any, name: str) -> float:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise TypeError(f"{name} must be a finite number in [0, 1], got {type(value).__name__}")
    fval = float(value)
    if not math.isfinite(fval) or not (0.0 <= fval <= 1.0):
        raise ValueError(f"{name} must be in [0, 1], got {value!r}")
    return fval


def _nonempty_scalar(value: Any) -> str | None:
    if isinstance(value, bool) or value is None:
        return None
    if isinstance(value, int):
        return str(value)
    if isinstance(value, str):
        stripped = value.strip()
        return stripped if stripped else None
    return None


def _side_endpoint_key(raw: Any, *, default_ns: str) -> str | None:
    if (scalar := _nonempty_scalar(raw)) is not None:
        return f"{default_ns}:{scalar}"
    if isinstance(raw, Mapping):
        nested_id = _nonempty_scalar(raw.get("id")) or _nonempty_scalar(raw.get("identifier"))
        if nested_id is not None:
            nested_sys = _nonempty_scalar(raw.get("system")) or default_ns
            return f"{nested_sys}:{nested_id}"
    return None


def _extract_cluster_endpoints_with_source(
    record: Mapping[str, Any],
    *,
    fallback_id: str,
    cluster_keys: Sequence[str] | None = None,
) -> tuple[tuple[str, ...], bool]:
    """Extract 1 (single-entity/hearing) or 2 (pairwise-side) canonical cluster endpoint keys.

    When `cluster_keys` is explicitly passed, extracts the first non-empty key from `cluster_keys`
    before falling back to row IDs. When `cluster_keys is None`, checks single-entity/hearing keys
    (`cluster_id`, `person_id`, `entity_id`, `hearing_id`, `target_identifier`, `external_native_id`,
    `target_anchor_identifier`), then extracts BOTH endpoints of pairwise schemas (`left_entity_id`/
    `right_entity_id`, `left_source_*`/`right_source_*`, `left`/`right`, `left_witness_key`/
    `right_witness_key`) under shared namespaces so right-side sharing and transitive `(A, B)/(B, C)`
    chains union into connected entity components.
    """
    explicit_keys = DEFAULT_CLUSTER_KEYS if cluster_keys is None else cluster_keys
    for field in explicit_keys:
        if (val := _nonempty_scalar(record.get(field))) is not None:
            return (f"{field}:{val}",), True

    if cluster_keys is None:
        if (target_id := _nonempty_scalar(record.get("target_identifier"))) is not None:
            target_sys = _nonempty_scalar(record.get("target_system")) or "target"
            return (f"{target_sys}:{target_id}",), True

        if (ext_id := _nonempty_scalar(record.get("external_native_id"))) is not None:
            return (f"external_native_id:{ext_id}",), True

        if (anchor_id := _nonempty_scalar(record.get("target_anchor_identifier"))) is not None:
            anchor_sys = _nonempty_scalar(record.get("target_anchor_system")) or "target_anchor"
            return (f"{anchor_sys}:{anchor_id}",), True

        # Pairwise entity endpoint families (shared canonical namespace across left & right sides).
        l_ent = _nonempty_scalar(record.get("left_entity_id"))
        r_ent = _nonempty_scalar(record.get("right_entity_id"))
        if l_ent is not None or r_ent is not None:
            return tuple(f"entity_id:{x}" for x in (l_ent, r_ent) if x is not None), True

        l_src = _nonempty_scalar(record.get("left_source_identifier"))
        r_src = _nonempty_scalar(record.get("right_source_identifier"))
        if l_src is not None or r_src is not None:
            pts: list[str] = []
            if l_src is not None:
                l_sys = _nonempty_scalar(record.get("left_source_system")) or "source"
                pts.append(f"{l_sys}:{l_src}")
            if r_src is not None:
                r_sys = _nonempty_scalar(record.get("right_source_system")) or "source"
                pts.append(f"{r_sys}:{r_src}")
            return tuple(pts), True

        l_side = _side_endpoint_key(record.get("left"), default_ns="side")
        r_side = _side_endpoint_key(record.get("right"), default_ns="side")
        if l_side is not None or r_side is not None:
            return tuple(x for x in (l_side, r_side) if x is not None), True

        l_wk = _nonempty_scalar(record.get("left_witness_key"))
        r_wk = _nonempty_scalar(record.get("right_witness_key"))
        if l_wk is not None or r_wk is not None:
            return tuple(f"witness_key:{x}" for x in (l_wk, r_wk) if x is not None), True

        if (wk := _nonempty_scalar(record.get("witness_key"))) is not None:
            return (f"witness_key:{wk}",), True

    for field in _ROW_FALLBACK_KEYS:
        if (val := _nonempty_scalar(record.get(field))) is not None:
            return (f"row:{val}",), False

    return (fallback_id,), False


def extract_cluster_endpoints(
    record: Mapping[str, Any],
    *,
    fallback_id: str,
    cluster_keys: Sequence[str] | None = None,
) -> tuple[str, ...]:
    """Return 1 or 2 canonical cluster endpoint keys for an audit observation, falling back to `(fallback_id,)`."""
    endpoints, _ = _extract_cluster_endpoints_with_source(
        record, fallback_id=fallback_id, cluster_keys=cluster_keys,
    )
    return endpoints


def extract_cluster_key(
    record: Mapping[str, Any],
    *,
    fallback_id: str,
    cluster_keys: Sequence[str] | None = None,
) -> str:
    """Return the primary entity/hearing cluster key for one audit observation, falling back to `fallback_id`."""
    endpoints, _ = _extract_cluster_endpoints_with_source(
        record, fallback_id=fallback_id, cluster_keys=cluster_keys,
    )
    return endpoints[0]


def _extract_record_outcome(
    record: Mapping[str, Any],
    *,
    default_success: bool | None = None,
) -> bool | None:
    """Extract binary success (`True`), error (`False`), or unresolved (`None`) from an audit record."""
    for key in ("success", "correct", "is_correct"):
        if key in record and record[key] is not None:
            val = record[key]
            if isinstance(val, bool):
                return val
            if _is_exact_int(val) and val in (0, 1):
                return bool(val)
            raise ValueError(f"Audit record field {key!r} must be bool or 0/1, got {val!r}")

    for key in ("error", "is_error"):
        if key in record and record[key] is not None:
            val = record[key]
            if isinstance(val, bool):
                return not val
            if _is_exact_int(val) and val in (0, 1):
                return not bool(val)
            raise ValueError(f"Audit record field {key!r} must be bool or 0/1, got {val!r}")

    if "verdict" in record and record["verdict"] is not None:
        raw_verdict = record["verdict"]
        if not isinstance(raw_verdict, str):
            raise ValueError(f"Audit record field 'verdict' must be str, got {type(raw_verdict).__name__}")
        token = raw_verdict.strip().lower()
        if token in _POSITIVE_AUDIT_VERDICTS:
            return True
        if token in _NEGATIVE_AUDIT_VERDICTS:
            return False
        if token in _UNRESOLVED_AUDIT_VERDICTS:
            return None
        raise ValueError(f"Unrecognized audit record verdict: {raw_verdict!r}")

    return default_success


def _cp_lower_bound(point: float, n_eff: float, alpha: float = ALPHA) -> float:
    x = point * n_eff
    if x <= 0.0:
        return 0.0
    b = max(1.0, n_eff - x + 1.0)
    return beta_ppf(alpha, x, b)


def _compute_singleton_cluster_stats(n_obs: int, successes: int) -> dict[str, Any]:
    """O(1) cluster stats for `n_obs` singleton clusters (`cluster_size == 1`): exact unclustered parity."""
    point = successes / n_obs
    srs_var = (point * (1.0 - point) / (n_obs - 1)) if n_obs > 1 else 0.0
    return {
        "n": n_obs,
        "successes": successes,
        "errors": n_obs - successes,
        "point": point,
        "clusters": n_obs,
        "mean_cluster_size": 1.0,
        "max_cluster_size": 1,
        "kish_cluster_size": 1.0,
        "sum_m2": n_obs,
        "icc_identifiable": False,
        "icc_rho_raw": None,
        "icc_rho": 0.0,
        "design_effect": 1.0,
        "worst_case_rho1_deff": 1.0,
        "kish_frankel_var_unit": srs_var,
        "srs_var_unit": srs_var,
        "kish_frankel_deff": 1.0,
    }


def _compute_cluster_stats(cluster_totals: Sequence[tuple[int, int]]) -> dict[str, Any]:
    """Clean-room within-stratum cluster statistics from `(m_c, x_c)` cluster size & success totals.

    Computes the one-way random-effects ANOVA intracluster correlation coefficient `icc_rho` (clamped
    to `[0, 1]` for conservative design effects), the Kish unequal-cluster design effect
    `deff = 1 + (m_kish - 1) * icc_rho` (where `m_kish = sum(m_c^2) / n`, identical to `m_bar` for
    equal cluster sizes and `1.0` when all `m_c == 1`), and the Kish-Frankel Taylor-linearized
    cluster ratio variance `Var_KF = (C / (C - 1)) * sum((x_c - p * m_c)^2) / n^2` (without FPC).
    For single-cluster multi-observation strata (`C == 1, n > 1`), between-cluster PSU variance and
    ANOVA ICC have 0 degrees of freedom and are reported as `None` while `design_effect = float(n)`.
    """
    if not cluster_totals:
        raise ValueError("cluster_totals must be non-empty")
    validated: list[tuple[int, int]] = []
    for idx, pair in enumerate(cluster_totals):
        if len(pair) != 2:
            raise ValueError(f"cluster_totals[{idx}] must be a (size, successes) 2-tuple")
        m_c = _require_int(pair[0], f"cluster_totals[{idx}][0]")
        x_c = _require_int(pair[1], f"cluster_totals[{idx}][1]")
        if m_c < 1:
            raise ValueError(f"cluster size must be >= 1, got {m_c}")
        if x_c < 0 or x_c > m_c:
            raise ValueError(f"cluster successes {x_c} must be in [0, {m_c}]")
        validated.append((m_c, x_c))

    n_clusters = len(validated)
    n_obs = sum(m_c for m_c, _ in validated)
    successes = sum(x_c for _, x_c in validated)

    if n_obs == n_clusters:
        return _compute_singleton_cluster_stats(n_obs, successes)

    point = successes / n_obs
    mean_cluster_size = n_obs / n_clusters
    max_cluster_size = max(m_c for m_c, _ in validated)
    sum_m2 = sum(m_c * m_c for m_c, _ in validated)
    m_kish = sum_m2 / n_obs
    srs_var = (point * (1.0 - point) / (n_obs - 1)) if n_obs > 1 else 0.0

    if n_clusters == 1:
        # Single-PSU multi-observation stratum (0 between-cluster df): PSU variance and ICC are undefined.
        return {
            "n": n_obs,
            "successes": successes,
            "errors": n_obs - successes,
            "point": point,
            "clusters": 1,
            "mean_cluster_size": float(n_obs),
            "max_cluster_size": n_obs,
            "kish_cluster_size": float(n_obs),
            "sum_m2": sum_m2,
            "icc_identifiable": False,
            "icc_rho_raw": None,
            "icc_rho": None,
            "design_effect": float(n_obs),
            "worst_case_rho1_deff": float(n_obs),
            "kish_frankel_var_unit": None,
            "srs_var_unit": srs_var,
            "kish_frankel_deff": None,
        }

    # General clustered case: C >= 2 and n > C (algebraically guarantees m0 > 1).
    # Centered sums of squares avoid catastrophic cancellation near p -> 1.
    m0 = (n_obs - m_kish) / (n_clusters - 1)
    ssb = sum(m_c * (x_c / m_c - point) ** 2 for m_c, x_c in validated)
    ssw = sum(x_c * (m_c - x_c) / m_c for m_c, x_c in validated)
    msb = ssb / (n_clusters - 1)
    msw = ssw / (n_obs - n_clusters)
    denom = msb + (m0 - 1.0) * msw

    if 0 < successes < n_obs and denom > 0.0:
        icc_identifiable = True
        icc_rho_raw: float | None = (msb - msw) / denom
        icc_rho = max(0.0, min(1.0, icc_rho_raw))
    else:
        icc_identifiable = False
        icc_rho_raw = None
        icc_rho = 0.0

    design_effect = 1.0 + (m_kish - 1.0) * icc_rho
    worst_case_rho1_deff = m_kish
    kf_var = (n_clusters / (n_clusters - 1)) * sum((x_c - point * m_c) ** 2 for m_c, x_c in validated) / (n_obs * n_obs)
    kf_deff = (kf_var / srs_var) if srs_var > 0.0 else 1.0

    return {
        "n": n_obs,
        "successes": successes,
        "errors": n_obs - successes,
        "point": point,
        "clusters": n_clusters,
        "mean_cluster_size": mean_cluster_size,
        "max_cluster_size": max_cluster_size,
        "kish_cluster_size": m_kish,
        "sum_m2": sum_m2,
        "icc_identifiable": icc_identifiable,
        "icc_rho_raw": icc_rho_raw,
        "icc_rho": icc_rho,
        "design_effect": design_effect,
        "worst_case_rho1_deff": worst_case_rho1_deff,
        "kish_frankel_var_unit": kf_var,
        "srs_var_unit": srs_var,
        "kish_frankel_deff": kf_deff,
    }


def cluster_stratum_stats(
    records: Sequence[Mapping[str, Any]],
    *,
    fallback_prefix: str = "row",
    cluster_keys: Sequence[str] | None = None,
    default_success: bool | None = None,
) -> dict[str, Any]:
    """Group audit observation records by entity/hearing cluster (with union-find over pairwise endpoints)."""
    if not records:
        raise ValueError("cluster_stratum_stats requires at least one audit record")
    parent: dict[str, str] = {}

    def _find(node: str) -> str:
        root = node
        while parent[root] != root:
            root = parent[root]
        while parent[node] != root:
            nxt = parent[node]
            parent[node] = root
            node = nxt
        return root

    def _union(a: str, b: str) -> None:
        ra, rb = _find(a), _find(b)
        if ra != rb:
            parent[rb] = ra

    obs_reps: list[tuple[str, int]] = []
    unresolved = 0
    cluster_field_hits = 0
    for idx, rec in enumerate(records):
        outcome = _extract_record_outcome(rec, default_success=default_success)
        if outcome is None:
            unresolved += 1
            continue
        endpoints, used_cluster_field = _extract_cluster_endpoints_with_source(
            rec, fallback_id=f"__row__:{fallback_prefix}:{idx}", cluster_keys=cluster_keys,
        )
        if used_cluster_field:
            cluster_field_hits += 1
        first = endpoints[0]
        if first not in parent:
            parent[first] = first
        for ep in endpoints[1:]:
            if ep not in parent:
                parent[ep] = ep
            _union(first, ep)
        obs_reps.append((first, 1 if outcome else 0))

    if not obs_reps:
        raise ValueError("cluster_stratum_stats found no labeled audit records")

    by_cluster: dict[str, list[int]] = {}
    for rep, succ in obs_reps:
        root = _find(rep)
        pair = by_cluster.get(root)
        if pair is None:
            by_cluster[root] = [1, succ]
        else:
            pair[0] += 1
            pair[1] += succ

    stats = _compute_cluster_stats([(m_c, x_c) for m_c, x_c in by_cluster.values()])
    stats["unresolved"] = unresolved
    stats["cluster_key_matched_observations"] = cluster_field_hits
    return stats


def _resolve_stratum_for_cluster_diag(
    row: Mapping[str, Any],
    idx: int,
    *,
    cluster_keys: Sequence[str] | None,
    allow_missing_frame: bool = False,
) -> dict[str, Any] | None:
    name = str(row.get("stratum", row.get("stratum_id", f"stratum_{idx}")))
    raw_census = row.get("census", False)
    if not isinstance(raw_census, bool):
        raise TypeError(f"Stratum {name!r} field 'census' must be bool, got {type(raw_census).__name__}")

    raw_n_h = row.get("N_h")
    if raw_n_h is None and allow_missing_frame:
        n_frame: int | None = None
    else:
        n_frame = _require_nonneg_int(raw_n_h, f"Stratum {name!r}.N_h")
        if n_frame == 0:
            return None

    has_records = "records" in row and row["records"] is not None
    has_clusters = "clusters" in row and row["clusters"] is not None
    if has_records and has_clusters:
        raise ValueError(f"Stratum {name!r} cannot specify both 'records' and 'clusters'")

    if has_records:
        recs = row["records"]
        if not recs:
            return None
        default_success = row.get("default_success")
        if default_success is not None and not isinstance(default_success, bool):
            raise TypeError(f"Stratum {name!r}.default_success must be bool or None")
        stats = cluster_stratum_stats(
            recs, fallback_prefix=name, cluster_keys=cluster_keys, default_success=default_success,
        )
        if "n" in row and row["n"] is not None:
            explicit_n = _require_nonneg_int(row["n"], f"Stratum {name!r}.n")
            if explicit_n != stats["n"]:
                raise ValueError(
                    f"Stratum {name!r}: labeled record count {stats['n']} disagrees with n={explicit_n}"
                )
        if "successes" in row and row["successes"] is not None:
            explicit_succ = _require_nonneg_int(row["successes"], f"Stratum {name!r}.successes")
            if explicit_succ != stats["successes"]:
                raise ValueError(
                    f"Stratum {name!r}: record successes {stats['successes']} disagrees with successes={explicit_succ}"
                )
        record_backed = True
    elif has_clusters:
        raw_clusters = row["clusters"]
        cluster_pairs = list(raw_clusters.values()) if isinstance(raw_clusters, Mapping) else list(raw_clusters)
        if not cluster_pairs:
            return None
        stats = _compute_cluster_stats(cluster_pairs)
        stats["unresolved"] = 0
        stats["cluster_key_matched_observations"] = stats["n"]
        if "n" in row and row["n"] is not None:
            explicit_n = _require_nonneg_int(row["n"], f"Stratum {name!r}.n")
            if explicit_n != stats["n"]:
                raise ValueError(
                    f"Stratum {name!r}: cluster total observations {stats['n']} disagrees with n={explicit_n}"
                )
        if "successes" in row and row["successes"] is not None:
            explicit_succ = _require_nonneg_int(row["successes"], f"Stratum {name!r}.successes")
            if explicit_succ != stats["successes"]:
                raise ValueError(
                    f"Stratum {name!r}: cluster total successes {stats['successes']} disagrees with successes={explicit_succ}"
                )
        record_backed = True
    else:
        n_sample = _require_nonneg_int(row["n"], f"Stratum {name!r}.n")
        if n_sample == 0:
            return None
        successes = _require_nonneg_int(row["successes"], f"Stratum {name!r}.successes")
        if successes > n_sample:
            raise ValueError(f"Stratum {name!r}: successes={successes} > n={n_sample}")
        stats = _compute_singleton_cluster_stats(n_sample, successes)
        stats["unresolved"] = 0
        stats["cluster_key_matched_observations"] = 0
        record_backed = False

    is_census = raw_census if n_frame is None else (raw_census or stats["n"] >= n_frame)

    return {
        "stratum": name,
        "N_h": n_frame,
        "census": is_census,
        "record_backed": record_backed,
        **stats,
    }


def _evaluate_cluster_diagnostic(
    resolved: Sequence[dict[str, Any]],
    *,
    alpha: float,
) -> dict[str, Any]:
    if not resolved:
        raise ValueError("Precision gate: no labeled non-empty strata to bound")

    has_frames = all(s["N_h"] is not None for s in resolved)
    if has_frames:
        total_frame = sum(int(s["N_h"]) for s in resolved)
        weights = [int(s["N_h"]) / total_frame for s in resolved]
    else:
        if len(resolved) != 1:
            raise ValueError("Multi-stratum cluster_precision_diagnostic requires N_h for every stratum")
        weights = [1.0]

    point = sum(w * s["point"] for w, s in zip(weights, resolved, strict=True))
    total_n = sum(s["n"] for s in resolved)
    total_clusters = sum(s["clusters"] for s in resolved)
    total_sum_m2 = sum(s["sum_m2"] for s in resolved)
    record_audited_obs = sum(s["n"] for s in resolved if s["record_backed"])

    kish_uncl = 0.0
    kish_cl = 0.0
    kish_rho1 = 0.0
    var_kf = 0.0
    var_srs = 0.0
    kf_undefined = False
    rho_num = 0.0
    rho_den = 0.0
    any_icc_identifiable = False
    any_undef_icc_noncensus = False

    for w, s in zip(weights, resolved, strict=True):
        if s["census"]:
            continue
        f_h = (s["n"] / int(s["N_h"])) if s["N_h"] is not None else 0.0
        fpc = max(0.0, 1.0 - f_h)
        v_uncl = w * w * fpc / s["n"]
        kish_uncl += v_uncl
        kish_cl += v_uncl * s["design_effect"]
        kish_rho1 += v_uncl * s["worst_case_rho1_deff"]
        if s["kish_frankel_var_unit"] is None:
            kf_undefined = True
        else:
            var_kf += w * w * fpc * s["kish_frankel_var_unit"]
        var_srs += w * w * fpc * s["srs_var_unit"]
        if s["kish_cluster_size"] > 1.0:
            if s["icc_rho"] is None:
                any_undef_icc_noncensus = True
            else:
                weight_icc = v_uncl * (s["kish_cluster_size"] - 1.0)
                rho_num += weight_icc * s["icc_rho"]
                rho_den += weight_icc
                if s["icc_identifiable"]:
                    any_icc_identifiable = True

    if rho_den > 0.0:
        pooled_icc_rho: float | None = rho_num / rho_den
    elif any_undef_icc_noncensus:
        pooled_icc_rho = None
    else:
        pooled_icc_rho = 0.0
    if kf_undefined:
        kf_se: float | None = None
        kf_deff: float | None = None
    else:
        kf_se = math.sqrt(var_kf)
        kf_deff = (var_kf / var_srs) if var_srs > 0.0 else 1.0

    if kish_uncl == 0.0:
        uncl_n_eff: float | None = None
        cl_n_eff: float | None = None
        design_effect = 1.0
        uncl_lower = point
        cl_lower = point
        worst_n_eff: float | None = None
        worst_deff = 1.0
        worst_lower = point
    else:
        uncl_n_eff = min(1.0 / kish_uncl, float(total_n))
        cl_cap = sum(s["n"] if s["census"] else s["n"] / s["design_effect"] for s in resolved)
        cl_n_eff = min(1.0 / kish_cl, cl_cap)
        design_effect = uncl_n_eff / cl_n_eff
        uncl_lower = _cp_lower_bound(point, uncl_n_eff, alpha)
        cl_lower = _cp_lower_bound(point, cl_n_eff, alpha)
        worst_cap = sum(s["n"] if s["census"] else s["n"] / s["worst_case_rho1_deff"] for s in resolved)
        worst_n_eff = min(1.0 / kish_rho1, worst_cap)
        worst_deff = uncl_n_eff / worst_n_eff
        worst_lower = _cp_lower_bound(point, worst_n_eff, alpha)

    per_stratum: dict[str, dict[str, Any]] = {}
    clustered_strata: list[str] = []
    for s in sorted(resolved, key=lambda item: item["stratum"]):
        entry = {
            "N_h": s["N_h"],
            "n": s["n"],
            "successes": s["successes"],
            "errors": s["errors"],
            "census": s["census"],
            "record_backed": s["record_backed"],
            "clusters": s["clusters"],
            "mean_cluster_size": s["mean_cluster_size"],
            "max_cluster_size": s["max_cluster_size"],
            "kish_cluster_size": s["kish_cluster_size"],
            "icc_identifiable": s["icc_identifiable"],
            "icc_rho_raw": s["icc_rho_raw"],
            "icc_rho": s["icc_rho"],
            "design_effect": s["design_effect"],
            "worst_case_rho1_deff": s["worst_case_rho1_deff"],
            "kish_frankel_deff": s["kish_frankel_deff"],
        }
        per_stratum[s["stratum"]] = entry
        if s["mean_cluster_size"] > 1.0:
            clustered_strata.append(s["stratum"])

    return {
        "report_only": True,
        "method": "stratified_kish_anova_icc_clopper_pearson",
        "alpha": float(alpha),
        "point": point,
        "observations": total_n,
        "record_audited_observations": record_audited_obs,
        "record_coverage_rate": record_audited_obs / total_n,
        "clusters": total_clusters,
        "mean_cluster_size": total_n / total_clusters,
        "kish_cluster_size": total_sum_m2 / total_n,
        "icc_identifiable": any_icc_identifiable,
        "icc_rho": pooled_icc_rho,
        "design_effect": design_effect,
        "unclustered_n_eff": uncl_n_eff,
        "cluster_n_eff": cl_n_eff,
        "unclustered_lower_bound": uncl_lower,
        "cluster_lower_bound": cl_lower,
        "kish_frankel_se": kf_se,
        "kish_frankel_deff": kf_deff,
        "worst_case_rho1_design_effect": worst_deff,
        "worst_case_rho1_n_eff": worst_n_eff,
        "worst_case_rho1_lower_bound": worst_lower,
        "clustered_strata": clustered_strata,
        "per_stratum": per_stratum,
    }


def cluster_precision_diagnostic(
    strata: Sequence[Mapping[str, Any]],
    *,
    alpha: float = ALPHA,
    cluster_keys: Sequence[str] | None = None,
) -> dict[str, Any]:
    """Compute a report-only cluster-adjusted precision diagnostic over stratified audit strata.

    Each stratum supplies `N_h`, optional `census` (default `False`), optional `stratum`, and one of:
    - `records`: audit observation dicts (grouped by entity/hearing cluster key or union-find over
      pairwise endpoints, falling back to individual row IDs);
    - `clusters`: pre-aggregated `(cluster_size, cluster_successes)` pairs;
    - aggregate `n` and `successes` (treated as singleton clusters, `design_effect == 1.0`).

    When every cluster has size 1 (`mean_cluster_size == 1.0`), `design_effect == 1.0`,
    `cluster_n_eff == unclustered_n_eff`, and `cluster_lower_bound == unclustered_lower_bound`.
    When errors cluster within entities/hearings (`icc_rho > 0`), `design_effect > 1.0`,
    `cluster_n_eff < unclustered_n_eff`, and `cluster_lower_bound` is strictly more conservative.
    """
    if isinstance(alpha, bool) or not isinstance(alpha, (int, float)) or not (0.0 < float(alpha) < 1.0):
        raise ValueError(f"alpha must be in (0, 1), got {alpha!r}")
    resolved: list[dict[str, Any]] = []
    seen_names: set[str] = set()
    for idx, row in enumerate(strata):
        item = _resolve_stratum_for_cluster_diag(row, idx, cluster_keys=cluster_keys)
        if item is None:
            continue
        if item["stratum"] in seen_names:
            raise ValueError(f"Duplicate stratum name in cluster_precision_diagnostic: {item['stratum']!r}")
        seen_names.add(item["stratum"])
        resolved.append(item)
    return _evaluate_cluster_diagnostic(resolved, alpha=float(alpha))


def cluster_precision_from_records(
    records: Sequence[Mapping[str, Any]],
    *,
    N_h: int | None = None,
    census: bool = False,
    stratum: str = "audit",
    alpha: float = ALPHA,
    cluster_keys: Sequence[str] | None = None,
) -> dict[str, Any]:
    """Convenience wrapper running `cluster_precision_diagnostic` on a single sequence of audit records."""
    if isinstance(alpha, bool) or not isinstance(alpha, (int, float)) or not (0.0 < float(alpha) < 1.0):
        raise ValueError(f"alpha must be in (0, 1), got {alpha!r}")
    if not isinstance(census, bool):
        raise TypeError(f"census must be bool, got {type(census).__name__}")
    item = _resolve_stratum_for_cluster_diag(
        {"stratum": stratum, "N_h": N_h, "census": census, "records": records},
        0,
        cluster_keys=cluster_keys,
        allow_missing_frame=True,
    )
    if item is None:
        raise ValueError("Precision gate: no labeled non-empty strata to bound")
    return _evaluate_cluster_diagnostic([item], alpha=float(alpha))


def person_merge_bearing_hold_counts(judgements: Sequence[Mapping[str, Any]]) -> dict[str, int]:
    """Count active (unretracted) held/abstained merge-bearing person judgements by stratum key.

    Mirrors `person_merge_bearing_counts()` exclusions (`seed-fixture@*`, individual `owner:adjudication`,
    and estimated attribute-only systems) while counting `HELD_JUDGEMENT_VERDICTS` (`unsure`, `hold`,
    `held`, `abstain`, `abstained`). Confirmed negatives and superseded/retracted rows are excluded.
    """
    counts: Counter[str] = Counter()
    for row in judgements:
        if row.get("entity_kind") != "person" or row.get("retracted_at") is not None:
            continue
        raw_j = row.get("judgement")
        if not isinstance(raw_j, str) or raw_j.strip().lower() not in HELD_JUDGEMENT_VERDICTS:
            continue
        method = row["method_version"]
        if method.startswith("seed-fixture@") or row.get("actor") == OWNER_ADJUDICATION_ACTOR:
            continue
        left, right = sorted((row["left_source_system"], row["right_source_system"]))
        if _is_estimated_person_attribute(left, right, method):
            continue
        counts[f"person:{left}~{right}@{method}"] += 1
    return dict(sorted(counts.items()))


def recall_hold_diagnostic(
    strata: Sequence[Mapping[str, Any]],
    *,
    precision_point: float | None = None,
    precision_lower: float | None = None,
) -> dict[str, Any]:
    """Compute a report-only coverage, hold-rate, and candidate-pool recall diagnostic by stratum.

    For each stratum with `admitted` (`A_h`), `held` (`H_h`), `excluded` (`E_h`), and candidate-pool
    `total_population` (`T_h = A_h + H_h + E_h`, with `D_h = H_h + E_h`), reports `hold_rate = D_h / T_h`
    and recall bounds **conditional on the observed candidate pool `A + D` under the worst-case assumption
    `q = 1`** (that every held/excluded candidate in `D` is a true match; unblocked or never-generated
    pairs outside `A + D` are not observed):
    - `conservative_recall_ceiling = A / (A + D)` (attained if admitted precision is 1.0 and `q = 1`);
    - `precision_adjusted_recall_ceiling = (p * A) / (p * A + D)` (at point precision `p`, `q = 1`);
    - `lower_bound_recall_floor = (p_lo * A) / (p_lo * A + D)` (at precision lower bound `p_lo`, `q = 1`).
    """
    p_point = None if precision_point is None else _require_unit_float(precision_point, "precision_point")
    p_lower = None if precision_lower is None else _require_unit_float(precision_lower, "precision_lower")

    per_stratum: dict[str, dict[str, Any]] = {}
    total_pop = 0
    total_admitted = 0
    total_held = 0
    total_excluded = 0
    excluded_hard_strata: list[str] = []

    for idx, row in enumerate(strata):
        name = str(row.get("stratum", row.get("stratum_id", f"stratum_{idx}")))
        if name in per_stratum:
            raise ValueError(f"Duplicate stratum in recall_hold_diagnostic: {name!r}")

        if "admitted" in row and row["admitted"] is not None:
            admitted = _require_nonneg_int(row["admitted"], f"Stratum {name!r}.admitted")
        elif "N_h" in row and row["N_h"] is not None:
            admitted = _require_nonneg_int(row["N_h"], f"Stratum {name!r}.N_h")
        else:
            admitted = 0

        held = _require_nonneg_int(row.get("held", 0), f"Stratum {name!r}.held")
        excluded = _require_nonneg_int(row.get("excluded", 0), f"Stratum {name!r}.excluded")
        if "total_population" in row and row["total_population"] is not None:
            stratum_pop = _require_nonneg_int(row["total_population"], f"Stratum {name!r}.total_population")
            if stratum_pop < admitted + held + excluded:
                raise ValueError(
                    f"Stratum {name!r}: total_population={stratum_pop} < admitted({admitted}) + "
                    f"held({held}) + excluded({excluded})"
                )
            excluded += stratum_pop - (admitted + held + excluded)
        else:
            stratum_pop = admitted + held + excluded

        held_or_excluded = held + excluded
        is_excluded_stratum = admitted == 0 and held_or_excluded > 0
        if is_excluded_stratum:
            excluded_hard_strata.append(name)

        entry: dict[str, Any] = {
            "total_population": stratum_pop,
            "admitted": admitted,
            "held": held,
            "excluded": excluded,
            "held_or_excluded": held_or_excluded,
            "admitted_rate": (admitted / stratum_pop) if stratum_pop > 0 else None,
            "hold_rate": (held_or_excluded / stratum_pop) if stratum_pop > 0 else None,
            "conservative_recall_ceiling": (admitted / stratum_pop) if stratum_pop > 0 else None,
            "excluded_stratum": is_excluded_stratum,
        }
        if isinstance(row.get("hold_sources"), Mapping):
            entry["hold_sources"] = dict(row["hold_sources"])
        per_stratum[name] = entry
        total_pop += stratum_pop
        total_admitted += admitted
        total_held += held
        total_excluded += excluded

    total_held_or_excluded = total_held + total_excluded
    admitted_rate = (total_admitted / total_pop) if total_pop > 0 else None
    hold_rate = (total_held_or_excluded / total_pop) if total_pop > 0 else None
    conservative_ceiling = admitted_rate

    def _precision_recall(p_val: float | None) -> float | None:
        if p_val is None or total_pop == 0:
            return None
        tp_est = p_val * total_admitted
        denom = tp_est + total_held_or_excluded
        return (tp_est / denom) if denom > 0.0 else 0.0

    return {
        "report_only": True,
        "total_population": total_pop,
        "admitted": total_admitted,
        "held": total_held,
        "excluded": total_excluded,
        "held_or_excluded": total_held_or_excluded,
        "admitted_rate": admitted_rate,
        "hold_rate": hold_rate,
        "conservative_recall_ceiling": conservative_ceiling,
        "precision_adjusted_recall_ceiling": _precision_recall(p_point),
        "lower_bound_recall_floor": _precision_recall(p_lower),
        "strata_total": len(per_stratum),
        "strata_with_holds": sum(1 for s in per_stratum.values() if s["held_or_excluded"] > 0),
        "excluded_hard_strata": sorted(excluded_hard_strata),
        "per_stratum": dict(sorted(per_stratum.items())),
    }


def _extract_nonneg_collection_count(value: Any) -> int:
    if isinstance(value, Mapping):
        for count_key in ("count", "n", "total"):
            raw = value.get(count_key)
            if _is_exact_int(raw) and raw >= 0:
                return raw
        return len(value)
    if isinstance(value, list):
        return len(value)
    if _is_exact_int(value) and value >= 0:
        return value
    return 0


def _collect_json_pin_diagnostic(
    stratum_name: str,
    raw: bytes,
    out: dict[str, dict[str, Any]],
) -> None:
    """Parse already-verified JSON pin bytes once to collect optional per-record cluster & hold metadata."""
    try:
        payload = json.loads(raw)
    except Exception:  # noqa: BLE001
        return
    if not isinstance(payload, Mapping):
        return
    raw_recs = payload.get("samples") if isinstance(payload.get("samples"), list) else payload.get("sample")
    recs = raw_recs if (isinstance(raw_recs, list) and raw_recs and all(isinstance(r, Mapping) for r in raw_recs)) else None
    held_count = _extract_nonneg_collection_count(payload.get("held"))
    excl_count = _extract_nonneg_collection_count(payload.get("excluded"))
    if recs is not None or held_count > 0 or excl_count > 0:
        out[stratum_name] = {
            "records": recs,
            "held": held_count,
            "excluded": excl_count,
        }


def _build_gate_recall_hold_diagnostic(
    evaluated_named: Sequence[tuple[str, Mapping[str, Any]]],
    *,
    pin_held: Mapping[str, int],
    pin_excluded: Mapping[str, int],
    judgements: Sequence[Mapping[str, Any]] | None,
    held_strata: Mapping[str, int] | Sequence[Mapping[str, Any]] | None,
    precision_point: float,
    precision_lower: float,
    hold_counts_fn: Callable[[Sequence[Mapping[str, Any]]], dict[str, int]] = person_merge_bearing_hold_counts,
) -> dict[str, Any]:
    """Assemble per-stratum hold/exclusion accounting without double-counting across sources.

    Precedence per stratum:
    1. Caller-supplied `held_strata` overrides pinned and judgement hold counts for that stratum
       (refusing duplicate stratum names and conflicting explicit `admitted` counts).
    2. Otherwise, pinned audit holds and active judgement holds (`unsure`/`hold`/`abstain`) are
       reconciled via `max(pin_held, judgement_held)` to prevent double-counting when the same
       candidates appear in both sources, with per-source counts preserved in `hold_sources`.
    """
    evaluated_admitted = {name: int(s["N_h"]) for name, s in evaluated_named}
    judgement_holds = hold_counts_fn(judgements) if judgements is not None else {}

    caller_holds: dict[str, dict[str, Any]] = {}
    if held_strata is not None:
        if isinstance(held_strata, Mapping):
            for raw_name, raw_count in held_strata.items():
                name = str(raw_name)
                if name in caller_holds:
                    raise ValueError(f"Duplicate stratum in held_strata: {name!r}")
                caller_holds[name] = {
                    "admitted": None,
                    "held": _require_nonneg_int(raw_count, f"held_strata[{name!r}]"),
                    "excluded": 0,
                    "total_population": None,
                }
        else:
            for idx, entry in enumerate(held_strata):
                if not isinstance(entry, Mapping):
                    raise TypeError(f"held_strata[{idx}] must be a mapping, got {type(entry).__name__}")
                name = str(entry.get("stratum", entry.get("stratum_id", f"held_stratum_{idx}")))
                if name in caller_holds:
                    raise ValueError(f"Duplicate stratum in held_strata: {name!r}")
                raw_adm = entry.get("admitted")
                admitted_val = None if raw_adm is None else _require_nonneg_int(raw_adm, f"held_strata[{name!r}].admitted")
                expected_adm = evaluated_admitted.get(name, 0)
                if admitted_val is not None and admitted_val != expected_adm:
                    raise ValueError(
                        f"held_strata[{name!r}]: admitted={admitted_val} disagrees with evaluated "
                        f"admitted={expected_adm}"
                    )
                raw_tot = entry.get("total_population")
                tot_val = None if raw_tot is None else _require_nonneg_int(raw_tot, f"held_strata[{name!r}].total_population")
                caller_holds[name] = {
                    "admitted": admitted_val,
                    "held": _require_nonneg_int(entry.get("held", 0), f"held_strata[{name!r}].held"),
                    "excluded": _require_nonneg_int(entry.get("excluded", 0), f"held_strata[{name!r}].excluded"),
                    "total_population": tot_val,
                }

    all_strata = sorted(set(evaluated_admitted) | set(judgement_holds) | set(caller_holds))
    rows: list[dict[str, Any]] = []
    for name in all_strata:
        p_held = pin_held.get(name, 0)
        p_excl = pin_excluded.get(name, 0)
        j_held = judgement_holds.get(name, 0)

        if name in caller_holds:
            caller = caller_holds[name]
            admitted = evaluated_admitted[name] if name in evaluated_admitted else (caller["admitted"] or 0)
            row: dict[str, Any] = {
                "stratum": name,
                "admitted": admitted,
                "held": caller["held"],
                "excluded": caller["excluded"],
                "hold_sources": {
                    "pin_held": p_held,
                    "pin_excluded": p_excl,
                    "judgement_held": j_held,
                    "caller_held": caller["held"],
                    "caller_excluded": caller["excluded"],
                    "resolved_by": "caller_override",
                },
            }
            if caller["total_population"] is not None:
                row["total_population"] = caller["total_population"]
        else:
            admitted = evaluated_admitted.get(name, 0)
            resolved_held = max(p_held, j_held)
            row = {
                "stratum": name,
                "admitted": admitted,
                "held": resolved_held,
                "excluded": p_excl,
            }
            if resolved_held > 0 or p_excl > 0:
                row["hold_sources"] = {
                    "pin_held": p_held,
                    "pin_excluded": p_excl,
                    "judgement_held": j_held,
                    "resolved_by": "max_pin_judgement" if (p_held > 0 and j_held > 0) else (
                        "pin" if (p_held > 0 or p_excl > 0) else "judgements"
                    ),
                }
        rows.append(row)

    return recall_hold_diagnostic(
        rows,
        precision_point=precision_point,
        precision_lower=precision_lower,
    )


def precision_gate(
    pins: Pins | None = None,
    *,
    judgements: Sequence[Mapping[str, Any]] | None = None,
    post_estimate_registry: Sequence[PostEstimateAuditEntry] | None = None,
    held_strata: Mapping[str, int] | Sequence[Mapping[str, Any]] | None = None,
    cluster_records: Mapping[str, Sequence[Mapping[str, Any]]] | None = None,
) -> dict[str, Any]:
    """Recompute the gate from the pins and (when supplied) the release's actual `linked/entity-judgements` rows.

    Refuses (`ValueError`) when:
    - a label input `est-v3` names is not the pinned bytes, or `est-v3`'s own reported bound fails to recompute;
    - a pinned post-estimate audit artifact (`wit-audit-20`, `voteview-r2-diff`, or any registered audit entry)
      fails digest or content verification;
    - the release contains any active merge-bearing person judgement stratum absent from the covered estimate;
    - any stratum in the release grew beyond its audited frame `N_h`;
    - the pooled one-sided 95% Clopper-Pearson lower bound is below `THRESHOLD` (0.99).

    Also emits two report-only diagnostics (`cluster_diagnostic` and `recall_hold_diagnostic`, each carrying
    `report_only: True`) that never alter the authoritative `0.99` Kish Clopper-Pearson gate verdict."""
    pins = load_pins() if pins is None else pins
    estimate = json.loads(pins.bytes(ESTIMATE_PIN))
    for path, pin in LABEL_PINS.items():
        node: Any = estimate["inputs"]
        for key in path:
            node = node[key]
        if node["sha256"] != pins[pin].sha256:
            raise ValueError(f"Precision gate: the estimate's {'.'.join(path)} ({node['sha256'][:12]}) is not the "
                             f"pinned {pin} ({pins[pin].sha256[:12]})")
    base_strata = {s["stratum"]: {"N_h": s["N_h"], "census": s["census"], **s[GATE_SCENARIO]}
                   for s in estimate["binomial_inputs"]["per_stratum"] if s["class"] == GATE_CLASS}
    base_got = pooled_lower(list(base_strata.values()))
    reported = estimate["binomial_inputs"]["per_class"][GATE_CLASS][GATE_SCENARIO]["one_sided_lower"]
    if not math.isclose(base_got["one_sided_lower"], reported, abs_tol=1e-9):
        raise ValueError(f"Precision gate: recomputed bound {base_got['one_sided_lower']:.9f} differs from the "
                         f"estimate's reported {reported:.9f}")
    registry = POST_ESTIMATE_AUDIT_REGISTRY if post_estimate_registry is None else post_estimate_registry
    pin_diag: dict[str, dict[str, Any]] = {}
    post = _post_estimate_strata(pins, registry=registry, collect_diagnostics=pin_diag)
    if overlap := sorted(set(base_strata) & set(post)):
        raise ValueError(f"Precision gate: post-estimate strata overlap est-v3: {overlap}")
    covered = {**base_strata, **post}

    release_counts: dict[str, int] | None = None
    if judgements is not None:
        release_counts = person_merge_bearing_counts(judgements)
        if not release_counts:
            raise ValueError("Precision gate: release contains no people merge-bearing judgements")
        if uncovered := sorted(set(release_counts) - set(covered)):
            detail = ", ".join(f"{name} ({release_counts[name]} rows)" for name in uncovered)
            raise ValueError(f"Precision gate: release contains uncovered people merge-bearing strata not in the "
                             f"precision estimate: {detail}; re-estimate before releasing")
        if drifted := [(name, count, covered[name]["N_h"]) for name, count in sorted(release_counts.items())
                       if count > covered[name]["N_h"]]:
            detail = ", ".join(f"{name} (release {count} > audited N_h {frame_n})"
                               for name, count, frame_n in drifted)
            raise ValueError(f"Precision gate: release strata grew beyond the audited frame: {detail}; "
                             f"re-estimate before releasing")
        evaluated_named = [(name, {**covered[name], "N_h": count}) for name, count in sorted(release_counts.items())]
        evaluated = [s for _, s in evaluated_named]
    else:
        evaluated_named = [(name, dict(s)) for name, s in covered.items()]
        evaluated = list(covered.values())

    got = pooled_lower(evaluated)

    pin_held = {name: meta["held"] for name, meta in pin_diag.items() if meta["held"] > 0}
    pin_excluded = {name: meta["excluded"] for name, meta in pin_diag.items() if meta["excluded"] > 0}
    override_records = cluster_records or {}
    resolved_cluster_strata: list[dict[str, Any]] = []
    for idx, (name, s) in enumerate(evaluated_named):
        item: dict[str, Any] | None
        if name in override_records and override_records[name]:
            item = _resolve_stratum_for_cluster_diag(
                {
                    "stratum": name,
                    "N_h": s["N_h"],
                    "census": s["census"],
                    "records": override_records[name],
                },
                idx,
                cluster_keys=None,
            )
        elif (pin_meta := pin_diag.get(name)) is not None and pin_meta["records"] is not None and s["n"] > 0:
            recs = pin_meta["records"]
            default_succ = (
                True if (s["successes"] == s["n"] and len(recs) == s["n"])
                else (False if (s["successes"] == 0 and len(recs) == s["n"]) else None)
            )
            try:
                item = _resolve_stratum_for_cluster_diag(
                    {
                        "stratum": name,
                        "N_h": s["N_h"],
                        "census": s["census"],
                        "n": s["n"],
                        "successes": s["successes"],
                        "records": recs,
                        "default_success": default_succ,
                    },
                    idx,
                    cluster_keys=None,
                )
            except (TypeError, ValueError):
                # Report-only diagnostic must never break the authoritative release gate on schema drift.
                item = _resolve_stratum_for_cluster_diag(
                    {
                        "stratum": name,
                        "N_h": s["N_h"],
                        "census": s["census"],
                        "n": s["n"],
                        "successes": s["successes"],
                    },
                    idx,
                    cluster_keys=None,
                )
        else:
            item = _resolve_stratum_for_cluster_diag(
                {
                    "stratum": name,
                    "N_h": s["N_h"],
                    "census": s["census"],
                    "n": s["n"],
                    "successes": s["successes"],
                },
                idx,
                cluster_keys=None,
            )
        if item is not None:
            resolved_cluster_strata.append(item)

    cluster_diag = _evaluate_cluster_diagnostic(resolved_cluster_strata, alpha=ALPHA)
    recall_hold_diag = _build_gate_recall_hold_diagnostic(
        evaluated_named,
        pin_held=pin_held,
        pin_excluded=pin_excluded,
        judgements=judgements,
        held_strata=held_strata,
        precision_point=got["point"],
        precision_lower=got["one_sided_lower"],
    )

    result = {
        "class": GATE_CLASS, "scenario": GATE_SCENARIO, "threshold": THRESHOLD, **got,
        "strata": len(evaluated),
        "base_one_sided_lower": reported,
        "covered_strata": {name: {"N_h": s["N_h"], "n": s["n"], "successes": s["successes"], "census": s["census"]}
                           for name, s in sorted(covered.items())},
        "release_checked": release_counts is not None,
        **({"release_strata": release_counts, "release_rows": sum(release_counts.values())}
           if release_counts is not None else {}),
        "estimate_sha256": pins[ESTIMATE_PIN].sha256,
        "audit_pins": {pin: pins[pin].sha256 for pin in sorted({s["evidence_pin"] for s in post.values()})},
        "cluster_diagnostic": cluster_diag,
        "recall_hold_diagnostic": recall_hold_diag,
        "description": DESCRIPTION,
    }
    if got["one_sided_lower"] < THRESHOLD:
        raise ValueError(f"Precision gate: people merge-bearing one-sided 95% lower bound "
                         f"{got['one_sided_lower']:.4%} is below {THRESHOLD:.0%}; the release is refused")
    return result


def wilson_one_sided_lower(point: float, n_eff: float, *, alpha: float = ALPHA) -> float:
    """One-sided Wilson score lower bound at significance level ``alpha`` for rate ``point`` and effective size ``n_eff``."""
    if (
        isinstance(alpha, bool)
        or not isinstance(alpha, (int, float))
        or not math.isfinite(float(alpha))
        or not (0.0 < float(alpha) < 1.0)
    ):
        raise ValueError(f"alpha must be a finite number in (0, 1), got {alpha!r}")
    if (
        isinstance(n_eff, bool)
        or not isinstance(n_eff, (int, float))
        or not math.isfinite(float(n_eff))
        or float(n_eff) <= 0.0
    ):
        raise ValueError(f"n_eff must be a positive finite number, got {n_eff!r}")
    if (
        isinstance(point, bool)
        or not isinstance(point, (int, float))
        or not math.isfinite(float(point))
        or not (0.0 <= float(point) <= 1.0)
    ):
        raise ValueError(f"point must be a finite number in [0, 1], got {point!r}")
    p = float(point)
    n = float(n_eff)
    z = NormalDist().inv_cdf(1.0 - float(alpha))
    z2 = z * z
    denom = 1.0 + z2 / n
    center = p + z2 / (2.0 * n)
    margin = z * math.sqrt(max(0.0, p * (1.0 - p) / n + z2 / (4.0 * n * n)))
    return max(0.0, (center - margin) / denom)


def _is_org_never_exempt(method: str, actor: str) -> bool:
    method_low = method.strip().lower()
    actor_low = actor.strip().lower()
    return method_low.startswith("er-cascade") or actor_low.startswith("owner:rule-ratification@")


def org_merge_bearing_counts(judgements: Sequence[Mapping[str, Any]]) -> dict[str, int]:
    """Count active (unretracted) positive merge-bearing organization judgements by stratum key
    ``organization:<left>~<right>@<method_version>``.

    Exempts ONLY constructed ``seed-fixture@*`` rows and individual E4 human verdicts
    (``actor == 'owner:adjudication'``). NEVER exempts ``er-cascade*`` (including
    ``er-cascade-stage4@*`` and ``er-cascade-stage5@*``) or bulk ``owner:rule-ratification@*``.
    """
    counts: Counter[str] = Counter()
    for row in judgements:
        if (
            row.get("entity_kind") != "organization"
            or row.get("judgement") != "positive"
            or row.get("retracted_at") is not None
        ):
            continue
        method = str(row["method_version"])
        actor = str(row.get("actor") or "")
        if not _is_org_never_exempt(method, actor) and (
            method.startswith("seed-fixture@") or actor == OWNER_ADJUDICATION_ACTOR
        ):
            continue
        left, right = sorted((str(row["left_source_system"]), str(row["right_source_system"])))
        counts[f"organization:{left}~{right}@{method}"] += 1
    return dict(sorted(counts.items()))


def org_merge_bearing_hold_counts(judgements: Sequence[Mapping[str, Any]]) -> dict[str, int]:
    """Count active (unretracted) held/abstained merge-bearing organization judgements by stratum key."""
    counts: Counter[str] = Counter()
    for row in judgements:
        if row.get("entity_kind") != "organization" or row.get("retracted_at") is not None:
            continue
        raw_j = row.get("judgement")
        if not isinstance(raw_j, str) or raw_j.strip().lower() not in HELD_JUDGEMENT_VERDICTS:
            continue
        method = str(row["method_version"])
        actor = str(row.get("actor") or "")
        if not _is_org_never_exempt(method, actor) and (
            method.startswith("seed-fixture@") or actor == OWNER_ADJUDICATION_ACTOR
        ):
            continue
        left, right = sorted((str(row["left_source_system"]), str(row["right_source_system"])))
        counts[f"organization:{left}~{right}@{method}"] += 1
    return dict(sorted(counts.items()))


def _pooled_org_lower(strata: Sequence[Mapping[str, Any]]) -> dict[str, float]:
    """Pooled stratified precision lower bound preserving the audited frame ``audited_N_h`` for FPC.

    Using ``audited_N_h`` (rather than the subset ``release_count``) in the finite-population correction
    prevents a non-census sampled audit (e.g. ``200/200`` out of ``N_h=5000``) from falsely flipping into
    a 100% census when a canary release emits fewer than ``n`` rows.
    """
    validated: list[dict[str, Any]] = []
    for idx, s in enumerate(strata):
        n_h = _require_nonneg_int(s.get("N_h"), f"org_strata[{idx}].N_h")
        sample_n = _require_nonneg_int(s.get("n"), f"org_strata[{idx}].n")
        successes = _require_nonneg_int(s.get("successes"), f"org_strata[{idx}].successes")
        census_val = s.get("census")
        if not isinstance(census_val, bool):
            raise TypeError(
                f"org_strata[{idx}].census must be bool (not {type(census_val).__name__}): {census_val!r}"
            )
        frame_n = _require_nonneg_int(s.get("audited_N_h", n_h), f"org_strata[{idx}].audited_N_h")
        if successes > sample_n:
            raise ValueError(f"org_strata[{idx}]: successes={successes} > n={sample_n}")
        if sample_n > 0 and n_h > 0:
            validated.append(
                {
                    "N_h": n_h,
                    "n": sample_n,
                    "successes": successes,
                    "census": census_val,
                    "audited_N_h": frame_n,
                }
            )
    if not validated:
        raise ValueError("Org precision gate: no labeled non-empty strata to bound")
    total = sum(s["N_h"] for s in validated)
    weights = [s["N_h"] / total for s in validated]
    point = sum(w * s["successes"] / s["n"] for w, s in zip(weights, validated, strict=True))
    kish = 0.0
    for w, s in zip(weights, validated, strict=True):
        frame_n = s["audited_N_h"]
        if s["census"] or s["n"] >= frame_n:
            continue
        kish += w * w * (1.0 - s["n"] / frame_n) / s["n"]
    n = sum(s["n"] for s in validated)
    if kish == 0.0:
        return {"point": point, "n": n, "n_eff": float("nan"), "one_sided_lower": point}
    n_eff = min(1.0 / kish, float(n))
    x = point * n_eff
    return {
        "point": point,
        "n": n,
        "n_eff": n_eff,
        "one_sided_lower": 0.0 if x <= 0 else beta_ppf(ALPHA, x, n_eff - x + 1),
    }


def org_precision_gate(
    pins: Pins | None = None,
    *,
    judgements: Sequence[Mapping[str, Any]] | None = None,
    post_estimate_registry: Sequence[PostEstimateAuditEntry] | None = None,
    bound_method: str = "clopper_pearson_one_sided_95",
    held_strata: Mapping[str, int] | Sequence[Mapping[str, Any]] | None = None,
    cluster_records: Mapping[str, Sequence[Mapping[str, Any]]] | None = None,
) -> dict[str, Any]:
    """Fail-closed organization merge-bearing precision gate (Wave 4B ``org_merge_bearing`` >= 0.99 95% LB).

    Mirrors ``precision_gate()`` for ``entity_kind == 'organization'`` strata:
    - Verifies digest-pinned audit artifacts via ``post_estimate_registry`` (and any ``org_merge_bearing``
      strata in ``est-v3`` if present in ``pins``).
    - Exempts ONLY ``method_version.startswith('seed-fixture@')`` and individual ``actor == 'owner:adjudication'``;
      NEVER exempts ``er-cascade*`` or ``owner:rule-ratification@*``.
    - Enforces ``>= 0.99`` one-sided 95% lower bound (default ``clopper_pearson_one_sided_95``, optional
      ``wilson_one_sided_95``). At 0 errors: ``200/200`` fails closed under BOTH bounds
      (CP 1s = 0.98513 < 0.99, Wilson 1s = 0.98665 < 0.99); ``299/299`` passes CP 1s (0.99003 >= 0.99);
      ``268/268`` passes Wilson 1s (0.99001 >= 0.99).
    - Refuses any non-census ``er-cascade*`` stratum with sample size below ``ORG_MIN_AUDIT_FLOOR`` (200),
      any uncovered active organization stratum, or any stratum exceeding its audited frame ``N_h``.
    """
    if bound_method not in ORG_BOUND_METHODS:
        raise ValueError(
            f"Org precision gate: unsupported bound_method {bound_method!r}; "
            f"expected one of {', '.join(ORG_BOUND_METHODS)}"
        )
    pins = load_pins() if pins is None else pins

    base_strata: dict[str, dict[str, Any]] = {}
    estimate_sha: str | None = None
    if ESTIMATE_PIN in pins:
        estimate = json.loads(pins.bytes(ESTIMATE_PIN))
        estimate_sha = pins[ESTIMATE_PIN].sha256
        for path, pin_name in LABEL_PINS.items():
            if pin_name not in pins:
                continue
            node: Any = estimate.get("inputs", {})
            ok_path = True
            for key in path:
                if not isinstance(node, Mapping) or key not in node:
                    ok_path = False
                    break
                node = node[key]
            if ok_path and isinstance(node, Mapping) and "sha256" in node:
                if node["sha256"] != pins[pin_name].sha256:
                    raise ValueError(
                        f"Org precision gate: the estimate's {'.'.join(path)} ({node['sha256'][:12]}) "
                        f"is not the pinned {pin_name} ({pins[pin_name].sha256[:12]})"
                    )
        for s in estimate.get("binomial_inputs", {}).get("per_stratum", ()):
            if not isinstance(s, Mapping):
                raise ValueError("Org precision gate: est-v3 per_stratum entry must be a mapping")
            if s.get("class") == ORG_GATE_CLASS and GATE_SCENARIO in s:
                sname = s.get("stratum")
                if not isinstance(sname, str) or not sname.strip():
                    raise ValueError(f"Org precision gate: invalid est-v3 stratum name {sname!r}")
                scenario = s[GATE_SCENARIO]
                if not isinstance(scenario, Mapping):
                    raise ValueError(
                        f"Org precision gate: est-v3 stratum {sname!r} {GATE_SCENARIO!r} must be a mapping"
                    )
                n_h = _require_nonneg_int(s.get("N_h"), f"est-v3[{sname!r}].N_h")
                census_val = s.get("census")
                if not isinstance(census_val, bool):
                    raise TypeError(
                        f"est-v3[{sname!r}].census must be bool (not {type(census_val).__name__}): {census_val!r}"
                    )
                sample_n = _require_nonneg_int(scenario.get("n"), f"est-v3[{sname!r}].n")
                successes = _require_nonneg_int(scenario.get("successes"), f"est-v3[{sname!r}].successes")
                if sample_n > n_h:
                    raise ValueError(
                        f"Org precision gate: est-v3 stratum {sname!r} has n={sample_n} > N_h={n_h}"
                    )
                if successes > sample_n:
                    raise ValueError(
                        f"Org precision gate: est-v3 stratum {sname!r} has successes={successes} > n={sample_n}"
                    )
                base_strata[sname] = {
                    **scenario,
                    "N_h": n_h,
                    "census": census_val,
                    "n": sample_n,
                    "successes": successes,
                }

    registry = ORG_POST_ESTIMATE_AUDIT_REGISTRY if post_estimate_registry is None else post_estimate_registry
    pin_diag: dict[str, dict[str, Any]] = {}
    post = _post_estimate_strata(pins, registry=registry, collect_diagnostics=pin_diag)
    if overlap := sorted(set(base_strata) & set(post)):
        raise ValueError(f"Org precision gate: post-estimate strata overlap est-v3: {overlap}")
    covered = {**base_strata, **post}

    release_counts: dict[str, int] | None = None
    if judgements is not None:
        release_counts = org_merge_bearing_counts(judgements)
        if not release_counts:
            raise ValueError("Org precision gate: release contains no organization merge-bearing judgements")
        if uncovered := sorted(set(release_counts) - set(covered)):
            detail = ", ".join(f"{name} ({release_counts[name]} rows)" for name in uncovered)
            raise ValueError(
                f"Org precision gate: release contains uncovered organization merge-bearing strata not in "
                f"audited evidence: {detail}; run blind audit clearing >= {THRESHOLD:.0%} 95% LB before releasing"
            )
        if drifted := [
            (name, count, covered[name]["N_h"])
            for name, count in sorted(release_counts.items())
            if count > covered[name]["N_h"]
        ]:
            detail = ", ".join(
                f"{name} (release {count} > audited N_h {frame_n})" for name, count, frame_n in drifted
            )
            raise ValueError(
                f"Org precision gate: release strata grew beyond the audited frame: {detail}; "
                f"re-audit before releasing"
            )
        evaluated_named = [
            (name, {**covered[name], "N_h": count, "audited_N_h": covered[name]["N_h"]})
            for name, count in sorted(release_counts.items())
        ]
        evaluated = [s for _, s in evaluated_named]
    else:
        if not covered:
            raise ValueError(
                "Org precision gate: no covered organization merge-bearing strata available to bound"
            )
        evaluated_named = [
            (name, {**s, "audited_N_h": s["N_h"]}) for name, s in sorted(covered.items())
        ]
        evaluated = [s for _, s in evaluated_named]

    # Enforce minimum non-census audit floor (n >= 200) for AI ER cascade strata even when pooled.
    for name, s in evaluated_named:
        frame_n = _require_nonneg_int(s.get("audited_N_h", s["N_h"]), f"org_strata[{name!r}].audited_N_h")
        sample_n = _require_nonneg_int(s.get("n"), f"org_strata[{name!r}].n")
        census_val = s.get("census")
        if not isinstance(census_val, bool):
            raise TypeError(
                f"org_strata[{name!r}].census must be bool (not {type(census_val).__name__}): {census_val!r}"
            )
        is_census_effective = census_val or sample_n >= frame_n
        if not is_census_effective and "@er-cascade" in name.lower() and sample_n < ORG_MIN_AUDIT_FLOOR:
            raise ValueError(
                f"Org precision gate: non-census ER cascade stratum {name!r} has sample n={sample_n} "
                f"< minimum audit floor {ORG_MIN_AUDIT_FLOOR}"
            )

    got = _pooled_org_lower(evaluated)
    cp_lb = float(got["one_sided_lower"])
    w1_lb = (
        float(got["point"])
        if math.isnan(got["n_eff"])
        else wilson_one_sided_lower(got["point"], got["n_eff"], alpha=ALPHA)
    )
    governing_lb = cp_lb if bound_method == "clopper_pearson_one_sided_95" else w1_lb

    override_records = cluster_records or {}
    resolved_cluster_strata: list[dict[str, Any]] = []
    for idx, (name, s) in enumerate(evaluated_named):
        if name in override_records and override_records[name]:
            item = _resolve_stratum_for_cluster_diag(
                {"stratum": name, "N_h": s["N_h"], "census": s["census"], "records": override_records[name]},
                idx,
                cluster_keys=None,
            )
        else:
            item = _resolve_stratum_for_cluster_diag(
                {"stratum": name, "N_h": s["N_h"], "census": s["census"], "n": s["n"], "successes": s["successes"]},
                idx,
                cluster_keys=None,
            )
        if item is not None:
            resolved_cluster_strata.append(item)

    cluster_diag = _evaluate_cluster_diagnostic(resolved_cluster_strata, alpha=ALPHA)
    pin_held = {name: meta["held"] for name, meta in pin_diag.items() if meta["held"] > 0}
    pin_excluded = {name: meta["excluded"] for name, meta in pin_diag.items() if meta["excluded"] > 0}
    recall_hold_diag = _build_gate_recall_hold_diagnostic(
        evaluated_named,
        pin_held=pin_held,
        pin_excluded=pin_excluded,
        judgements=judgements,
        held_strata=held_strata,
        precision_point=got["point"],
        precision_lower=governing_lb,
        hold_counts_fn=org_merge_bearing_hold_counts,
    )

    result = {
        "class": ORG_GATE_CLASS,
        "scenario": GATE_SCENARIO,
        "threshold": THRESHOLD,
        "alpha": ALPHA,
        "bound_method": bound_method,
        "point": got["point"],
        "n": got["n"],
        "n_eff": got["n_eff"],
        "one_sided_lower": governing_lb,
        "clopper_pearson_one_sided_lower": cp_lb,
        "wilson_one_sided_lower": w1_lb,
        "strata": len(evaluated),
        "covered_strata": {
            name: {"N_h": s["N_h"], "n": s["n"], "successes": s["successes"], "census": s["census"]}
            for name, s in sorted(covered.items())
        },
        "release_checked": release_counts is not None,
        **(
            {"release_strata": release_counts, "release_rows": sum(release_counts.values())}
            if release_counts is not None
            else {}
        ),
        **({"estimate_sha256": estimate_sha} if estimate_sha is not None else {}),
        "audit_pins": {pin: pins[pin].sha256 for pin in sorted({s["evidence_pin"] for s in post.values()})},
        "cluster_diagnostic": cluster_diag,
        "recall_hold_diagnostic": recall_hold_diag,
        "description": ORG_DESCRIPTION,
    }
    if governing_lb < THRESHOLD:
        raise ValueError(
            f"Org precision gate: organization merge-bearing one-sided 95% lower bound "
            f"({bound_method}={governing_lb:.4%}; CP_1s={cp_lb:.4%}, Wilson_1s={w1_lb:.4%}) "
            f"is below {THRESHOLD:.0%}; the release is refused"
        )
    return result
