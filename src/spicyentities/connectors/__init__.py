"""Declarative Wave 2, Wave 3, Wave 4, and seed-v73 Wave 3 connector registry for SpicyEntities.

Registers all 19 Wave 2 ``ConnectorSpec`` implementations (Streams 2A -> 2B -> 2C -> 2D),
all 10 Wave 3 ``ConnectorSpec`` implementations (Streams 3A -> 3B -> 3C -> 3D),
all 3 Wave 4 ``ConnectorSpec`` implementations (Streams 4A -> 4B: state charters,
optional enclave, and 5-stage AI ER cascade), and all 18 ``seed-v73`` Wave 3
``ConnectorSpec`` implementations (Streams 3A -> 3B -> 3C) in deterministic execution
order so serialized builds and tests resolve every connector from a single canonical registry.
"""

from __future__ import annotations

from spicyentities.connector_spec import ConnectorSpec
from spicyentities.connectors.banks import BankSamBridgeConnector
from spicyentities.connectors.canada_lobbying import CanadaLobbyingConnector
from spicyentities.connectors.cc_by_nc_sources import CcByNcPublicConnector
from spicyentities.connectors.cisa_gov import CisaGovConnector
from spicyentities.connectors.cms_owners import CmsOwnersConnector
from spicyentities.connectors.congress_anchors import CongressAnchorsConnector
from spicyentities.connectors.ct_disclosures import CtWitnessDisclosuresConnector
from spicyentities.connectors.dol_form5500 import DolForm5500Connector
from spicyentities.connectors.dol_olms_persuaders import DolOlmsPersuadersConnector
from spicyentities.connectors.enforcement_tracker import EnforcementTrackerConnector
from spicyentities.connectors.epa_tri import EpaTriConnector
from spicyentities.connectors.faa_aircraft import FaaAircraftConnector
from spicyentities.connectors.fac import FacSingleAuditConnector
from spicyentities.connectors.fac_sam_sbir import FacSamSbirConnector
from spicyentities.connectors.fara import FaraConnector
from spicyentities.connectors.fcc_bdc_ipeds import FccBdcIpedsConnector
from spicyentities.connectors.fcc_broadcast_323 import FccBroadcast323Connector
from spicyentities.connectors.fdp import FdpClearinghouseConnector
from spicyentities.connectors.fec_deep import FecDeepConnector
from spicyentities.connectors.fed_nic import FedNicConnector
from spicyentities.connectors.ferc_561_fed_boards import Ferc561FedBoardsConnector
from spicyentities.connectors.gleif_crosswalk import GleifCrosswalkConnector
from spicyentities.connectors.gleif_rr import GleifRrConnector
from spicyentities.connectors.gsa_faca import GsaFacaConnector
from spicyentities.connectors.gsa_iolp import GsaIolpConnector
from spicyentities.connectors.historical_eins import HistoricalEinsConnector
from spicyentities.connectors.il_ia_la_ri_charters import RegionalStateChartersConnector
from spicyentities.connectors.irs527_gov import Irs527GovernanceConnector
from spicyentities.connectors.irs990_part7 import Irs990Part7Connector
from spicyentities.connectors.lda import LdaLobbyingConnector
from spicyentities.connectors.legiscan_state_bills import LegiScanStateBillsConnector
from spicyentities.connectors.nccs_dark_money import NccsDarkMoneyConnector
from spicyentities.connectors.nrc_reactors import NrcReactorsConnector
from spicyentities.connectors.ofac import OfacConnector
from spicyentities.connectors.oira import OiraConnector
from spicyentities.connectors.openstates import OpenStatesConnector
from spicyentities.connectors.pcaob_form_ap import PcaobFormApConnector
from spicyentities.connectors.plum import OpmPlumConnector
from spicyentities.connectors.pudl_ex21 import PudlEx21Connector
from spicyentities.connectors.ror_rels import RorRelsConnector
from spicyentities.connectors.sam_excl import SamExclConnector
from spicyentities.connectors.schedule_r import ScheduleRConnector
from spicyentities.connectors.schedule_r_canary import ScheduleRCanaryConnector
from spicyentities.connectors.sec_capital import SecCapitalConnector
from spicyentities.connectors.sec_edgar_spine import SecEdgarSpineConnector
from spicyentities.connectors.sec_s16 import SecSection16Connector
from spicyentities.connectors.state_charters import (
    OpenDataFoundationEnclaveConnector,
    StateChartersConnector,
)
from spicyentities.connectors.state_lobbying_40 import StateLobbying40Connector
from spicyentities.connectors.usac_erate import UsacErateConnector
from spicyentities.connectors.usaspending_raw import UsaspendingRawConnector
from spicyentities.er_cascade.runner import (
    CrossConnectorReconciler,
    ErCascadeConnector,
)

# Readable aliases aligned with Wave 2 integration specs.
OfacSanctionsConnector = OfacConnector
SamExclusionsConnector = SamExclConnector
OiraMeetingsConnector = OiraConnector
RorRelationshipsConnector = RorRelsConnector
FacSingleAuditsConnector = FacSingleAuditConnector
BanksFdicLeiSamConnector = BankSamBridgeConnector
UsaspendingRawParentsConnector = UsaspendingRawConnector
Irs990ScheduleRCanaryConnector = ScheduleRCanaryConnector

# Deterministic Wave 2 execution order: 2A -> 2B -> 2C -> 2D (19 connectors).
WAVE2_CONNECTOR_CLASSES: tuple[type[ConnectorSpec], ...] = (
    # Stream 2A: Institutional anchors + Senate LDA (D8 Amendment)
    CongressAnchorsConnector,
    LdaLobbyingConnector,
    # Stream 2B: SEC Section 16 + IRS 990 Part VII + IRS 527 governance
    SecSection16Connector,
    Irs990Part7Connector,
    Irs527GovernanceConnector,
    # Stream 2C: DOJ FARA + OFAC SDN + SAM Exclusions + OMB OIRA + FEC Deep + GSA IOLP + ROR
    FaraConnector,
    OfacConnector,
    SamExclConnector,
    OiraConnector,
    FecDeepConnector,
    GsaIolpConnector,
    RorRelsConnector,
    # Stream 2D: FAC + Banks + USAspending raw parents + CT disclosures + FDP + Historical EINs + Schedule R canary
    FacSingleAuditConnector,
    BankSamBridgeConnector,
    UsaspendingRawConnector,
    CtWitnessDisclosuresConnector,
    FdpClearinghouseConnector,
    HistoricalEinsConnector,
    ScheduleRCanaryConnector,
)

# Deterministic Wave 3 execution order: 3A -> 3B -> 3C -> 3D (10 connectors).
WAVE3_CONNECTOR_CLASSES: tuple[type[ConnectorSpec], ...] = (
    # Stream 3A: CMS PECOS healthcare ownership, CHOW transitions, MA plan parents & org NPIs
    CmsOwnersConnector,
    # Stream 3B: GLEIF Golden Copy RR-CDF + 5 crosswalks & Catalyst PUDL SEC Exhibit 21
    GleifRrConnector,
    PudlEx21Connector,
    # Stream 3C: SEC FOIA Form ADV Schedule A/B + DERA 3/4/5, 13F, N-CEN, Form D & all-year IRS 990 Schedule R
    SecCapitalConnector,
    ScheduleRConnector,
    # Stream 3D: CISA .gov + OpenStates CC0 50-state + USAC E-Rate FRNs + EPA TRI + OPM Plum Book
    CisaGovConnector,
    OpenStatesConnector,
    UsacErateConnector,
    EpaTriConnector,
    OpmPlumConnector,
)

# Deterministic Wave 4 execution order: 4A (charters + optional enclave) -> 4B (AI ER cascade) (3 connectors).
WAVE4_CONNECTOR_CLASSES: tuple[type[ConnectorSpec], ...] = (
    # Stream 4A: Tier-2 U.S. state business charters + optional local OpenDataFoundation enclave
    StateChartersConnector,
    OpenDataFoundationEnclaveConnector,
    # Stream 4B: 5-stage context-grounded AI ER cascade (judgement_or_queue only, default review_queue)
    ErCascadeConnector,
)

ALL_CONNECTOR_CLASSES: tuple[type[ConnectorSpec], ...] = (
    *WAVE2_CONNECTOR_CLASSES,
    *WAVE3_CONNECTOR_CLASSES,
    *WAVE4_CONNECTOR_CLASSES,
)

# Tier-0 Juice spine & Phase-2 reconciliation connectors (kept separate from WAVE2/3/4 tuples
# to preserve backward compatibility with Wave 3/4 contract tests).
JUICE_TIER0_CONNECTOR_CLASSES: tuple[type[ConnectorSpec], ...] = (
    SecEdgarSpineConnector,
    CrossConnectorReconciler,
)

# LegiScan state bills, sponsors & legislator crosswalk bridge (ss-ckyg; kept separate from
# WAVE2/3/4 tuples to preserve backward compatibility with Wave 3/4 contract tests).
LEGISCAN_CONNECTOR_CLASSES: tuple[type[ConnectorSpec], ...] = (
    LegiScanStateBillsConnector,
)

# Deterministic seed-v73 Wave 3 connector registry (18 new connectors across Streams 3A -> 3B -> 3C;
# kept separate from WAVE2/3/4 tuples to preserve backward compatibility with Wave 3/4 contract tests).
SEED_V73_CONNECTOR_CLASSES: tuple[type[ConnectorSpec], ...] = (
    # Stream 3A (ss-y509): Tier-0 crosswalks, Fed NIC, NCCS dark money, FAC/SAM/SBIR, DOL 5500, PCAOB, FCC/IPEDS
    FedNicConnector,
    GleifCrosswalkConnector,
    NccsDarkMoneyConnector,
    FacSamSbirConnector,
    DolForm5500Connector,
    PcaobFormApConnector,
    FccBdcIpedsConnector,
    # Stream 3B (ss-57ph): Chrome assets (FAA/FCC 323/NRC), revolving door (GSA FACA/OLMS/FERC 561/FVRA), Canada OCL
    FaaAircraftConnector,
    FccBroadcast323Connector,
    NrcReactorsConnector,
    GsaFacaConnector,
    DolOlmsPersuadersConnector,
    Ferc561FedBoardsConnector,
    CanadaLobbyingConnector,
    # Stream 3C (ss-cx9r, ss-k7uc): Enforcement, 40-state lobbying, regional charters (IL/IA/LA/RI), CC-BY-NC public
    EnforcementTrackerConnector,
    StateLobbying40Connector,
    RegionalStateChartersConnector,
    CcByNcPublicConnector,
)


def get_wave2_connectors() -> tuple[ConnectorSpec, ...]:
    """Return all 19 Wave 2 ``ConnectorSpec`` instances in deterministic 2A -> 2B -> 2C -> 2D order."""
    return tuple(cls() for cls in WAVE2_CONNECTOR_CLASSES)


def get_wave3_connectors() -> tuple[ConnectorSpec, ...]:
    """Return all 10 Wave 3 ``ConnectorSpec`` instances in deterministic 3A -> 3B -> 3C -> 3D order."""
    return tuple(cls() for cls in WAVE3_CONNECTOR_CLASSES)


def get_wave4_connectors() -> tuple[ConnectorSpec, ...]:
    """Return all 3 Wave 4 ``ConnectorSpec`` instances in deterministic 4A -> 4B order."""
    return tuple(cls() for cls in WAVE4_CONNECTOR_CLASSES)


def get_all_connectors() -> tuple[ConnectorSpec, ...]:
    """Return all 32 Wave 2 + Wave 3 + Wave 4 ``ConnectorSpec`` instances in deterministic order."""
    return tuple(cls() for cls in ALL_CONNECTOR_CLASSES)


def get_juice_tier0_connectors() -> tuple[ConnectorSpec, ...]:
    """Return Tier-0 Juice spine & Phase-2 reconciler connectors."""
    return tuple(cls() for cls in JUICE_TIER0_CONNECTOR_CLASSES)


def get_legiscan_connectors() -> tuple[ConnectorSpec, ...]:
    """Return LegiScan state bills & legislator crosswalk connectors."""
    return tuple(cls() for cls in LEGISCAN_CONNECTOR_CLASSES)


def get_seed_v73_connectors() -> tuple[ConnectorSpec, ...]:
    """Return all 18 ``seed-v73`` Wave 3 ``ConnectorSpec`` instances in deterministic 3A -> 3B -> 3C order."""
    return tuple(cls() for cls in SEED_V73_CONNECTOR_CLASSES)


def get_full_stack_connectors() -> tuple[ConnectorSpec, ...]:
    """Return the full two-phase stack (SecEdgarSpine + Wave 2/3/4 + LegiScan + seed-v73 + CrossConnectorReconciler)."""
    return (
        SecEdgarSpineConnector(),
        *get_all_connectors(),
        *get_legiscan_connectors(),
        *get_seed_v73_connectors(),
        CrossConnectorReconciler(),
    )


WAVE2_CONNECTORS: tuple[ConnectorSpec, ...] = get_wave2_connectors()
WAVE3_CONNECTORS: tuple[ConnectorSpec, ...] = get_wave3_connectors()
WAVE4_CONNECTORS: tuple[ConnectorSpec, ...] = get_wave4_connectors()
ALL_CONNECTORS: tuple[ConnectorSpec, ...] = (*WAVE2_CONNECTORS, *WAVE3_CONNECTORS, *WAVE4_CONNECTORS)
SEED_V73_CONNECTORS: tuple[ConnectorSpec, ...] = get_seed_v73_connectors()

__all__ = [
    "ALL_CONNECTORS",
    "ALL_CONNECTOR_CLASSES",
    "JUICE_TIER0_CONNECTOR_CLASSES",
    "LEGISCAN_CONNECTOR_CLASSES",
    "SEED_V73_CONNECTORS",
    "SEED_V73_CONNECTOR_CLASSES",
    "WAVE2_CONNECTORS",
    "WAVE2_CONNECTOR_CLASSES",
    "WAVE3_CONNECTORS",
    "WAVE3_CONNECTOR_CLASSES",
    "WAVE4_CONNECTORS",
    "WAVE4_CONNECTOR_CLASSES",
    "BankSamBridgeConnector",
    "BanksFdicLeiSamConnector",
    "CanadaLobbyingConnector",
    "CcByNcPublicConnector",
    "CisaGovConnector",
    "CmsOwnersConnector",
    "CongressAnchorsConnector",
    "CrossConnectorReconciler",
    "CtWitnessDisclosuresConnector",
    "DolForm5500Connector",
    "DolOlmsPersuadersConnector",
    "EnforcementTrackerConnector",
    "EpaTriConnector",
    "ErCascadeConnector",
    "FaaAircraftConnector",
    "FacSamSbirConnector",
    "FacSingleAuditConnector",
    "FacSingleAuditsConnector",
    "FaraConnector",
    "FccBdcIpedsConnector",
    "FccBroadcast323Connector",
    "FdpClearinghouseConnector",
    "FecDeepConnector",
    "FedNicConnector",
    "Ferc561FedBoardsConnector",
    "GleifCrosswalkConnector",
    "GleifRrConnector",
    "GsaFacaConnector",
    "GsaIolpConnector",
    "HistoricalEinsConnector",
    "Irs527GovernanceConnector",
    "Irs990Part7Connector",
    "Irs990ScheduleRCanaryConnector",
    "LdaLobbyingConnector",
    "LegiScanStateBillsConnector",
    "NccsDarkMoneyConnector",
    "NrcReactorsConnector",
    "OfacConnector",
    "OfacSanctionsConnector",
    "OiraConnector",
    "OiraMeetingsConnector",
    "OpenDataFoundationEnclaveConnector",
    "OpenStatesConnector",
    "OpmPlumConnector",
    "PcaobFormApConnector",
    "PudlEx21Connector",
    "RegionalStateChartersConnector",
    "RorRelationshipsConnector",
    "RorRelsConnector",
    "SamExclConnector",
    "SamExclusionsConnector",
    "ScheduleRCanaryConnector",
    "ScheduleRConnector",
    "SecCapitalConnector",
    "SecEdgarSpineConnector",
    "SecSection16Connector",
    "StateChartersConnector",
    "StateLobbying40Connector",
    "UsacErateConnector",
    "UsaspendingRawConnector",
    "UsaspendingRawParentsConnector",
    "get_all_connectors",
    "get_full_stack_connectors",
    "get_juice_tier0_connectors",
    "get_legiscan_connectors",
    "get_seed_v73_connectors",
    "get_wave2_connectors",
    "get_wave3_connectors",
    "get_wave4_connectors",
]
