"""Declarative Wave 2 connector registry for SpicyEntities.

Registers all 19 Wave 2 ``ConnectorSpec`` implementations in deterministic execution
order across Streams 2A -> 2B -> 2C -> 2D so serialized builds and tests resolve
every connector from a single canonical registry.
"""

from __future__ import annotations

from spicyentities.connector_spec import ConnectorSpec
from spicyentities.connectors.banks import BankSamBridgeConnector
from spicyentities.connectors.congress_anchors import CongressAnchorsConnector
from spicyentities.connectors.ct_disclosures import CtWitnessDisclosuresConnector
from spicyentities.connectors.fac import FacSingleAuditConnector
from spicyentities.connectors.fara import FaraConnector
from spicyentities.connectors.fdp import FdpClearinghouseConnector
from spicyentities.connectors.fec_deep import FecDeepConnector
from spicyentities.connectors.gsa_iolp import GsaIolpConnector
from spicyentities.connectors.historical_eins import HistoricalEinsConnector
from spicyentities.connectors.irs527_gov import Irs527GovernanceConnector
from spicyentities.connectors.irs990_part7 import Irs990Part7Connector
from spicyentities.connectors.lda import LdaLobbyingConnector
from spicyentities.connectors.ofac import OfacConnector
from spicyentities.connectors.oira import OiraConnector
from spicyentities.connectors.ror_rels import RorRelsConnector
from spicyentities.connectors.sam_excl import SamExclConnector
from spicyentities.connectors.schedule_r_canary import ScheduleRCanaryConnector
from spicyentities.connectors.sec_s16 import SecSection16Connector
from spicyentities.connectors.usaspending_raw import UsaspendingRawConnector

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


def get_wave2_connectors() -> tuple[ConnectorSpec, ...]:
    """Return all 19 Wave 2 ``ConnectorSpec`` instances in deterministic 2A -> 2B -> 2C -> 2D order."""
    return tuple(cls() for cls in WAVE2_CONNECTOR_CLASSES)


WAVE2_CONNECTORS: tuple[ConnectorSpec, ...] = get_wave2_connectors()

__all__ = [
    "WAVE2_CONNECTORS",
    "WAVE2_CONNECTOR_CLASSES",
    "BankSamBridgeConnector",
    "BanksFdicLeiSamConnector",
    "CongressAnchorsConnector",
    "CtWitnessDisclosuresConnector",
    "FacSingleAuditConnector",
    "FacSingleAuditsConnector",
    "FaraConnector",
    "FdpClearinghouseConnector",
    "FecDeepConnector",
    "GsaIolpConnector",
    "HistoricalEinsConnector",
    "Irs527GovernanceConnector",
    "Irs990Part7Connector",
    "Irs990ScheduleRCanaryConnector",
    "LdaLobbyingConnector",
    "OfacConnector",
    "OfacSanctionsConnector",
    "OiraConnector",
    "OiraMeetingsConnector",
    "RorRelationshipsConnector",
    "RorRelsConnector",
    "SamExclConnector",
    "SamExclusionsConnector",
    "ScheduleRCanaryConnector",
    "SecSection16Connector",
    "UsaspendingRawConnector",
    "UsaspendingRawParentsConnector",
    "get_wave2_connectors",
]
