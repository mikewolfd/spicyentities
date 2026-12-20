"""Structured registry of every upstream acquisition & bundle-builder pipeline in SpicyEntities.

Catalogs all acquisition families (`P1`-`P5`, `GOV`, `RL`, `VOTEVIEW`, `LAND-3`, `WIT`, `CC`, `EST`),
their live upstream source URLs, digest-pinning policies, expected bundle outputs, statutory walls,
and audience defaults. Every registered module imports cleanly with zero network or filesystem I/O.
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import asdict, dataclass
from typing import Any


@dataclass(frozen=True, slots=True)
class SourceSpec:
    """Declarative metadata for one version-controlled acquisition or bundle-builder pipeline."""

    source_id: str
    family: str
    bundle: str
    title: str
    module: str
    upstream_urls: tuple[str, ...]
    pinning_policy: str
    expected_outputs: tuple[str, ...]
    audience_policy: str
    statutory_notes: str
    pinned_bundle_keys: tuple[str, ...] = ()

    def as_dict(self) -> dict[str, Any]:
        data = asdict(self)
        data["upstream_urls"] = list(self.upstream_urls)
        data["expected_outputs"] = list(self.expected_outputs)
        data["pinned_bundle_keys"] = list(self.pinned_bundle_keys)
        return data


REGISTRY: Mapping[str, SourceSpec] = {
    "fac-review": SourceSpec(
        source_id="fac-review", family="P4", bundle="FAC",
        title="Federal Audit Clearinghouse public report review",
        module="spicyentities.acquisitions.fac",
        upstream_urls=("https://www.fac.gov/data/download/current/",),
        pinning_policy="Pinned general CSV and local catalog lock. Use the FAC dates within each record.",
        expected_outputs=("fac-review.parquet", "summary.json"),
        audience_policy="Internal review only. Omit nonpublic reports and all contact fields.",
        statutory_notes="UEI comparison only. No auditor links, judgements or ID issuance.",
    ),
    "gov-unit-sources": SourceSpec(
        source_id="gov-unit-sources", family="GOV", bundle="GOV-UNITS",
        title="State and territorial jurisdictions, Census areas and nonfederal courts",
        module="spicyentities.acquisitions.gov_units",
        upstream_urls=("https://www.census.gov/programs-surveys/geography/technical-documentation/county-changes.html",
                       "https://www.courtlistener.com/help/api/bulk-data/"),
        pinning_policy="Pinned EAVS dimensions and opinion clusters, CourtListener roster and sealed RefSpec county succession.",
        expected_outputs=("GOV-UNITS/2026-12-20-v1.json",),
        audience_policy="Public identity facts only. Hold tribal courts, Attorney General reports and opinion date conflicts.",
        statutory_notes="Census geography does not confer governmental authority. No opinion or docket becomes a court ID.",
        pinned_bundle_keys=("gov-unit-sources",),
    ),
    "official-tenures": SourceSpec(
        source_id="official-tenures", family="RL", bundle="OFFICIAL-TENURES",
        title="Dated committee observations and Article III service",
        module="spicyentities.acquisitions.official_tenures",
        upstream_urls=("https://github.com/unitedstates/congress-legislators",
                       "https://www.fjc.gov/sites/default/files/history/judges.csv"),
        pinning_policy="Local first-parent history, P1 terms, direct FJC CSV and GOV-B court labels, all digest pinned.",
        expected_outputs=("OFFICIAL-TENURES/tenures.parquet",),
        audience_policy="Only published people and courts or committees at both ends.",
        statutory_notes="Only public appointments and committee observations. No contributions or disclosures.",
        pinned_bundle_keys=("official-tenures",),
    ),
    "p1": SourceSpec(
        source_id="p1",
        family="P1",
        bundle="P1",
        title="Congress Legislators People Spine (unitedstates/congress-legislators)",
        module="spicyentities.acquisitions.p1_legislators",
        upstream_urls=(
            "https://raw.githubusercontent.com/unitedstates/congress-legislators/feb08e19f01fbdb257645874b700e6f5ed24ccec/legislators-current.yaml",
            "https://raw.githubusercontent.com/unitedstates/congress-legislators/feb08e19f01fbdb257645874b700e6f5ed24ccec/legislators-historical.yaml",
        ),
        pinning_policy="Git commit SHA + per-file SHA-256 and git blob SHA in P1/RECEIPTS.json; pinned in bundles/phase2.pin.json.",
        expected_outputs=(
            "P1/bundle/people.parquet",
            "P1/bundle/entity_identifiers.parquet",
            "P1/bundle/crosswalk_judgements.parquet",
            "P1/bundle/crosswalk_judgements_held.parquet",
            "P1/bundle/anomalies.parquet",
        ),
        audience_policy="publishable (public elected officials and historical members of Congress).",
        statutory_notes="CC0 1.0 public-domain community dataset; retired bioguide_previous IDs are held out because Bioguide re-issues retired IDs.",
        pinned_bundle_keys=("p1-receipts", "p1-people", "p1-identifiers", "p1-judgements", "p1-judgements-held"),
    ),
    "p2": SourceSpec(
        source_id="p2",
        family="P2",
        bundle="P2",
        title="Voteview + DIME v4 Crosswalk Layer",
        module="spicyentities.acquisitions.p2_voteview_dime",
        upstream_urls=(
            "https://voteview.com/static/data/out/members/HSall_members.csv",
            "https://www.dropbox.com/scl/fi/pauqwdprfq2wn5db9oa9b/dime_recipients_all_1979_2024.csv.gz?rlkey=c80m4bvdbr14gyrr469sksfgq&dl=1",
        ),
        pinning_policy="Verbatim file SHA-256 + HTTP Last-Modified/ETag in P2/RECEIPTS.json; hand-checked Voteview vs DIME ICPSR flags pinned.",
        expected_outputs=(
            "P2/out/entity_identifiers_candidates.parquet",
            "P2/out/judgement_candidates.parquet",
            "P2/out/voteview_members.parquet",
            "P2/out/dime_person_rids.parquet",
            "P2/out/flag_voteview_vs_dime_icpsr.csv",
        ),
        audience_policy="Public officials publishable via spine; non-officeholder candidate records default to internal_evidence_only.",
        statutory_notes="52 U.S.C. 30111(a)(4): reads candidate/recipient tables ONLY; itemized contributor tables are NEVER acquired or read.",
        pinned_bundle_keys=("p2-receipts", "p2-identifiers", "p2-judgements", "p2-voteview-dime-flags"),
    ),
    "p3": SourceSpec(
        source_id="p3",
        family="P3",
        bundle="P3",
        title="Wikidata SPARQL Member & Federal Judge Crosswalks",
        module="spicyentities.acquisitions.p3_wikidata",
        upstream_urls=(
            "https://query.wikidata.org/sparql",
            "https://qlever.dev/api/wikidata",
        ),
        pinning_policy="Query text SHA-256 + raw SPARQL JSON SHA-256 + UTC fetched_at in P3/RECEIPTS.json.",
        expected_outputs=(
            "P3/bundle/entity_identifiers.parquet",
            "P3/bundle/entity_identifiers_held.parquet",
            "P3/bundle/crosswalk_judgements.parquet",
            "P3/bundle/crosswalk_judgements_held.parquet",
            "P3/bundle/anomalies.parquet",
        ),
        audience_policy="publishable (members of Congress and Article III/federal judges; REF-035 tier E3).",
        statutory_notes="CC0 1.0 Wikidata structured data; deprecated statements and grammar misfits are held without guessing.",
        pinned_bundle_keys=("p3-receipts", "p3-identifiers", "p3-identifiers-held", "p3-judgements", "p3-judgements-held"),
    ),
    "p4": SourceSpec(
        source_id="p4",
        family="P4",
        bundle="P4",
        title="GLEIF LEI (EDGAR & FDIC), In-Stack Registrants (SAM/FEC/LDA), and IRS 527 EINs",
        module="spicyentities.acquisitions.p4_registrants",
        upstream_urls=(
            "https://api.gleif.org/api/v1/lei-records",
            "https://data.spicygov.ai/publication.v2.json",
            "https://data.spicygov.ai/generations/",
        ),
        pinning_policy="Per-page GLEIF receipts.jsonl with goldenCopy publishDate + spicy-regs publication.v2 SHA-256 verification.",
        expected_outputs=(
            "P4/out/entity_identifiers_candidates.parquet",
            "P4/out/crosswalk_judgement_candidates.parquet",
            "P4/out/gleif_records_flat.parquet",
            "P4/out/ein_entity_identifiers_irs527.parquet",
        ),
        audience_policy="Organizations with once_per_entity anchors (UEI, FEC committee, SEC CIK, FDIC cert); sole proprietors excluded from public orgs.",
        statutory_notes="EIN is strictly a crosswalk attribute, never a merge key (NON_MERGE_KEY_SYSTEMS). SEC fund series S-IDs are held.",
        pinned_bundle_keys=(
            "p4-receipts-edgar", "p4-receipts-fdic", "p4-receipts-stack",
            "p4-identifiers", "p4-judgements", "p4-gleif", "p4-ein-irs527",
        ),
    ),
    "p5": SourceSpec(
        source_id="p5",
        family="P5",
        bundle="P5",
        title="Schools Composite (IPEDS HD, College Scorecard, ROR, Wikidata)",
        module="spicyentities.acquisitions.p5_schools",
        upstream_urls=(
            "https://nces.ed.gov/ipeds/datacenter/data/",
            "https://ed-public-download.scorecard.network/downloads/",
            "https://zenodo.org/api/records/24378467/versions/latest",
            "https://query.wikidata.org/sparql",
        ),
        pinning_policy="Per-file SHA-256 + HTTP Last-Modified/ETag/Zenodo DOI in P5/receipts.jsonl.",
        expected_outputs=(
            "P5/tables/institutions.parquet",
            "P5/tables/identifiers.parquet",
            "P5/tables/aliases.parquet",
            "P5/tables/edges.parquet",
            "P5/tables/lifecycle.parquet",
            "P5/tables/crosswalk_judgements.parquet",
            "P5/tables/transitive_ror_ipeds_via_wikidata.parquet",
            "P5/tables/ipeds_unitid_reuse_candidates.parquet",
        ),
        audience_policy="publishable (higher-education institutions and multi-campus systems).",
        statutory_notes="IPEDS & Scorecard are US government public-domain works (17 U.S.C. 105); ROR & Wikidata are CC0 1.0. Time-scoped UnitID reuse tracked.",
        pinned_bundle_keys=(
            "p5-receipts", "p5-institutions", "p5-identifiers", "p5-aliases",
            "p5-edges", "p5-lifecycle", "p5-judgements", "p5-transitive", "p5-reuse",
        ),
    ),
    "gov-a": SourceSpec(
        source_id="gov-a",
        family="GOV",
        bundle="GOV-A",
        title="Government Bodies: Federal Agency Rosters & REF-083 Fiscal Code URNs",
        module="spicyentities.acquisitions.gov_bodies",
        upstream_urls=(
            "https://www.federalregister.gov/api/v1/agencies.json",
            "https://files.usaspending.gov/reference_data/agency_codes.csv",
            "https://www.govinfo.gov/",
        ),
        pinning_policy="Per-file SHA-256 + Last-Modified/ETag in GOV-A/RECEIPTS.json; REF-083 namespaced URNs validated fail-closed.",
        expected_outputs=(
            "GOV-A/out/ga2/usaspending_agency_codes_normalized.csv",
            "GOV-A/out/ga2/proposed_identifiers.csv",
            "GOV-A/out/ga2/proposed_attributes.csv",
            "GOV-A/out/ga2/fiscal_code_residue.csv",
        ),
        audience_policy="publishable (federal agencies and public fiscal codes).",
        statutory_notes="US federal public-domain works (17 U.S.C. 105). CGAC and FREC are attributes only, never merge keys.",
        pinned_bundle_keys=(),
    ),
    "gov-b": SourceSpec(
        source_id="gov-b",
        family="GOV",
        bundle="GOV-B",
        title="Government Bodies: Federal Courts (CourtListener/PCL/FJC) & Congressional Committees",
        module="spicyentities.acquisitions.gov_bodies",
        upstream_urls=(
            "https://raw.githubusercontent.com/freelawproject/courts-db/152dd09f55a920c8a176d2c092765521698a228a/",
            "https://data.spicygov.ai/generations/committee-rosters/",
            "https://qlever.dev/api/wikidata",
            "https://id.loc.gov/",
        ),
        pinning_policy="Pinned courts-db commit, spicy-regs generation digests, and id.loc.gov HTTP 200 captures in GOV-B/RECEIPTS.json.",
        expected_outputs=(
            "GOV-B/bundle/courts/court_entities.parquet",
            "GOV-B/bundle/courts/fjc_label_mapping.parquet",
            "GOV-B/bundle/courts/crosswalk_judgements.parquet",
            "GOV-B/bundle/committees/committee_entities.parquet",
            "GOV-B/bundle/committees/committee_labels.parquet",
            "GOV-B/bundle/agency-lcnaf/agency_lcnaf_batch1_top100.parquet",
        ),
        audience_policy="publishable (federal courts, congressional committees, and federal agencies).",
        statutory_notes="Daniel Anderl Judicial Security and Privacy Act: federal court entities and official positions only; no private judge details.",
        pinned_bundle_keys=(
            "gb-receipts", "gb-agency-lcnaf-batch1", "gb-committee-entities", "gb-committee-labels",
            "gb-committee-judgements", "gb-committee-lcnaf-multi", "gb-committee-parents",
            "gb-committee-queue", "gb-committee-exceptions", "gb-committee-era",
            "gb-court-entities", "gb-court-judgements", "gb-court-fjc-labels", "gb-court-queue",
        ),
    ),
    "rl0": SourceSpec(
        source_id="rl0",
        family="RL",
        bundle="RL0",
        title="Standing Relationships from Allowlisted spicy-regs Tables (RL1-RL3)",
        module="spicyentities.relationships",
        upstream_urls=(
            "https://data.spicygov.ai/publication.v2.json",
            "https://data.spicygov.ai/generations/",
        ),
        pinning_policy="Every consumed spicy-regs Parquet table verified against pinned publication.v2.json SHA-256 and byte size.",
        expected_outputs=(
            "RL0/out-land3/relationship_edges.parquet",
            "RL0/out-land3/relationship_mentions.parquet",
            "RL0/out-land3/relationship_review.parquet",
            "RL0/out-land3/committee_cycles.parquet",
        ),
        audience_policy="Edges default to internal_evidence_only until an explicit owner audience rule covers their relationship_type.",
        statutory_notes="52 U.S.C. 30111(a)(4) & 5 U.S.C. 13107: three-layer statutory wall refuses contribution and financial-disclosure tables.",
        pinned_bundle_keys=(
            "rl-publication-index", "rl-receipts", "rl-edges", "rl-mentions", "rl-review", "rl-committee-cycles",
        ),
    ),
    "rl4": SourceSpec(
        source_id="rl4",
        family="RL",
        bundle="ACQ-RL4",
        title="SEC Forms 3/4/5 Standing Insider Roles (SUBMISSION + REPORTINGOWNER)",
        module="spicyentities.acquisitions.rl4_sec_insiders",
        upstream_urls=(
            "https://www.sec.gov/data-research/sec-markets-data/insider-transactions-data-sets",
        ),
        pinning_policy="Quarterly ZIP SHA-256 + extracted TSV member SHA-256 in ACQ-RL4/RECEIPTS.json.",
        expected_outputs=(
            "ACQ-RL4/out/rl4_filing_role_edges.parquet",
            "ACQ-RL4/out/rl4_standing_role_edges.parquet",
            "ACQ-RL4/out/rl4_issuer_ciks.parquet",
        ),
        audience_policy="internal_evidence_only unless promoted by explicit owner audience ruling.",
        statutory_notes="Reads ONLY SUBMISSION.tsv and REPORTINGOWNER.tsv role/identity columns; personal address columns (7-13) and transactions/holdings are never read.",
        pinned_bundle_keys=("rl4-receipts", "rl4-standing-edges", "rl4-issuer-ciks", "rl4-filing-edges"),
    ),
    "rl5": SourceSpec(
        source_id="rl5",
        family="RL",
        bundle="ACQ-RL5",
        title="USAspending Ultimate-Parent Edges on SAM UEIs (Recipient Profiles + Prime Bulk)",
        module="spicyentities.acquisitions.rl5_usaspending",
        upstream_urls=(
            "https://api.usaspending.gov/api/v2/recipient/",
            "https://api.usaspending.gov/api/v2/bulk_download/awards/",
            "https://data.spicygov.ai/publication.v2.json",
        ),
        pinning_policy="Single-pass SHA-256 hashing of every JSONL journal, bulk ZIP, ZIP member, and seed Parquet in RECEIPTS.json.",
        expected_outputs=(
            "ACQ-RL5/out-followup/rl5_ultimate_parent_edges.parquet",
            "ACQ-RL5/out-followup/rl5_held_edges.parquet",
            "ACQ-RL5/out-followup/rl5_review_queue.parquet",
            "ACQ-RL5/out-followup/rl5_endpoint_ueis.parquet",
            "ACQ-RL5/out-followup/rl5_summary.json",
            "ACQ-RL5/out-followup/RECEIPTS.json",
        ),
        audience_policy="Organization-to-organization ultimate_parent edges only; sole proprietors and individuals are strictly excluded and never written.",
        statutory_notes="US federal public-domain work (17 U.S.C. 105). Statutory privacy wall excludes sole_proprietorship and individuals on both endpoints.",
        pinned_bundle_keys=("rl5-receipts", "rl5-edges", "rl5-held", "rl5-review", "rl5-endpoints", "rl5-summary"),
    ),
    "voteview-r2": SourceSpec(
        source_id="voteview-r2",
        family="VOTEVIEW",
        bundle="VOTEVIEW-R2",
        title="Voteview HSall_members.csv Edition Re-Acquisition & Bounded Diff",
        module="spicyentities.acquisitions.p2_voteview_dime",
        upstream_urls=(
            "https://voteview.com/static/data/out/members/HSall_members.csv",
        ),
        pinning_policy="Additive edition pin alongside P2 in bundles/phase2.pin.json so earlier voteview judgements remain byte-identical.",
        expected_outputs=(
            "VOTEVIEW-R2/RECEIPTS.json",
            "VOTEVIEW-R2/raw/fetch-20261206/HSall_members.csv",
            "VOTEVIEW-R2/diff-vs-pin.json",
        ),
        audience_policy="publishable (members of Congress).",
        statutory_notes="Academic public dataset (Lewis et al., Voteview); non-score identity diffs and bioguide-ICPSR remaps are explicitly audited.",
        pinned_bundle_keys=("voteview-r2-receipts", "voteview-r2-members", "voteview-r2-diff"),
    ),
    "land3": SourceSpec(
        source_id="land3",
        family="LAND-3",
        bundle="LAND-3",
        title="IPEDS UnitID Reuse Candidate City/State Location History (E3 s7)",
        module="spicyentities.acquisitions.land3_unitid",
        upstream_urls=(
            "https://nces.ed.gov/ipeds/datacenter/data/",
        ),
        pinning_policy="Re-verifies every P5 raw HDYYYY.zip SHA-256 against P5/receipts.jsonl before extraction.",
        expected_outputs=(
            "LAND-3/s7/unitid_locations.parquet",
        ),
        audience_policy="publishable (institution campus location history for UnitID reuse disambiguation).",
        statutory_notes="Derived strictly from public-domain NCES IPEDS directory files (17 U.S.C. 105).",
        pinned_bundle_keys=("land3-unitid-locations",),
    ),
    "wit-s1": SourceSpec(
        source_id="wit-s1",
        family="WIT",
        bundle="WIT-S1",
        title="Congressional-Tech Witnesses & spicy-regs Identity Review Hash Chain",
        module="spicyentities.acquisitions.witness_audit",
        upstream_urls=(
            "https://data.spicygov.ai/publication.v2.json",
            "https://congressional-data.spicygov.ai/viewer-publications/releases/679a31123e4dee717043efe5090834c111364b6fd81655c89ee2f1bb916f06bf/",
        ),
        pinning_policy="SHA-256 verified against spicy-regs publication.v2.json and CT archive release manifest.json; canonical JSON hash chain verified.",
        expected_outputs=(
            "WIT-S1/RECEIPTS.json",
            "WIT-S1/raw/person_identity_decisions.parquet",
            "WIT-S1/raw/ct-release-679a3112/witnesses.parquet",
            "WIT-S1/raw/ct-release-679a3112/witness_key_map.parquet",
            "WIT-S1/raw/ct-release-679a3112/meetings.parquet",
        ),
        audience_policy="Raw witness appearances & review events stay internal_evidence_only; ONLY owner-ratified non-quarantined lobbyist-witness pairs publish.",
        statutory_notes="Private individuals testifying before Congress are strictly protected; quarantined pairs are never published or merged.",
        pinned_bundle_keys=(
            "wit-receipts", "wit-decisions", "wit-publication-index", "wit-ct-manifest",
            "wit-ct-witnesses", "wit-ct-witness-key-map", "wit-ct-meetings", "wit-ct-people",
            "wit-quarantine", "wit-audit-v2",
        ),
    ),
    "courtlistener_scdb": SourceSpec(
        source_id="courtlistener_scdb",
        family="CL-SCDB",
        bundle="CL-SCDB",
        title="CourtListener + SCDB Judicial Bridges and Non-Article-III Federal Judges",
        module="spicyentities.acquisitions.courtlistener_scdb",
        upstream_urls=(
            "https://data.spicygov.ai/generations/fjc-judicial-careers/688feb4b20d744f41c57fbdc6c2b537099192a3d6fada3d518c850b21dc698e6/",
            "https://data.spicygov.ai/generations/courtlistener-reference/783c90b9f02f9a6ed68fa78e967921f9b730ff1af8956456ca74001181e9083d/",
            "https://data.spicygov.ai/generations/scdb-supreme-court/4929a2e245b58dc67f940472229f0d6360738af731d742c6c527887587b23c0c/",
        ),
        pinning_policy="Seven upstream Parquets verified by byte size and SHA-256 in CL-SCDB/RECEIPTS.json; four output Parquets pinned in bundles/phase2.pin.json.",
        expected_outputs=(
            "CL-SCDB/RECEIPTS.json",
            "CL-SCDB/out/cl_fjc_bridge.parquet",
            "CL-SCDB/out/scdb_scotus_bridge.parquet",
            "CL-SCDB/out/non_a3_people.parquet",
            "CL-SCDB/out/held_candidates.parquet",
        ),
        audience_policy="publishable (Article III bridges and federal non-Article-III judges under owner-federal-judicial-records@2026-12-08); elevated/ambiguous candidates stay held.",
        statutory_notes="Daniel Anderl Judicial Security and Privacy Act: official judicial identity fields only (name, birth year, federal court, role); zero personal, residential, financial, full-DOB, or location fields.",
        pinned_bundle_keys=(
            "cl-scdb-receipts", "cl-scdb-fjc-bridge", "cl-scdb-scotus-bridge",
            "cl-scdb-non-a3-people", "cl-scdb-held",
        ),
    ),
    "nominations": SourceSpec(
        source_id="nominations",
        family="NOMINATIONS",
        bundle="NOMINATIONS",
        title="Civilian U.S. Senate Presidential Nominations, Executive Officials & Confirmed Appointments",
        module="spicyentities.acquisitions.nominations",
        upstream_urls=(
            "https://data.spicygov.ai/generations/nominations/c443fc29f755711ab3c0f25383aa1c6e6914ec669abf1237a5703798de214096/nominations.parquet",
        ),
        pinning_policy="Upstream nominations.parquet verified by byte size and SHA-256 in NOMINATIONS/RECEIPTS.json; 9 output Parquets and 4 blind-audit JSON files pinned in bundles/phase2.pin.json.",
        expected_outputs=(
            "NOMINATIONS/RECEIPTS.json",
            "NOMINATIONS/out/parsed_nominations.parquet",
            "NOMINATIONS/out/nom_intra_links.parquet",
            "NOMINATIONS/out/nom_fjc_links.parquet",
            "NOMINATIONS/out/nom_bio_links.parquet",
            "NOMINATIONS/out/nom_non_a3_links.parquet",
            "NOMINATIONS/out/executive_officials.parquet",
            "NOMINATIONS/out/appointed_to_edges.parquet",
            "NOMINATIONS/out/appointed_to_mentions.parquet",
            "NOMINATIONS/out/held_candidates.parquet",
        ),
        audience_policy="publishable (civilian Senate nominees, executive officials, and confirmed appointed_to edges under owner-public-federal-records@2026-12-07); uncorroborated witness overlaps stay held.",
        statutory_notes="Public U.S. Senate nomination records (17 U.S.C. 105); Daniel Anderl compliant (official federal judicial/executive appointments only; zero private or military bulk entries).",
        pinned_bundle_keys=(
            "nom-receipts", "nom-parsed", "nom-intra-links", "nom-fjc-links", "nom-bio-links",
            "nom-non-a3-links", "nom-executive-officials", "nom-appointed-to-edges",
            "nom-appointed-to-mentions", "nom-held-candidates",
            "nom-audit-intra", "nom-audit-fjc", "nom-audit-bio", "nom-audit-nona3",
        ),
    ),
    "lda_lobbyists": SourceSpec(
        source_id="lda_lobbyists",
        family="LDA-LOBBYISTS",
        bundle="LDA-LOBBYISTS",
        title="Full Registered Senate LDA Lobbyists & Revolving-Door Former Official Roles",
        module="spicyentities.acquisitions.lda_lobbyists",
        upstream_urls=(
            "https://data.spicygov.ai/generations/lobbying-filings/74a1717bc40c0f4f1b779891dffa06ca8da20f63b5bbec2402f872010fee78f6/lobbying_activity_lobbyists.parquet",
            "https://data.spicygov.ai/generations/lobbying-filings/74a1717bc40c0f4f1b779891dffa06ca8da20f63b5bbec2402f872010fee78f6/lobbying_filings.parquet",
        ),
        pinning_policy="Two upstream Senate LDA Parquets verified by byte size and SHA-256 in LDA-LOBBYISTS/RECEIPTS.json; 9 output Parquets and 3 blind-audit JSON files pinned in bundles/phase2.pin.json. The intermediary-client alias table is written by the builder but joins the manifest only with its own pin and census audit.",
        expected_outputs=(
            "LDA-LOBBYISTS/RECEIPTS.json",
            "LDA-LOBBYISTS/out/lda_lobbyist_people.parquet",
            "LDA-LOBBYISTS/out/lda_lobbyist_memberships.parquet",
            "LDA-LOBBYISTS/out/lda_dedupe_corrob.parquet",
            "LDA-LOBBYISTS/out/lda_dedupe_midname.parquet",
            "LDA-LOBBYISTS/out/lda_dedupe_alias.parquet",
            "LDA-LOBBYISTS/out/lda_bioguide_moc.parquet",
            "LDA-LOBBYISTS/out/error_lobbyists.parquet",
            "LDA-LOBBYISTS/out/held_candidates.parquet",
            "LDA-LOBBYISTS/out/former_official_edges.parquet",
            "LDA-LOBBYISTS/out/former_official_mentions.parquet",
        ),
        audience_policy="publishable (statutorily registered Senate LDA lobbyists and federal revolving-door former_official_of edges under owner-public-federal-records@2026-12-07); quarantined witness merges stay strictly internal_evidence_only.",
        statutory_notes="Lobbying Disclosure Act public registrations (2 U.S.C. 1601 et seq.); zero campaign contribution or personal financial disclosure tables; junk/error entries closed and ambiguous matches held.",
        pinned_bundle_keys=(
            "lda-lobbyists-receipts", "lda-lobbyists-people", "lda-lobbyists-memberships",
            "lda-lobbyists-dedupe-corrob", "lda-lobbyists-dedupe-midname", "lda-lobbyists-bioguide-moc",
            "lda-lobbyists-errors", "lda-lobbyists-held", "lda-lobbyists-former-official-edges",
            "lda-lobbyists-former-official-mentions",
            "lda-audit-corrob-high", "lda-audit-full-mid", "lda-audit-bio-moc",
        ),
    ),
    "ct_official_witnesses": SourceSpec(
        source_id="ct_official_witnesses",
        family="CT-OFFICIALS",
        bundle="CT-OFFICIALS",
        title="Link-Only Congressional-Tech Federal Civilian Official Witnesses",
        module="spicyentities.acquisitions.ct_official_witnesses",
        upstream_urls=(
            "https://congressional-data.spicygov.ai/viewer-publications/releases/679a31123e4dee717043efe5090834c111364b6fd81655c89ee2f1bb916f06bf/",
            "https://data.spicygov.ai/generations/nominations/c443fc29f755711ab3c0f25383aa1c6e6914ec669abf1237a5703798de214096/nominations.parquet",
            "https://data.spicygov.ai/generations/fjc-judicial-careers/688feb4b20d744f41c57fbdc6c2b537099192a3d6fada3d518c850b21dc698e6/fjc_judges.parquet",
        ),
        pinning_policy="Pinned CT release 679a3112 tables, nominations.parquet, and fjc_judges.parquet verified in CT-OFFICIALS/RECEIPTS.json; 3 link-only Parquets and 3 blind-audit JSON files pinned in bundles/phase2.pin.json.",
        expected_outputs=(
            "CT-OFFICIALS/RECEIPTS.json",
            "CT-OFFICIALS/out/ct_bio_links.parquet",
            "CT-OFFICIALS/out/ct_fjc_links.parquet",
            "CT-OFFICIALS/out/ct_nom_links.parquet",
        ),
        audience_policy="Link-only (+0 new ledger IDs); attaches CT witness_key appearances solely onto existing publishable bioguide legislators, FJC judges, and civilian Senate nominees under 3 blind-audited strata.",
        statutory_notes="Strictly excludes private citizens, state/local/non-federal witnesses, military-rank witnesses, superseded records, and quarantined pairs; attaches CT witness_key only (never person_key).",
        pinned_bundle_keys=(
            "ct-officials-receipts", "ct-officials-bio-links", "ct-officials-fjc-links",
            "ct-officials-nom-links", "ct-officials-bio-audit", "ct-officials-fjc-audit",
            "ct-officials-nom-audit",
        ),
    ),
    "fec_candidates": SourceSpec(
        source_id="fec_candidates",
        family="FEC-CANDIDATES",
        bundle="FEC-CANDIDATES",
        title="Public FEC Federal Candidate Registrations & Cross-Campaign Deduplication",
        module="spicyentities.acquisitions.fec_candidates",
        upstream_urls=(
            "https://data.spicygov.ai/generations/fec-candidate-history/9b46012b2f206ec5c2ea46a2765c9eca866fa58eee38a22de68c013ffdf341ec/fec_candidate_history.parquet",
        ),
        pinning_policy="Upstream fec_candidate_history.parquet verified by byte size and SHA-256 in FEC-CANDIDATES/RECEIPTS.json; 5 output Parquets and 2 blind-audit JSON files pinned in bundles/phase2.pin.json.",
        expected_outputs=(
            "FEC-CANDIDATES/RECEIPTS.json",
            "FEC-CANDIDATES/out/fec_candidate_people.parquet",
            "FEC-CANDIDATES/out/fec_candidate_memberships.parquet",
            "FEC-CANDIDATES/out/fec_candidate_dedupe_links.parquet",
            "FEC-CANDIDATES/out/fec_candidate_spine_links.parquet",
            "FEC-CANDIDATES/out/held_candidates.parquet",
        ),
        audience_policy="publishable (public FEC federal candidate registrations under owner-public-federal-candidates@2026-12-08); junk, embedded-PII-corrupted, re-issued mixed-person IDs, and anti-chaining cuts stay held/closed.",
        statutory_notes="Hard 11-column PII allowlist (never reads street_1, street_2, city, state, zip) plus embedded-PII name scrubber; strictly excludes campaign contribution records (52 U.S.C. 30111(a)(4)) and financial disclosures (5 U.S.C. 13107).",
        pinned_bundle_keys=(
            "fec-candidates-receipts", "fec-candidates-people", "fec-candidates-memberships",
            "fec-candidates-dedupe-links", "fec-candidates-spine-links", "fec-candidates-held",
            "fec-candidates-dedupe-audit", "fec-candidates-spine-link-audit",
        ),
    ),
    "witness_links_v2": SourceSpec(
        source_id="witness_links_v2",
        family="WITNESS-LINKS-V2",
        bundle="WITNESS-LINKS-V2",
        title="Link-Only 6-Stratum Congressional-Tech Witness Expansion",
        module="spicyentities.acquisitions.witness_links_v2",
        upstream_urls=(
            "https://congressional-data.spicygov.ai/viewer-publications/releases/679a31123e4dee717043efe5090834c111364b6fd81655c89ee2f1bb916f06bf/",
        ),
        pinning_policy="Link-only 6-stratum CT witness linkage (+0 new ledger IDs) pinned against CT release 679a3112, seed-v34 spine, LDA, and FEC candidates with 313-pair blind audit.",
        expected_outputs=(
            "WITNESS-LINKS-V2/RECEIPTS.json",
            "WITNESS-LINKS-V2/out/wl2_bioguide_recovery.parquet",
            "WITNESS-LINKS-V2/out/wl2_former_moc_links.parquet",
            "WITNESS-LINKS-V2/out/wl2_nominee_position_links.parquet",
            "WITNESS-LINKS-V2/out/wl2_courtlistener_links.parquet",
            "WITNESS-LINKS-V2/out/wl2_lda_links.parquet",
            "WITNESS-LINKS-V2/out/wl2_fec_candidate_links.parquet",
        ),
        audience_policy="Link-only (+0 new ledger IDs); attaches CT witness_key appearances strictly onto existing active publishable spine entities across 6 blind-audited strata.",
        statutory_notes="Strictly excludes private citizens, sec_insider/clinician roles, held quarantine keys, and FEC PII columns (11-column safe allowlist); attaches CT witness_key only (never person_key).",
        pinned_bundle_keys=(
            "wl2-receipts", "wl2-bioguide-recovery", "wl2-former-moc-links",
            "wl2-nominee-position-links", "wl2-courtlistener-links", "wl2-lda-links",
            "wl2-fec-candidate-links", "wl2-bioguide-recovery-audit", "wl2-former-moc-audit",
            "wl2-nominee-position-audit", "wl2-courtlistener-audit", "wl2-lda-audit",
            "wl2-fec-candidate-audit",
        ),
    ),
    "witness_public_mint": SourceSpec(
        source_id="witness_public_mint",
        family="WITNESS-PUBLIC-MINT",
        bundle="WITNESS-PUBLIC-MINT",
        title="Corroborated Public-Official & Repeat Congressional Hearing Witness Mint",
        module="spicyentities.acquisitions.witness_public_mint",
        upstream_urls=(
            "https://congressional-data.spicygov.ai/viewer-publications/releases/679a31123e4dee717043efe5090834c111364b6fd81655c89ee2f1bb916f06bf/",
        ),
        pinning_policy="Corroborated public-official (Tier 2C) & repeat/bio-corroborated (Tier 2D) congressional hearing witness minting + L1 witness-public-mint-admissions evidence table + 175-pair blind audit.",
        expected_outputs=(
            "WITNESS-PUBLIC-MINT/RECEIPTS.json",
            "WITNESS-PUBLIC-MINT/out/witness_public_mint_people.parquet",
            "WITNESS-PUBLIC-MINT/out/witness_public_mint_memberships.parquet",
            "WITNESS-PUBLIC-MINT/out/witness_public_mint_dedupe_links.parquet",
            "WITNESS-PUBLIC-MINT/out/witness_public_mint_admissions.parquet",
            "WITNESS-PUBLIC-MINT/out/held_witness_candidates.parquet",
        ),
        audience_policy="publishable (corroborated Tier 2C public-official and Tier 2D repeat/bio hearing witnesses under owner-witness-publication@2026-12-08-v3); witness_public_mint_admissions, held quarantine keys, and uncorroborated 1-hearing private witnesses stay strictly internal_evidence_only.",
        statutory_notes="Never trusts CT person_key as a merge key or identifier (REF-085); scrubs embedded PII/non-person/multi-person rows into closed/held review queue; zero contributor or financial disclosure data.",
        pinned_bundle_keys=(
            "wit-public-mint-receipts", "wit-public-mint-people", "wit-public-mint-memberships",
            "wit-public-mint-dedupe-links", "wit-public-mint-admissions", "wit-public-mint-held",
            "wit-public-mint-official-dedupe-audit", "wit-public-mint-repeat-dedupe-audit",
        ),
    ),
    "witness_bio_expansion": SourceSpec(
        source_id="witness_bio_expansion",
        family="WITNESS-BIO-EXPANSION",
        bundle="WITNESS-BIO-EXPANSION",
        title="Bio-Signal & Verified 3B-A Congressional Witness Expansion",
        module="spicyentities.acquisitions.witness_bio_expansion",
        upstream_urls=(
            "https://congressional-data.spicygov.ai/viewer-publications/releases/679a31123e4dee717043efe5090834c111364b6fd81655c89ee2f1bb916f06bf/",
        ),
        pinning_policy="Zero-PII bio-signal link-only bridges (Slice 3A: contact HMAC, institutional domain/bar/ORCID, 3B-A career org) + corroborated bio-repeat & 3B-A disclosure witness minting (Slice 3B) + 6 100%-census blind audits (110/110 SAME, 0 errors).",
        expected_outputs=(
            "WITNESS-BIO-EXPANSION/RECEIPTS.json",
            "WITNESS-BIO-EXPANSION/out/wbe_contact_hmac_links.parquet",
            "WITNESS-BIO-EXPANSION/out/wbe_domain_bar_orcid_links.parquet",
            "WITNESS-BIO-EXPANSION/out/wbe_3ba_career_org_links.parquet",
            "WITNESS-BIO-EXPANSION/out/wbe_mint_people.parquet",
            "WITNESS-BIO-EXPANSION/out/wbe_mint_memberships.parquet",
            "WITNESS-BIO-EXPANSION/out/wbe_hmac_repeat_dedupe_links.parquet",
            "WITNESS-BIO-EXPANSION/out/wbe_mint_admissions.parquet",
            "WITNESS-BIO-EXPANSION/out/wbe_held_candidates.parquet",
        ),
        audience_policy="publishable (Slice 3A link-only bridges onto active publishable seed-v35 people + Slice 3B corroborated tier_3b_bio_hmac_repeat & tier_3b_bio_3ba_disclosure hearing witnesses backed by internal source/witness-public-mint-admissions under owner-witness-publication@2026-12-08-v3); all 31 held quarantine pairs and uncorroborated private witnesses stay strictly internal_evidence_only.",
        statutory_notes="HARD ZERO-PII WALL: upstream internal_dedupe_signals.parquet is read-only offline corroboration input; zero HMACs, emails, phones, street addresses, or bio quotes are ever stored in any bundle table, admission, justification, or public export; never uses CT person_key as witness_key (REF-085).",
        pinned_bundle_keys=(
            "wit-bio-exp-receipts", "wit-bio-exp-contact-hmac-links", "wit-bio-exp-domain-bar-orcid-links",
            "wit-bio-exp-3ba-career-org-links", "wit-bio-exp-mint-people", "wit-bio-exp-mint-memberships",
            "wit-bio-exp-hmac-repeat-dedupe-links", "wit-bio-exp-mint-admissions", "wit-bio-exp-held",
            "wit-bio-exp-contact-hmac-audit", "wit-bio-exp-domain-bar-orcid-ct-audit",
            "wit-bio-exp-domain-bar-orcid-lda-audit", "wit-bio-exp-3ba-career-org-ct-audit",
            "wit-bio-exp-3ba-career-org-lda-audit", "wit-bio-exp-hmac-repeat-dedupe-audit",
        ),
    ),
    "witness-all-public-mint": SourceSpec(
        source_id="witness-all-public-mint",
        family="WIT",
        bundle="WITNESS-ALL-PUBLIC-MINT",
        title="Wave 4 All Clean Human Congressional Witness Public Mint (Passes 1, 2, & 3, Zero-PII)",
        module="spicyentities.acquisitions.witness_all_public_mint",
        upstream_urls=(
            "https://data.spicygov.ai/releases/congressional-tech/679a3112/",
        ),
        pinning_policy="Per-file SHA-256 of pinned CT release 679a3112 tables, all 6 emitted Parquet tables, and 6 finalized blind-audit JSONs in WITNESS-ALL-PUBLIC-MINT/RECEIPTS.json.",
        expected_outputs=(
            "WITNESS-ALL-PUBLIC-MINT/RECEIPTS.json",
            "WITNESS-ALL-PUBLIC-MINT/out/wapm_existing_links.parquet",
            "WITNESS-ALL-PUBLIC-MINT/out/wapm_mint_people.parquet",
            "WITNESS-ALL-PUBLIC-MINT/out/wapm_mint_memberships.parquet",
            "WITNESS-ALL-PUBLIC-MINT/out/wapm_dedupe_links.parquet",
            "WITNESS-ALL-PUBLIC-MINT/out/wapm_mint_admissions.parquet",
            "WITNESS-ALL-PUBLIC-MINT/out/wapm_held_candidates.parquet",
        ),
        audience_policy="publishable (Pass 1 link-only attachments onto active publishable seed-v36 people + Pass 2 Louvain/Leiden deduplicated tier_4_deduped_witness clusters + Pass 3 clean tier_4_single_hearing_witness human witnesses backed by internal source/witness-public-mint-admissions under owner-witness-publication@2026-12-08-v3); all 31 held quarantine pairs, WBE held ambiguous target bd30b46eef994185, and dirty/org-as-person/shifted/placeholder records are excluded.",
        statutory_notes="HARD ZERO-PII WALL: optional upstream internal_dedupe_signals.parquet is read-only non-PII corroboration (work_city_states + career_years); zero HMACs, emails, phones, streets, DOBs, or SSNs are ever emitted; never uses CT person_key as witness_key (REF-085).",
        pinned_bundle_keys=(
            "wit-all-mint-receipts", "wit-all-mint-existing-links", "wit-all-mint-people",
            "wit-all-mint-memberships", "wit-all-mint-dedupe-links", "wit-all-mint-admissions",
            "wit-all-mint-held", "wit-all-mint-link-existing-bio-audit", "wit-all-mint-link-existing-lda-audit",
            "wit-all-mint-link-existing-nom-audit", "wit-all-mint-link-existing-ct-audit",
            "wit-all-mint-dedupe-ct-audit", "wit-all-mint-single-hearing-audit",
        ),
    ),
    "wit-audit": SourceSpec(
        source_id="wit-audit",
        family="WIT",
        bundle="WIT-AUDIT",
        title="Witness Stratified 20-Pair Owner Audit & Second-Reader Span Replay",
        module="spicyentities.acquisitions.witness_audit",
        upstream_urls=(),
        pinning_policy="Owner adjudication artifact (no upstream fetch); deterministic SHA-256 seeded draw and byte-span replay verification.",
        expected_outputs=(
            "WIT-AUDIT/AUDIT-20.md",
            "WIT-AUDIT/SAMPLE-NOTES.md",
        ),
        audience_policy="internal_evidence_only (owner review sheets naming private hearing witnesses).",
        statutory_notes="Internal audit tooling only; never publish raw audit sheets or unratified witness pairs.",
        pinned_bundle_keys=("wit-audit-20",),
    ),
    "cc": SourceSpec(
        source_id="cc",
        family="CC",
        bundle="CC",
        title="Cross-Cutting Evaluation: Challenge Set Assembly, Source Health & Wikidata Refs",
        module="spicyentities.acquisitions.cc_eval",
        upstream_urls=(
            "https://query.wikidata.org/sparql",
        ),
        pinning_policy="Every challenge item carries input file SHA-256 and line/release-lock provenance.",
        expected_outputs=(
            "evaluation/challenge.jsonl",
            "CC/wikidata-reference-counts.json",
        ),
        audience_policy="Evaluation artifacts (challenge set never read by landing).",
        statutory_notes="Strictly uses already-pinned public/evaluating identifiers; zero contributor or disclosure data.",
        pinned_bundle_keys=(),
    ),
    "est": SourceSpec(
        source_id="est",
        family="EST",
        bundle="EST",
        title="Stratified Precision Estimator & B2 Top-Up Sampler",
        module="spicyentities.acquisitions.estimators",
        upstream_urls=(
            "https://api.congress.gov/v3/member",
            "https://www.wikidata.org/w/api.php",
        ),
        pinning_policy="Deterministic SHA-256 rank-key sampling over pinned entity-judgements.parquet; exact Clopper-Pearson + Kish n_eff.",
        expected_outputs=(
            "EST/estimate-v3.json",
            "EST/topup-b2/sample-b2.json",
        ),
        audience_policy="Evaluation artifacts; blind labeling sheets strip the tested cross-registry ID column.",
        statutory_notes="API keys (CONGRESS_API_KEY) passed exclusively via X-Api-Key header and never persisted to URLs, caches, or logs.",
        pinned_bundle_keys=(
            "est-a-reverify", "est-estimate-md", "est-v3",
            "est-labels-a", "est-labels-b", "est-b2-labels-a", "est-b2-labels-b",
        ),
    ),
    "witness-cleanup-recovery": SourceSpec(
        source_id="witness-cleanup-recovery",
        family="WIT",
        bundle="WITNESS-CLEANUP-RECOVERY",
        title="Wave 5 Witness Cleanup, Verified Duplicate Consolidation & Dirty-Row Recovery",
        module="spicyentities.acquisitions.witness_cleanup_recovery",
        upstream_urls=(
            "https://congressional-data.spicygov.ai/viewer-publications/releases/679a31123e4dee717043efe5090834c111364b6fd81655c89ee2f1bb916f06bf/",
        ),
        pinning_policy="SHA-256 verified against CT release 679a3112 + seed-v37 catalog; 12 merge-bearing blind audits + hygiene audit pinned in bundles/phase2.pin.json.",
        expected_outputs=(
            "WITNESS-CLEANUP-RECOVERY/RECEIPTS.json",
            "WITNESS-CLEANUP-RECOVERY/out/wcr_merge_redirects.parquet",
            "WITNESS-CLEANUP-RECOVERY/out/wcr_merge_links.parquet",
            "WITNESS-CLEANUP-RECOVERY/out/wcr_existing_links.parquet",
            "WITNESS-CLEANUP-RECOVERY/out/wcr_mint_people.parquet",
            "WITNESS-CLEANUP-RECOVERY/out/wcr_mint_memberships.parquet",
            "WITNESS-CLEANUP-RECOVERY/out/wcr_dedupe_links.parquet",
            "WITNESS-CLEANUP-RECOVERY/out/wcr_mint_admissions.parquet",
            "WITNESS-CLEANUP-RECOVERY/out/wcr_held_candidates.parquet",
        ),
        audience_policy="publishable public congressional witnesses under owner-witness-publication@2026-12-08-v3; retired duplicates internal_evidence_only with 1-hop entity-redirects; L1 admissions internal_evidence_only.",
        statutory_notes="Zero PII bytes verified fail-closed; all 31 open identity-review-quarantine holds and non-testifying written-record exclusions preserved.",
        pinned_bundle_keys=(
            "wit-cleanup-receipts", "wit-cleanup-merge-redirects", "wit-cleanup-merge-links",
            "wit-cleanup-existing-links", "wit-cleanup-people", "wit-cleanup-memberships",
            "wit-cleanup-dedupe-links", "wit-cleanup-admissions", "wit-cleanup-held",
            "wit-cleanup-link-bio-audit", "wit-cleanup-link-cl-audit", "wit-cleanup-link-fec-audit",
            "wit-cleanup-link-lda-audit", "wit-cleanup-link-nom-audit", "wit-cleanup-link-ct-audit",
            "wit-cleanup-merge-ct-audit", "wit-cleanup-merge-fec-audit", "wit-cleanup-merge-lda-audit",
            "wit-cleanup-merge-nom-audit", "wit-cleanup-merge-lda-nom-audit",
            "wit-cleanup-dedupe-ct-audit", "wit-cleanup-single-hearing-audit",
        ),
    ),
    "witness-full-consolidation": SourceSpec(
        source_id="witness-full-consolidation",
        family="WIT",
        bundle="WITNESS-FULL-CONSOLIDATION",
        title="Wave 6 Catalog-Wide Witness Profile Consolidation & Final Recovery",
        module="spicyentities.acquisitions.witness_full_consolidation",
        upstream_urls=(
            "https://congressional-data.spicygov.ai/viewer-publications/releases/679a31123e4dee717043efe5090834c111364b6fd81655c89ee2f1bb916f06bf/",
        ),
        pinning_policy="SHA-256 verified against CT release 679a3112 + seed-v38 catalog; 20 merge-bearing blind audits + hygiene audit pinned in bundles/phase2.pin.json.",
        expected_outputs=(
            "WITNESS-FULL-CONSOLIDATION/RECEIPTS.json",
            "WITNESS-FULL-CONSOLIDATION/out/wfc_merge_redirects.parquet",
            "WITNESS-FULL-CONSOLIDATION/out/wfc_merge_links.parquet",
            "WITNESS-FULL-CONSOLIDATION/out/wfc_existing_links.parquet",
            "WITNESS-FULL-CONSOLIDATION/out/wfc_mint_people.parquet",
            "WITNESS-FULL-CONSOLIDATION/out/wfc_mint_memberships.parquet",
            "WITNESS-FULL-CONSOLIDATION/out/wfc_dedupe_links.parquet",
            "WITNESS-FULL-CONSOLIDATION/out/wfc_mint_admissions.parquet",
            "WITNESS-FULL-CONSOLIDATION/out/wfc_held_candidates.parquet",
        ),
        audience_policy="publishable public congressional witnesses under owner-witness-publication@2026-12-08-v3; 8,379 retired duplicate witness profiles internal_evidence_only with 1-hop entity-redirects; L1 admissions internal_evidence_only.",
        statutory_notes="Zero PII bytes verified fail-closed; all 31 open identity-review-quarantine holds, 0 2-hop redirect chains, and non-testifying written-record exclusions preserved.",
        pinned_bundle_keys=(
            "wit-full-consol-receipts", "wit-full-consol-merge-redirects", "wit-full-consol-merge-links",
            "wit-full-consol-existing-links", "wit-full-consol-mint-people", "wit-full-consol-mint-memberships",
            "wit-full-consol-dedupe-links", "wit-full-consol-mint-admissions", "wit-full-consol-held-candidates",
            "wit-full-consol-merge-bio-bio-ct-audit", "wit-full-consol-link-bio-ct-audit",
            "wit-full-consol-merge-ext-cl-ct-audit", "wit-full-consol-merge-ctx-ct-ct-audit",
            "wit-full-consol-dedupe-ct-ct-audit", "wit-full-consol-link-ct-ct-audit",
            "wit-full-consol-merge-rare-ct-ct-audit", "wit-full-consol-merge-ext-ct-fec-audit",
            "wit-full-consol-merge-ext-ct-fjc-audit", "wit-full-consol-link-ct-fjc-audit",
            "wit-full-consol-merge-ctx-ct-lda-audit", "wit-full-consol-merge-ext-ct-lda-audit",
            "wit-full-consol-link-ct-lda-audit", "wit-full-consol-merge-rare-ct-lda-audit",
            "wit-full-consol-merge-ext-ct-nom-audit", "wit-full-consol-link-ct-nom-audit",
            "wit-full-consol-merge-ext-fjc-lda-audit", "wit-full-consol-merge-ctx-lda-lda-audit",
            "wit-full-consol-merge-rare-lda-lda-audit", "wit-full-consol-merge-ext-lda-nom-audit",
            "wit-full-consol-single-hearing-audit",
        ),
    ),
    "witness-org-consolidation": SourceSpec(
        source_id="witness-org-consolidation",
        family="WIT",
        bundle="WITNESS-ORG-CONSOLIDATION",
        title="Wave 7 Witness-to-Organization Standing Relationships & Final Cabinet/Exact-Context Consolidation",
        module="spicyentities.acquisitions.witness_org_and_final_consolidation",
        upstream_urls=(
            "https://congressional-data.spicygov.ai/viewer-publications/releases/679a31123e4dee717043efe5090834c111364b6fd81655c89ee2f1bb916f06bf/",
        ),
        pinning_policy="SHA-256 verified against CT release 679a3112 + seed-v39 catalog; 6 merge-bearing blind audits + 150-row witness-org edge audit pinned in bundles/phase2.pin.json.",
        expected_outputs=(
            "WITNESS-ORG-CONSOLIDATION/RECEIPTS.json",
            "WITNESS-ORG-CONSOLIDATION/out/woc_merge_redirects.parquet",
            "WITNESS-ORG-CONSOLIDATION/out/woc_merge_links.parquet",
            "WITNESS-ORG-CONSOLIDATION/out/woc_witness_org_edges.parquet",
        ),
        audience_policy="publishable congressional witnesses and testified_representing edges onto active publishable organizations under owner-public-federal-records@2026-12-07 & owner-witness-publication@2026-12-08-v3; retired duplicate witness profiles stay internal_evidence_only with 1-hop entity-redirects.",
        statutory_notes="Zero PII bytes verified fail-closed; excludes former/retired/emeritus and unconfirmed-nominee affiliations from testified_representing; preserves all 31 open identity-review-quarantine holds and 0 2-hop redirects.",
        pinned_bundle_keys=(
            "wit-org-consol-receipts", "wit-org-consol-merge-redirects", "wit-org-consol-merge-links",
            "wit-org-consol-witness-org-edges",
            "wit-org-consol-merge-bio-ct-audit", "wit-org-consol-merge-ctx-ct-ct-audit",
            "wit-org-consol-merge-cab-ct-fjc-audit", "wit-org-consol-merge-cab-ct-lda-audit",
            "wit-org-consol-merge-ctx-ct-lda-audit", "wit-org-consol-merge-cab-ct-nom-audit",
            "wit-org-consol-edges-audit",
        ),
    ),
    "org-graph-enrichment": SourceSpec(
        source_id="org-graph-enrichment",
        family="ORG",
        bundle="ORG-GRAPH-ENRICHMENT",
        title="Wave 8 Organization Graph Enrichment (Incremental Witness-Org Links & Unresolved org_mention Resolutions)",
        module="spicyentities.acquisitions.org_graph_enrichment",
        upstream_urls=(
            "https://congressional-data.spicygov.ai/viewer-publications/releases/679a31123e4dee717043efe5090834c111364b6fd81655c89ee2f1bb916f06bf/",
            "https://data.spicygov.ai/generations/",
        ),
        pinning_policy="SHA-256 verified against CT release 679a3112 + seed-v40 catalog; 150-row witness-org edges blind audit and 150-row org_mention blind audit pinned in bundles/phase2.pin.json.",
        expected_outputs=(
            "ORG-GRAPH-ENRICHMENT/RECEIPTS.json",
            "ORG-GRAPH-ENRICHMENT/out/oge_witness_org_edges.parquet",
            "ORG-GRAPH-ENRICHMENT/out/oge_org_mention_judgements.parquet",
        ),
        audience_policy="Additive testified_representing edges promoted to publishable on active publishable endpoints; org_mention judgements stay internal_evidence_only while unlocking publishable projected_relationships onto canonical active publishable organizations.",
        statutory_notes="Zero LLM, zero new ledger IDs, 0.000% spine churn, zero PII bytes verified fail-closed; excludes SAM DBA franchisee aliases, confirmation-hearing nominees (-Designate), federal union representatives, politician surname collisions, and foreign/US suffix mismatches.",
        pinned_bundle_keys=(
            "org-graph-enrich-receipts", "org-graph-enrich-witness-org-edges",
            "org-graph-enrich-org-mention-judgements",
            "org-graph-enrich-edges-audit", "org-graph-enrich-mentions-audit",
        ),
    ),
}


def list_sources(*, family: str | None = None) -> list[SourceSpec]:
    """Return all registered `SourceSpec` entries, optionally filtered by case-insensitive `family`."""
    specs = list(REGISTRY.values())
    if family is not None:
        want = family.strip().upper()
        specs = [s for s in specs if s.family.upper() == want]
    return specs


def get_source(source_id: str) -> SourceSpec:
    """Look up a `SourceSpec` by `source_id` (case-insensitive)."""
    key = source_id.strip().lower()
    if key not in REGISTRY:
        known = ", ".join(sorted(REGISTRY))
        raise KeyError(f"Unknown acquisition source {source_id!r}; known sources: {known}")
    return REGISTRY[key]


def families() -> tuple[str, ...]:
    """Ordered unique acquisition family codes."""
    return tuple(dict.fromkeys(spec.family for spec in REGISTRY.values()))


def describe_source(source_id: str) -> dict[str, Any]:
    """Return a JSON-serializable description dict for `source_id`."""
    return get_source(source_id).as_dict()
