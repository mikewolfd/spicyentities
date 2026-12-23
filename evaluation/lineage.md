# Source lineage: which source copies which (G0, v1, 2026-12-05)

Agreement between two sources counts as independent evidence only when neither copies the other.
The release's "Also asserted by" rationale records agreement; it is never called independent
unless this table shows no lineage link (decision D7). Labels for the gold set come from each
identifier's issuing authority, read blind (`report.py`).

| Pair (landed corroborations) | Asserting source | Copies from | Evidence | Reading |
|---|---|---|---|---|
| bioguide ↔ wikidata (12,767 "also asserted by") | congress-legislators `id.wikidata` | **Wikidata P1157** | Commits 37a2e4aa89 (2015-10-28, "Wikidata IDs ... for all", by a Wikidata editor) and 24ae5ae143 (2016-10-20, `scripts/wikidata_bioguide.py`, which queries WDQS on `wdt:P1157` and writes the QID back); `wikidata_update.py` runs to 2026-04-21 (ddc9707356). | Lineage: congress-legislators reads its QIDs off Wikidata's bioguide statements, so agreement is one source seen twice. |
| bioguide (Wikidata side) | Wikidata P1157 | mostly unreferenced | WDQS 2026-12-05: 13,063 statements; **12,884 carry no reference**; 99 "imported from English Wikipedia", 2 "stated in" the Biographical Directory, 7 with a reference URL (`../artifacts/spicyentities-phase2-20261204/acquisitions/CC/wikidata-reference-counts-20261205.json`). | The bioguide↔QID mapping rests on Wikidata editors, not the issuer; only a Bioguide-side read can label it. |
| bioguide ↔ icpsr (12,298 of 12,298) | congress-legislators `id.icpsr` | **Voteview** | congress-legislators README: `icpsr_ids.py` "Updates ICPSR ID's ... based on roll call vote data files stored by Voteview.com" (P1 `raw/README.md` line 484; field definition line 105). | Lineage: every agreement with Voteview is a copy. Voteview is the ICPSR issuer, so a Voteview-side read is the label. |
| bonica_rid ↔ icpsr (DIME) | DIME v4 `ICPSR2` | Voteview (likely, unverified) | DIME carries Voteview-format ICPSRs; P2 found 27 disagreements with Voteview, 19 of them wrong-person (now ledger negatives). | Treat as derived until the DIME codebook is read; Voteview stays the authority. |
| bioguide ↔ fec_candidate (1,274) | Wikidata P1839 | partly English Wikipedia, partly GitHub | WDQS 2026-12-05: 1,802 statements; 340 unreferenced; 608 "imported from English Wikipedia"; 49 "stated in GitHub" (plausibly congress-legislators); 713 with a reference URL. | Partly lineage (the GitHub-sourced rows may be congress-legislators itself); the FEC candidate master (in-stack `fec_candidates`) is the label source. |
| ipeds_unitid ↔ opeid (10,748) | College Scorecard crosswalks | **IPEDS** | Scorecard Institution Data Documentation (collegescorecard.ed.gov/files/InstitutionDataDocumentation.pdf): "Many data elements are drawn directly from, or derived from, data reported to the IPEDS." | Lineage: Scorecard and IPEDS HD's own OPEID field are one reporting stream. FSA's OPEID listing is the only outside label (verify before use). |
| ror ↔ wikidata_org (3,118) | Wikidata P6782 | **ROR releases** | WDQS 2026-12-05: 151,669 P6782 statements; 98,513 unreferenced; every one of the top 8 referenced sources is "stated in ROR release vX" (v2.16, v2.13, Data Dump 8.0, ...). ROR in turn stores `external_ids.wikidata`. | Mutual sync: neither side is independent of the other. Label from IPEDS HD name, city and web domain. |
| ipeds_unitid ↔ wikidata_org | Wikidata P1771 | **Freebase** | WDQS 2026-12-05: 3,864 statements; 3,371 "stated in Freebase Data Dumps", 32 NCES, 2 College Navigator; 445 unreferenced. | Derived from a dead 2015 dump: expect stale UnitIDs (P5 found 492 pointing at inactive UnitIDs). Label against IPEDS HD. |
| ror ↔ ipeds_unitid | P5 co-claim / transitive | Wikidata only | P5 BUNDLE line 53: "ROR↔IPEDS has no direct upstream source"; every link rests on Wikidata. | No independent corroboration exists for this pair. |

## Witness ↔ LDA lobbyist (witness S1, 2026-12-06)

spicy-regs' `person-identity-review/1` decisions (3,370 accepted, `source/identity-review-events`) are one rule's
output audited by one model family: every row's reviewer is `blind-neon-review-v2` (48/48 on a 50-pair sample),
and the owner's 20-pair audit (AUDIT-20, 20/20 same) ratified the rule. Neither audit is independent of the
matcher's inputs (CT witness rows and LDA filings). Import them as challenge items, never as estimation labels; a
label for a witness pair comes from reading the hearing record and the LDA filing, blind to the rule.

## Independent pairs (no lineage link found)

- Voteview (ICPSR issuer) vs Bioguide-side records: independent issuers.
- FEC candidate master vs Bioguide terms: independent issuers.
- FJC export (`fjc_judges`) vs Bioguide: independent issuers (the bioguide~fjc stratum).

## Open G0 items

- Read the DIME v4 codebook on where `ICPSR2` and FEC ids come from.
- Confirm FSA's OPEID listing is reachable as an outside label for ipeds~opeid.
- Re-run the reference counts (`../artifacts/spicyentities-phase2-20261204/acquisitions/CC/scripts/refs.py`) when a stratum is resampled; WDQS reference mixes drift.

## Wave 2 source lineage (2026-12-23)

Each Wave 2 connector cites its explicit anchor below. Agreement counts as independent corroboration only where the entry records independent issuing authorities with no downstream copying loop.

### <a id="senate-lda-wave2a"></a>Senate LDA (`lda_registrant` / `lda_client`) vs SAM / SEC / IRS BMF

- **Asserting source:** Senate Office of Public Records LDA filings (`spicy-regs` `lobbying-filings`).
- **Copies from:** Independent federal statutory issuer (`2 U.S.C. 1601` et seq.); LDA internal `client_self_select` is same-publisher E2, never independent cross-client corroboration.
- **Evidence:** `acquisitions/P4/VISUAL-REVIEW.md` and `RL0/raw/spicyregs-parquet-20261204/receipts.jsonl`; 4 colliding House-era IDs (`37155`, `39431`, `39636`, `40030`) confirmed directly against `lda.gov/api/v1/registrants`.
- **Reading:** Independent from SAM.gov, SEC EDGAR, and IRS EO BMF; never merge distinct `lda_client` IDs on shared LDA text, state, address, network, or EIN.

### <a id="congressional-institution-anchors-wave2a"></a>Congressional institution anchors vs LDA covered positions

- **Asserting source:** Congress.gov / Senate.gov / LCNAF (`n79006865`, `n79022861`) and `LDA-LOBBYISTS` `former_official_mentions.parquet`.
- **Copies from:** Independent constitutional authorities (LCNAF/Congress.gov) vs Senate LDA covered-position disclosures.
- **Evidence:** `LDA-LOBBYISTS/RECEIPTS.json` (`former_official_mentions.parquet` `sha256:7d6880e3910a43e2537603c58037bb9568bd956e7a1436dcf7e9b010fd77448b`).
- **Reading:** Unlocks bicameral institutional targets (`us-congress`, `us-senate`, `us-house-of-representatives`); permanently excludes all 5 generic committee/branch catch-all buckets (blocking the `C00084749` PAC collision).

### <a id="sec-section16-officers-directors"></a>SEC Section 16 (`sec_person`) vs Bioguide / Senate LDA / CT Witnesses

- **Asserting source:** SEC EDGAR DERA Form 3/4/5 (`SUBMISSION` + `REPORTINGOWNER`, `ACQ-RL4`).
- **Copies from:** Independent federal publisher (`15 U.S.C. § 78p`).
- **Evidence:** `evaluation/visual-reviews/acq-rl4-visual-review.md` (`ACQ-RL4/VISUAL-REVIEW.md`).
- **Reading:** Independent issuer for revolving-door corroboration against Bioguide, LDA, and CT witnesses; natural-person 10% owners and `sec_reporting_trust` vehicles remain strictly `internal_evidence_only`.

### <a id="irs-form990-part7"></a>IRS Form 990 Part VII vs IRS EO BMF / SAM / SEC / CT / LDA

- **Asserting source:** IRS TEOS Form 990 XML Part VII Section A (`irs990_officers` + `irs990_filings`).
- **Copies from:** Same IRS agency stream as IRS EO BMF; independent of SAM, SEC, CT, Bioguide, and LDA.
- **Evidence:** Form 990 returns and IRS EO BMF share the same IRS EIN registry stream (so EIN agreement with BMF is not independent corroboration); cross-links to already-publishable civic people come from independent federal publishers.
- **Reading:** Same-agency with EO BMF (require unique EIN + normalized org-name agreement, never bare EIN merge); zero new natural-person entities minted; judicial people excluded under the Daniel Anderl Act.

### <a id="irs-527-governance"></a>IRS Section 527 (Form 8871 directors & related entities) vs FEC / SAM / SEC / CT / LDA

- **Asserting source:** IRS `PolOrgsFullData` Form 8871 (`irs527_form8871`, `irs527_directors`, `irs527_related_entities`).
- **Copies from:** Independent statutory filing stream (`26 U.S.C. § 527` vs FECA).
- **Evidence:** IRS Form 8871 notices are filed separately from FEC Form 1 committee registrations; shared EINs across committees and sponsors never justify merging.
- **Reading:** Independent of FEC/LDA/Bioguide/CT; `irs527_contributions`, `irs527_form8872`, and `irs527_expenditures` are strictly excluded under `52 U.S.C. 30111(a)(4)`.

### <a id="doj-fara"></a>DOJ FARA (`fara_reg`) vs Senate LDA

- **Asserting source:** DOJ FARA Unit bulk exports (`fara_registrants`, `fara_foreign_principals`, `fara_short_forms`).
- **Copies from:** Independent statutory registry (`22 U.S.C. 611` et seq., separate from Senate LDA).
- **Evidence:** `generations/fara/5f4e62b9e0585667c67c30fb2718fc14e4716e7becd96209daf73fb7a39e9304`.
- **Reading:** Independent federal issuer; FARA exemption boundary makes DOJ FARA and Senate LDA distinct primary streams. Solo-individual registrants stay held out of corporate anchoring.

### <a id="treasury-ofac-sdn"></a>Treasury OFAC SDN (`ofac_uid`) vs SAM / GLEIF LEI

- **Asserting source:** U.S. Treasury OFAC SDN Enhanced XML (`ofac_entity_observations`).
- **Copies from:** Independent U.S. Treasury sanctions authority.
- **Evidence:** `generations/ofac-sanctions/913afbe2206b2bcf1f89acecaa062a7bc0959f994cd7197d444db78ea1dfb05d`.
- **Reading:** Independent of GLEIF LEI and SAM registrant master; however SAM Exclusions cites OFAC actions, so OFAC ↔ SAM Exclusions overlap is NOT two independent sanctions sources.

### <a id="sam-exclusions"></a>SAM Exclusions (`sam_exclusion_id`) vs OFAC SDN / SAM

- **Asserting source:** GSA SAM.gov Exclusions (`sam_exclusion_observations`).
- **Copies from:** Aggregates agency debarments and OFAC reciprocal sanctions (~25,046 OFAC rows).
- **Evidence:** `generations/sam-exclusions/ff5e3e33412a69b49d13abf9df58f304552d08c6d34a7a11fbccb46ea4a18810`.
- **Reading:** Treat OFAC ↔ SAM Exclusions overlap as copied downstream propagation, never two independent sanctions authorities; natural-person `Individual` exclusions are excluded from public export.

### <a id="omb-oira-meetings"></a>OMB OIRA Meetings vs `federal_agencies` / `regulations.gov`

- **Asserting source:** OMB OIRA Executive Order 12866 meeting log (`oira_meetings`).
- **Copies from:** Independent White House OIRA log (keyed by RIN).
- **Evidence:** `generations/oira-meetings/f81b363f09f6f93b38edf256d89075872abd63b9a1dd5fcc7aa5dea16c22f9eb`.
- **Reading:** Independent executive-review log; `requestor_organization` strings are unvetted free text and never auto-merge by name.

### <a id="fec-deep-registrations"></a>FEC Deep Registrations (Form 1 / Lobbyist Bundling) vs FEC Committee Master

- **Asserting source:** FEC bulk lobbyist registrations and Form 1 registration statements (`fec_lobbyist_registrations`, `fec_registration_statements`).
- **Copies from:** Same FEC Form 1 statutory filing stream as `fec_committee_history`; strictly isolated from `52 U.S.C. 30111(a)(4)` receipts, contributions, disbursements, and `org_committee_links`.
- **Evidence:** `generations/fec-query/a5d5bd3c4bcdbe047e6d0a7fe23e215b5e6d127b69017ba236a80fc676c5842f`.
- **Reading:** Same publisher as FEC committee master (not independent corroboration against FEC committee master); zero contributor or commenter tables read.

### <a id="gsa-iolp"></a>GSA IOLP Leases & Properties vs `federal_agencies`

- **Asserting source:** GSA Inventory of Owned and Leased Properties (`gsa_iolp_leases`, `gsa_iolp_properties`).
- **Copies from:** Independent GSA PBS real-property inventory.
- **Evidence:** `generations/gsa-iolp/7aa9c9073a16bd0429a84db73cf0946f971b1b4e6def1d4344f69d570f437c1c`.
- **Reading:** Physical facilities are never minted as organizations; only unambiguous agency facility leases emit edges and uncorroborated lessor strings stay held.

### <a id="ror-relationships"></a>ROR v2.16/v2.17 Curated Organization Relationships

- **Asserting source:** ROR curated registry `relationships[]` (`parent`, `child`, `successor`, `predecessor`).
- **Copies from:** ROR curated registry (mutually synced with Wikidata `P6782`, already documented above; independent of SAM/USAspending).
- **Evidence:** Pinned ROR archive `v2.16-2026-11-19-ror-data.zip` (`sha256:40bdfe53bcf8c5216ce9f1af35ab07b4851aa6083738654ac6c570834f98136b`).
- **Reading:** Independent of SAM/USAspending parent hierarchies; obeys ADJUDICATION D6 (`ror_successor_of` stays a directed temporal relationship edge, never an identity merge; parent SCC cycles quarantined).

### <a id="fac-2025-single-audits"></a>FAC 2025 Single Audits vs SAM / IPEDS

- **Asserting source:** Federal Audit Clearinghouse `general.csv`.
- **Copies from:** Auditee-reported UEI (SAM namespace) + EIN; independent of IPEDS HD.
- **Evidence:** `plans/fac-nic.md`; `is_public == 't'` and `resubmission_status == 'most_recent'` filter.
- **Reading:** Independent of IPEDS HD; shares SAM UEI namespace. Attach EIN strictly as non-primary `id_claim` attribute; reconcile IPEDS vs SAM only on corroborated UEI + name + state + EIN with zero Cartesian multi-ID joins.

### <a id="banks-fdic-lei-sam"></a>FDIC / GLEIF RA000744 vs SAM.gov

- **Asserting source:** GLEIF Golden Copy (`RA000744` FDIC validation) and SAM.gov physical registrations.
- **Copies from:** Independent federal/global issuers (two SAM views count as one source).
- **Evidence:** `comment_bank_pairs.py` normalized headquarters street verification (`entity_eft_indicator IS NULL`).
- **Reading:** Independent issuers once restricted to GLEIF `RA000744` (blocking CO/IL state charter/RA confusion) and verified exact headquarters street agreement.

### <a id="usaspending-raw-parents"></a>USAspending Raw Prime Transactions & Recipient Profiles vs SAM.gov

- **Asserting source:** USAspending bulk prime transactions and recipient-profile API (`ACQ-RL5`).
- **Copies from:** Both USAspending feeds share SAM UEIs; CorpFam derivatives are circular and excluded from validation/training.
- **Evidence:** `ACQ-RL5/VISUAL-REVIEW.md` and pinned `All_PrimeTransactions.zip`.
- **Reading:** Raw `(child_uei, parent_uei, action_date)` triples recover exact observed dates without backfilling gaps; SCC cycles and SAM disagreements stay quarantined/separate.

### <a id="ct-witness-disclosures"></a>Congressional Tech Witness Disclosures vs Hearing Listings

- **Asserting source:** Byte-slice verified truth-in-testimony and witness biographical disclosures (`witness_career_claims`).
- **Copies from:** Independent of SAM/SEC/IRS registries; hearing listing affiliation is distinct from employment (`74/883` mismatch).
- **Evidence:** `witness_roles.py` byte-slice verification and `hearing_representation_holds.json`.
- **Reading:** Enforce strict 3-predicate separation (`listed_affiliation_at_hearing`, `testified_representing`, `employed_by`/`fiduciary_of`) and honor all hearing representation holds, `WITNESS_REVISION_HOLDS`, and `DISPUTED_HEARING_UEIS`.

### <a id="fdp-clearinghouse"></a>FDP Expanded Clearinghouse vs IPEDS / SAM / ROR

- **Asserting source:** University-maintained Federal Demonstration Partnership (FDP) Clearinghouse profiles.
- **Copies from:** Self-reported university UEI + legal/common names; verified against IPEDS/SAM/ROR.
- **Evidence:** Non-name corroboration (domain/OPEID/IPEDS/ROR) required on every proposal.
- **Reading:** Requires non-name corroboration and strict campus vs separate research-foundation isolation (campus UEIs never propagate to separate university foundations).

### <a id="historical-eins"></a>Historical IRS Form 990 / SEC / SAM EINs vs Crosswalk-Empty Orgs

- **Asserting source:** Primary IRS Form 990 / SEC / SAM filings (explicitly excluding bulk IRS EO BMF roster).
- **Copies from:** Same-agency IRS stream for Form 990 vs BMF; independent across SEC/SAM/IPEDS.
- **Evidence:** Primary filing locators with bounded `valid_from` / `valid_through` tax-period dates.
- **Reading:** Date-bounded non-merge `id_claim` attributes only onto crosswalk-empty active publishable orgs; never merge orgs on EIN and reject shared-EIN conflicts.

### <a id="irs-form990-schedule-r-canary"></a>IRS Form 990 Schedule R (2023 1-Archive Canary) vs IRS EO BMF

- **Asserting source:** IRS Form 990 Schedule R Parts II–IV (`2023_TEOS_XML_01A.zip`, `sha256:7c23a1be7eca07a7d1c00088369df03fa308fef6f3ba54fae762cc71bed78452`).
- **Copies from:** Same IRS agency filing stream as IRS EO BMF; independent of SAM/SEC/CT/LDA.
- **Evidence:** `artifacts/spicyentities-schedule-r-20261220/VISUAL-REVIEW.md` (17 rendered raw XML images verified 2026-12-20).
- **Reading:** 1-archive local canary proving Parts II–IV related/controlled org edges (`affiliated_exempt_org`, `controlled_by_exempt_org`, `related_taxable_org`) with strict EIN hygiene (strip absent/same_as_filer/all_zero/all_nines) and true `tax_year` bounds; zero dollar flows or Part V transactions emitted.
