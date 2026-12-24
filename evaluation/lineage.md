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

## Wave 3 source lineage (2026-12-23)

Each Wave 3 connector cites its explicit anchor below. Agreement counts as independent corroboration only where the entry records independent issuing authorities with no downstream copying loop.

### <a id="cms-pecos-ownership"></a>CMS PECOS Enrollments / All Owners / CHOW / MA Plans vs `cms_medicare_provider`

- **Asserting source:** CMS PECOS Hospital/SNF/HHA/Hospice Enrollments, All Owners, CHOW, and MA Plan Parents (`cms-ownership`) + live CMS Medicare Physician & Other Practitioners by Provider (`cms-medicare-provider`, `entity_type='O'`).
- **Copies from:** Same CMS agency administrative stream across PECOS and Medicare Part B utilization; independent of SEC EDGAR, SAM.gov, and IRS 990.
- **Evidence:** `data.cms.gov` DCAT-US 3 PECOS series + live R2 generation `generations/cms-medicare-provider/2d27b2fcb5f2412b6be939823102360b4a8b01af9f3a5cc5d23ef5da7419b748/cms_medicare_provider.parquet`.
- **Reading:** Count PECOS and `cms_medicare_provider` as one CMS agency stream (not two independent federal corroborators); independent of SEC/SAM/IRS. Individual owners (`TYPE-OWNER='I'`) and clinicians (`entity_type='I'`) stay excluded; `cms_ccn` stays strictly a CHOW-bounded non-merge attribute.

### <a id="gleif-goldencopy-rr"></a>GLEIF L1/L2 Golden Copy + 5 Crosswalks vs SEC / FDIC / SAM

- **Asserting source:** GLEIF 08:00 UTC Golden Copy CSV triplet (`lei2`, `rr`, `repex`) and official `bic`/`isin`/`mic`/`oc`/`gem` crosswalks.
- **Copies from:** GLEIF L1 `RegistrationAuthorityEntityID` copies national registries (`RA000744` FDIC, `RA000665` SEC EDGAR, state SOS) and is not independent corroboration of those registries; GLEIF L2 `ACCOUNTS_FILING` cites audited financial statements independently of SAM `ultimate_parent` assertions.
- **Evidence:** 2026-12-04 08:00 UTC Golden Copy triplet (`lei2` `d5046b42...`, `rr` `7d5b4583...`, `repex` `a1d27b4b...`); `evaluation/gleif-profile.md`.
- **Reading:** Enforce all 3 GLEIF L2 conditions, keep `gleif_direct_parent` and `gleif_ultimate_parent` distinct from SAM `ultimate_parent`, never emit parents from `repex`, keep ISIN security-only in `spicy-regs`, and keep ODbL OpenCorporates out of `public_clean` exports.

### <a id="pudl-sec-ex21"></a>Catalyst PUDL SEC 10-K Exhibit 21 vs SEC EDGAR / SAM / GLEIF

- **Asserting source:** Catalyst Cooperative PUDL SEC Form 10-K Exhibit 21 extraction (primary columns only).
- **Copies from:** Derivative extraction of primary SEC EDGAR Form 10-K Exhibit 21 filings (same SEC issuer stream as `sec_edgar`; independent of SAM and GLEIF). All PUDL EIA/FERC fuzzy linkage columns are hard-quarantined.
- **Evidence:** `core_sec10k__assn_exhibit_21_subsidiaries_and_filings.parquet` (coverage ends 2023; pending raw visual review before 3-INT Step 5).
- **Reading:** Count as same SEC statutory stream as `sec_edgar`; never open-ended beyond 2023 `filing_period`; scope unlinked subsidiary Tier-2 `ref_org`s by parent CIK to prevent cross-parent collisions.

### <a id="derived-alpha-icon"></a>`derived_ultimate_controllers.parquet` (`alpha-ICON`, arXiv:2109.07181v2)

- **Asserting source:** Derived transitive ownership closure computed read-only over current undisputed `projected_relationships`.
- **Copies from:** Derived analytical table (`assertion_basis='derived'`); carries zero new primary-source evidence and cites `supporting_relationship_keys[]` back to primary filings.
- **Evidence:** `spicyentities/derived/alpha_icon.py` (`method_version='alpha-icon@v1'`).
- **Reading:** Strictly isolated in `derived_ultimate_controllers.parquet` under `publication.v2.json` `derivedTables.ultimate_controllers`; never mixed into `entity_relationships` or `entity_graph._cycle_edges`.

### <a id="sec-foia-adv-and-dera-bulk"></a>SEC FOIA Form ADV Schedule A/B & SEC DERA 3/4/5, 13F, N-CEN, Form D vs SEC EDGAR / IRS / SAM

- **Asserting source:** SEC FOIA monthly Form ADV ZIPs (`IA_ADV_Base_*`, `IA_Schedule_A_B_*`, `ERA_*`) and SEC DERA/DSI quarterly TSV ZIPs.
- **Copies from:** Same SEC registrant stream as `sec_edgar`; independent of IRS, CMS, and SAM.
- **Evidence:** `ACQ-RL4/VISUAL-REVIEW.md` (`sha256:26c762739e26d937e63a840c034c70a4a12437959c0357c9ec0aa01a52be1341`) and Stream 3C canary builds.
- **Reading:** Advisers (`801-*` RIA / `802-*` ERA) anchor on `sec_crd`; `DE/FE/I='I'` natural-person owners and Form D `RELATEDPERSONS` stay strictly `internal_evidence_only`; 13F `INFOTABLE` holdings stay outside `spicyentities`.

### <a id="irs-form990-schedule-r-all-year"></a>IRS Form 990 Schedule R All-Year (`ss-ff6a` / `ss-8lov`) vs IRS EO BMF & Part VII

- **Asserting source:** IRS Form 990 Schedule R Parts II–IV across all submission years (`irs990_schedule_r`).
- **Copies from:** Same IRS agency stream as EO BMF and Part VII; independent of SAM, SEC, and FEC.
- **Evidence:** `artifacts/spicyentities-schedule-r-20261220/VISUAL-REVIEW.md` (`2023_TEOS_XML_01A.zip`, `sha256:7c23a1be7eca07a7d1c00088369df03fa308fef6f3ba54fae762cc71bed78452`) + Stream 3C 2-year canary.
- **Reading:** Gaps-and-islands tax-year collapse over corroborated EIN + name + domicile endpoints; strips unusable/placeholder EINs; zero EIN merges and zero Part V dollar flows.

### <a id="cisa-dotgov"></a>CISA GetGov (`.gov`) vs Federal Hierarchy / Regulations.gov

- **Asserting source:** CISA GetGov `cisagov/dotgov-data` `current-full.csv` (`security_contact_email` stripped).
- **Copies from:** Independent CISA `.gov` registry (independent of GSA SAM Federal Hierarchy and Regulations.gov).
- **Evidence:** `ss-dr3d` and `RefSpec/src/refspec/atlas/v3_registry_alignments_entity.py`.
- **Reading:** `cisa.gov` attaches strictly to `org:fed4a8fb97e99821` (`federal_hierarchy_org:500044551` / `regulations_gov_agency:CISA`) and NEVER DHS Federal Register agency ID `227`; `dotgov_domain` is in `NON_MERGE_KEY_SYSTEMS`.

### <a id="openstates-people"></a>OpenStates CC0 50-State Legislatures vs Bioguide / Wikidata / Ballotpedia

- **Asserting source:** OpenStates `github.com/openstates/people` CC0-1.0 YAML repository.
- **Copies from:** Scraped state legislative portals; external `wikidata`/`ballotpedia` IDs may sync with those sources and are not independent dual corroboration.
- **Evidence:** Pinned CC0-1.0 commit snapshot (`openstates_people`, `openstates_organizations`, `openstates_roles`).
- **Reading:** CC0-1.0 50-state legislative authority replacing LegiScan; personal phone/email/residential addresses stripped; external IDs cross-link only via corroborated judgements or `review_queue`.

### <a id="usac-erate"></a>USAC E-Rate Socrata (`fcc_frn`) vs FCC CORES / SAM / IPEDS

- **Asserting source:** USAC Open Data Socrata E-Rate service providers and billed entities (`opendata.usac.org`).
- **Copies from:** Applicant/provider-reported FCC FRNs; independent of IPEDS HD and GSA SAM.
- **Evidence:** Pinned USAC Socrata exports (`usac_erate_service_providers`, `usac_erate_billed_entities`).
- **Reading:** 10-digit leading-zero-preserving TEXT FRNs bypassing FCC CORES `403` cleanly; unlinked providers/schools anchor in Tier-2 `ref_org`.

### <a id="epa-tri"></a>EPA TRI Basic Data Files (`epa_tri_org` / `epa_frs`) vs SAM / SEC

- **Asserting source:** EPA TRI Basic Data Files annual CSV/ZIP releases (forbidding broken `500` `mv_tri_basic_download`).
- **Copies from:** Facility self-reported parent companies; independent of SEC EDGAR and GSA SAM.
- **Evidence:** Pinned EPA TRI Basic annual archives (`epa_tri_facilities`).
- **Reading:** Chemical poundage stays strictly in `spicy-regs`; factories never mint as Tier-1 organizations; parent links require standardized parent name + state or verified DUNS crosswalk corroboration.

### <a id="opm-plumbook"></a>OPM Plum Book (`opm_plum_appointee`) vs Senate Nominations / Bioguide / LDA

- **Asserting source:** OPM Plum Reporting SPA CSV/JSON cross-checked with GovInfo `GPO-PLUMBOOK-2024.pdf`.
- **Copies from:** Executive-branch compilation; `PAS` rows overlap Senate nominations and count as one appointment stream, not two.
- **Evidence:** Pinned OPM Plum SPA / GovInfo `GPO-PLUMBOOK-2024` snapshot (`opm_plum_positions`).
- **Reading:** Excludes career `CA` and vacant seats; `PAS`/`PA`/`NA` senior appointees publish as `executive_official`; uncorroborated Schedule C (`SC`) staff stay held/internal; zero bare-name merges.

### <a id="state-business-charters"></a>U.S. State Business Charters (`state_charter`) vs GLEIF State RA / Corporate Managers (`state_corporate_manager_of`)

- **Asserting source:** Free public U.S. State Secretary of State open-data bulk exports starting with CT Socrata canary (`data.ct.gov` `n7gp-d28j` / `a8g6-r73h`) and expanding to NY, FL, WA, CO, IN, OR, NC, PA, TX, and WI.
- **Copies from:** Primary state incorporation registries. GLEIF Level 1 `RegistrationAuthorityEntityID` copies state SOS filing numbers (e.g., CT `RA000600`, CO `RA000599`, FL `RA000603`, NY `RA000628`) so `state_charter` + `gleif_ra_entity` is one registry-originated identifier stream corroborated only with active status and matching legal name.
- **Evidence:** Phase 1 CT Socrata canary receipt (`n7gp-d28j`) + `state_statutory_agent_stoplist.parquet` (seed commercial RAs + dynamic `>20`-charter DuckDB fanout brake).
- **Reading:** Uncorroborated charters reside 100% in Tier-2 `ref_org` (0 Tier-1 ledger rows); all natural-person LLC members, officers, and organizers are stripped at ingest; commercial registered agents and mail-drop/high-fanout addresses are forbidden as blocking, merge, or edge keys; `state_charter` inherits global `once_per_entity` multiplicity from RefSpec (`state-charter-id`).

### <a id="odf-state-charters-enclave"></a>OpenDataFoundation State Charters Local Research Enclave

- **Asserting source:** OpenDataFoundation multi-state business entity snapshot (`CDLA-Permissive-2.0`).
- **Copies from:** Derivative aggregation of state Secretary of State bulk records (not independent of direct state SOS exports).
- **Evidence:** Optional `enclave_only` `ConnectorSpec` refused fail-closed unless `include_enclave_sources=True`.
- **Reading:** Strictly local research enclave (`audience='internal_evidence_only'`, `export_tier='enclave_only'`); never exported to `public_clean` R2.

### <a id="er-cascade-wave4b"></a>5-Stage Context-Grounded AI ER Cascade (`er-cascade`) vs Public Federal/State Registries

- **Asserting source:** Derived multi-stage entity-resolution cascade (`er-cascade-stage4@1.0.0`, `er-cascade-stage5@1.0.0`) running read-only over publishable registry entity cards and verified primary-source locators.
- **Copies from:** Carries zero new primary-source observations; enforces `evaluation/lineage.md` D7 copy-graph deduplication (`congress-legislators`+Wikidata=1, Scorecard+IPEDS=1, ROR+Wikidata=1, repeated same-registrant LDA=1, IRS 990+BMF=1, SEC+PUDL/ADV/DERA=1, CMS PECOS+Medicare=1, OFAC+SAM Exclusions=1, GLEIF RA+State Charter=1) and quarantines all `evaluation/challenge.jsonl` items, CorpFam parent-subsidiary pairs, `seed-fixture@*` rows, and circular single-model audits (`blind-neon-review-v2`) out of training and calibration.
- **Evidence:** `src/spicyentities/er_cascade/{features,calibration,evilink_abstain,llm_residual,runner}.py`; Stage 3 5-fold component GroupKFold temperature-scaling calibration artifact (15-bin adaptive ECE <= 0.03); Stage 5 VLDB 2026 locator-subset programmatic cross-validator (zero LLM prose persisted).
- **Reading:** Emits strictly `judgement_or_queue` (zero `entity_obs`, `id_claim`, `rel_claim`, or `label_claim` rows) and defaults to `review_queue` (`disposition='held'`). Opt-in judgement promotion requires all four gates: verified ECE <= 0.03, 0 regressions on all `evaluation/challenge.jsonl` items, digest-pinned blind audit clearing >= 0.99 95% LB (299/299 CP or 268/268 1s Wilson; 200/200 fails closed), and zero Guarded UF / Tarjan anti-chaining violations.

### <a id="legiscan-state-bills"></a>LegiScan State Bills & Legislators (`legiscan_person`) vs OpenStates / State Lobbying (`ss-ckyg`)

- **Asserting source:** Retained LegiScan GAITS Pro 52-jurisdiction archive (`legiscan-gaits-pro-2007-2027`: `legiscan_people_crosswalk.parquet`, `parquet_by_year/bills/*.parquet`, `parquet_by_year/bill_sponsors/*.parquet`) bridged with 6-state lobbying disclosures (`state_lobbying_bill_positions.parquet`).
- **Copies from:** LegiScan aggregates official state legislature portals and carries third-party external IDs (`bioguide_id`, `opensecrets_id`, `votesmart_id`, `ballotpedia`). External `votesmart`/`ballotpedia` identifiers on LegiScan and OpenStates both derive from VoteSmart/Ballotpedia and are treated as shared crosswalk keys (E3) rather than independent dual corroboration; state lobbying disclosures come from independent state ethics/secretary-of-state regulators.
- **Evidence:** `evaluation/visual-reviews/legiscan-state-bills.md` (`legiscan_people_crosswalk.parquet` `sha256:a3c3e1635c65f1530524ade0c92d9d57d6076f8d3cbad180e37b921da5c08fa8`; `bills/2025.parquet` `sha256:89aae27cd16b733ac3db37dd0f801f9eed17845bd51f3538cb628c759cd0cba7`; `bill_sponsors/2025.parquet` `sha256:d0b341d403a8b000485fe37d10b53086a0304460e97652ad546c4e061ef226b1`; `state_lobbying_bill_positions.parquet` `sha256:4eddc3c1452583bb281ff2b7e6dc8c23d4011a731d7d9598b5838790d32f358d`).
- **Reading:** `legiscan_person` stays `multiple` (LegiScan issues multiple `people_id`s across chamber/term/state-to-federal transitions); `ftm_eid` is excluded from auto-matching after raw visual review proved father/son conflation (`Tommie Pierson Sr./Jr.`); cross-state `votesmart`/`ballotpedia` collisions (`John Bear` PA/WY `votesmart_id=60154`) quarantine fail-closed; `bio_json` personal social links are never read; synthetic bills are never minted as organizations; and `lobbied_bill_sponsored_by` targets strictly corroborated publishable non-judicial elected officials (`ocd_person`/`bioguide`).
