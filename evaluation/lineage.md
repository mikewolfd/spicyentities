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
