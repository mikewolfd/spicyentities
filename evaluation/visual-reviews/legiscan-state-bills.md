# Raw Visual Review — LegiScan State Bills, Sponsors & Legislator Crosswalk (`legiscan_state_bills`)

- **Ticket ID:** `ss-ckyg`
- **Connector:** `src/spicyentities/connectors/legiscan_state_bills.py` (`LegiScanStateBillsConnector`)
- **Audit Date:** `2026-12-24`
- **Disposition:** `corrected` (`RawVisualReviewRef.disposition = "corrected"`)

## Retained Original Sources & Verified Checksums

All files below were verified directly against `legiscan-gaits-pro-2007-2027/MANIFEST.json` and recomputed via streaming SHA-256 over retained local bytes (zero external downloads).

| Role | Retained Relative Path | Size (bytes) | Rows | Verified Full SHA-256 |
| --- | --- | ---: | ---: | --- |
| Primary legislator crosswalk | `legiscan-gaits-pro-2007-2027/parquet_consolidated/legiscan_people_crosswalk.parquet` | 2,160,204 | 22,830 | `a3c3e1635c65f1530524ade0c92d9d57d6076f8d3cbad180e37b921da5c08fa8` |
| Session inventory receipt | `legiscan-gaits-pro-2007-2027/parquet_consolidated/legiscan_session_summary_2007_2027.parquet` | 147,840 | 1,018 | `d49fd9e1e23619a79ec3cf2726239483a3e74fc443606da1665265b247edbc58` |
| 2025 bills partition | `legiscan-gaits-pro-2007-2027/parquet_by_year/bills/2025.parquet` | 24,213,638 | 206,482 | `89aae27cd16b733ac3db37dd0f801f9eed17845bd51f3538cb628c759cd0cba7` |
| 2026 bills partition | `legiscan-gaits-pro-2007-2027/parquet_by_year/bills/2026.parquet` | 7,458,265 | 62,234 | `0627ee9253e831ac878ae86ebdcf5c19cc5ab6c5e999c5039f38f21c940751e7` |
| 2025 bill sponsors partition | `legiscan-gaits-pro-2007-2027/parquet_by_year/bill_sponsors/2025.parquet` | 2,868,676 | 1,240,018 | `d0b341d403a8b000485fe37d10b53086a0304460e97652ad546c4e061ef226b1` |
| 2026 bill sponsors partition | `legiscan-gaits-pro-2007-2027/parquet_by_year/bill_sponsors/2026.parquet` | 750,779 | 239,055 | `f1065a9b87a85f1362235f8510e5bc62d4a13fe911c8c84ae7e37d37ead9425a` |
| 2025 session people partition | `legiscan-gaits-pro-2007-2027/parquet_by_year/people/2025.parquet` | 2,165,449 | 10,827 | `ed579b9f2b21c48ec8d9b9dfeff370e9f528aca2f4d75afe93d2f8332c2354ff` |
| 6-state lobbying bill positions | `artifacts/spicyentities-greedy-f1-20261224/tables/state_lobbying/state_lobbying_bill_positions.parquet` | 49,674,106 | 2,307,978 | `4eddc3c1452583bb281ff2b7e6dc8c23d4011a731d7d9598b5838790d32f358d` |

## Record Locators & Viewed Inspection Plates

- **Record Locators Inspected:**
  - `legiscan_people_crosswalk.parquet`: full 22,830-row null/grammar/collision audit + visual plate inspection of state legislators (`NY`, `CO`, `WV`, `PA`, `WY`, `MO`), state-to-federal multi-tenure pairs (`people_id=305/17981` Dwight Evans, `120/19293` Shirley Love), cross-state collision (`266/22234` John Bear `votesmart_id=60154`), same-district father/son homonyms (`15900/18826` Tommie Pierson MO HD-066), and committee rows (`1481/1482/1483`).
  - `bills/2025.parquet`, `bills/2021.parquet`, `bill_sponsors/2025.parquet`: visual plate inspection across all 6 lobbying states (`CA`, `CO`, `MN`, `NY`, `TX`, `WA`), cross-session & special-session collisions (`TX HB1` sessions `1776`, `2160`, `2221`; `CO SB004` regular `2173` vs 1st special `2224`), and sponsor roles (`sponsor_type_id=1` Primary, `2` Co-Sponsor, `3` Joint, and `committee_sponsor=1` CA Budget committee rows `AB116..AB129`).
  - `state_lobbying_bill_positions.parquet` joined to LegiScan `bills` & `bill_sponsors`: visual plate inspection of 1-to-1 matched `US-CO` (`HB20-1319`, `HB26-1054`, `HB26-1269`, `SB23-016`, special `SB25-B004`) and `US-NY` (`A3556-E`, `A7822`, `S699-D`, `S7756`) rows plus rejected negative controls (`OTHER25`, NY prose subject text, TX `tx_tec_lasub` numeric subject code `05`, `tx_tec_ladock` `"Other"`).
- **Viewed Plates (all visually inspected at high resolution):**
  - `artifacts/spicyentities-fl-legiscan-20261224/plates/plate_01_legiscan_people_crosswalk.png` (`1840x742`, `317,535` B, `sha256:1ee80d083084ea3425bf9aa507d3cc70e744e3bda7c360799cdc2a3c7c94de9d`)
  - `artifacts/spicyentities-fl-legiscan-20261224/plates/plate_02_legiscan_bills_and_sponsors.png` (`1840x896`, `401,963` B, `sha256:52df3b88ab5093e52edfec20b50770e35859977604a35ccfa91cc9a0eb7d124f`)
  - `artifacts/spicyentities-fl-legiscan-20261224/plates/plate_03_lobbying_to_legiscan_join_audit.png` (`1840x708`, `341,504` B, `sha256:02765110b521aa7845d9eab51fb00df69ebdbd324307e05aa31d3fe7be6ea4f8`)

## Visual Review Findings

1. **Ballotpedia Underscore Grammar Mismatch (`BUG` — Corrected):**
   - `21,612 / 21,614` non-null `ballotpedia` values in `legiscan_people_crosswalk.parquet` contain underscores (e.g., `Greg_Ball_(New_York)`, `Peter_Abbate`). RefSpec's `ballotpedia-title` pattern (`^[^\s_](?:[^_\t\n\r]*[^\s_])?$`) strictly forbids underscores and uses spaces (`Greg Ball (New York)`). Without replacing `_` with spaces, zero Ballotpedia identifiers matched `linked/entity-identifiers` and every emitted claim would violate `guard:identifier-grammar`. Converting `_` to spaces recovered `1,139` LegiScan-to-base-v71 Ballotpedia matches with 0 malformed values.
2. **Multiple LegiScan `people_id`s Per Person (`legiscan_person` Must Be `multiple` — Corrected):**
   - Visual inspection confirmed LegiScan mints distinct `people_id` values when a legislator changes chambers, serves non-consecutive terms, or moves from state legislature to U.S. Congress (e.g., `Dwight Evans` PA `305` + US `17981`; `Shirley Love` WV Sen `120` + WV Rep `19293`; `301` multi-`people_id` `votesmart_id` groups across 22,830 rows). `legiscan_person` is therefore registered with multiplicity `multiple` (never `once_per_entity`).
3. **Cross-State (`effective_state` including `US` Districts), Intra-State Incompatible-Name, `suffix`, & `ftm_eid` Collisions (`BUG` — Corrected):**
   - Visual inspection of Plate 1 exposed `votesmart_id=60154` assigned to two different people in two different states (`people_id=266` John Bear PA vs `people_id=22234` John Bear WY). Live crosswalk auditing further exposed state-vs-`US` and `US`-vs-`US` cross-state `votesmart_id` collisions (`107800` IL Tom Rooney vs FL Thomas Rooney; `31916` PA James Marshall vs GA Jim Marshall; `137652` PA vs FL Patrick Murphy) and intra-state incompatible-name collisions (`212047` VA Laura Jane Cohen vs Rozia Henson Jr.; `129642` CA Angelique Ashby vs Catherine Blakespear) — `41` total collisions across the crosswalk.
   - `930 / 939 (99.0%)` rows carrying a generational `suffix` (`Jr.`, `Sr.`, `II`, `III`, `IV`, `V`) omit the suffix from `legislator_name` (e.g., `Billy Bailey` + `suffix="Jr."`).
   - Visual inspection of Plate 1 also exposed `ftm_eid=4009594` shared by BOTH father and son (`people_id=15900` Tommie Pierson Sr. and `people_id=18826` Tommie Pierson Jr., MO HD-066) even though their `votesmart_id` (`124071` vs `169771`) and `ballotpedia` (`Tommie_Pierson_Sr.` vs `Tommie_Pierson_Jr.`) are distinct.
   - Result: `effective_state` is derived for ALL rows (including `US` congressional districts `^[HS]D-([A-Z]{2})(?:-|$)` and Ballotpedia parenthetical state fallback); all cross-`effective_state` AND intra-state incompatible-name external-ID collisions quarantine fail-closed to `review_queue` (`legiscan-external-id-collision-held`); valid generational `suffix` values are appended before compatibility and OpenStates checks; `linked/review-queue` open identity holds (`open_held_keys`) are respected; positive person judgements stay opt-in (`emit_judgements=False`) until blind-audit coverage clears `precision_gate()`; and `ftm_eid`/`knowwho_pid` are excluded from auto-matching.
4. **Personal Social-Media Links Inside `bio_json` (Privacy Wall — Corrected):**
   - `8,315` rows of `legiscan_people_crosswalk.parquet` contain a `links.personal` object inside `bio_json` (personal Facebook/Instagram/Twitter URLs). `LegiScanStateBillsConnector` never selects, parses, or emits `bio_json`.
5. **Committee Sponsors (`committee_sponsor=1`, `1,039` rows in crosswalk / `10,011` in 2025 sponsors — Validated):**
   - Committee sponsor rows (`Rules`, `Budget`) carry `committee_sponsor=1`, `NULL` party/district/external IDs, and are excluded fail-closed from person matching and `lobbied_bill_sponsored_by` edges.
6. **Cross-Session & Special-Session Bill Collisions + State-Specific Lobbying Formats (`BUG` — Corrected):**
   - Plate 2 confirmed identical `(state, bill_number)` values across sessions and special sessions (`TX HB1` in 2021-2022 regular `1776`, 2025-2026 regular `2160`, and 2025 1st/2nd specials `2221`/`2223`; `CO SB004` in 2025 regular `2173` vs 2025 1st special `2224`).
   - Plate 3 confirmed Colorado lobbying embeds 2-digit session year and special-session letter directly into `bill_or_subject_id` (`HB20-1319`, `SB25-B004`), while New York sets `bill_or_subject_id="State Bill"` and carries exact bill codes with optional print-revision letters (`S699-D`, `A3556-E`, `S7756`) in `bill_or_subject_text`, whereas `US-TX` (`tx_tec_lasub` / `tx_tec_ladock`) carries numeric subject codes (`05`) and catch-all placeholders (`Other`).
   - Strict session-window + special-session + 1-to-1 uniqueness matching achieved **99.67%** 1-to-1 match on Colorado 2010–2026 (`1,797,519 / 1,803,500` rows; `100.00%` in 2023 and 2026) and **98.70%** on New York 2025–2026 exact bill codes (`2,886 / 2,924` rows) with **0** multi-match ambiguities and **0** false TX subject-code matches.

## Actions & Disposition

- **Corrected (`disposition="corrected"`):**
  1. Normalized Ballotpedia slugs (`_` -> space) to enforce RefSpec `ballotpedia-title` grammar.
  2. Registered `legiscan_person` (`^ls-person:[1-9][0-9]{0,11}$`) as a `multiple` person system and quarantined all cross-state external-ID collisions to `review_queue` (`legiscan-external-id-collision-held`).
  3. Excluded `ftm_eid`, `knowwho_pid`, `bio_json`, and `committee_sponsor=1` rows from person resolution; enforced `_person_match_compatible` + Ballotpedia generational suffix verification + Daniel Anderl judicial exclusion.
  4. Implemented deterministic state/session/special-session bill-key parsing (`CO` year+special prefix, `NY` exact bill-code extraction with print-letter stripping, standard zero-padding normalization) with fail-closed multi-match quarantine (`legiscan-bill-join-ambiguous-held`).

## Sample Limits

- Full automated integrity/null/collision audits covered `22,830 / 22,830` rows in `legiscan_people_crosswalk.parquet`, `206,482` rows in `bills/2025.parquet`, `1,240,018` rows in `bill_sponsors/2025.parquet`, and `2,307,978 / 2,307,978` rows in `state_lobbying_bill_positions.parquet` joined across all 21 yearly LegiScan bill partitions (`2007..2027`). Direct human-readable visual plate inspection sampled `17` crosswalk rows, `14` bills across `6` states, `15` sponsor rows across primary/co-sponsor/committee roles, and `9` matched + `4` rejected lobbying-to-LegiScan rows across 3 high-resolution PNG plates. Pre-2010 Colorado lobbying rows (`2006..2009`, `181,470` rows) precede LegiScan's Colorado coverage start (`2010`) and remain cleanly unmatched.
