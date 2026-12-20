# Commercial voting vendors, 20 December 2026

**Hold all four cases (ss-394s).** The public records below identify a certified
product or a state purchase. One manufacturer can have many such records.
Keep their identifiers as evidence for follow-up. None supports issuing or
merging an organization ID.

| Vendor | Primary evidence and what the identifier denotes | Decision |
| --- | --- | --- |
| Dominion Voting Systems Corp and Liberty Vote USA Inc. | The U.S. Election Assistance Commission (EAC) lists [Liberty Vote](https://www.eac.gov/voting-equipment/registered-manufacturers/liberty-vote-usa-inc) and identifies the purchaser on the [Dominion system record](https://www.eac.gov/voting-equipment/democracy-suite-520). Certificate [DVS-DemSuite5.20](https://www.eac.gov/sites/default/files/2025-02/DVS%205.20%20Certificate%20and%20Scope%20of%20Conformance.pdf#page=1) covers a specific Democracy Suite version. | **No go.** Check legal registrations for both parties and the effective transaction. A purchase alone cannot establish a rename or redirect. |
| Clear Ballot Group, Inc. | The EAC [manufacturer page](https://www.eac.gov/voting-equipment/registered-manufacturers/clear-ballot-group-inc) and [CBG-CV-25](https://www.eac.gov/sites/default/files/2025-11/Certificate_and_Scope_of_Conformance_CBG_CV_2.5.pdf#page=1) connect the company to ClearVote 2.5. | **No go.** The company page and the product certificate supply leads for a registered legal entity. |
| KNOWiNK, LLC | The EAC's [supporting-technology register](https://www.eac.gov/election-technology/estep-program/estep-registered-manufacturers) lists the manufacturer. [KNO-EPB-PP-4.0.2](https://www.eac.gov/election-technology/estep-program/electronic-poll-books-evaluated-eac/knowink-poll-pad-v402) covers a Poll Pad electronic poll book release. | **No go.** Preserve the distinction between poll book certification and voting system certification. Neither supplies an organization key. |
| Runbeck Election Services | Arizona's [CTR078795](https://spo.az.gov/ctr078795) is a petition-management contract. The state lists the LLC as supplier and an Inc. trade name. | **No go.** Verify the LLC and any separate corporation in their jurisdiction. Keep the similarly named campaign committee separate. |

## What would change the decision

I checked the seed-v50 and seed-v51 organization labels, plus the retained
SAM registration names and trade names, including spacing variants. I found
no supported incumbent for these vendors. `RUNBECK FOR CONGRESS` is a
different record. This is a bounded search. The Arizona finding uses the
state page's indexed text. Direct retrieval failed.

[The catalog rules](../src/spicyentities/guards.py) recognize a SAM UEI,
SEC issuer CIK, legal entity identifier (LEI) or organizational Wikidata ID
as `once_per_entity`. There is no EAC certification system for this purpose.
I could not verify a qualifying organization identifier for these cases.
An SEC filing that mentions a vendor does not establish who filed it.
The live GLEIF queries were unavailable. Review an LEI against an existing
organization first under ss-9hoc. For any candidate, confirm the legal form,
jurisdiction, address and relevant dates against an authoritative registration,
then recheck current owners, aliases and negative decisions before landing.
