# Hearing identity review for ss-a5pt

Retain the existing holds. Some careers have stronger support than the two
records that first triggered a dispute. The additional records do not
authorize moving a protected history, accepting a new identity or confirming
that a person testified. [The decisions](witness-cut-decisions.jsonl) cite
each original pair and the additional dated records used in this review.

## Replay and evidence

Run [the read-only evaluation](reassess_witnesses.py) against the same
Congressional Tech 679a listings, meetings and original bodies, the seed-v56
linked tables, the December 12 review shortlist and the earlier owner-pair
proposals. Keep outputs in a new private directory. Use `listings.csv` to
look up each appearance key in the reasons, its hearing date basis, original
digest and source locator. The cut endpoints in `cuts.csv` can differ from the
trigger endpoints in `trigger-review.csv`. Never substitute an intermediate
appearance for an undated trigger.

The December 20, 2026 replay preserved the cut, listing, trigger and earlier
pair files byte for byte. All 48 owners covering 272 profiles retain their
existing disposition, including 31 with protected histories. None overlaps
the 18 prior pairs. Of the 130 distinct keys in the 78 triggering pairs, 64
have a meeting date and 55 have a single recorded hearing day. Seven have
multiple or conflicting dates and four have no established date. Preserve
those uncertainties. The replay changed only the reasons in the owner table.
All 3,334 restrictions remain held.

## Walker and the Chair listing

The April 11, 2002 hearing in CHRG-107shrg79889 lists the Comptroller General
(`089fbbf7fa39c775`). The December 11, 2024 hearing 117752 names the seventh
Comptroller General (`2237c1f3207197fc`). All 107 cuts for this owner cite
those two keys. Replacing the inferred 2001 with 2002 changes the year gap
from 23 to 22. Both exceed the 20-year review threshold.

The Chair listing `f948a8e8f56099fa` belongs to a third event, meeting
118721 on December 3, 2025. Congress.gov lists David Walker as Chair and
omits the organization. The superseded MODS entry `30df2b3920c382a8` for
that same meeting names David M. Walker and the Federal Fiscal Sustainability
Foundation. On [page one of his House Judiciary testimony](https://judiciary.house.gov/sites/evo-subsites/republicans-judiciary.house.gov/files/evo-media-document/walker-testimony.pdf#page=1)
Walker identifies both the chairmanship and his former office. This resolves
the Chair question. Keep the two earlier merged histories under review.
The 2005 source listings `88f547b0d873a1c4` and `7a617f01b4094387` put the
agency in the name field and Walker in the position field. Preserve both
originals and flag those fields for separate review.

## Independent restrictions

| Control | What the retained records establish |
| --- | --- |
| Anthony Fauci | The December 12 directory review shows an additional ambiguous target on all 19 affected profiles. Seed-v56 retains `rq-90e8785a14a224a2` and `rq-ca7b7ade69c6fa78` because each matched three incompatible candidates. The separate Congressional Tech 8170 replay with seed-v42 retains all 83 corresponding appearance holds. |
| W. Ron Allen | In `rq-05393f0055a03a59` the cut endpoints now have one owner. The triggers `1298b7c4c5f3e867` (1999-02-24) and `75363cae76abc7ae` (2025-02-26) still have different owners. A shared name cannot settle the conflict. |
| Stephen Lord | In `rq-0157dfc4a1abbb57` the cut endpoints share an owner. The triggers identify Stephen M. Lord on 2011-09-16 and Stephen A. Lord on 2013-05-09, in different programs with different owners. Preserve both. |
| Roger Pielke | In `rq-31f3335cf1d70414` the 2023-06-21 entry names Jr. and the 2011-03-08 entry names Sr. A shared university cannot settle the generation conflict. |
| David Saperstein | CHRG-107hhrg85843 on 2002-04-11 lists the same material at MODS witness positions 73 and 78. Both credit Lauren Schumer as presenter. Preserve the two source positions without counting them as independent testimony by Saperstein. |
