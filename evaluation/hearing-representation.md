# When a hearing supports a link to an organization

A listing can help identify a person without showing that the person represented
an organization. The public relationship uses the name `testified_representing`.
A missing testimony flag means that attendance remains unknown. A recipient
profile or an award action provides no further evidence about attendance.

## Source review for ss-aidm

Use the Congressional Tech witness and meeting files pinned in the seed inputs.
[The review](../src/spicyentities/hearing_representation_holds.json) groups the
original listing keys by the first reason to withhold the relationship.
[The build check](../src/spicyentities/hearing_representation.py) replays these
rules against historical claims, including claims already kept private.

- Withhold explicit negative testimony flags and meetings marked as not held.
  Keep both facts when a listing says yes and the meeting record disagrees.
- A prospective office in a name, title or organization does not establish
  agency representation. Review the original nomination notice when the
  listing omits that distinction. The Senate entry at event 338841 identifies
  a nomination. Even a nominee who holds a current office can be appearing
  in a personal capacity.
- A federal legislator's constituency does not identify a state employer.
  The GovInfo label `District` alone cannot identify a registered business.
- A committee notice that explicitly postpones a hearing leaves the original
  appearance unconfirmed. Rescheduling alone does not erase a separate
  affirmative testimony report.

For a new archive, compare the retained original bytes, locator, meeting
outcome and exact organization claim before updating the review. Reconcile
removals with the prior public release in both directions. Keep the original
listing, competing claims and withheld relationship in private evidence.
Never transfer a held claim to another person or organization by name alone.

## A school and a policy institute share a short name

The 2020 Integrated Postsecondary Education Data System directory identifies
school 461351 as Manhattan Institute. The IRS records identify a separate
organization, Manhattan Institute for Policy Research, under EIN 132912529.
A unique short label within a directory cannot distinguish them. Compare
the Senate listing `59d784039d4f9593` with the longer name in the GovInfo
entry `e9b9b11373cff8e0`. Keep the full name eligible for separate matching.
Removing a location or a leading article cannot make the short form sufficient.
See the [originals and same-hearing comparisons](../../artifacts/spicyentities-finish-20261220/acceptance/manhattan/).

## A listed organization and a represented party can differ

Read `on_behalf_of`, the original description, meeting notes and role before
removing parenthetical text or company suffixes. An employer can be listed
while a speaker represents a coalition, a union or just themselves. Keep both
source labels. Only a reviewed source record and matching organization target
can support an exception. [The confirmed parties](../src/spicyentities/hearing_confirmed_parties.json)
map the listing key to the original record digest, identifier system and value.
An altered source or a newly assigned target requires review.

For example, listing `00052c97c022afb8` names Johnson Controls and says the
speaker appeared for the Federal Performance Contracting Coalition. Keep the
listing without inferring representation of the employer or assigning a new
recipient to the coalition. Check the original when the parsed listing lacks
the disclaimer. A former service role, veteran status, enrollment, citizenship
or a personal experience alone cannot establish representation.

A bare place can match a university nickname or a court alias. Compare the
whole source. For instance, a listing that says only “Minnesota” cannot
select a campus. A position naming the University of California and the
organization fragment “Berkeley” can jointly identify the campus. The words
“Virgin Islands” alone cannot identify the court.

The [source comparisons](../../artifacts/spicyentities-finish-20261220/acceptance/verified/greybeard.md)
and [geography review](../../artifacts/spicyentities-finish-20261220/acceptance/geography/README.md)
record the checks and exceptions. Before changing this review, compare all
released relationship keys with the retained decisions, verify the source
locators and record digests, and recompute affiliation counts on both sides.
