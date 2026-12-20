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
