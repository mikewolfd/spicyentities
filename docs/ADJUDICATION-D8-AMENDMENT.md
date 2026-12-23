# ADJUDICATION D8 Amendment & Wave 2 Audience Policy Lock (Ratified 2026-12-23)

This document records the ratified 2026-12-23 policy amendments governing Wave 2
(`seed-v69`) entity anchoring, lobbying registrant admission, and natural-person
publication walls.

## 1. Ratified ADJUDICATION D8 Amendment — Scoped Senate-Era Corporate `lda_registrant` Anchoring

Under original ADJUDICATION D8 (`ss-cx8b`), both `lda_registrant` and `lda_client`
carried `multiplicity: "multiple"` and were excluded from organization anchoring
because four House-era `house_registrant_id` values collide upstream across eight
distinct Senate `registrant_id` records.

### What stays unchanged

- RefSpec `lda-registrant-id.json` and `lda-client-id.json` BOTH remain
  `multiplicity: "multiple"`. Neither enters `guards.once_per_entity_systems()`.
- `lobbying_profiles.can_anchor("lda_client")` ALWAYS returns `False`.
- `lobbying_profiles.can_anchor("lda_registrant")` returns `False` for raw unscoped
  calls (`scoped_corporate_anchor=False`), keeping `history/{civic,retained_lobbying}`
  `GUARD_SYSTEMS` and P4 bulk `landing_registrants.IDENTIFIER_ONLY` invariants intact.
- `LOBBYING_DISALLOWED_MERGE_BASES = ("name", "state", "address", "network", "connected_component", "ein")`
  remain strictly forbidden as standalone merge keys.

### Permanently excluded House-era collision set (`ss-cx8b`)

The four colliding House-era IDs (`EXCLUDED_HOUSE_COLLISION_IDS`) and their eight
Senate `lda_registrant` IDs (`EXCLUDED_LDA_REGISTRANT_IDS`) are permanently excluded
from anchoring or indexing (`guard:lda-house-collision-excluded`):

| Colliding `house_registrant_id` | Excluded `lda_registrant` #1 | Excluded `lda_registrant` #2 |
|---|---|---|
| `37155` | `21596` (`KSCW, INC.`, DC) | `289911` (`ADVANCED NAVIGATION & POSITIONING CORP`, DC) |
| `39431` | `320452` (`CATHERINE R.NOLAN LLC`, MD) | `84217` (`CARD & ASSOCIATES, LLC`, DC) |
| `39636` | `324332` (`UNIVERSITY OF MASSACHUSETTS`, MA) | `39440` (`UNIVERSITY OF MASSACHUSETTS AMHERST`, MA) |
| `40030` | `400305429` (`MANZANO STRATEGIES LLC BUSINESS DEVELOPMENT UNIT`, NM) | `400306433` (`BRUCE W. DONISTHORPE`, NM) |

In addition to the static exclusion lists, a dynamic SQL partition check
(`COUNT(DISTINCT registrant_id) OVER (PARTITION BY house_registrant_id) > 1`)
automatically holds any future House-era collision (`lda-registrant-house-collision-held`).

### Five-condition fail-closed corporate registrant admission filter

A Senate-era `lobbying_registrants` record may anchor a corporate `org:`
(`org_kind = "lobbying_registrant"`, `audience = "publishable"`,
`mint_tier = "tier1_minted"`, enforced by `can_anchor_lda_registrant(...)` and
`LdaLobbyingConnector`) iff ALL five conditions hold:

1. **Non-colliding:** `registrant_id` is not in `EXCLUDED_LDA_REGISTRANT_IDS`,
   `house_registrant_id` is not in `EXCLUDED_HOUSE_COLLISION_IDS`, and no other
   distinct `registrant_id` shares the same non-null `house_registrant_id`.
2. **Non-blank legal name & valid grammar:** trimmed `name` is non-empty and
   `registrant_id` matches the `lda-registrant-id` RefSpec pattern
   `^[A-Za-z0-9][A-Za-z0-9_-]{0,63}$`.
3. **Not a solo-lobbyist individual:** not named as one of its own registered
   lobbyists (`lp_person_registrants`) and not matching natural-person registrant
   heuristics (`MR./MRS./MS./MISS`, trailing `, ESQ.`, honorifics, or `LAST, FIRST`
   without legal-entity suffix). Solo individuals route to `review_queue`
   (`lda-registrant-solo-person-held`, `disposition="held"`) and are never minted
   as `org:`.
4. **Positive corporate/institutional evidence:** carries a corporate/institutional
   token (e.g., `LLC`, `LLP`, `INC`, `CORP`, `ASSOCIATION`, `FOUNDATION`, etc.), OR
   has `>= 2` distinct registered `lda_lobbyist` IDs, OR resolves via non-LDA
   external corroboration.
5. **Prefer existing spine `org:` over minting duplicates:** attach `lda_registrant`
   as a secondary identifier onto an existing active spine `org:` whenever an
   approved judgement or corroborated external link resolves it.

### `lda_client` handling & future termination-date typo clamp

- **Self-filers (`E2`, `lda-self-filer@1`):** when `client_self_select = TRUE` and
  `normalized_sql(client.name) = normalized_sql(registrant.name)` for an admitted
  corporate registrant with no blocking negative judgement, attach `lda_client` to
  the registrant's `org:` (`lobbies_for` `role_detail='in_house'`).
- **External corroboration:** `lda_client -> org:` links require non-LDA external
  corroboration (UEI, SEC CIK, IRS BMF + Form 990 + state, FDIC cert, ROR, or
  `federal_agencies`), never bare LDA name/state/address/network/EIN.
- **Uncorroborated clients:** emit deterministic 1:1 Tier-2 `ref_org` records for
  clean non-self-filer, non-individual clients with zero cross-client merges.
- **Future termination-date typos (`e3-s4-future-typo-clamped`):** upstream
  `termination_date > make_date(year(as_of) + 1, 12, 31)` (verified 7 rows in RL0)
  clamps to `GREATEST(valid_from, COALESCE(last_observed_on, valid_from))`, preserves
  the raw upstream date inside `evidence_locator`, and logs a closed audit row
  (`category="lda-termination-future-typo"`).

## 2. Ratified Wave 2B Natural-Person Audience Rulings

### SEC Section 16 Officers & Directors (`owner-sec-section16-officers-directors@2026-12-23`)

- Under `15 U.S.C. § 78p` (Section 16(a)), natural-person officers and directors of
  SEC-registered public issuers (`sec_person`) publish canonical display name
  (stripped of raw `/ST/` suffixes), `sec_person` CIK, and official `director_of` /
  `officer_of` role metadata when backed by `>= 1` non-self, valid-period edge
  against a publishable SEC issuer.
- **Hard privacy wall (`guard:sec-section16-private-10pct-internal`):**
  - Natural-person `sec_person` `ten_percent_owner_of` edges MUST stay
    `internal_evidence_only`, even when the same person is a publishable officer or
    director at another issuer.
  - Trust, GRAT, estate, and family vehicles (`sec_reporting_trust`) and held
    `sec-owner-kind` entries NEVER publish (`e3-s8-trust-landed`, `e3-s8-owner-kind-held`).
  - `insider_other_role_of` and `former_insider_role_of` remain `internal_evidence_only`.
  - Zero residential street addresses, SSNs, holdings, or trade dollar values publish.

### IRS Form 990 Part VII & IRS Section 527 Governance

- **Zero natural-person minting (`guard:no-uncorroborated-990-person-mint`):**
  neither IRS Form 990 Part VII nor IRS Section 527 Form 8871 mints new
  natural-person entities or primary person claims.
- **Already-publishable civic figures only:** `nonprofit_officer_or_director_of`
  and `political_org_director_of` publish ONLY corroborated links onto already-
  publishable non-judicial civic spine people and unique EIN+normalized-name-matched
  organizations (zero bare EIN merges; zero compensation or residential addresses).
- **Daniel Anderl Judicial Security Wall (`guard:no-judicial-private-boards`):**
  judicial people (`fjc`, `courtlistener_person`, `scdb_justice`) are strictly
  excluded from `nonprofit_officer_or_director_of` and `political_org_director_of`.
- **Statutory contribution wall (`52 U.S.C. 30111(a)(4)`):** `irs527_contribution%`,
  `irs527_form8872%`, `irs527_expenditure%`, and `%8872%` are permanently added to
  `guards.CONTRIBUTION_TABLE_PATTERNS` and refused at Layer 1–3.
