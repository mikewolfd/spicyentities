# Election nonprofit review, 20 December 2026

The `election-nonprofits` entry in [the acquisition manifest](../bundles/phase2.pin.json)
pins the decisions for ss-3tf0. Read it with `bundles.load_pins().bytes("election-nonprofits")`.
It uses the existing nonprofit review and IRS roster. Each proposed link has two
dated own Form 990 returns. The scope records the seed-v50 and seed-v51 locks,
the ledger head at review and the inputs used to check rival identifiers.

| EIN | Filer | Decision and boundary |
| --- | --- | --- |
| 472158694 | Center for Technology and Civic Life | New. Chicago roster and own returns agree. |
| 455389681 | Electronic Registration Information Center | New. Washington, DC roster and own returns agree. |
| 813815137 | Center for Election Innovation and Research | New. The returns use an article, an ampersand and omit Inc. The existing name rule accepts these differences. |
| 030593698 | Brennan Center Strategic Fund Inc | New. Keep the leading zero. This is the 501(c)(4) fund only. No NYU or Brennan Center for Justice identity or alias. |
| 832910494 | VotingWorks | Add EIN to `org:2f52130c58c2a187`, SAM `NDS8K2JEN7G4`. Keep its canonical label. |
| 541578880 | Election Center | Add EIN and the roster spelling to `org:3686860329999101`, SAM `UH9EU8RQH1F8`. Name and Katy, TX 77450 agree. |
| 200765743 | Verified Voting Foundation | Keep the existing approval and `org:8d1c33a81942e62d`. No second claim. |
| 200665713 | Verified Voting Org Inc | Hold. The roster separates “Voting Org” and the returns join “VotingOrg”. The Foundation files separately under a different subsection and suite. |
| 272460359 | Democracy Works Inc | Hold. Two grants use the Seattle namesake's EIN 770643932. The Brooklyn filer remains separate from both Seattle and the Johannesburg SAM Foundation `X39SMPNPLJE7`, `org:267446e78953a255`. |
| 825515680 | National Vote at Home Institute | Hold. Three reports use a Virginia address and the mine workers union's EIN 530159200. Keep the conflicting reports apart from the DC filer. |

For VotingWorks, the [2024 return, page 47](https://public-assets.voting.works/finance/2024/990_2024.pdf#page=47)
gives the registered web domain and the IRS address. Schedule I reports
`202511349349313096` entry 23177 and `202621329349306657` entry 25959 corroborate
the SAM and IRS ZIPs (94105 and 94104) with the same filer number. No grant
establishes identity. No reported grant or comment changes owner in this review.

## Recheck the records

Open `../artifacts/spicyentities-election-nonprofits-20261220/review.md` for
checksums, raw CSV images and locators. The IRS return archive and member
hashes in the review come from verified filing partitions. The local archive
retains only the hashes for these ZIPs. The bounded visual sample covers the
IRS roster and the 2023 index. It does not cover each XML member.

After integration, check that each approved number has one active organization
and each held number has none. Compare every prior claim ID, locator, digest
and holder against seed-v51. On comment refresh the existing reconciliation
checks every newly approved filing and incumbent registration again.
