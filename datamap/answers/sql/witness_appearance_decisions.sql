-- Witness bridge S1 (plans/witness-s1.md T4): each imported spicy-regs identity_review decision on its current CT
-- witness_key (one hop in the pinned CT release), the appearance's occasion and meeting, and the House EventID that
-- docs.house.gov shares with congress.gov (REF-085: House only; Senate ids are a separate range; joint-hearing
-- co-hosts come from docs.house.gov, never the API). Joins run on source identifiers only: person_key is a display
-- column, never a join key. $as_of is carried; the decisions' validity is unbounded upstream (valid_from and
-- valid_to are null in every row), so it filters nothing. A row takes the audience of its pair's current positive
-- (owner-witness-publication@2026-12-06: ratified links publish unless a quarantined pair touches their person; one
-- unretracted judgement per pair, so the join never fans out); every other row is internal_evidence_only.
SELECT
  e.event_id AS decision_event_id,
  CAST($as_of AS DATE) AS as_of,
  e.decision,
  e.rule,
  e.witness_key,
  e.witness_key_status,
  e.witness_key_current,
  substr(e.external_native_id, length('lda_lobbyist:') + 1) AS lda_lobbyist_id,
  a.occasion,
  a.source AS appearance_source,
  a.event_id AS meeting_event_id,
  m.chamber,
  CASE WHEN m.chamber = 'house' THEN a.event_id END AS house_event_id,
  a.person_key AS ct_person_key_display,
  q.queue_id,
  q.disposition,
  q.ruling,
  COALESCE(j.audience, 'internal_evidence_only') AS audience
FROM identity_review_events AS e
LEFT JOIN ct_witness_appearances AS a ON a.witness_key = e.witness_key_current
LEFT JOIN ct_meetings AS m ON m.event_id = a.event_id
LEFT JOIN review_queue AS q
  ON q.category = 'identity-review-import' AND q.locator = 'spicy-regs:person_identity_decisions#' || e.event_id
LEFT JOIN entity_judgements AS j
  ON e.decision = 'accepted' AND j.retracted_at IS NULL AND j.judgement = 'positive'
  AND j.left_source_system = 'ct_witness_appearance' AND j.left_source_identifier = e.witness_key
  AND j.right_source_system = 'lda_lobbyist'
  AND j.right_source_identifier = substr(e.external_native_id, length('lda_lobbyist:') + 1)
