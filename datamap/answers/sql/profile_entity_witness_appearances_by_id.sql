-- List congressional witness appearance decisions linked to $entity_id via ct_witness_appearance or lda_lobbyist identifiers.
SELECT w.*
FROM witness_appearance_decisions AS w
WHERE EXISTS (
  SELECT 1
  FROM entity_identifiers AS i
  WHERE i.person_id = $entity_id
    AND (
      (i.source_system = 'ct_witness_appearance'
        AND (i.source_identifier = w.witness_key OR i.source_identifier = w.witness_key_current))
      OR (i.source_system = 'lda_lobbyist' AND i.source_identifier = w.lda_lobbyist_id)
    )
)
ORDER BY w.decision, w.decision_event_id
