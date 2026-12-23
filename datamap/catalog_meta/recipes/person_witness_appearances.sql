-- 2-hop traversal: people -> entity_identifiers -> witness_appearance_decisions.
SELECT w.*
FROM witness_appearance_decisions AS w
WHERE EXISTS (
  SELECT 1
  FROM people AS p
  JOIN entity_identifiers AS i
    ON i.entity_kind = 'person'
   AND i.person_id = p.person_id
  WHERE p.person_id = $person_id
    AND (
      (i.source_system = 'ct_witness_appearance'
        AND (i.source_identifier = w.witness_key OR i.source_identifier = w.witness_key_current))
      OR (i.source_system = 'lda_lobbyist' AND i.source_identifier = w.lda_lobbyist_id)
    )
)
ORDER BY w.decision, w.decision_event_id
