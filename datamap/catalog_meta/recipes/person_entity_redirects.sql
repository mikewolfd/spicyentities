-- One-hop redirects touching $person_id (either superseded_id or current_id).
SELECT r.*
FROM entity_redirects AS r
JOIN people AS p
  ON r.entity_kind = 'person'
 AND (r.superseded_id = p.person_id OR r.current_id = p.person_id)
WHERE p.person_id = $person_id
ORDER BY r.since DESC, r.superseded_id
