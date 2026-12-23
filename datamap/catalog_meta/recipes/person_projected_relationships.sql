-- Standing relationships where $person_id is either subject or object.
SELECT r.*
FROM projected_relationships AS r
JOIN people AS p
  ON p.person_id = $person_id
 AND (
   (r.subject_kind = 'person' AND r.subject_entity_id = p.person_id)
   OR (r.object_kind = 'person' AND r.object_entity_id = p.person_id)
 )
ORDER BY r.is_current DESC, r.valid_from DESC, r.relationship_key
