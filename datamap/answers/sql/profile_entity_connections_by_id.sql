-- List projected standing relationships where $entity_id is either the subject or the object.
SELECT r.*
FROM projected_relationships AS r
WHERE r.subject_entity_id = $entity_id
   OR r.object_entity_id = $entity_id
ORDER BY r.is_current DESC, r.valid_from DESC, r.relationship_key
