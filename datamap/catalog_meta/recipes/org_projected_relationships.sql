-- Standing relationships where $org_id is either subject or object.
SELECT r.*
FROM projected_relationships AS r
JOIN organizations AS o
  ON o.org_id = $org_id
 AND (
   (r.subject_kind = 'organization' AND r.subject_entity_id = o.org_id)
   OR (r.object_kind = 'organization' AND r.object_entity_id = o.org_id)
 )
ORDER BY r.is_current DESC, r.valid_from DESC, r.relationship_key
