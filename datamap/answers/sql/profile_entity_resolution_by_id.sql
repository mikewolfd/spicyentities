-- Show how $entity_id resolves and any superseded entity IDs that redirect to it.
SELECT r.*
FROM entity_resolution AS r
WHERE r.entity_id = $entity_id
   OR r.current_entity_id = $entity_id
ORDER BY
  CASE WHEN r.entity_id = $entity_id THEN 0 ELSE 1 END,
  r.entity_id
