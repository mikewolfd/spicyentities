-- List dated lifecycle events (renames, merges, splits, deactivations) involving $entity_id.
SELECT e.*
FROM entity_lifecycle_events AS e
WHERE e.entity_id = $entity_id
   OR e.related_entity_id = $entity_id
ORDER BY e.effective_on DESC, e.event_id
