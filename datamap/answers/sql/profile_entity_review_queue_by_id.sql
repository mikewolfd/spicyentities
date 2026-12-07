-- List held and settled review-queue assertions referencing any source identifier held by $entity_id.
SELECT q.*
FROM review_queue AS q
WHERE EXISTS (
  SELECT 1
  FROM entity_identifiers AS i
  WHERE (i.person_id = $entity_id OR i.org_id = $entity_id)
    AND i.entity_kind = q.entity_kind
    AND (
      (i.source_system = q.left_source_system AND i.source_identifier = q.left_source_identifier)
      OR (i.source_system = q.right_source_system AND i.source_identifier = q.right_source_identifier)
    )
)
ORDER BY
  CASE WHEN q.disposition = 'held' THEN 0 ELSE 1 END,
  q.category,
  q.queue_id
