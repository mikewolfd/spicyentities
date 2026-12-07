-- List all identity judgements touching any source identifier held by $entity_id.
SELECT j.*
FROM entity_judgements AS j
WHERE EXISTS (
  SELECT 1
  FROM entity_identifiers AS i
  WHERE (i.person_id = $entity_id OR i.org_id = $entity_id)
    AND i.entity_kind = j.entity_kind
    AND (
      (i.source_system = j.left_source_system AND i.source_identifier = j.left_source_identifier)
      OR (i.source_system = j.right_source_system AND i.source_identifier = j.right_source_identifier)
    )
)
ORDER BY
  CASE WHEN j.retracted_at IS NULL THEN 0 ELSE 1 END,
  j.created_at DESC,
  j.judgement_id
