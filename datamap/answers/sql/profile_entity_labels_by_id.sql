-- List canonical, former, DBA, short, and alias names recorded for $entity_id.
SELECT l.*
FROM entity_labels AS l
WHERE l.entity_id = $entity_id
ORDER BY
  CASE l.label_kind
    WHEN 'canonical' THEN 0
    WHEN 'short' THEN 1
    WHEN 'dba' THEN 2
    WHEN 'former' THEN 3
    ELSE 4
  END,
  l.valid_from NULLS FIRST,
  l.tenure,
  l.label
