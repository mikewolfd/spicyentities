-- Canonical, short, DBA, former, and alias names recorded for $org_id.
SELECT l.*
FROM entity_labels AS l
JOIN organizations AS o
  ON l.entity_kind = 'organization'
 AND l.entity_id = o.org_id
WHERE o.org_id = $org_id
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
