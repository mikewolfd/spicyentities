-- Canonical, short, former, and alias names recorded for $person_id.
SELECT l.*
FROM entity_labels AS l
JOIN people AS p
  ON l.entity_kind = 'person'
 AND l.entity_id = p.person_id
WHERE p.person_id = $person_id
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
