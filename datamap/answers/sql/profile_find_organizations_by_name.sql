-- Find organizations whose canonical name or any recorded label contains $name_query (case-insensitive).
SELECT o.*
FROM organizations AS o
WHERE STRPOS(LOWER(o.canonical_name), LOWER($name_query)) > 0
   OR EXISTS (
     SELECT 1
     FROM entity_labels AS l
     WHERE l.entity_kind = 'organization'
       AND l.entity_id = o.org_id
       AND STRPOS(LOWER(l.label), LOWER($name_query)) > 0
   )
ORDER BY
  CASE WHEN LOWER(o.canonical_name) = LOWER($name_query) THEN 0 ELSE 1 END,
  o.canonical_name,
  o.org_id
