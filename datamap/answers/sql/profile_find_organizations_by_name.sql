-- Find organizations whose canonical name or any recorded label contains $name_query (case-insensitive).
SELECT o.*
FROM organizations AS o
WHERE LOWER(o.canonical_name) LIKE '%' || LOWER($name_query) || '%'
   OR EXISTS (
     SELECT 1
     FROM entity_labels AS l
     WHERE l.entity_kind = 'organization'
       AND l.entity_id = o.org_id
       AND LOWER(l.label) LIKE '%' || LOWER($name_query) || '%'
   )
ORDER BY
  CASE WHEN LOWER(o.canonical_name) = LOWER($name_query) THEN 0 ELSE 1 END,
  o.canonical_name,
  o.org_id
