-- Find people whose canonical name or any recorded label contains $name_query (case-insensitive).
SELECT p.*
FROM people AS p
WHERE LOWER(p.canonical_name) LIKE '%' || LOWER($name_query) || '%'
   OR EXISTS (
     SELECT 1
     FROM entity_labels AS l
     WHERE l.entity_kind = 'person'
       AND l.entity_id = p.person_id
       AND LOWER(l.label) LIKE '%' || LOWER($name_query) || '%'
   )
ORDER BY
  CASE WHEN LOWER(p.canonical_name) = LOWER($name_query) THEN 0 ELSE 1 END,
  p.canonical_name,
  p.person_id
