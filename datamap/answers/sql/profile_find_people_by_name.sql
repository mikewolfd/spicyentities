-- Find people whose canonical name or any recorded label contains $name_query (case-insensitive).
SELECT p.*
FROM people AS p
WHERE STRPOS(LOWER(p.canonical_name), LOWER($name_query)) > 0
   OR EXISTS (
     SELECT 1
     FROM entity_labels AS l
     WHERE l.entity_kind = 'person'
       AND l.entity_id = p.person_id
       AND STRPOS(LOWER(l.label), LOWER($name_query)) > 0
   )
ORDER BY
  CASE WHEN LOWER(p.canonical_name) = LOWER($name_query) THEN 0 ELSE 1 END,
  p.canonical_name,
  p.person_id
