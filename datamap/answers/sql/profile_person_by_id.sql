-- Open a canonical person spine record by its opaque issued person_id.
SELECT p.*
FROM people AS p
WHERE p.person_id = $entity_id
ORDER BY p.person_id
