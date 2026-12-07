-- Open a canonical organization spine record by its opaque issued org_id.
SELECT o.*
FROM organizations AS o
WHERE o.org_id = $entity_id
ORDER BY o.org_id
