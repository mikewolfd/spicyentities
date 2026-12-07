-- List all external source identifiers held by $entity_id across registries.
SELECT i.*
FROM entity_identifiers AS i
WHERE i.person_id = $entity_id
   OR i.org_id = $entity_id
ORDER BY i.is_primary DESC, i.source_system, i.source_identifier
