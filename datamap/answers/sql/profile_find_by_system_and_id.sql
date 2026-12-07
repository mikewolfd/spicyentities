-- Find the entity holding an exact (source_system, source_identifier) key.
SELECT i.*
FROM entity_identifiers AS i
WHERE i.source_system = $source_system
  AND i.source_identifier = $source_identifier
ORDER BY i.entity_kind, i.source_system, i.source_identifier
