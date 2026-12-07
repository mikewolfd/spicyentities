-- Find entities holding an exact external identifier value across identifier systems.
SELECT i.*
FROM entity_identifiers AS i
WHERE i.source_identifier = $source_identifier
ORDER BY i.entity_kind, i.source_system, i.source_identifier
