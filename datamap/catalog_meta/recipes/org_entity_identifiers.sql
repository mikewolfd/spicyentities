-- External registry identifiers held by $org_id.
SELECT i.*
FROM entity_identifiers AS i
JOIN organizations AS o
  ON i.entity_kind = 'organization'
 AND i.org_id = o.org_id
WHERE o.org_id = $org_id
ORDER BY i.is_primary DESC, i.source_system, i.source_identifier
