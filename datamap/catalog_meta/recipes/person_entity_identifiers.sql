-- External registry identifiers held by $person_id.
SELECT i.*
FROM entity_identifiers AS i
JOIN people AS p
  ON i.entity_kind = 'person'
 AND i.person_id = p.person_id
WHERE p.person_id = $person_id
ORDER BY i.is_primary DESC, i.source_system, i.source_identifier
