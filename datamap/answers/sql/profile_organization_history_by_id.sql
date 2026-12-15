-- A group reports observations, never a continuous interval.
SELECT h.* FROM organization_history h
WHERE h.org_id = $entity_id
ORDER BY h.first_observed NULLS LAST, h.family, h.source_system, h.source_id, h.history_id
