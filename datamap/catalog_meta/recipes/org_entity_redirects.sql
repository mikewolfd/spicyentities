-- One-hop redirects touching $org_id (either superseded_id or current_id).
SELECT r.*
FROM entity_redirects AS r
JOIN organizations AS o
  ON r.entity_kind = 'organization'
 AND (r.superseded_id = o.org_id OR r.current_id = o.org_id)
WHERE o.org_id = $org_id
ORDER BY r.since DESC, r.superseded_id
