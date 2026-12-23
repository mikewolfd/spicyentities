-- Projected cross-registry identifier crosswalk for $org_id.
SELECT x.*
FROM organization_crosswalk AS x
JOIN organizations AS o
  ON x.org_id = o.org_id
WHERE o.org_id = $org_id
ORDER BY x.org_id
