-- Projected cross-registry identifier crosswalk for $person_id.
SELECT x.*
FROM person_crosswalk AS x
JOIN people AS p
  ON x.person_id = p.person_id
WHERE p.person_id = $person_id
ORDER BY x.person_id
