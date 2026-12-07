-- Inspect acquisition custody metadata for a retained input digest from original/acquisitions.
SELECT a.*
FROM acquisitions AS a
WHERE a.sha256 = $source_sha256
ORDER BY a.acquisition_id
