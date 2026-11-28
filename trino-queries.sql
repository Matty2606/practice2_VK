SELECT * FROM iceberg.dwh.dim_account_scd2 WHERE id = 1 ORDER BY valid_from;

SELECT * FROM iceberg.dwh.dim_account_scd2 WHERE is_current;

SELECT id, owner_name, status, city
FROM iceberg.dwh.dim_account_scd2
WHERE valid_from <= TIMESTAMP '2026-11-26 12:00:00 UTC'
  AND (valid_to IS NULL OR valid_to > TIMESTAMP '2026-11-26 12:00:00 UTC');

SELECT id, op, status, city, source_ts FROM iceberg.dwh.accounts_changelog ORDER BY source_ts;
