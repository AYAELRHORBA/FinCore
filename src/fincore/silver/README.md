# silver

PySpark standardisation of Bronze records into one current, typed row per business key.

Responsibilities:
- cast to the schemas defined in `fincore.contracts` (money as `DECIMAL(18,2)`, UTC timestamps);
- apply the structural rules of `fincore.quality.rules` and route failures to `audit.quarantined_records` with reason codes;
- deduplicate by business key and `updated_at` (exact duplicates dropped, equal-version conflicts flagged);
- guarantee one source row per key, then `MERGE` into the Silver Delta tables (insert new keys, update only newer versions).
